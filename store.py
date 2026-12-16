"""Campaign state persistence backed by Redis or a local JSON file fallback."""

from __future__ import annotations

from datetime import datetime, timezone
import json
import os
from pathlib import Path
from typing import Any, Protocol

from dagflows.failure import EXECUTION, Fail
import redis

from env_loader import load_env_once

load_env_once()

DEFAULT_STATE_FILE = ".dagflows-state/campaign_state.json"


def _now_iso() -> str:
    return datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")


def utc_day() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%d")


def _default_sender_stats(day: str) -> dict[str, Any]:
    return {
        "date": day,
        "sent_today": 0,
        "consecutive_failures": 0,
        "hard_bounces": 0,
        "soft_bounces": 0,
        "cooldown_until": "",
        "last_sent_at": "",
        "last_error": "",
    }


def _apply_sender_success(stats: dict[str, Any], *, day: str, sent_at: str) -> dict[str, Any]:
    updated = {**_default_sender_stats(day), **stats}
    updated["date"] = day
    updated["sent_today"] = int(updated.get("sent_today", 0)) + 1
    updated["consecutive_failures"] = 0
    updated["cooldown_until"] = ""
    updated["last_sent_at"] = sent_at or _now_iso()
    return updated


def _apply_sender_failure(
    stats: dict[str, Any],
    *,
    day: str,
    hard_bounce: bool,
    cooldown_until: str,
    error: str,
) -> dict[str, Any]:
    updated = {**_default_sender_stats(day), **stats}
    updated["date"] = day
    updated["consecutive_failures"] = int(updated.get("consecutive_failures", 0)) + 1
    if hard_bounce:
        updated["hard_bounces"] = int(updated.get("hard_bounces", 0)) + 1
    else:
        updated["soft_bounces"] = int(updated.get("soft_bounces", 0)) + 1
    if cooldown_until:
        updated["cooldown_until"] = cooldown_until
    if error:
        updated["last_error"] = error
    return updated


class CampaignStore(Protocol):
    """Persistence interface for campaign delivery, rotation, quotas, and bounces."""

    backend_name: str

    def get_sent_map(self, campaign_id: str) -> dict[str, dict[str, Any]]: ...

    def get_failed_map(self, campaign_id: str) -> dict[str, dict[str, Any]]: ...

    def mark_sent(self, campaign_id: str, recipient_id: str, record: dict[str, Any]) -> None: ...

    def mark_failed(self, campaign_id: str, recipient_id: str, record: dict[str, Any]) -> None: ...

    def get_suppressed_map(self) -> dict[str, dict[str, Any]]: ...

    def mark_suppressed(self, recipient_id: str, record: dict[str, Any]) -> None: ...

    def get_rotation_index(self, campaign_id: str) -> int: ...

    def set_rotation_index(self, campaign_id: str, index: int) -> None: ...

    def get_all_sender_stats(
        self, sender_ids: list[str], day: str = ""
    ) -> dict[str, dict[str, Any]]: ...

    def record_sender_success(
        self, sender_id: str, day: str = "", *, sent_at: str = ""
    ) -> dict[str, Any]: ...

    def record_sender_failure(
        self,
        sender_id: str,
        day: str = "",
        *,
        hard_bounce: bool = False,
        cooldown_until: str = "",
        error: str = "",
    ) -> dict[str, Any]: ...

    def update_progress(self, campaign_id: str, progress: dict[str, Any]) -> None: ...

    def get_progress(self, campaign_id: str) -> dict[str, Any]: ...


class RedisCampaignStore:
    """Redis-backed campaign state store."""

    backend_name = "redis"

    def __init__(self, redis_url: str) -> None:
        self._client = redis.from_url(
            redis_url,
            decode_responses=True,
            socket_connect_timeout=5,
            socket_timeout=5,
        )

    @staticmethod
    def _key(campaign_id: str, section: str) -> str:
        return f"campaign:{campaign_id}:{section}"

    @staticmethod
    def _sender_key(day: str) -> str:
        return f"sender:stats:{day}"

    def _decode_hash(self, raw: dict[str, str]) -> dict[str, dict[str, Any]]:
        out: dict[str, dict[str, Any]] = {}
        for item_id, payload in raw.items():
            try:
                parsed = json.loads(payload)
            except ValueError:
                parsed = {"raw": payload}
            if isinstance(parsed, dict):
                out[item_id] = parsed
        return out

    def get_sent_map(self, campaign_id: str) -> dict[str, dict[str, Any]]:
        try:
            raw = self._client.hgetall(self._key(campaign_id, "sent"))
            return self._decode_hash(raw)
        except redis.RedisError as err:
            raise Fail(
                f"failed reading sent records from Redis: {err}",
                category=EXECUTION,
                code="REDIS_ERROR",
                retry_after_ms=5000,
            ) from err

    def get_failed_map(self, campaign_id: str) -> dict[str, dict[str, Any]]:
        try:
            raw = self._client.hgetall(self._key(campaign_id, "failed"))
            return self._decode_hash(raw)
        except redis.RedisError as err:
            raise Fail(
                f"failed reading retry/failure records from Redis: {err}",
                category=EXECUTION,
                code="REDIS_ERROR",
                retry_after_ms=5000,
            ) from err

    def mark_sent(self, campaign_id: str, recipient_id: str, record: dict[str, Any]) -> None:
        try:
            pipe = self._client.pipeline()
            pipe.hset(self._key(campaign_id, "sent"), recipient_id, json.dumps(record))
            pipe.hdel(self._key(campaign_id, "failed"), recipient_id)
            pipe.execute()
        except redis.RedisError as err:
            raise Fail(
                f"failed recording sent state in Redis: {err}",
                category=EXECUTION,
                code="REDIS_ERROR",
                retry_after_ms=5000,
            ) from err

    def mark_failed(self, campaign_id: str, recipient_id: str, record: dict[str, Any]) -> None:
        try:
            self._client.hset(self._key(campaign_id, "failed"), recipient_id, json.dumps(record))
        except redis.RedisError as err:
            raise Fail(
                f"failed recording retry/failure state in Redis: {err}",
                category=EXECUTION,
                code="REDIS_ERROR",
                retry_after_ms=5000,
            ) from err

    def get_suppressed_map(self) -> dict[str, dict[str, Any]]:
        try:
            raw = self._client.hgetall("suppression:bounced")
            return self._decode_hash(raw)
        except redis.RedisError as err:
            raise Fail(
                f"failed reading bounce suppression list from Redis: {err}",
                category=EXECUTION,
                code="REDIS_ERROR",
                retry_after_ms=5000,
            ) from err

    def mark_suppressed(self, recipient_id: str, record: dict[str, Any]) -> None:
        try:
            self._client.hset("suppression:bounced", recipient_id, json.dumps(record))
        except redis.RedisError as err:
            raise Fail(
                f"failed writing bounce suppression record in Redis: {err}",
                category=EXECUTION,
                code="REDIS_ERROR",
                retry_after_ms=5000,
            ) from err

    def get_rotation_index(self, campaign_id: str) -> int:
        try:
            raw = self._client.get(self._key(campaign_id, "rotation_idx"))
            return int(raw) if raw is not None else 0
        except (ValueError, TypeError):
            return 0
        except redis.RedisError as err:
            raise Fail(
                f"failed reading rotation index from Redis: {err}",
                category=EXECUTION,
                code="REDIS_ERROR",
                retry_after_ms=5000,
            ) from err

    def set_rotation_index(self, campaign_id: str, index: int) -> None:
        try:
            self._client.set(self._key(campaign_id, "rotation_idx"), str(index))
        except redis.RedisError as err:
            raise Fail(
                f"failed saving rotation index in Redis: {err}",
                category=EXECUTION,
                code="REDIS_ERROR",
                retry_after_ms=5000,
            ) from err

    def get_all_sender_stats(
        self, sender_ids: list[str], day: str = ""
    ) -> dict[str, dict[str, Any]]:
        resolved_day = day or utc_day()
        try:
            raw = self._client.hgetall(self._sender_key(resolved_day))
            decoded = self._decode_hash(raw)
        except redis.RedisError as err:
            raise Fail(
                f"failed reading sender stats from Redis: {err}",
                category=EXECUTION,
                code="REDIS_ERROR",
                retry_after_ms=5000,
            ) from err

        return {
            sid: {**_default_sender_stats(resolved_day), **decoded.get(sid, {})}
            for sid in sender_ids
        }

    def _read_single_sender(self, sender_id: str, day: str) -> dict[str, Any]:
        raw = self._client.hget(self._sender_key(day), sender_id)
        if not raw:
            return _default_sender_stats(day)
        try:
            parsed = json.loads(raw)
            return {**_default_sender_stats(day), **parsed} if isinstance(parsed, dict) else _default_sender_stats(day)
        except ValueError:
            return _default_sender_stats(day)

    def record_sender_success(
        self, sender_id: str, day: str = "", *, sent_at: str = ""
    ) -> dict[str, Any]:
        resolved_day = day or utc_day()
        try:
            current = self._read_single_sender(sender_id, resolved_day)
            updated = _apply_sender_success(current, day=resolved_day, sent_at=sent_at)
            pipe = self._client.pipeline()
            key = self._sender_key(resolved_day)
            pipe.hset(key, sender_id, json.dumps(updated))
            pipe.expire(key, 60 * 60 * 48)
            pipe.execute()
            return updated
        except redis.RedisError as err:
            raise Fail(
                f"failed updating sender stats in Redis: {err}",
                category=EXECUTION,
                code="REDIS_ERROR",
                retry_after_ms=5000,
            ) from err

    def record_sender_failure(
        self,
        sender_id: str,
        day: str = "",
        *,
        hard_bounce: bool = False,
        cooldown_until: str = "",
        error: str = "",
    ) -> dict[str, Any]:
        resolved_day = day or utc_day()
        try:
            current = self._read_single_sender(sender_id, resolved_day)
            updated = _apply_sender_failure(
                current,
                day=resolved_day,
                hard_bounce=hard_bounce,
                cooldown_until=cooldown_until,
                error=error,
            )
            pipe = self._client.pipeline()
            key = self._sender_key(resolved_day)
            pipe.hset(key, sender_id, json.dumps(updated))
            pipe.expire(key, 60 * 60 * 48)
            pipe.execute()
            return updated
        except redis.RedisError as err:
            raise Fail(
                f"failed updating sender failure stats in Redis: {err}",
                category=EXECUTION,
                code="REDIS_ERROR",
                retry_after_ms=5000,
            ) from err

    def update_progress(self, campaign_id: str, progress: dict[str, Any]) -> None:
        payload = {**progress, "updated_at": _now_iso()}
        try:
            self._client.set(self._key(campaign_id, "progress"), json.dumps(payload))
        except redis.RedisError as err:
            raise Fail(
                f"failed updating campaign progress in Redis: {err}",
                category=EXECUTION,
                code="REDIS_ERROR",
                retry_after_ms=5000,
            ) from err

    def get_progress(self, campaign_id: str) -> dict[str, Any]:
        try:
            raw = self._client.get(self._key(campaign_id, "progress"))
            if not raw:
                return {}
            parsed = json.loads(raw)
            return parsed if isinstance(parsed, dict) else {}
        except redis.RedisError as err:
            raise Fail(
                f"failed reading campaign progress from Redis: {err}",
                category=EXECUTION,
                code="REDIS_ERROR",
                retry_after_ms=5000,
            ) from err


class FileCampaignStore:
    """Local JSON file fallback used during dev run when REDIS_URL is unset."""

    backend_name = "local_file"

    def __init__(self, path: str | Path = DEFAULT_STATE_FILE) -> None:
        self.path = Path(path)

    def _load(self) -> dict[str, Any]:
        if not self.path.is_file():
            return {"campaigns": {}, "suppression": {}, "sender_stats": {}}
        try:
            data = json.loads(self.path.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            return {"campaigns": {}, "suppression": {}, "sender_stats": {}}
        if not isinstance(data, dict):
            return {"campaigns": {}, "suppression": {}, "sender_stats": {}}
        data.setdefault("campaigns", {})
        data.setdefault("suppression", {})
        data.setdefault("sender_stats", {})
        return data

    def _save(self, data: dict[str, Any]) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        tmp = self.path.with_suffix(".tmp")
        tmp.write_text(json.dumps(data, indent=2) + "\n", encoding="utf-8")
        tmp.replace(self.path)

    def _campaign(self, data: dict[str, Any], campaign_id: str) -> dict[str, Any]:
        campaigns = data.setdefault("campaigns", {})
        entry = campaigns.setdefault(
            campaign_id, {"sent": {}, "failed": {}, "progress": {}, "rotation_idx": 0}
        )
        entry.setdefault("sent", {})
        entry.setdefault("failed", {})
        entry.setdefault("progress", {})
        entry.setdefault("rotation_idx", 0)
        return entry

    def get_sent_map(self, campaign_id: str) -> dict[str, dict[str, Any]]:
        data = self._load()
        entry = data.get("campaigns", {}).get(campaign_id, {})
        sent = entry.get("sent", {})
        return dict(sent) if isinstance(sent, dict) else {}

    def get_failed_map(self, campaign_id: str) -> dict[str, dict[str, Any]]:
        data = self._load()
        entry = data.get("campaigns", {}).get(campaign_id, {})
        failed = entry.get("failed", {})
        return dict(failed) if isinstance(failed, dict) else {}

    def mark_sent(self, campaign_id: str, recipient_id: str, record: dict[str, Any]) -> None:
        data = self._load()
        entry = self._campaign(data, campaign_id)
        entry["sent"][recipient_id] = record
        entry["failed"].pop(recipient_id, None)
        self._save(data)

    def mark_failed(self, campaign_id: str, recipient_id: str, record: dict[str, Any]) -> None:
        data = self._load()
        entry = self._campaign(data, campaign_id)
        entry["failed"][recipient_id] = record
        self._save(data)

    def get_suppressed_map(self) -> dict[str, dict[str, Any]]:
        data = self._load()
        sup = data.get("suppression", {})
        return dict(sup) if isinstance(sup, dict) else {}

    def mark_suppressed(self, recipient_id: str, record: dict[str, Any]) -> None:
        data = self._load()
        sup = data.setdefault("suppression", {})
        sup[recipient_id] = record
        self._save(data)

    def get_rotation_index(self, campaign_id: str) -> int:
        data = self._load()
        entry = data.get("campaigns", {}).get(campaign_id, {})
        try:
            return int(entry.get("rotation_idx", 0))
        except (ValueError, TypeError):
            return 0

    def set_rotation_index(self, campaign_id: str, index: int) -> None:
        data = self._load()
        entry = self._campaign(data, campaign_id)
        entry["rotation_idx"] = int(index)
        self._save(data)

    def get_all_sender_stats(
        self, sender_ids: list[str], day: str = ""
    ) -> dict[str, dict[str, Any]]:
        resolved_day = day or utc_day()
        data = self._load()
        day_map = data.get("sender_stats", {}).get(resolved_day, {})
        if not isinstance(day_map, dict):
            day_map = {}
        return {
            sid: {**_default_sender_stats(resolved_day), **day_map.get(sid, {})}
            for sid in sender_ids
        }

    def record_sender_success(
        self, sender_id: str, day: str = "", *, sent_at: str = ""
    ) -> dict[str, Any]:
        resolved_day = day or utc_day()
        data = self._load()
        day_map = data.setdefault("sender_stats", {}).setdefault(resolved_day, {})
        updated = _apply_sender_success(day_map.get(sender_id, {}), day=resolved_day, sent_at=sent_at)
        day_map[sender_id] = updated
        self._save(data)
        return updated

    def record_sender_failure(
        self,
        sender_id: str,
        day: str = "",
        *,
        hard_bounce: bool = False,
        cooldown_until: str = "",
        error: str = "",
    ) -> dict[str, Any]:
        resolved_day = day or utc_day()
        data = self._load()
        day_map = data.setdefault("sender_stats", {}).setdefault(resolved_day, {})
        updated = _apply_sender_failure(
            day_map.get(sender_id, {}),
            day=resolved_day,
            hard_bounce=hard_bounce,
            cooldown_until=cooldown_until,
            error=error,
        )
        day_map[sender_id] = updated
        self._save(data)
        return updated

    def update_progress(self, campaign_id: str, progress: dict[str, Any]) -> None:
        data = self._load()
        entry = self._campaign(data, campaign_id)
        entry["progress"] = {**progress, "updated_at": _now_iso()}
        self._save(data)

    def get_progress(self, campaign_id: str) -> dict[str, Any]:
        data = self._load()
        entry = data.get("campaigns", {}).get(campaign_id, {})
        progress = entry.get("progress", {})
        return dict(progress) if isinstance(progress, dict) else {}


def open_store(redis_url: str | None = None, state_file: str | None = None) -> CampaignStore:
    """Create a Redis store if REDIS_URL is configured, otherwise a local JSON file store."""
    resolved_url = (redis_url if redis_url is not None else os.environ.get("REDIS_URL", "")).strip()
    if resolved_url:
        return RedisCampaignStore(resolved_url)

    resolved_path = (
        state_file if state_file is not None else os.environ.get("CAMPAIGN_STATE_FILE", "")
    ).strip() or DEFAULT_STATE_FILE
    return FileCampaignStore(resolved_path)
