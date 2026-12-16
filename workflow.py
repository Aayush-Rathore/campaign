"""Mail campaign workflow authored with the Dagflows SDK.

DAG pipeline:
  campaign_triggered -> load_sheet -> prepare_batch -> send_batch -> campaign_status

Standalone single-email node:
  email_requested -> send_email
"""

from __future__ import annotations

from dataclasses import dataclass, field, replace
from datetime import datetime, timedelta, timezone
import os
import time
from typing import Any

from dagflows.authoring import Execution, Retry, Workflow
from dagflows.failure import Fail, PERMANENT
from dagflows.runtime import Ctx

from env_loader import load_env_once
from mailer import (
    EmailRequest,
    SendEmailResult,
    SenderAccount,
    check_domain_mx,
    format_sender_from,
    has_configured_smtp,
    interleave_by_domain,
    is_valid_email,
    load_sender_pool,
    normalize_email,
    render_template,
    resolve_dry_run,
    resolve_from_addr,
    send_single_email,
)
from sheets import (
    CampaignConfig,
    CampaignSettings,
    SheetData,
    SheetSenderRow,
    load_published_sheet,
    load_sheet_credentials,
)
from store import open_store, utc_day

load_env_once()

wf = Workflow("mail-campaign")


@dataclass
class CampaignRunRequest:
    """Trigger payload for executing a Google Sheet mail campaign batch."""

    sheet_url: str = ""
    campaign_id: str = ""
    dry_run: bool | None = None
    from_addr: str = ""
    limit: int = 0


@dataclass
class LoadedSheetOutput:
    """Output of load_sheet containing the trigger request and parsed spreadsheet data."""

    request: CampaignRunRequest
    sheet: SheetData


@dataclass
class PreparedRecipient:
    """Personalized email ready for delivery."""

    recipient_id: str
    serial_no: str
    full_name: str
    to: str
    subject: str
    text_body: str
    html_body: str
    reply_to: str
    from_addr: str = ""
    unsubscribe_url: str = ""
    attempt: int = 1
    sub_batch_index: int = 0


@dataclass
class SkippedContact:
    """Contact filtered out during prepare_batch with a machine-readable reason."""

    recipient_id: str
    serial_no: str
    email: str
    reason: str


@dataclass
class PreparedBatch:
    """Output of prepare_batch containing eligible emails, batch metadata, and skip diagnostics."""

    campaign: CampaignConfig
    settings: CampaignSettings
    dry_run: bool
    store_backend: str
    total_contacts: int
    remaining_eligible: int
    sub_batch_size: int
    explicit_from: str = ""
    sheet_senders: list[SheetSenderRow] = field(default_factory=list)
    batch: list[PreparedRecipient] = field(default_factory=list)
    skipped: list[SkippedContact] = field(default_factory=list)


@dataclass
class RecipientDelivery:
    """Per-recipient delivery outcome produced by send_batch."""

    recipient_id: str
    email: str
    status: str
    attempt: int
    sender_id: str = ""
    from_addr: str = ""
    sub_batch_index: int = 0
    message_id: str = ""
    bounce_type: str = ""
    error: str = ""
    code: str = ""
    permanent: bool = False
    next_retry_at: str = ""


@dataclass
class SendBatchOutput:
    """Output of send_batch passed to campaign_status."""

    campaign_id: str
    campaign_name: str
    dry_run: bool
    store_backend: str
    total_contacts: int
    remaining_eligible: int
    sub_batch_size: int
    sub_batches_executed: int
    attempted: int
    sent_count: int
    dry_run_count: int
    failed_count: int
    hard_bounces: int
    soft_bounces: int
    bounce_rate_pct: float
    circuit_breaker_tripped: bool
    circuit_breaker_reason: str
    skipped_count: int
    sender_usage: dict[str, Any] = field(default_factory=dict)
    deliveries: list[RecipientDelivery] = field(default_factory=list)
    skipped: list[SkippedContact] = field(default_factory=list)


@dataclass
class CampaignStatusReport:
    """Final campaign status JSON returned by campaign_status."""

    campaign_id: str
    campaign_name: str
    store_backend: str
    dry_run: bool
    total_contacts: int
    sub_batch_size: int
    sub_batches_executed: int
    batch_attempted: int
    batch_sent: int
    batch_dry_run: int
    batch_failed: int
    batch_skipped: int
    hard_bounces: int
    soft_bounces: int
    bounce_rate_pct: float
    circuit_breaker_tripped: bool
    circuit_breaker_reason: str
    cumulative_sent: int
    cumulative_failed: int
    suppressed_total: int
    remaining_eligible: int
    sender_usage: dict[str, Any] = field(default_factory=dict)
    deliveries: list[RecipientDelivery] = field(default_factory=list)
    skipped: list[SkippedContact] = field(default_factory=list)
    failed_records: dict[str, Any] = field(default_factory=dict)
    generated_at: datetime = field(default_factory=lambda: datetime.now(timezone.utc))


email_requested = wf.trigger("email_requested", event=EmailRequest)
campaign_triggered = wf.trigger("campaign_triggered", event=CampaignRunRequest)


def _recipient_id(email: str, serial_no: str) -> str:
    normalized = normalize_email(email)
    return normalized if normalized else f"row:{serial_no}"


def _parse_iso(timestamp: str) -> datetime | None:
    if not timestamp:
        return None
    try:
        parsed = datetime.fromisoformat(timestamp.replace("Z", "+00:00"))
    except ValueError:
        return None
    return parsed if parsed.tzinfo else parsed.replace(tzinfo=timezone.utc)


def _to_iso(value: datetime) -> str:
    return value.isoformat().replace("+00:00", "Z")


def _evaluate_contact(
    contact: Any,
    *,
    campaign: CampaignConfig,
    settings: CampaignSettings,
    unsubscribe_url: str,
    seen_in_sheet: set[str],
    sent_map: dict[str, dict[str, Any]],
    failed_map: dict[str, dict[str, Any]],
    suppressed_map: dict[str, dict[str, Any]],
    mx_cache: dict[str, tuple[bool, str]],
    now: datetime,
) -> tuple[PreparedRecipient | None, SkippedContact | None]:
    """Check skip/hygiene/dedup/suppression/retry rules and build a personalized item."""
    rid = _recipient_id(contact.email, contact.serial_no)

    if settings.skip_already_sent and contact.already_sent:
        return None, SkippedContact(rid, contact.serial_no, contact.email, "sheet_already_sent")

    if settings.validate_email and not is_valid_email(contact.email):
        return None, SkippedContact(rid, contact.serial_no, contact.email, "invalid_email")

    if rid in suppressed_map:
        return None, SkippedContact(rid, contact.serial_no, contact.email, "suppressed_hard_bounce")

    if settings.validate_email and settings.validate_mx:
        mx_ok, _ = check_domain_mx(contact.email, cache=mx_cache)
        if not mx_ok:
            return None, SkippedContact(rid, contact.serial_no, contact.email, "invalid_domain_mx")

    if rid in seen_in_sheet:
        return None, SkippedContact(rid, contact.serial_no, contact.email, "duplicate_in_sheet")
    seen_in_sheet.add(rid)

    if rid in sent_map:
        return None, SkippedContact(rid, contact.serial_no, contact.email, "already_sent_in_store")

    prev_failure = failed_map.get(rid)
    attempt = 1
    if prev_failure:
        if prev_failure.get("permanent"):
            return None, SkippedContact(rid, contact.serial_no, contact.email, "permanent_failure")
        retry_at = _parse_iso(str(prev_failure.get("next_retry_at", "")))
        if retry_at is not None and retry_at > now:
            return None, SkippedContact(
                rid, contact.serial_no, contact.email, "retry_backoff_active"
            )
        attempt = int(prev_failure.get("attempts", 0)) + 1

    variables = {
        "Full Name": contact.full_name,
        "Email": contact.email,
        "Remark": contact.remark,
        "S.No.": contact.serial_no,
        "Campaign ID": campaign.campaign_id,
        "Campaign Name": campaign.campaign_name,
    }
    recipient = PreparedRecipient(
        recipient_id=rid,
        serial_no=contact.serial_no,
        full_name=contact.full_name,
        to=contact.email,
        subject=render_template(campaign.subject, variables),
        text_body=render_template(campaign.text_body, variables),
        html_body=render_template(campaign.html_body, variables),
        reply_to=campaign.reply_to,
        unsubscribe_url=unsubscribe_url,
        attempt=attempt,
    )
    return recipient, None


def _select_sender(
    pool: list[SenderAccount],
    stats_by_id: dict[str, dict[str, Any]],
    rotation_idx: int,
    strategy: str,
    now: datetime,
) -> tuple[SenderAccount | None, int]:
    """Select next healthy, within-quota sender from the pool."""
    if not pool:
        return None, rotation_idx

    eligible: list[tuple[int, SenderAccount]] = []
    for idx, sender in enumerate(pool):
        stats = stats_by_id.get(sender.sender_id, {})
        cooldown_at = _parse_iso(str(stats.get("cooldown_until", "")))
        if cooldown_at is not None and cooldown_at > now:
            continue
        if sender.daily_limit > 0 and int(stats.get("sent_today", 0)) >= sender.daily_limit:
            continue
        eligible.append((idx, sender))

    if not eligible:
        return None, rotation_idx

    if strategy == "least_used":
        chosen_idx, chosen = min(
            eligible,
            key=lambda pair: (
                int(stats_by_id.get(pair[1].sender_id, {}).get("sent_today", 0)),
                str(stats_by_id.get(pair[1].sender_id, {}).get("last_sent_at", "")),
                pair[0],
            ),
        )
        return chosen, (chosen_idx + 1) % len(pool)

    total = len(pool)
    start = rotation_idx % total
    eligible_map = dict(eligible)
    for offset in range(total):
        idx = (start + offset) % total
        if idx in eligible_map:
            return eligible_map[idx], (idx + 1) % total

    return None, rotation_idx


def _compute_send_wait(
    *,
    last_global_sent: float | None,
    sender: SenderAccount,
    sender_stats: dict[str, Any],
    settings: CampaignSettings,
    now_mono: float,
    now_utc: datetime,
) -> float:
    """Compute seconds to wait before sending without violating global or per-sender limits."""
    wait_secs = 0.0
    if last_global_sent is not None and settings.delay_between_emails_secs > 0:
        elapsed_global = now_mono - last_global_sent
        wait_secs = max(wait_secs, settings.delay_between_emails_secs - elapsed_global)

    per_min = (
        sender.per_minute_limit if sender.per_minute_limit > 0 else settings.rate_limit_per_min
    )
    if per_min > 0:
        sender_interval = 60.0 / per_min
        last_sender_dt = _parse_iso(str(sender_stats.get("last_sent_at", "")))
        if last_sender_dt is not None:
            elapsed_sender = (now_utc - last_sender_dt).total_seconds()
            wait_secs = max(wait_secs, sender_interval - elapsed_sender)

    return max(0.0, wait_secs)


def _record_recipient_failure(
    store: Any,
    *,
    campaign_id: str,
    item: PreparedRecipient,
    sender_id: str,
    from_addr: str,
    settings: CampaignSettings,
    err: Fail,
) -> tuple[RecipientDelivery, str]:
    """Persist failure/suppression state and return (RecipientDelivery, bounce_type)."""
    now = datetime.now(timezone.utc)
    details = err.details if isinstance(err.details, dict) else {}
    bounce_type = str(details.get("bounce_type") or ("hard" if err.category == PERMANENT else "soft"))
    is_sender_error = bounce_type == "sender"
    is_hard = bounce_type == "hard"
    is_permanent = (not is_sender_error) and (
        err.category == PERMANENT or item.attempt > settings.max_retries
    )

    next_retry_iso = ""
    if not is_permanent:
        delay_secs = min(
            settings.max_retry_delay_secs,
            settings.retry_delay_secs * (2 ** max(0, item.attempt - 1)),
        )
        next_retry_iso = _to_iso(now + timedelta(seconds=delay_secs))

    if is_hard:
        store.mark_suppressed(
            item.recipient_id,
            {
                "recipient_id": item.recipient_id,
                "email": item.to,
                "campaign_id": campaign_id,
                "reason": err.message,
                "code": err.code or "HARD_BOUNCE",
                "bounced_at": _to_iso(now),
            },
        )

    store.mark_failed(
        campaign_id,
        item.recipient_id,
        {
            "recipient_id": item.recipient_id,
            "email": item.to,
            "full_name": item.full_name,
            "attempts": item.attempt,
            "sender_id": sender_id,
            "bounce_type": bounce_type,
            "last_error": err.message,
            "code": err.code or "",
            "permanent": is_permanent,
            "next_retry_at": next_retry_iso,
            "updated_at": _to_iso(now),
        },
    )
    delivery = RecipientDelivery(
        recipient_id=item.recipient_id,
        email=item.to,
        status="failed",
        attempt=item.attempt,
        sender_id=sender_id,
        from_addr=from_addr,
        sub_batch_index=item.sub_batch_index,
        bounce_type=bounce_type,
        error=err.message,
        code=err.code or "",
        permanent=is_permanent,
        next_retry_at=next_retry_iso,
    )
    return delivery, bounce_type


@wf.node(
    depends=[email_requested],
    retry=Retry(max_attempts=1),
    execution=Execution(timeout_secs=30),
)
def send_email(ctx: Ctx, email: EmailRequest) -> SendEmailResult:
    """Validate and send a single email via SMTP, extracting credentials from Sheet or env."""
    sheet_senders: list[SheetSenderRow] = []
    sheet_settings: CampaignSettings | None = None
    explicit_sheet_url = email.sheet_url.strip()
    env_sheet_url = os.environ.get("SHEET_URL", "").strip()

    if explicit_sheet_url or (not has_configured_smtp() and env_sheet_url):
        sheet_senders, sheet_settings = load_sheet_credentials(
            explicit_sheet_url or env_sheet_url
        )

    is_dry_run, smtp_configured = resolve_dry_run(
        email.dry_run,
        sheet_senders=sheet_senders,
        sheet_settings=sheet_settings,
    )
    if is_dry_run and not smtp_configured:
        ctx.log.warning("SMTP_HOST is not set; running send_email in dry-run mode")

    sender: SenderAccount | None = None
    if sheet_senders or (
        sheet_settings is not None
        and has_configured_smtp(sheet_senders, sheet_settings=sheet_settings)
    ):
        pool = load_sender_pool(
            sheet_senders=sheet_senders,
            sheet_settings=sheet_settings,
            explicit_from=email.from_addr,
            is_dry_run=is_dry_run,
        )
        sender = pool[0]
        raw_from = (email.from_addr or sender.from_addr).strip()
        if not raw_from and is_dry_run:
            raw_from = "noreply@example.com"
        from_addr = format_sender_from(raw_from, sender.sender_name)
        if not email.reply_to and sender.reply_to:
            email = replace(email, reply_to=sender.reply_to)
    else:
        from_addr = resolve_from_addr(email.from_addr, is_dry_run=is_dry_run)

    if ctx.trigger is not None:
        ctx.log.info(
            "processing email trigger id=%s replay=%d",
            ctx.trigger.id,
            ctx.trigger.replay,
        )

    result = send_single_email(email, is_dry_run=is_dry_run, from_addr=from_addr, sender=sender)
    ctx.log.info(
        "%s email to=%s from=%s subject=%r message_id=%s",
        result.status,
        result.to,
        result.from_addr,
        result.subject,
        result.message_id,
    )
    return result


@wf.node(
    depends=[campaign_triggered],
    retry=Retry(max_attempts=3, initial_backoff_ms=2000, max_backoff_ms=15000),
    execution=Execution(timeout_secs=30),
)
def load_sheet(ctx: Ctx, request: CampaignRunRequest) -> LoadedSheetOutput:
    """Fetch Campaign, Contacts, Settings, and optional Senders/Credentials tabs from the Google Sheet."""
    sheet_url = request.sheet_url.strip() or os.environ.get("SHEET_URL", "").strip()
    sheet = load_published_sheet(sheet_url, campaign_id=request.campaign_id)
    ctx.log.info(
        "loaded campaign=%s contacts=%d batch_size=%d senders=%d",
        sheet.campaign.campaign_id,
        len(sheet.contacts),
        sheet.settings.batch_size,
        len(sheet.senders),
    )
    return LoadedSheetOutput(request=request, sheet=sheet)


@wf.node(
    depends=[load_sheet],
    retry=Retry(max_attempts=2, initial_backoff_ms=1000, max_backoff_ms=10000),
    execution=Execution(timeout_secs=30),
)
def prepare_batch(ctx: Ctx, loaded: LoadedSheetOutput) -> PreparedBatch:
    """Filter contacts, verify MX/suppression, interleave domains, and slice into micro-batches."""
    request = loaded.request
    sheet = loaded.sheet
    campaign = sheet.campaign
    settings = sheet.settings

    is_dry_run, smtp_configured = resolve_dry_run(
        request.dry_run,
        sheet_senders=sheet.senders,
        sheet_settings=settings,
    )
    if is_dry_run and not smtp_configured:
        ctx.log.warning("SMTP_HOST / sender pool is not set; preparing campaign in dry-run mode")

    if request.limit < 0:
        raise Fail(
            f"limit cannot be negative, got {request.limit}",
            category=PERMANENT,
            code="INVALID_BATCH_LIMIT",
        )

    # Validate sender configuration shape early.
    load_sender_pool(
        sheet_senders=sheet.senders,
        sheet_settings=settings,
        explicit_from=request.from_addr,
        is_dry_run=is_dry_run,
    )

    store = open_store()
    sent_map = store.get_sent_map(campaign.campaign_id)
    failed_map = store.get_failed_map(campaign.campaign_id)
    suppressed_map = store.get_suppressed_map()
    unsubscribe_url = settings.unsubscribe_url or os.environ.get("UNSUBSCRIBE_URL", "").strip()

    now = datetime.now(timezone.utc)
    seen_in_sheet: set[str] = set()
    mx_cache: dict[str, tuple[bool, str]] = {}
    eligible: list[PreparedRecipient] = []
    skipped: list[SkippedContact] = []

    for contact in sheet.contacts:
        recipient, skip = _evaluate_contact(
            contact,
            campaign=campaign,
            settings=settings,
            unsubscribe_url=unsubscribe_url,
            seen_in_sheet=seen_in_sheet,
            sent_map=sent_map,
            failed_map=failed_map,
            suppressed_map=suppressed_map,
            mx_cache=mx_cache,
            now=now,
        )
        if skip is not None:
            skipped.append(skip)
        elif recipient is not None:
            eligible.append(recipient)

    interleaved = interleave_by_domain(eligible, lambda item: item.to)
    max_batch = min(settings.batch_size, request.limit) if request.limit > 0 else settings.batch_size
    batch = interleaved[:max_batch]
    sub_batch_size = max(1, min(settings.sub_batch_size, max_batch)) if max_batch > 0 else 1
    for idx, item in enumerate(batch):
        item.sub_batch_index = idx // sub_batch_size

    remaining_eligible = max(0, len(interleaved) - len(batch))

    ctx.log.info(
        "prepared batch=%d sub_batch_size=%d remaining=%d skipped=%d backend=%s dry_run=%s",
        len(batch),
        sub_batch_size,
        remaining_eligible,
        len(skipped),
        store.backend_name,
        is_dry_run,
    )

    return PreparedBatch(
        campaign=campaign,
        settings=settings,
        dry_run=is_dry_run,
        store_backend=store.backend_name,
        total_contacts=len(sheet.contacts),
        remaining_eligible=remaining_eligible,
        sub_batch_size=sub_batch_size,
        explicit_from=request.from_addr,
        sheet_senders=sheet.senders,
        batch=batch,
        skipped=skipped,
    )


@wf.node(
    depends=[prepare_batch],
    retry=Retry(max_attempts=1),
    execution=Execution(timeout_secs=900),
)
def send_batch(ctx: Ctx, prepared: PreparedBatch) -> SendBatchOutput:
    """Deliver micro-batches using rotational senders, pacing, failover, and bounce protection."""
    store = open_store()
    campaign_id = prepared.campaign.campaign_id
    settings = prepared.settings
    pool = load_sender_pool(
        sheet_senders=prepared.sheet_senders,
        sheet_settings=settings,
        explicit_from=prepared.explicit_from,
        is_dry_run=prepared.dry_run,
    )
    today = utc_day()
    sender_ids = [s.sender_id for s in pool]
    stats_by_id = store.get_all_sender_stats(sender_ids, day=today)
    rotation_idx = store.get_rotation_index(campaign_id)

    sender_run_counts: dict[str, dict[str, int]] = {
        s.sender_id: {"sent": 0, "dry_run": 0, "failed": 0} for s in pool
    }
    deliveries: list[RecipientDelivery] = []
    sent_count = 0
    dry_run_count = 0
    failed_count = 0
    hard_bounces = 0
    soft_bounces = 0
    circuit_breaker_tripped = False
    circuit_breaker_reason = ""
    last_global_sent: float | None = None
    sub_batches_seen: set[int] = set()
    prev_sub_batch: int | None = None

    for item in prepared.batch:
        if ctx.done.is_set():
            ctx.log.warning("cancellation requested; stopping batch early")
            break

        if (
            prev_sub_batch is not None
            and item.sub_batch_index != prev_sub_batch
            and not prepared.dry_run
            and settings.batch_pause_secs > 0
        ):
            ctx.log.info(
                "cooling down %.1fs before sub-batch %d",
                settings.batch_pause_secs,
                item.sub_batch_index + 1,
            )
            if ctx.done.wait(settings.batch_pause_secs):
                ctx.log.warning("cancellation requested during sub-batch pause")
                break

        prev_sub_batch = item.sub_batch_index
        sub_batches_seen.add(item.sub_batch_index)

        tried_senders: set[str] = set()
        item_resolved = False

        while len(tried_senders) < len(pool):
            now_utc = datetime.now(timezone.utc)
            chosen, next_rotation_idx = _select_sender(
                pool,
                stats_by_id,
                rotation_idx,
                settings.rotation_strategy,
                now_utc,
            )
            if chosen is None or chosen.sender_id in tried_senders:
                circuit_breaker_tripped = True
                circuit_breaker_reason = "no_available_healthy_senders"
                break

            tried_senders.add(chosen.sender_id)
            rotation_idx = next_rotation_idx

            if not prepared.dry_run:
                wait_secs = _compute_send_wait(
                    last_global_sent=last_global_sent,
                    sender=chosen,
                    sender_stats=stats_by_id.get(chosen.sender_id, {}),
                    settings=settings,
                    now_mono=time.monotonic(),
                    now_utc=now_utc,
                )
                if wait_secs > 0 and ctx.done.wait(wait_secs):
                    ctx.log.warning("cancellation requested during sender pacing")
                    circuit_breaker_tripped = True
                    circuit_breaker_reason = "cancelled"
                    break

            active_from = format_sender_from(
                chosen.from_addr or prepared.explicit_from or "noreply@example.com",
                chosen.sender_name or prepared.campaign.sender_name or settings.smtp_sender_name,
            )
            active_reply_to = chosen.reply_to or item.reply_to or settings.smtp_reply_to
            email_req = EmailRequest(
                to=item.to,
                subject=item.subject,
                body=item.text_body,
                html=item.html_body,
                from_addr=active_from,
                reply_to=active_reply_to,
                dry_run=prepared.dry_run,
                unsubscribe_url=item.unsubscribe_url,
            )

            try:
                outcome = send_single_email(
                    email_req,
                    is_dry_run=prepared.dry_run,
                    from_addr=active_from,
                    sender=chosen,
                )
                last_global_sent = time.monotonic()
                if outcome.status == "sent":
                    sent_count += 1
                    sender_run_counts[chosen.sender_id]["sent"] += 1
                    sent_iso = _to_iso(outcome.sent_at)
                    store.mark_sent(
                        campaign_id,
                        item.recipient_id,
                        {
                            "recipient_id": item.recipient_id,
                            "email": outcome.to,
                            "full_name": item.full_name,
                            "sender_id": chosen.sender_id,
                            "from_addr": outcome.from_addr,
                            "message_id": outcome.message_id,
                            "sent_at": sent_iso,
                            "run_id": ctx.workflow_run_id,
                        },
                    )
                    stats_by_id[chosen.sender_id] = store.record_sender_success(
                        chosen.sender_id, day=today, sent_at=sent_iso
                    )
                else:
                    dry_run_count += 1
                    sender_run_counts[chosen.sender_id]["dry_run"] += 1

                deliveries.append(
                    RecipientDelivery(
                        recipient_id=item.recipient_id,
                        email=outcome.to,
                        status=outcome.status,
                        attempt=item.attempt,
                        sender_id=chosen.sender_id,
                        from_addr=outcome.from_addr,
                        sub_batch_index=item.sub_batch_index,
                        message_id=outcome.message_id,
                    )
                )
                item_resolved = True
                break
            except Fail as err:
                details = err.details if isinstance(err.details, dict) else {}
                bounce_type = str(details.get("bounce_type") or "")
                sender_blocked = bool(details.get("sender_blocked"))
                is_hard = bounce_type == "hard"

                cooldown_iso = ""
                if sender_blocked:
                    cooldown_mins = 15 if err.category == PERMANENT else 5
                    cooldown_iso = _to_iso(
                        datetime.now(timezone.utc) + timedelta(minutes=cooldown_mins)
                    )

                updated_stats = store.record_sender_failure(
                    chosen.sender_id,
                    day=today,
                    hard_bounce=is_hard,
                    cooldown_until=cooldown_iso,
                    error=err.message,
                )
                if not cooldown_iso and int(updated_stats.get("consecutive_failures", 0)) >= 3:
                    cooldown_iso = _to_iso(datetime.now(timezone.utc) + timedelta(minutes=10))
                    updated_stats = store.record_sender_failure(
                        chosen.sender_id,
                        day=today,
                        hard_bounce=False,
                        cooldown_until=cooldown_iso,
                        error="consecutive sender failures triggered cooldown",
                    )
                stats_by_id[chosen.sender_id] = updated_stats
                sender_run_counts[chosen.sender_id]["failed"] += 1

                # Fail over to another healthy sender when the failure came from sender auth/quota.
                if sender_blocked and len(tried_senders) < len(pool):
                    ctx.log.warning(
                        "sender=%s blocked (%s); rotating to next healthy sender",
                        chosen.sender_id,
                        err.code or err.message,
                    )
                    continue

                failed_count += 1
                delivery, recorded_bounce = _record_recipient_failure(
                    store,
                    campaign_id=campaign_id,
                    item=item,
                    sender_id=chosen.sender_id,
                    from_addr=active_from,
                    settings=settings,
                    err=err,
                )
                if recorded_bounce == "hard":
                    hard_bounces += 1
                elif recorded_bounce == "soft":
                    soft_bounces += 1

                deliveries.append(delivery)
                item_resolved = True
                break

        if not item_resolved and circuit_breaker_tripped:
            break

        attempted = len(deliveries)
        if (
            attempted >= settings.bounce_min_samples
            and settings.max_bounce_rate_pct > 0
            and (hard_bounces / attempted) * 100.0 > settings.max_bounce_rate_pct
        ):
            rate = round((hard_bounces / attempted) * 100.0, 2)
            circuit_breaker_tripped = True
            circuit_breaker_reason = (
                f"bounce rate {rate:.2f}% exceeded limit {settings.max_bounce_rate_pct:.2f}%"
            )
            ctx.log.error("circuit breaker tripped: %s", circuit_breaker_reason)
            break

    store.set_rotation_index(campaign_id, rotation_idx)

    attempted = len(deliveries)
    bounce_rate_pct = round((hard_bounces / attempted) * 100.0, 2) if attempted > 0 else 0.0
    unprocessed = max(0, len(prepared.batch) - attempted)
    total_remaining = prepared.remaining_eligible + unprocessed

    sender_usage = {
        sid: {
            **sender_run_counts[sid],
            "sent_today": int(stats_by_id.get(sid, {}).get("sent_today", 0)),
            "in_cooldown": bool(stats_by_id.get(sid, {}).get("cooldown_until")),
        }
        for sid in sender_ids
    }

    store.update_progress(
        campaign_id,
        {
            "campaign_id": campaign_id,
            "campaign_name": prepared.campaign.campaign_name,
            "last_run_id": ctx.workflow_run_id,
            "dry_run": prepared.dry_run,
            "total_contacts": prepared.total_contacts,
            "sub_batch_size": prepared.sub_batch_size,
            "sub_batches_executed": len(sub_batches_seen),
            "last_batch_attempted": attempted,
            "last_batch_sent": sent_count,
            "last_batch_dry_run": dry_run_count,
            "last_batch_failed": failed_count,
            "hard_bounces": hard_bounces,
            "soft_bounces": soft_bounces,
            "bounce_rate_pct": bounce_rate_pct,
            "circuit_breaker_tripped": circuit_breaker_tripped,
            "circuit_breaker_reason": circuit_breaker_reason,
            "last_batch_skipped": len(prepared.skipped),
            "remaining_eligible": total_remaining,
        },
    )

    return SendBatchOutput(
        campaign_id=campaign_id,
        campaign_name=prepared.campaign.campaign_name,
        dry_run=prepared.dry_run,
        store_backend=store.backend_name,
        total_contacts=prepared.total_contacts,
        remaining_eligible=total_remaining,
        sub_batch_size=prepared.sub_batch_size,
        sub_batches_executed=len(sub_batches_seen),
        attempted=attempted,
        sent_count=sent_count,
        dry_run_count=dry_run_count,
        failed_count=failed_count,
        hard_bounces=hard_bounces,
        soft_bounces=soft_bounces,
        bounce_rate_pct=bounce_rate_pct,
        circuit_breaker_tripped=circuit_breaker_tripped,
        circuit_breaker_reason=circuit_breaker_reason,
        skipped_count=len(prepared.skipped),
        sender_usage=sender_usage,
        deliveries=deliveries,
        skipped=prepared.skipped,
    )


@wf.node(
    depends=[send_batch],
    retry=Retry(max_attempts=2, initial_backoff_ms=1000, max_backoff_ms=5000),
    execution=Execution(timeout_secs=30),
)
def campaign_status(ctx: Ctx, batch_result: SendBatchOutput) -> CampaignStatusReport:
    """Aggregate cumulative Redis/local state, suppression count, and sender rotation metrics."""
    store = open_store()
    sent_map = store.get_sent_map(batch_result.campaign_id)
    failed_map = store.get_failed_map(batch_result.campaign_id)
    suppressed_map = store.get_suppressed_map()

    ctx.log.info(
        "campaign=%s backend=%s sent=%d failed=%d suppressed=%d bounce_rate=%.2f%% remaining=%d",
        batch_result.campaign_id,
        store.backend_name,
        len(sent_map),
        len(failed_map),
        len(suppressed_map),
        batch_result.bounce_rate_pct,
        batch_result.remaining_eligible,
    )

    return CampaignStatusReport(
        campaign_id=batch_result.campaign_id,
        campaign_name=batch_result.campaign_name,
        store_backend=store.backend_name,
        dry_run=batch_result.dry_run,
        total_contacts=batch_result.total_contacts,
        sub_batch_size=batch_result.sub_batch_size,
        sub_batches_executed=batch_result.sub_batches_executed,
        batch_attempted=batch_result.attempted,
        batch_sent=batch_result.sent_count,
        batch_dry_run=batch_result.dry_run_count,
        batch_failed=batch_result.failed_count,
        batch_skipped=batch_result.skipped_count,
        hard_bounces=batch_result.hard_bounces,
        soft_bounces=batch_result.soft_bounces,
        bounce_rate_pct=batch_result.bounce_rate_pct,
        circuit_breaker_tripped=batch_result.circuit_breaker_tripped,
        circuit_breaker_reason=batch_result.circuit_breaker_reason,
        cumulative_sent=len(sent_map),
        cumulative_failed=len(failed_map),
        suppressed_total=len(suppressed_map),
        remaining_eligible=batch_result.remaining_eligible,
        sender_usage=batch_result.sender_usage,
        deliveries=batch_result.deliveries,
        skipped=batch_result.skipped,
        failed_records=failed_map,
    )
