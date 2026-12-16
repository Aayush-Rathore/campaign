"""Email validation, DNS MX hygiene, sender rotation, MIME construction, and SMTP delivery."""

from __future__ import annotations

from collections import deque
from collections.abc import Callable, Sequence
from dataclasses import dataclass, field
from datetime import datetime, timezone
from email.message import EmailMessage
from email.utils import formataddr, make_msgid, parseaddr
import json
import os
import re
import smtplib
import ssl
from typing import TypeVar

from dagflows.failure import EXECUTION, PERMANENT, Fail
import dns.exception
import dns.resolver

from env_loader import load_env_once
from sheets import CampaignSettings, SheetSenderRow

load_env_once()

_EMAIL_RE = re.compile(r"^[^@\s]+@[^@\s]+\.[^@\s]+$")
_PLACEHOLDER_RE = re.compile(r"\{\{\s*([^{}]+?)\s*\}\}")
_GMAIL_APP_PW_RE = re.compile(r"^[a-z]{4}(?: [a-z]{4}){3}$")
_FALSY_VALUES = frozenset({"0", "false", "no", "off"})
_SENDER_RATE_HINTS = (
    "daily user sending",
    "sending limit",
    "too many",
    "rate limit",
    "try again later",
    "temporarily deferred",
)

T = TypeVar("T")


@dataclass
class EmailRequest:
    """Payload describing an outbound email to send."""

    to: str
    subject: str
    body: str = ""
    from_addr: str = ""
    reply_to: str = ""
    html: str = ""
    dry_run: bool | None = None
    unsubscribe_url: str = ""
    sheet_url: str = ""


@dataclass
class SendEmailResult:
    """Outcome emitted after sending (or dry-running) a single email."""

    status: str
    to: str
    subject: str
    from_addr: str
    message_id: str
    sent_at: datetime
    sender_id: str = "default"


@dataclass
class SenderAccount:
    """SMTP sender account used in rotational mail delivery."""

    sender_id: str
    host: str
    port: int = 587
    user: str = ""
    password: str = field(default="", repr=False)
    from_addr: str = ""
    sender_name: str = ""
    reply_to: str = ""
    use_tls: bool = True
    daily_limit: int = 0
    per_minute_limit: int = 0


def is_valid_email(address: str) -> bool:
    """Return True if address parses into a valid email without CR/LF characters."""
    cleaned = address.strip()
    if not cleaned or "\r" in cleaned or "\n" in cleaned:
        return False
    _, parsed = parseaddr(cleaned)
    return bool(_EMAIL_RE.fullmatch(parsed))


def normalize_email(address: str) -> str:
    """Return the lowercased email address part for stable recipient identity."""
    _, parsed = parseaddr(address.strip())
    return parsed.strip().lower()


def extract_domain(address: str) -> str:
    """Extract lowercased domain from an email address."""
    normalized = normalize_email(address)
    if "@" not in normalized:
        return ""
    return normalized.rsplit("@", 1)[1]


def check_domain_mx(
    address: str,
    *,
    cache: dict[str, tuple[bool, str]] | None = None,
) -> tuple[bool, str]:
    """Verify recipient domain accepts mail via DNS MX (with RFC 5321 A/AAAA fallback)."""
    domain = extract_domain(address)
    if not domain:
        return False, "missing_domain"

    if cache is not None and domain in cache:
        return cache[domain]

    result = _lookup_domain_mx(domain)
    if cache is not None:
        cache[domain] = result
    return result


def _lookup_domain_mx(domain: str) -> tuple[bool, str]:
    try:
        answers = dns.resolver.resolve(domain, "MX", lifetime=3.0)
        exchanges = [str(rdata.exchange).strip() for rdata in answers]
        if not exchanges or all(ex in ("", ".") for ex in exchanges):
            return False, "null_mx"
        return True, "mx_ok"
    except dns.resolver.NXDOMAIN:
        return False, "nxdomain"
    except dns.resolver.NoAnswer:
        for rrtype in ("A", "AAAA"):
            try:
                if dns.resolver.resolve(domain, rrtype, lifetime=3.0):
                    return True, f"{rrtype.lower()}_fallback_ok"
            except (dns.resolver.NXDOMAIN, dns.resolver.NoAnswer):
                continue
            except dns.exception.DNSException:
                return True, "dns_unavailable"
        return False, "no_mx_or_a_record"
    except (dns.resolver.NoNameservers, dns.exception.Timeout, dns.exception.DNSException):
        return True, "dns_unavailable"


def interleave_by_domain(items: list[T], get_email: Callable[[T], str]) -> list[T]:
    """Round-robin interleave recipients across destination domains to spread MX load."""
    buckets: dict[str, deque[T]] = {}
    for item in items:
        domain = extract_domain(get_email(item)) or "_unknown"
        buckets.setdefault(domain, deque()).append(item)

    ordered: list[T] = []
    active = list(buckets.values())
    while active:
        next_round: list[deque[T]] = []
        for bucket in active:
            ordered.append(bucket.popleft())
            if bucket:
                next_round.append(bucket)
        active = next_round
    return ordered


def render_template(template: str, variables: dict[str, str]) -> str:
    """Substitute {{Variable}} placeholders without disturbing CSS/HTML single braces."""
    if not template:
        return ""

    def replace(match: re.Match[str]) -> str:
        key = match.group(1).strip()
        return variables.get(key, match.group(0))

    return _PLACEHOLDER_RE.sub(replace, template)


def _normalize_smtp_password(password: str, host: str) -> str:
    stripped = password.strip()
    if "gmail" in host.lower() and _GMAIL_APP_PW_RE.fullmatch(stripped):
        return stripped.replace(" ", "")
    return password


def _parse_int_or_fail(raw: object, name: str, default: int, *, minimum: int = 0) -> int:
    if raw is None or raw == "":
        return default
    try:
        value = int(raw)  # type: ignore[arg-type]
    except (ValueError, TypeError) as err:
        raise Fail(
            f"invalid {name} {raw!r}",
            category=PERMANENT,
            code="INVALID_SMTP_CONFIG",
        ) from err
    if value < minimum:
        raise Fail(
            f"{name} must be >= {minimum}, got {value}",
            category=PERMANENT,
            code="INVALID_SMTP_CONFIG",
        )
    return value


def _parse_bool_flag(raw: object, default: bool = True) -> bool:
    if raw is None or raw == "":
        return default
    if isinstance(raw, bool):
        return raw
    return str(raw).strip().lower() not in _FALSY_VALUES


def _has_sheet_settings_smtp(sheet_settings: CampaignSettings | None) -> bool:
    if sheet_settings is None:
        return False
    return bool(
        sheet_settings.smtp_host
        or sheet_settings.smtp_user
        or sheet_settings.smtp_password
    )


def load_sender_pool(
    *,
    sheet_senders: Sequence[SheetSenderRow] = (),
    sheet_settings: CampaignSettings | None = None,
    explicit_from: str = "",
    is_dry_run: bool = False,
) -> list[SenderAccount]:
    """Resolve SMTP sender pool from sheet Senders/Credentials/Settings, env JSON, numbered vars, or default."""
    if sheet_senders:
        return _pool_from_sheet(
            sheet_senders,
            sheet_settings=sheet_settings,
            explicit_from=explicit_from,
            is_dry_run=is_dry_run,
        )

    if _has_sheet_settings_smtp(sheet_settings):
        assert sheet_settings is not None
        return _pool_from_settings(
            sheet_settings,
            explicit_from=explicit_from,
            is_dry_run=is_dry_run,
        )

    raw_json = os.environ.get("SMTP_SENDERS_JSON", "").strip()
    if raw_json:
        return _pool_from_json(raw_json, explicit_from=explicit_from, is_dry_run=is_dry_run)

    numbered = _pool_from_numbered_env(explicit_from=explicit_from, is_dry_run=is_dry_run)
    if numbered:
        return numbered

    default_host = os.environ.get("SMTP_HOST", "").strip()
    default_user = os.environ.get("SMTP_USER", "").strip()
    default_pw = _normalize_smtp_password(os.environ.get("SMTP_PASSWORD", ""), default_host)
    default_port = _parse_int_or_fail(os.environ.get("SMTP_PORT", "587"), "SMTP_PORT", 587, minimum=1)
    default_tls = _parse_bool_flag(os.environ.get("SMTP_USE_TLS", "true"), True)
    sheet_from = sheet_settings.smtp_from if sheet_settings else ""
    from_addr = (
        explicit_from or sheet_from or os.environ.get("SMTP_FROM", "") or default_user
    ).strip() or ("noreply@example.com" if is_dry_run else "")

    return [
        SenderAccount(
            sender_id="default",
            host=default_host,
            port=default_port,
            user=default_user,
            password=default_pw,
            from_addr=from_addr,
            sender_name=sheet_settings.smtp_sender_name if sheet_settings else "",
            reply_to=sheet_settings.smtp_reply_to if sheet_settings else "",
            use_tls=default_tls,
        )
    ]


def _pool_from_sheet(
    rows: Sequence[SheetSenderRow],
    *,
    sheet_settings: CampaignSettings | None = None,
    explicit_from: str,
    is_dry_run: bool,
) -> list[SenderAccount]:
    default_host = (
        (sheet_settings.smtp_host if sheet_settings else "")
        or os.environ.get("SMTP_HOST", "").strip()
    )
    default_pw = (
        (sheet_settings.smtp_password if sheet_settings else "")
        or os.environ.get("SMTP_PASSWORD", "")
    )
    default_user = sheet_settings.smtp_user if sheet_settings else ""
    default_from = sheet_settings.smtp_from if sheet_settings else ""
    default_sender_name = sheet_settings.smtp_sender_name if sheet_settings else ""
    default_reply_to = sheet_settings.smtp_reply_to if sheet_settings else ""
    pool: list[SenderAccount] = []

    for row in rows:
        if not row.enabled:
            continue
        host = row.host or default_host
        user = row.username or default_user
        if row.password:
            password_raw = row.password
        elif row.password_env:
            password_raw = os.environ.get(row.password_env, "")
        else:
            password_raw = default_pw
        password = _normalize_smtp_password(password_raw, host)
        from_addr = (row.from_addr or user or explicit_from or default_from).strip()
        if is_dry_run and not from_addr:
            from_addr = "noreply@example.com"
        if not is_dry_run and (not host or not from_addr):
            continue
        pool.append(
            SenderAccount(
                sender_id=row.sender_id,
                host=host,
                port=row.port,
                user=user,
                password=password,
                from_addr=from_addr,
                sender_name=row.sender_name or default_sender_name,
                reply_to=row.reply_to or default_reply_to,
                use_tls=row.use_tls,
                daily_limit=row.daily_limit,
                per_minute_limit=row.per_minute_limit,
            )
        )

    if not pool:
        raise Fail(
            "no valid enabled senders found in Senders/Credentials tab",
            category=PERMANENT,
            code="NO_CONFIGURED_SENDERS",
        )
    return pool


def _pool_from_settings(
    sheet_settings: CampaignSettings,
    *,
    explicit_from: str,
    is_dry_run: bool,
) -> list[SenderAccount]:
    host = sheet_settings.smtp_host or os.environ.get("SMTP_HOST", "").strip()
    port = (
        sheet_settings.smtp_port
        if sheet_settings.smtp_port is not None
        else _parse_int_or_fail(os.environ.get("SMTP_PORT", "587"), "SMTP_PORT", 587, minimum=1)
    )
    user = sheet_settings.smtp_user or os.environ.get("SMTP_USER", "").strip()
    raw_pw = sheet_settings.smtp_password or os.environ.get("SMTP_PASSWORD", "")
    password = _normalize_smtp_password(raw_pw, host)
    use_tls = (
        sheet_settings.smtp_use_tls
        if sheet_settings.smtp_use_tls is not None
        else _parse_bool_flag(os.environ.get("SMTP_USE_TLS", "true"), True)
    )
    from_addr = (
        explicit_from
        or sheet_settings.smtp_from
        or os.environ.get("SMTP_FROM", "")
        or user
    ).strip()
    if is_dry_run and not from_addr:
        from_addr = "noreply@example.com"
    if not is_dry_run and (not host or not from_addr):
        raise Fail(
            "Settings SMTP credentials require host and from_addr/user",
            category=PERMANENT,
            code="INVALID_SMTP_CONFIG",
        )
    return [
        SenderAccount(
            sender_id="sheet-default",
            host=host,
            port=port,
            user=user,
            password=password,
            from_addr=from_addr,
            sender_name=sheet_settings.smtp_sender_name,
            reply_to=sheet_settings.smtp_reply_to,
            use_tls=use_tls,
        )
    ]


def _pool_from_json(
    raw_json: str,
    *,
    explicit_from: str,
    is_dry_run: bool,
) -> list[SenderAccount]:
    try:
        parsed = json.loads(raw_json)
    except ValueError as err:
        raise Fail(
            f"SMTP_SENDERS_JSON is not valid JSON: {err}",
            category=PERMANENT,
            code="INVALID_SMTP_CONFIG",
        ) from err

    if not isinstance(parsed, list) or not parsed:
        raise Fail(
            "SMTP_SENDERS_JSON must be a non-empty JSON array of sender objects",
            category=PERMANENT,
            code="INVALID_SMTP_CONFIG",
        )

    default_host = os.environ.get("SMTP_HOST", "").strip()
    pool: list[SenderAccount] = []
    for idx, entry in enumerate(parsed, start=1):
        if not isinstance(entry, dict):
            raise Fail(
                f"SMTP_SENDERS_JSON[{idx - 1}] must be an object",
                category=PERMANENT,
                code="INVALID_SMTP_CONFIG",
            )
        if not _parse_bool_flag(entry.get("enabled", True), True):
            continue
        host = str(entry.get("host") or default_host).strip()
        user = str(entry.get("user") or entry.get("username") or "").strip()
        password = _normalize_smtp_password(str(entry.get("password") or ""), host)
        from_addr = str(entry.get("from_addr") or user or explicit_from).strip()
        if is_dry_run and not from_addr:
            from_addr = f"sender{idx}@example.com"
        if not is_dry_run and (not host or not from_addr):
            raise Fail(
                f"SMTP_SENDERS_JSON[{idx - 1}] requires host and from_addr/user",
                category=PERMANENT,
                code="INVALID_SMTP_CONFIG",
            )
        pool.append(
            SenderAccount(
                sender_id=str(entry.get("id") or entry.get("sender_id") or f"sender-{idx}"),
                host=host,
                port=_parse_int_or_fail(entry.get("port"), "sender port", 587, minimum=1),
                user=user,
                password=password,
                from_addr=from_addr,
                sender_name=str(entry.get("sender_name") or "").strip(),
                reply_to=str(entry.get("reply_to") or "").strip(),
                use_tls=_parse_bool_flag(entry.get("use_tls", True), True),
                daily_limit=_parse_int_or_fail(entry.get("daily_limit"), "daily_limit", 0),
                per_minute_limit=_parse_int_or_fail(
                    entry.get("per_minute_limit"), "per_minute_limit", 0
                ),
            )
        )

    if not pool:
        raise Fail(
            "SMTP_SENDERS_JSON has no enabled senders",
            category=PERMANENT,
            code="NO_CONFIGURED_SENDERS",
        )
    return pool


def _pool_from_numbered_env(
    *,
    explicit_from: str,
    is_dry_run: bool,
) -> list[SenderAccount]:
    default_host = os.environ.get("SMTP_HOST", "").strip()
    default_port = os.environ.get("SMTP_PORT", "587")
    default_tls = os.environ.get("SMTP_USE_TLS", "true")
    pool: list[SenderAccount] = []

    for idx in range(1, 6):
        host = os.environ.get(f"SMTP_HOST_{idx}", "").strip() or default_host
        user = os.environ.get(f"SMTP_USER_{idx}", "").strip()
        from_val = os.environ.get(f"SMTP_FROM_{idx}", "").strip()
        pw_raw = os.environ.get(f"SMTP_PASSWORD_{idx}", "")
        if not user and not from_val and not os.environ.get(f"SMTP_HOST_{idx}", "").strip():
            continue

        from_addr = (from_val or user or explicit_from).strip()
        if is_dry_run and not from_addr:
            from_addr = f"sender{idx}@example.com"
        if not is_dry_run and (not host or not from_addr):
            raise Fail(
                f"SMTP_*_{idx} sender requires host and SMTP_FROM_{idx} or SMTP_USER_{idx}",
                category=PERMANENT,
                code="INVALID_SMTP_CONFIG",
            )

        pool.append(
            SenderAccount(
                sender_id=f"sender-{idx}",
                host=host,
                port=_parse_int_or_fail(
                    os.environ.get(f"SMTP_PORT_{idx}", default_port),
                    f"SMTP_PORT_{idx}",
                    587,
                    minimum=1,
                ),
                user=user,
                password=_normalize_smtp_password(pw_raw, host),
                from_addr=from_addr,
                use_tls=_parse_bool_flag(os.environ.get(f"SMTP_USE_TLS_{idx}", default_tls), True),
            )
        )
    return pool


def has_configured_smtp(
    sheet_senders: Sequence[SheetSenderRow] = (),
    *,
    sheet_settings: CampaignSettings | None = None,
) -> bool:
    """Return True if at least one SMTP host or sender pool entry is configured."""
    if any(
        s.enabled
        and (
            s.host
            or s.username
            or s.password
            or (sheet_settings is not None and bool(sheet_settings.smtp_host))
        )
        for s in sheet_senders
    ):
        return True
    if _has_sheet_settings_smtp(sheet_settings):
        return True
    if os.environ.get("SMTP_HOST", "").strip() or os.environ.get("SMTP_SENDERS_JSON", "").strip():
        return True
    if any(
        os.environ.get(f"SMTP_HOST_{idx}", "").strip()
        or os.environ.get(f"SMTP_USER_{idx}", "").strip()
        for idx in range(1, 6)
    ):
        return True
    return False


def resolve_dry_run(
    requested: bool | None,
    *,
    sheet_senders: Sequence[SheetSenderRow] = (),
    sheet_settings: CampaignSettings | None = None,
) -> tuple[bool, bool]:
    """Determine (is_dry_run, smtp_configured) from explicit flag, sheet, and environment."""
    configured = has_configured_smtp(sheet_senders, sheet_settings=sheet_settings)
    if requested is True:
        return True, configured
    if not configured:
        if requested is False:
            raise Fail(
                "SMTP_HOST / sender pool is not configured",
                category=PERMANENT,
                code="SMTP_NOT_CONFIGURED",
            )
        return True, False
    return False, True


def resolve_from_addr(
    explicit_from: str,
    *,
    sender_name: str = "",
    is_dry_run: bool,
) -> str:
    """Resolve and optionally wrap the sender address with Sender Name."""
    raw = (
        explicit_from
        or os.environ.get("SMTP_FROM", "")
        or os.environ.get("SMTP_USER", "")
    ).strip()

    if not raw:
        if not is_dry_run:
            raise Fail(
                "sender address is required (set from_addr or SMTP_FROM)",
                category=PERMANENT,
                code="MISSING_SENDER",
            )
        raw = "noreply@example.com"

    display, addr = parseaddr(raw)
    if sender_name and not display and addr:
        return formataddr((sender_name, addr))
    return raw


def format_sender_from(from_addr: str, sender_name: str = "") -> str:
    """Attach display Sender Name when from_addr does not already carry one."""
    display, addr = parseaddr(from_addr.strip())
    if sender_name and not display and addr:
        return formataddr((sender_name, addr))
    return from_addr.strip()


def _validate_address(address: str, field_name: str) -> str:
    cleaned = address.strip()
    if not is_valid_email(cleaned):
        raise Fail(
            f"invalid {field_name} address: {address!r}",
            category=PERMANENT,
            code="INVALID_EMAIL_ADDRESS",
        )
    return cleaned


def _validate_header_text(value: str, field_name: str) -> str:
    cleaned = value.strip()
    if not cleaned:
        raise Fail(
            f"{field_name} cannot be empty",
            category=PERMANENT,
            code="INVALID_EMAIL_HEADER",
        )
    if "\r" in cleaned or "\n" in cleaned:
        raise Fail(
            f"{field_name} cannot contain line breaks",
            category=PERMANENT,
            code="INVALID_EMAIL_HEADER",
        )
    return cleaned


def build_message(email: EmailRequest, from_addr: str) -> EmailMessage:
    """Construct a MIME email message from a validated EmailRequest."""
    to_addr = _validate_address(email.to, "to")
    sender = _validate_address(from_addr, "from_addr")
    subject = _validate_header_text(email.subject, "subject")

    if not email.body and not email.html:
        raise Fail(
            "either body or html must be provided",
            category=PERMANENT,
            code="EMPTY_EMAIL_BODY",
        )

    _, parsed_sender = parseaddr(sender)
    sender_domain = parsed_sender.split("@", 1)[1]

    msg = EmailMessage()
    msg["From"] = sender
    msg["To"] = to_addr
    msg["Subject"] = subject
    msg["Message-ID"] = make_msgid(domain=sender_domain)

    if email.reply_to:
        msg["Reply-To"] = _validate_address(email.reply_to, "reply_to")

    unsub = email.unsubscribe_url.strip()
    if unsub and "\r" not in unsub and "\n" not in unsub:
        wrapped = unsub if (unsub.startswith("<") and unsub.endswith(">")) else f"<{unsub}>"
        msg["List-Unsubscribe"] = wrapped
        if unsub.startswith("https://"):
            msg["List-Unsubscribe-Post"] = "List-Unsubscribe=One-Click"

    if email.body and email.html:
        msg.set_content(email.body)
        msg.add_alternative(email.html, subtype="html")
    elif email.html:
        msg.set_content(email.html, subtype="html")
    else:
        msg.set_content(email.body)

    return msg


def _classify_smtp_data_error(err: smtplib.SMTPDataError) -> Fail:
    msg_text = str(err).lower()
    is_sender_throttle = any(hint in msg_text for hint in _SENDER_RATE_HINTS)
    if err.smtp_code in (421, 429) or (400 <= err.smtp_code < 500):
        return Fail(
            f"SMTP temporary deferral ({err.smtp_code}): {err}",
            category=EXECUTION,
            code="SOFT_BOUNCE",
            details={"bounce_type": "soft", "sender_blocked": is_sender_throttle or err.smtp_code in (421, 429)},
        )
    if is_sender_throttle:
        return Fail(
            f"sender quota/rate limit rejected ({err.smtp_code}): {err}",
            category=EXECUTION,
            code="SENDER_RATE_LIMITED",
            details={"bounce_type": "soft", "sender_blocked": True},
        )
    return Fail(
        f"SMTP permanent bounce ({err.smtp_code}): {err}",
        category=PERMANENT,
        code="HARD_BOUNCE",
        details={"bounce_type": "hard", "sender_blocked": False},
    )


def deliver_smtp(msg: EmailMessage, host: str, *, sender: SenderAccount | None = None) -> None:
    """Send a prepared EmailMessage over SMTP using the given host or SenderAccount."""
    if sender is not None:
        resolved_host = sender.host
        port = sender.port
        user = sender.user
        password = _normalize_smtp_password(sender.password, resolved_host)
        use_tls = sender.use_tls
    else:
        resolved_host = host
        port = _parse_int_or_fail(os.environ.get("SMTP_PORT", "587"), "SMTP_PORT", 587, minimum=1)
        user = os.environ.get("SMTP_USER", "").strip()
        password = _normalize_smtp_password(os.environ.get("SMTP_PASSWORD", ""), resolved_host)
        use_tls = _parse_bool_flag(os.environ.get("SMTP_USE_TLS", "true"), True)

    if not resolved_host:
        raise Fail(
            "SMTP host is not configured",
            category=PERMANENT,
            code="SMTP_NOT_CONFIGURED",
            details={"bounce_type": "sender", "sender_blocked": True},
        )

    if bool(user) != bool(password):
        raise Fail(
            "SMTP_USER and SMTP_PASSWORD must both be set when authenticating",
            category=PERMANENT,
            code="INVALID_SMTP_CONFIG",
            details={"bounce_type": "sender", "sender_blocked": True},
        )

    ssl_context = ssl.create_default_context()

    try:
        if port == 465:
            with smtplib.SMTP_SSL(resolved_host, port, timeout=15, context=ssl_context) as client:
                if user:
                    client.login(user, password)
                client.send_message(msg)
            return

        with smtplib.SMTP(resolved_host, port, timeout=15) as client:
            if use_tls:
                client.ehlo()
                client.starttls(context=ssl_context)
                client.ehlo()
            if user:
                client.login(user, password)
            client.send_message(msg)
    except smtplib.SMTPAuthenticationError as err:
        raise Fail(
            f"SMTP authentication failed: {err}",
            category=PERMANENT,
            code="SENDER_AUTH_FAILED",
            details={"bounce_type": "sender", "sender_blocked": True},
        ) from err
    except smtplib.SMTPSenderRefused as err:
        raise Fail(
            f"SMTP sender refused: {err}",
            category=PERMANENT,
            code="SENDER_REJECTED",
            details={"bounce_type": "sender", "sender_blocked": True},
        ) from err
    except smtplib.SMTPRecipientsRefused as err:
        raise Fail(
            f"SMTP recipient hard bounce: {err}",
            category=PERMANENT,
            code="HARD_BOUNCE",
            details={"bounce_type": "hard", "sender_blocked": False},
        ) from err
    except smtplib.SMTPDataError as err:
        raise _classify_smtp_data_error(err) from err
    except (smtplib.SMTPException, TimeoutError, OSError) as err:
        raise Fail(
            f"SMTP delivery failed: {err}",
            category=EXECUTION,
            code="SMTP_DELIVERY_FAILED",
            details={"bounce_type": "soft", "sender_blocked": False},
        ) from err


def send_single_email(
    email: EmailRequest,
    *,
    is_dry_run: bool,
    from_addr: str,
    sender: SenderAccount | None = None,
) -> SendEmailResult:
    """Build and send (or dry-run) a single EmailRequest."""
    msg = build_message(email, from_addr)
    message_id = str(msg["Message-ID"])

    if not is_dry_run:
        host = sender.host if sender is not None else os.environ.get("SMTP_HOST", "").strip()
        deliver_smtp(msg, host, sender=sender)
        status = "sent"
    else:
        status = "dry_run"

    return SendEmailResult(
        status=status,
        to=str(msg["To"]),
        subject=str(msg["Subject"]),
        from_addr=str(msg["From"]),
        message_id=message_id,
        sent_at=datetime.now(timezone.utc),
        sender_id=sender.sender_id if sender is not None else "default",
    )
