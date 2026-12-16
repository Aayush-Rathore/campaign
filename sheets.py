"""Read-only loader for published Google Sheets (/pubhtml) campaign inputs."""

from __future__ import annotations

from collections.abc import Callable
import csv
from dataclasses import dataclass, field
import io
import re
from urllib.error import HTTPError, URLError
from urllib.parse import urlparse, urlunparse
from urllib.request import Request, urlopen

from dagflows.failure import EXECUTION, PERMANENT, Fail

_TAB_RE = re.compile(r'items\.push\(\{name:\s*"([^"]+)"[^}]*?gid:\s*"(\d+)"')
_TRUTHY = frozenset({"true", "1", "yes", "y"})
_FALSY = frozenset({"false", "0", "no", "n", ""})
_ROTATION_STRATEGIES = frozenset({"round_robin", "least_used"})


@dataclass
class CampaignConfig:
    """Single campaign row from the Campaign tab."""

    campaign_id: str
    campaign_name: str
    subject: str
    html_body: str
    text_body: str
    sender_name: str
    reply_to: str


@dataclass
class ContactRow:
    """Recipient row from the Contacts tab."""

    row_number: int
    serial_no: str
    full_name: str
    email: str
    already_sent: bool
    remark: str = ""


@dataclass
class SheetSenderRow:
    """Rotational SMTP sender metadata and optional credentials from the sheet."""

    sender_id: str
    host: str = ""
    port: int = 587
    username: str = ""
    password: str = field(default="", repr=False)
    password_env: str = ""
    from_addr: str = ""
    sender_name: str = ""
    reply_to: str = ""
    use_tls: bool = True
    daily_limit: int = 0
    per_minute_limit: int = 0
    enabled: bool = True


@dataclass
class CampaignSettings:
    """Typed operational settings and optional SMTP defaults from the Settings tab."""

    batch_size: int = 10
    sub_batch_size: int = 5
    batch_pause_secs: float = 30.0
    max_retries: int = 3
    retry_delay_secs: int = 60
    max_retry_delay_secs: int = 3600
    delay_between_emails_secs: float = 2.0
    rate_limit_per_min: int = 5
    skip_already_sent: bool = True
    validate_email: bool = True
    validate_mx: bool = True
    max_bounce_rate_pct: float = 10.0
    bounce_min_samples: int = 5
    rotation_strategy: str = "round_robin"
    unsubscribe_url: str = ""
    smtp_host: str = ""
    smtp_port: int | None = None
    smtp_user: str = ""
    smtp_password: str = field(default="", repr=False)
    smtp_from: str = ""
    smtp_sender_name: str = ""
    smtp_reply_to: str = ""
    smtp_use_tls: bool | None = None


@dataclass
class SheetData:
    """Complete parsed input snapshot from the published Google Sheet."""

    sheet_url: str
    campaign: CampaignConfig
    contacts: list[ContactRow]
    settings: CampaignSettings
    senders: list[SheetSenderRow] = field(default_factory=list)


def normalize_pubhtml_url(sheet_url: str) -> tuple[str, str]:
    """Normalize a published Google Sheet URL into (pubhtml_url, pub_base_url)."""
    raw = sheet_url.strip()
    if not raw:
        raise Fail(
            "sheet_url is required (set it in the trigger payload or SHEET_URL env var)",
            category=PERMANENT,
            code="MISSING_SHEET_URL",
        )

    parsed = urlparse(raw)
    if parsed.scheme not in ("http", "https") or not parsed.netloc:
        raise Fail(
            f"invalid sheet_url: {sheet_url!r}",
            category=PERMANENT,
            code="INVALID_SHEET_URL",
        )

    path = parsed.path.rstrip("/")
    if path.endswith("/pubhtml"):
        base_path = path[: -len("/pubhtml")] + "/pub"
    elif path.endswith("/pub"):
        base_path = path
    else:
        raise Fail(
            f"sheet_url must be a published Google Sheet URL ending in /pubhtml or /pub: {sheet_url!r}",
            category=PERMANENT,
            code="INVALID_SHEET_URL",
        )

    pubhtml_url = urlunparse((parsed.scheme, parsed.netloc, base_path + "html", "", "", ""))
    pub_base_url = urlunparse((parsed.scheme, parsed.netloc, base_path, "", "", ""))
    return pubhtml_url, pub_base_url


def fetch_text(url: str, *, timeout_secs: float = 15.0) -> str:
    """Fetch UTF-8 text from a public HTTP(S) URL."""
    req = Request(url, headers={"User-Agent": "dagflows-mail-campaign/1.0"})
    try:
        with urlopen(req, timeout=timeout_secs) as resp:  # noqa: S310 - validated http/https URL
            charset = resp.headers.get_content_charset() or "utf-8"
            return resp.read().decode(charset, errors="replace")
    except HTTPError as err:
        if 400 <= err.code < 500:
            raise Fail(
                f"Google Sheet returned HTTP {err.code} for {url}",
                category=PERMANENT,
                code="SHEET_ACCESS_DENIED",
            ) from err
        raise Fail(
            f"Google Sheet returned HTTP {err.code} for {url}",
            category=EXECUTION,
            code="SHEET_FETCH_FAILED",
            retry_after_ms=5000,
        ) from err
    except (URLError, TimeoutError, OSError) as err:
        raise Fail(
            f"failed to fetch Google Sheet from {url}: {err}",
            category=EXECUTION,
            code="SHEET_FETCH_FAILED",
            retry_after_ms=5000,
        ) from err


def extract_tab_gids(pubhtml: str) -> dict[str, str]:
    """Extract {tab_name: gid} pairs from a published Google Sheet HTML page."""
    tabs: dict[str, str] = {}
    for name, gid in _TAB_RE.findall(pubhtml):
        tabs[name.strip()] = gid.strip()
    return tabs


def parse_csv_rows(csv_text: str) -> list[dict[str, str]]:
    """Parse CSV text into normalized header->value dictionaries."""
    reader = csv.DictReader(io.StringIO(csv_text))
    if not reader.fieldnames:
        return []
    headers = [header.strip() for header in reader.fieldnames]
    rows: list[dict[str, str]] = []
    for raw in reader:
        normalized: dict[str, str] = {}
        for orig, clean in zip(reader.fieldnames, headers):
            if clean:
                normalized[clean] = (raw.get(orig) or "").strip()
        rows.append(normalized)
    return rows


def _parse_bool(raw: str, field_name: str) -> bool:
    val = raw.strip().lower()
    if val in _TRUTHY:
        return True
    if val in _FALSY:
        return False
    raise Fail(
        f"invalid boolean for {field_name}: {raw!r}",
        category=PERMANENT,
        code="INVALID_SHEET_DATA",
    )


def _parse_int(raw: str, field_name: str, *, minimum: int = 0, maximum: int | None = None) -> int:
    try:
        value = int(raw.strip())
    except ValueError as err:
        raise Fail(
            f"invalid integer for {field_name}: {raw!r}",
            category=PERMANENT,
            code="INVALID_SHEET_SETTINGS",
        ) from err
    if value < minimum or (maximum is not None and value > maximum):
        bound = f"between {minimum} and {maximum}" if maximum is not None else f">= {minimum}"
        raise Fail(
            f"{field_name} must be {bound}, got {value}",
            category=PERMANENT,
            code="INVALID_SHEET_SETTINGS",
        )
    return value


def _parse_float(
    raw: str,
    field_name: str,
    *,
    minimum: float = 0.0,
    maximum: float | None = None,
) -> float:
    try:
        value = float(raw.strip())
    except ValueError as err:
        raise Fail(
            f"invalid number for {field_name}: {raw!r}",
            category=PERMANENT,
            code="INVALID_SHEET_SETTINGS",
        ) from err
    if value < minimum or (maximum is not None and value > maximum):
        bound = f"between {minimum} and {maximum}" if maximum is not None else f">= {minimum}"
        raise Fail(
            f"{field_name} must be {bound}, got {value}",
            category=PERMANENT,
            code="INVALID_SHEET_SETTINGS",
        )
    return value


def parse_campaign(rows: list[dict[str, str]], campaign_id: str = "") -> CampaignConfig:
    """Select and validate the target campaign row from the Campaign tab."""
    non_empty = [
        row
        for row in rows
        if any(
            row.get(key)
            for key in ("Campaign ID", "Campaign Name", "Subject", "HTML Body", "Text Body")
        )
    ]
    if not non_empty:
        raise Fail(
            "Campaign tab has no campaign rows",
            category=PERMANENT,
            code="CAMPAIGN_NOT_FOUND",
        )

    selected: dict[str, str] | None = None
    target = campaign_id.strip()
    if target:
        for row in non_empty:
            if row.get("Campaign ID", "") == target:
                selected = row
                break
        if selected is None:
            raise Fail(
                f"Campaign ID {target!r} not found in Campaign tab",
                category=PERMANENT,
                code="CAMPAIGN_NOT_FOUND",
            )
    else:
        selected = non_empty[0]

    cid = selected.get("Campaign ID", "").strip()
    if not cid:
        raise Fail(
            "Campaign ID cannot be empty",
            category=PERMANENT,
            code="INVALID_CAMPAIGN_CONFIG",
        )

    return CampaignConfig(
        campaign_id=cid,
        campaign_name=selected.get("Campaign Name", "").strip(),
        subject=selected.get("Subject", "").strip(),
        html_body=selected.get("HTML Body", ""),
        text_body=selected.get("Text Body", ""),
        sender_name=selected.get("Sender Name", "").strip(),
        reply_to=selected.get("Reply To", "").strip(),
    )


def parse_contacts(rows: list[dict[str, str]]) -> list[ContactRow]:
    """Parse recipient rows, skipping blank template rows."""
    contacts: list[ContactRow] = []
    for idx, row in enumerate(rows, start=2):
        full_name = row.get("Full Name", "").strip()
        email = row.get("Email", "").strip()
        remark = row.get("Remark", "").strip()
        if not full_name and not email and not remark:
            continue

        contacts.append(
            ContactRow(
                row_number=idx,
                serial_no=row.get("S.No.", "").strip() or str(idx - 1),
                full_name=full_name,
                email=email,
                already_sent=_parse_bool(row.get("Already Sent", "FALSE"), f"Contacts!D{idx}"),
                remark=remark,
            )
        )
    return contacts


def _normalize_key(raw: str) -> str:
    return re.sub(r"[\s_-]+", " ", raw.strip().lower())


def _normalize_row(row: dict[str, str]) -> dict[str, str]:
    normalized: dict[str, str] = {}
    for key, value in row.items():
        norm = _normalize_key(key)
        if norm and (norm not in normalized or not normalized[norm]):
            normalized[norm] = value.strip()
    return normalized


def _first_non_empty(mapping: dict[str, str], *keys: str) -> str:
    for key in keys:
        val = mapping.get(key, "").strip()
        if val:
            return val
    return ""


def _parse_kv_map(rows: list[dict[str, str]]) -> dict[str, str]:
    by_key: dict[str, str] = {}
    for row in rows:
        nrow = _normalize_row(row)
        raw_key = _first_non_empty(
            nrow, "setting", "key", "field", "name", "property", "parameter"
        )
        if not raw_key:
            continue
        by_key[_normalize_key(raw_key)] = _first_non_empty(nrow, "value", "val")
    return by_key


def _resolve_tab_name(tabs: dict[str, str], *candidates: str) -> str | None:
    for candidate in candidates:
        if candidate in tabs:
            return candidate
    by_norm = {_normalize_key(name): name for name in tabs}
    for candidate in candidates:
        matched = by_norm.get(_normalize_key(candidate))
        if matched is not None:
            return matched
    return None


def parse_settings(rows: list[dict[str, str]]) -> CampaignSettings:
    """Parse Settings tab key-value rows into CampaignSettings."""
    by_key = _parse_kv_map(rows)

    settings = CampaignSettings()
    if "batch size" in by_key:
        settings.batch_size = _parse_int(by_key["batch size"], "Batch Size", minimum=1)
    if "sub batch size" in by_key:
        settings.sub_batch_size = _parse_int(by_key["sub batch size"], "Sub Batch Size", minimum=1)
    if "batch pause" in by_key or "sub batch delay" in by_key:
        raw_pause = by_key.get("batch pause", by_key.get("sub batch delay", "30"))
        settings.batch_pause_secs = _parse_float(raw_pause, "Batch Pause", minimum=0.0)
    if "max retries" in by_key:
        settings.max_retries = _parse_int(by_key["max retries"], "Max Retries", minimum=0)
    if "retry delay" in by_key:
        settings.retry_delay_secs = _parse_int(by_key["retry delay"], "Retry Delay", minimum=0)
    if "max retry delay" in by_key:
        settings.max_retry_delay_secs = _parse_int(
            by_key["max retry delay"], "Max Retry Delay", minimum=0
        )
    if "delay between emails" in by_key:
        settings.delay_between_emails_secs = _parse_float(
            by_key["delay between emails"], "Delay Between Emails", minimum=0.0
        )
    if "rate limit" in by_key:
        settings.rate_limit_per_min = _parse_int(by_key["rate limit"], "Rate Limit", minimum=0)
    if "skip already sent" in by_key:
        settings.skip_already_sent = _parse_bool(by_key["skip already sent"], "Skip Already Sent")
    if "validate email" in by_key:
        settings.validate_email = _parse_bool(by_key["validate email"], "Validate Email")
    if "validate mx" in by_key:
        settings.validate_mx = _parse_bool(by_key["validate mx"], "Validate MX")
    if "max bounce rate" in by_key:
        settings.max_bounce_rate_pct = _parse_float(
            by_key["max bounce rate"], "Max Bounce Rate", minimum=0.0, maximum=100.0
        )
    if "bounce min samples" in by_key:
        settings.bounce_min_samples = _parse_int(
            by_key["bounce min samples"], "Bounce Min Samples", minimum=1
        )
    if "rotation strategy" in by_key:
        strategy = by_key["rotation strategy"].strip().lower()
        if strategy not in _ROTATION_STRATEGIES:
            raise Fail(
                f"invalid Rotation Strategy {strategy!r}; choose from {', '.join(sorted(_ROTATION_STRATEGIES))}",
                category=PERMANENT,
                code="INVALID_SHEET_SETTINGS",
            )
        settings.rotation_strategy = strategy
    if "unsubscribe url" in by_key or "list unsubscribe" in by_key:
        settings.unsubscribe_url = by_key.get(
            "unsubscribe url", by_key.get("list unsubscribe", "")
        ).strip()

    settings.smtp_host = _first_non_empty(
        by_key, "smtp host", "mail host", "email host", "smtp server"
    )
    raw_smtp_port = _first_non_empty(by_key, "smtp port", "mail port", "email port")
    if raw_smtp_port:
        settings.smtp_port = _parse_int(raw_smtp_port, "SMTP Port", minimum=1, maximum=65535)
    settings.smtp_user = _first_non_empty(
        by_key,
        "smtp user",
        "smtp username",
        "mail user",
        "mail username",
        "email user",
        "email username",
    )
    settings.smtp_password = _first_non_empty(
        by_key,
        "smtp password",
        "smtp pass",
        "smtp app password",
        "app password",
        "mail password",
        "email password",
    )
    settings.smtp_from = _first_non_empty(
        by_key, "smtp from", "from email", "from address", "mail from", "sender email"
    )
    settings.smtp_sender_name = _first_non_empty(
        by_key, "sender name", "from name", "smtp sender name"
    )
    settings.smtp_reply_to = _first_non_empty(by_key, "reply to", "smtp reply to")
    raw_smtp_tls = _first_non_empty(by_key, "smtp use tls", "use tls", "smtp tls", "use ssl")
    if raw_smtp_tls:
        settings.smtp_use_tls = _parse_bool(raw_smtp_tls, "SMTP Use TLS")

    return settings


_SENDER_ID_KEYS = ("sender id", "id", "account id")
_HOST_KEYS = ("host", "smtp host", "mail host", "email host", "smtp server", "server")
_PORT_KEYS = ("port", "smtp port", "mail port", "email port")
_USER_KEYS = (
    "username",
    "user",
    "smtp user",
    "smtp username",
    "mail user",
    "mail username",
    "email user",
    "email username",
    "login",
    "account",
    "email",
)
_PASSWORD_KEYS = (
    "password",
    "app password",
    "smtp password",
    "smtp app password",
    "mail password",
    "email password",
    "smtp pass",
    "pass",
    "secret",
)
_PASSWORD_ENV_KEYS = ("password env", "password var", "secret env")
_FROM_KEYS = (
    "from email",
    "from",
    "from address",
    "smtp from",
    "mail from",
    "sender email",
    "email",
)
_SENDER_NAME_KEYS = ("sender name", "from name", "smtp sender name", "display name")
_REPLY_TO_KEYS = ("reply to", "smtp reply to")
_TLS_KEYS = ("use tls", "smtp use tls", "tls", "smtp tls", "use ssl", "ssl")


def _sender_from_mapping(
    mapping: dict[str, str],
    *,
    default_sender_id: str,
    tab_name: str,
    row_suffix: str = "",
) -> SheetSenderRow | None:
    """Build a SheetSenderRow from normalized column or key-value headers."""
    sender_id = _first_non_empty(mapping, *_SENDER_ID_KEYS)
    host = _first_non_empty(mapping, *_HOST_KEYS)
    username = _first_non_empty(mapping, *_USER_KEYS)
    password = _first_non_empty(mapping, *_PASSWORD_KEYS)
    password_env = _first_non_empty(mapping, *_PASSWORD_ENV_KEYS)
    from_addr = _first_non_empty(mapping, *_FROM_KEYS)
    if not any((sender_id, host, username, password, password_env, from_addr)):
        return None

    port_raw = _first_non_empty(mapping, *_PORT_KEYS) or "587"
    daily_raw = _first_non_empty(mapping, "daily limit", "daily quota") or "0"
    per_min_raw = _first_non_empty(mapping, "per minute limit", "rate limit", "per min limit") or "0"
    enabled_raw = _first_non_empty(mapping, "enabled", "active") or "TRUE"
    tls_raw = _first_non_empty(mapping, *_TLS_KEYS) or "TRUE"

    return SheetSenderRow(
        sender_id=sender_id or default_sender_id,
        host=host,
        port=_parse_int(port_raw, f"{tab_name}!Port{row_suffix}", minimum=1, maximum=65535),
        username=username,
        password=password,
        password_env=password_env,
        from_addr=from_addr or username,
        sender_name=_first_non_empty(mapping, *_SENDER_NAME_KEYS),
        reply_to=_first_non_empty(mapping, *_REPLY_TO_KEYS),
        use_tls=_parse_bool(tls_raw, f"{tab_name}!Use TLS{row_suffix}"),
        daily_limit=_parse_int(daily_raw, f"{tab_name}!Daily Limit{row_suffix}", minimum=0),
        per_minute_limit=_parse_int(
            per_min_raw, f"{tab_name}!Per Minute Limit{row_suffix}", minimum=0
        ),
        enabled=_parse_bool(enabled_raw, f"{tab_name}!Enabled{row_suffix}"),
    )


def parse_senders(rows: list[dict[str, str]]) -> list[SheetSenderRow]:
    """Parse Senders/Credentials tab rows including direct or env-referenced passwords."""
    senders: list[SheetSenderRow] = []
    for idx, row in enumerate(rows, start=2):
        sender = _sender_from_mapping(
            _normalize_row(row),
            default_sender_id=f"sheet-sender-{idx - 1}",
            tab_name="Senders",
            row_suffix=f" (row {idx})",
        )
        if sender is not None:
            senders.append(sender)
    return senders


def _parse_credentials_tab(rows: list[dict[str, str]]) -> list[SheetSenderRow]:
    """Parse an optional Credentials/SMTP tab formatted as key-value or tabular sender rows."""
    if not rows:
        return []
    headers = {_normalize_key(k) for k in rows[0]}
    is_kv = bool(headers & {"value", "val"}) and bool(
        headers & {"setting", "key", "field", "name", "property", "parameter"}
    )
    if not is_kv:
        return parse_senders(rows)

    sender = _sender_from_mapping(
        _parse_kv_map(rows),
        default_sender_id="sheet-credentials",
        tab_name="Credentials",
    )
    return [sender] if sender is not None else []


_CREDENTIAL_TAB_CANDIDATES = (
    "Credentials",
    "Mail Credentials",
    "SMTP Credentials",
    "Email Credentials",
    "SMTP",
    "Mail",
    "Mail Config",
    "SMTP Config",
)


def _extract_senders(tabs: dict[str, str], fetch_tab: Callable[[str], list[dict[str, str]]]) -> list[SheetSenderRow]:
    senders_tab = _resolve_tab_name(tabs, "Senders", "Sender")
    senders = parse_senders(fetch_tab(senders_tab)) if senders_tab else []
    if senders:
        return senders
    cred_tab = _resolve_tab_name(tabs, *_CREDENTIAL_TAB_CANDIDATES)
    if cred_tab:
        return _parse_credentials_tab(fetch_tab(cred_tab))
    return []


def load_sheet_credentials(sheet_url: str) -> tuple[list[SheetSenderRow], CampaignSettings]:
    """Fetch only mail credentials and SMTP settings from Senders/Credentials/Settings tabs."""
    pubhtml_url, pub_base_url = normalize_pubhtml_url(sheet_url)
    pubhtml = fetch_text(pubhtml_url)
    tabs = extract_tab_gids(pubhtml)

    def fetch_tab(tab_name: str) -> list[dict[str, str]]:
        gid = tabs[tab_name]
        csv_url = f"{pub_base_url}?gid={gid}&single=true&output=csv"
        return parse_csv_rows(fetch_text(csv_url))

    settings_tab = _resolve_tab_name(tabs, "Settings")
    settings = parse_settings(fetch_tab(settings_tab)) if settings_tab else CampaignSettings()
    senders = _extract_senders(tabs, fetch_tab)
    return senders, settings


def load_published_sheet(sheet_url: str, *, campaign_id: str = "") -> SheetData:
    """Fetch and parse Campaign, Contacts, Settings, and optional Senders/Credentials tabs."""
    pubhtml_url, pub_base_url = normalize_pubhtml_url(sheet_url)
    pubhtml = fetch_text(pubhtml_url)
    tabs = extract_tab_gids(pubhtml)

    required_tabs = ("Campaign", "Contacts", "Settings")
    resolved_required = {name: _resolve_tab_name(tabs, name) for name in required_tabs}
    missing = [name for name, resolved in resolved_required.items() if resolved is None]
    if missing:
        raise Fail(
            f"published spreadsheet is missing expected tab(s): {', '.join(missing)}",
            category=PERMANENT,
            code="MISSING_SHEET_TABS",
        )

    def fetch_tab(tab_name: str) -> list[dict[str, str]]:
        gid = tabs[tab_name]
        csv_url = f"{pub_base_url}?gid={gid}&single=true&output=csv"
        return parse_csv_rows(fetch_text(csv_url))

    campaign = parse_campaign(fetch_tab(resolved_required["Campaign"] or "Campaign"), campaign_id=campaign_id)
    contacts = parse_contacts(fetch_tab(resolved_required["Contacts"] or "Contacts"))
    settings = parse_settings(fetch_tab(resolved_required["Settings"] or "Settings"))
    senders = _extract_senders(tabs, fetch_tab)

    return SheetData(
        sheet_url=pubhtml_url,
        campaign=campaign,
        contacts=contacts,
        settings=settings,
        senders=senders,
    )
