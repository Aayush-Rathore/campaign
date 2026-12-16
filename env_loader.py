"""Zero-dependency .env loader for local and Dagflows node execution."""

from __future__ import annotations

import os
from pathlib import Path
import re

_ENV_KEY_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
_DEFAULT_ENV_PATH = Path(__file__).resolve().parent / ".env"
_ENV_LOADED = False


def _parse_quoted_value(raw: str, quote: str) -> str:
    chars: list[str] = []
    idx = 1
    length = len(raw)
    escapes = {"n": "\n", "r": "\r", "t": "\t", "\\": "\\", '"': '"', "'": "'"}

    while idx < length:
        ch = raw[idx]
        if quote == '"' and ch == "\\" and idx + 1 < length:
            nxt = raw[idx + 1]
            chars.append(escapes.get(nxt, "\\" + nxt))
            idx += 2
            continue
        if ch == quote:
            return "".join(chars)
        chars.append(ch)
        idx += 1

    return "".join(chars)


def _parse_env_value(raw: str) -> str:
    trimmed = raw.lstrip()
    if not trimmed:
        return ""
    if trimmed[0] in ('"', "'"):
        return _parse_quoted_value(trimmed, trimmed[0])
    # Strip inline comments only when preceded by whitespace (keeps URL fragments intact).
    without_comment = re.split(r"\s+#", trimmed, maxsplit=1)[0]
    return without_comment.strip()


def parse_env_text(text: str) -> dict[str, str]:
    """Parse KEY=VALUE pairs from .env file content."""
    parsed: dict[str, str] = {}
    for raw_line in text.splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#"):
            continue
        if line.startswith("export ") or line.startswith("export\t"):
            line = line[6:].lstrip()
        if "=" not in line:
            continue
        raw_key, _, raw_val = line.partition("=")
        key = raw_key.strip()
        if not _ENV_KEY_RE.fullmatch(key):
            continue
        parsed[key] = _parse_env_value(raw_val)
    return parsed


def load_env(path: str | Path | None = None, *, override: bool = False) -> dict[str, str]:
    """Load variables from .env into os.environ without overwriting existing keys by default."""
    if path is not None:
        target = Path(path)
    elif _DEFAULT_ENV_PATH.is_file():
        target = _DEFAULT_ENV_PATH
    else:
        cwd_env = Path.cwd() / ".env"
        target = cwd_env if cwd_env.is_file() else _DEFAULT_ENV_PATH

    if not target.is_file():
        return {}

    values = parse_env_text(target.read_text(encoding="utf-8"))
    for key, value in values.items():
        if override:
            os.environ[key] = value
        else:
            os.environ.setdefault(key, value)
    return values


def load_env_once() -> None:
    """Load the project .env file once per interpreter process."""
    global _ENV_LOADED
    if _ENV_LOADED:
        return
    _ENV_LOADED = True
    load_env()
