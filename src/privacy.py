"""PII handling applied before data leaves the restricted raw zone.

- Emails are replaced by salted SHA-256 hashes: the same person maps to the same hash
  (so joins and counts still work) but the hash cannot be reversed with a lookup table
  without the salt, which lives only in .env / GitHub Secrets.
- Free text (campaign briefs) has emails redacted before chunking.
"""
from __future__ import annotations

import hashlib
import hmac
import os
import re

EMAIL_RE = re.compile(r"[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}")


class MissingSaltError(RuntimeError):
    pass


def get_salt() -> str:
    salt = os.getenv("PII_HASH_SALT", "")
    if len(salt) < 16:
        raise MissingSaltError("PII_HASH_SALT is unset or shorter than 16 characters (see .env.example)")
    return salt


def hash_value(value: str | None, salt: str) -> str | None:
    """HMAC-SHA256 of the normalized value (trimmed, lowercased). None stays None."""
    if value is None:
        return None
    if not salt:
        raise MissingSaltError("refusing to hash PII without a salt")
    normalized = str(value).strip().lower()
    return hmac.new(salt.encode(), normalized.encode(), hashlib.sha256).hexdigest()


def hash_columns(row: dict, columns: list[str], salt: str) -> dict:
    """Return a copy with each PII column replaced by <column>_sha256."""
    out = dict(row)
    for col in columns:
        if col in out:
            out[f"{col}_sha256"] = hash_value(out.pop(col), salt)
    return out


def redact_text(text: str, patterns: list[dict] | None = None) -> tuple[str, dict[str, int]]:
    """Apply contract redaction patterns; return (clean_text, {code: matches})."""
    patterns = patterns or [{"code": "EMBEDDED_EMAIL", "regex": EMAIL_RE.pattern, "replacement": "[REDACTED_EMAIL]"}]
    counts = {}
    for p in patterns:
        text, n = re.subn(p["regex"], p["replacement"], text)
        counts[p["code"]] = n
    return text, counts
