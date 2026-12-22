"""Credential redaction for connection strings, logs, diagnostics, and reports.

No secret (URI password, Oracle EZConnect password, ODBC ``Pwd=``, libpq ``password=``,
bearer token, or API key) may ever be emitted in logs, error messages, or exports.
"""

from __future__ import annotations

import re
from typing import Final

_MASK: Final = "***"
_SECRET_NAMES: Final = "password|passwd|pwd|passphrase|secret|token|credential|(?:api|access|private)[_-]?key"  # noqa: S105
_SECRET_KEY_RE: Final = re.compile(_SECRET_NAMES, re.IGNORECASE)

_KNOWN_TOKENS: Final[tuple[tuple[re.Pattern[str], str], ...]] = (
    (re.compile(r"\b(?:AKIA|ASIA)[A-Z0-9]{16}\b"), _MASK),
    (re.compile(r"\bgh[pousr]_[A-Za-z0-9]{30,}\b"), _MASK),
    (re.compile(r"\bxox[abposr]-[A-Za-z0-9\-]{10,}\b"), _MASK),
)

# In messages a password may hold any character, also "@" and "/": everything up to the last "@" goes.
_PATTERNS: Final[tuple[tuple[re.Pattern[str], str], ...]] = (
    # scheme://user:password@host -> scheme://***@host
    (re.compile(r"(?P<scheme>[a-zA-Z][\w+.\-]*://)[^\s/:@]*:\S*@"), rf"\g<scheme>{_MASK}@"),
    # Oracle user/password@host -> user/***@host
    (re.compile(r"(?P<user>\b[A-Za-z0-9_$.#]+)/(?!\*\*\*@)[^\s/]\S*@(?=[A-Za-z0-9_.\-\[(])"), rf"\g<user>/{_MASK}@"),
    # ODBC: the value runs to the semicolon, spaces included
    (re.compile(r"(?i)(?P<key>\b(?:password|pwd)\s*=\s*)(?![{'\"])[^;\n'\"]*(?=;)"), rf"\g<key>{_MASK}"),
    # key=value secrets (ODBC, libpq, JDBC, TNS wallet, env files), the value quoted or not
    (
        re.compile(
            rf"(?i)(?P<key>[\w.\-]*(?:{_SECRET_NAMES})[\w.\-]*[\"']?\s*[=:]\s*)"
            r"(?:'[^']*'|\"[^\"]*\"|\{[^}]*\}|(?!\*\*\*)[^\s;&,'\"]+)"
        ),
        rf"\g<key>{_MASK}",
    ),
    # Authorization headers
    (re.compile(r"(?i)(?P<p>\b(?:bearer|basic)\s+)[A-Za-z0-9._~+/=\-]{8,}"), rf"\g<p>{_MASK}"),
    *_KNOWN_TOKENS,
)

# In SQL only what is a secret beyond doubt: ``WHERE token = 'x'`` is a query, not a credential.
_SQL_PATTERNS: Final[tuple[tuple[re.Pattern[str], str], ...]] = (
    (re.compile(r"(?P<scheme>[a-zA-Z][\w+.\-]*://)[^\s/:@'\"]*:[^\s'\"]*@"), rf"\g<scheme>{_MASK}@"),
    (
        re.compile(rf"(?i)(?P<key>(?P<q>['\"])[\w.\-]*(?:{_SECRET_NAMES})[\w.\-]*(?P=q)\s*=\s*)'(?:[^']|'')*'"),
        rf"\g<key>'{_MASK}'",
    ),
    *_KNOWN_TOKENS,
)


def redact(text: str) -> str:
    """Return ``text`` with credentials and tokens replaced by ``***``."""
    for pattern, replacement in _PATTERNS:
        text = pattern.sub(replacement, text)
    return text


def redact_sql(text: str) -> str:
    """Return SQL or a location with the credentials in it replaced: in URLs and in table properties."""
    for pattern, replacement in _SQL_PATTERNS:
        text = pattern.sub(replacement, text)
    return text


def redact_property(key: str, value: str) -> str:
    """Return the value of a table property, or ``***`` where its key says it is a secret."""
    return _MASK if value and _SECRET_KEY_RE.search(key) else redact_sql(value)


def safe_error_message(error: BaseException) -> str:
    """Format an exception message safely with all secrets redacted."""
    return redact(str(error))
