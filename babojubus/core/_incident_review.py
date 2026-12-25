"""Shared contract for tracing and setting aside results around a suspected Worker incident.

Pure values only: storage, configuration and transport stay in their own modules. Rejections carry
fixed text, so no caller input or stored value reaches an error message.
"""

from __future__ import annotations

import base64
import calendar
import json
import re
from datetime import datetime, timedelta
from typing import Any, Final, Literal, TypedDict

from .errors import PublicBridgeError


MAX_GENERATION: Final = 2**53 - 1
DEFAULT_PAGE_LIMIT: Final = 50
MAX_PAGE_LIMIT: Final = 100
_MAX_CURSOR = 2048

INVALID_INCIDENT_WINDOW: Final = "INVALID_INCIDENT_WINDOW"
INVALID_INCIDENT_PAGE: Final = "INVALID_INCIDENT_PAGE"

# HTTP status and constant message for every rejection this feature can make.
INCIDENT_ERRORS: Final[dict[str, tuple[int, str]]] = {
    INVALID_INCIDENT_WINDOW: (400, "Use a past UTC window with an exclusive end."),
    INVALID_INCIDENT_PAGE: (400, "Invalid page limit or cursor."),
}

RESULT_CURSOR: Final = 1
AUDIT_CURSOR: Final = "audit1"
CursorKind = Literal[1, "audit1"]

_UTC = re.compile(r"([0-9]{4})-([0-9]{2})-([0-9]{2})T([0-9]{2}):([0-9]{2}):([0-9]{2})Z")
_UNIX_EPOCH = datetime(1970, 1, 1)

AuditKind = Literal[
    "claim_granted", "subscription_added", "subscription_renewed", "subscription_rotated",
    "subscription_removed", "worker_suspended", "worker_resumed",
]
AuditReason = Literal["before_tracking", "restored_history", "age_limit", "row_loss"]


class AuditEvent(TypedDict):
    sequence: int
    at: str
    kind: AuditKind
    worker: str
    subject: str | None
    expires_at: str | None


class AuditCoverage(TypedDict):
    complete: bool
    reasons: list[AuditReason]
    age_seconds: int
    max_rows: int


class AuditPage(TypedDict):
    worker: str
    from_utc: str
    until_utc: str
    events: list[AuditEvent]
    coverage: AuditCoverage
    next_cursor: str | None


def incident_error(code: str) -> PublicBridgeError:
    return PublicBridgeError(code, INCIDENT_ERRORS[code][1])


def is_second(value: object) -> bool:
    return type(value) is int and 0 <= value <= MAX_GENERATION


def _parse_utc(value: object) -> int:
    match = _UTC.fullmatch(value) if isinstance(value, str) else None
    if match is None:
        raise ValueError("Invalid UTC time.")
    moment = datetime(*(int(part) for part in match.groups()))
    if moment < _UNIX_EPOCH:
        raise ValueError("Invalid UTC time.")
    return calendar.timegm(moment.timetuple())


def format_utc(second: int) -> str:
    return (_UNIX_EPOCH + timedelta(seconds=second)).isoformat() + "Z"


def parse_window(start: str, end: str) -> tuple[int, int]:
    """Parse a half-open window. Only the store that holds the records can tell whether it has closed."""
    try:
        window = _parse_utc(start), _parse_utc(end)
    except ValueError:
        raise incident_error(INVALID_INCIDENT_WINDOW) from None
    if window[0] >= window[1]:
        raise incident_error(INVALID_INCIDENT_WINDOW)
    return window


def validate_page_args(limit: object, cursor: object) -> None:
    if type(limit) is not int or not 1 <= limit <= MAX_PAGE_LIMIT or not (
        cursor is None or isinstance(cursor, str) and cursor.isascii() and 1 <= len(cursor) <= _MAX_CURSOR
    ):
        raise incident_error(INVALID_INCIDENT_PAGE)


def encode_cursor(kind: CursorKind, epoch: str, worker: str, lo: int, hi: int, ts: int, key: str | int) -> str:
    """Name the last returned row. A cursor carries no authority and no snapshot."""
    anchor = json.dumps([kind, epoch, worker, lo, hi, ts, key], ensure_ascii=False, separators=(",", ":"))
    return base64.urlsafe_b64encode(anchor.encode("utf-8")).rstrip(b"=").decode("ascii")


def decode_cursor(
    token: str, kind: CursorKind, epoch: str, worker: str, lo: int, hi: int,
) -> tuple[int, str | int]:
    try:
        anchor: Any = json.loads(base64.urlsafe_b64decode(token + "=" * (-len(token) % 4)))
        *_, ts, key = anchor
        valid = (
            lo <= ts < hi
            and (is_second(key) if kind == AUDIT_CURSOR else isinstance(key, str))
            # Rebuilding it also proves the kind, epoch, filter, arity and canonical encoding.
            and is_second(ts) and encode_cursor(kind, epoch, worker, lo, hi, ts, key) == token
        )
    except (ValueError, TypeError, RecursionError):
        valid = False
    if not valid:
        raise incident_error(INVALID_INCIDENT_PAGE)
    return ts, key
