"""Shared contract for tracing and setting aside results around a suspected Worker incident.

Pure values only: storage, configuration and transport stay in their own modules. Rejections carry
fixed text, so no caller input or stored value reaches an error message.
"""

from __future__ import annotations

import base64
import calendar
import json
import re
from collections.abc import Mapping, Sequence
from datetime import datetime, timedelta
from typing import Any, Final, Literal, get_args

# Pydantic builds tool schemas from these types and rejects typing.TypedDict before Python 3.12.
from typing_extensions import TypedDict

from ._retention_policy import valid_completed_retention
from ._task_outcome import RESULT_STATES, TerminalOutcome
from ._wire_rules import IDENTIFIER, valid_text
from .errors import PublicBridgeError


MAX_GENERATION: Final = 2**53 - 1
DEFAULT_PAGE_LIMIT: Final = 50
MAX_PAGE_LIMIT: Final = 100
_MAX_CURSOR = 2048
_TASK_ID_LIMIT = 512

INVALID_INCIDENT_WINDOW: Final = "INVALID_INCIDENT_WINDOW"
INVALID_INCIDENT_PAGE: Final = "INVALID_INCIDENT_PAGE"
INVALID_REVIEW_REQUEST: Final = "INVALID_REVIEW_REQUEST"
UNKNOWN_RESULT: Final = "UNKNOWN_RESULT"
RESULT_NOT_READY: Final = "RESULT_NOT_READY"
RESULT_EXPIRED: Final = "RESULT_EXPIRED"
REVIEW_CONFLICT: Final = "REVIEW_CONFLICT"
REVIEW_LIMIT: Final = "REVIEW_LIMIT"
REVIEW_CLIENT_REQUIRED: Final = "REVIEW_CLIENT_REQUIRED"
REVIEW_UNAVAILABLE: Final = "REVIEW_UNAVAILABLE"

# HTTP status and constant message for every rejection this feature can make.
INCIDENT_ERRORS: Final[dict[str, tuple[int, str]]] = {
    INVALID_INCIDENT_WINDOW: (400, "Use a past UTC window with an exclusive end."),
    INVALID_INCIDENT_PAGE: (400, "Invalid page limit or cursor."),
    INVALID_REVIEW_REQUEST: (400, "Invalid result review request."),
    # A task of another owner is reported exactly like one that never existed.
    UNKNOWN_RESULT: (404, "Unknown task."),
    RESULT_NOT_READY: (409, "Task has no terminal result."),
    RESULT_EXPIRED: (410, "Task result has expired."),
    REVIEW_CONFLICT: (409, "Review state changed. Read status before retrying."),
    REVIEW_LIMIT: (409, "Review generation limit reached."),
    REVIEW_CLIENT_REQUIRED: (409, "Use a review-capable Dispatcher to read this batch."),
    # Raised by the node itself when its Hub does not know these routes.
    REVIEW_UNAVAILABLE: (404, "Result review is unavailable at this Hub."),
}

RESULT_CURSOR: Final = 1
AUDIT_CURSOR: Final = "audit1"
CursorKind = Literal[1, "audit1"]

_EPOCH = re.compile(r"[0-9a-f]{32}")
_UTC = re.compile(r"([0-9]{4})-([0-9]{2})-([0-9]{2})T([0-9]{2}):([0-9]{2}):([0-9]{2})Z")
_UNIX_EPOCH = datetime(1970, 1, 1)

AuditKind = Literal[
    "claim_granted", "subscription_added", "subscription_renewed", "subscription_rotated",
    "subscription_removed", "worker_suspended", "worker_resumed",
]
AuditReason = Literal["before_tracking", "restored_history", "age_limit", "row_loss"]


ResultReason = Literal["before_tracking", "restored_history", "unknown_submission_time", "result_expired"]


class Review(TypedDict):
    """An owner's set-aside mark. Neither value says whether the answer or its evidence is true."""

    flagged: bool
    generation: int
    epoch: str


class ReviewReceipt(TypedDict):
    task_id: str
    review: Review


class FoundResult(TypedDict):
    batch_id: str
    task_id: str
    worker: str
    state: TerminalOutcome
    submitted_at: str
    review: Review


class ResultCoverage(TypedDict):
    complete: bool
    reasons: list[ResultReason]
    completed_retention_seconds: int | None


class ResultPage(TypedDict):
    worker: str
    from_utc: str
    until_utc: str
    results: list[FoundResult]
    coverage: ResultCoverage
    next_cursor: str | None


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


def is_count(value: object) -> bool:
    """Accept the nonnegative integers every JSON reader keeps exact, and no booleans."""
    return type(value) is int and 0 <= value <= MAX_GENERATION


def is_epoch(value: object) -> bool:
    return isinstance(value, str) and _EPOCH.fullmatch(value) is not None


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
            and (is_count(key) and key > 0 if kind == AUDIT_CURSOR else isinstance(key, str))
            # Rebuilding it also proves the kind, epoch, filter, arity and canonical encoding.
            and is_count(ts) and encode_cursor(kind, epoch, worker, lo, hi, ts, key) == token
        )
    except (ValueError, TypeError, RecursionError):
        valid = False
    if not valid:
        raise incident_error(INVALID_INCIDENT_PAGE)
    return ts, key


def review_value(epoch: str, generation: int) -> Review:
    return {"flagged": generation % 2 == 1, "generation": generation, "epoch": epoch}


def validate_review_request(
    task_id: object, *, flagged: object, expected_generation: object, expected_epoch: object,
) -> None:
    if not (
        valid_text(task_id, limit=_TASK_ID_LIMIT) and type(flagged) is bool
        and is_count(expected_generation) and is_epoch(expected_epoch)
    ):
        raise incident_error(INVALID_REVIEW_REQUEST)


def validate_review(value: Any) -> Review:
    if not (
        isinstance(value, dict) and set(value) == {"flagged", "generation", "epoch"}
        and type(value["flagged"]) is bool and is_count(value["generation"]) and is_epoch(value["epoch"])
        and value == review_value(value["epoch"], value["generation"])
    ):
        raise ValueError("Invalid result review.")
    return value


def validate_review_receipt(
    document: Any, task_id: str, desired: bool, expected_generation: int, epoch: str,
) -> ReviewReceipt:
    if not isinstance(document, dict) or set(document) != {"task_id", "review"} or document["task_id"] != task_id:
        raise ValueError("Invalid review receipt.")
    review = validate_review(document["review"])
    if (
        review["epoch"] != epoch or review["flagged"] != desired
        or review["generation"] not in (expected_generation, expected_generation + 1)
    ):
        raise ValueError("Invalid review receipt.")
    return document


def _coverage_value(reasons: Sequence[ResultReason], retention: int | None) -> ResultCoverage:
    """Put the reasons in their published order. A window without a reason is complete."""
    ordered = [reason for reason in get_args(ResultReason) if reason in reasons]
    return {"complete": not ordered, "reasons": ordered, "completed_retention_seconds": retention}


def _result_position(row: FoundResult) -> tuple[int, str]:
    """Where a published row stands in its page order, and what a cursor names it by."""
    return _parse_utc(row["submitted_at"]), row["task_id"]


def build_result_page(
    worker: str, window: tuple[int, int], epoch: str, rows: Sequence[Mapping[str, Any]], *,
    limit: int, coverage_facts: Mapping[ResultReason, bool], completed_retention_seconds: int | None,
) -> ResultPage:
    """Publish the rows of one owner's query, which holds one more than the limit if another page follows.

    The query orders the rows and decides which facts hold. validate_result_page checks the page
    at a remote node without relying on this function having built it.
    """
    lo, hi = window
    results: list[FoundResult] = [{
        "batch_id": row["batch_id"], "task_id": row["task_id"], "worker": row["worker"],
        "state": row["state"], "submitted_at": format_utc(row["terminal_at"]),
        "review": review_value(epoch, row["review_generation"]),
    } for row in rows[:limit]]
    return {
        "worker": worker, "from_utc": format_utc(lo), "until_utc": format_utc(hi), "results": results,
        "coverage": _coverage_value(
            [reason for reason, holds in coverage_facts.items() if holds], completed_retention_seconds,
        ),
        "next_cursor": None if len(rows) <= limit else encode_cursor(
            RESULT_CURSOR, epoch, worker, lo, hi, *_result_position(results[-1]),
        ),
    }


def _validate_coverage(coverage: Any) -> None:
    if not isinstance(coverage, dict) or set(coverage) != ResultCoverage.__required_keys__:
        raise ValueError("Invalid result page.")
    reasons, retention = coverage["reasons"], coverage["completed_retention_seconds"]
    if not isinstance(reasons, list) or not valid_completed_retention(retention):
        raise ValueError("Invalid result page.")
    expected = _coverage_value(reasons, retention)
    if reasons != expected["reasons"] or coverage["complete"] is not expected["complete"]:
        raise ValueError("Invalid result page.")


def validate_result_page(
    document: Any, worker: str, start: str, until: str, limit: int, cursor: str | None,
) -> ResultPage:
    """Check a page that crossed the network against the request it has to answer."""
    invalid = ValueError("Invalid result page.")
    if (
        not isinstance(document, dict)
        or set(document) != ResultPage.__required_keys__
        or (document["worker"], document["from_utc"], document["until_utc"]) != (worker, start, until)
        or not isinstance(document["results"], list) or len(document["results"]) > limit
    ):
        raise invalid
    lo, hi = parse_window(start, until)
    _validate_coverage(document["coverage"])
    epoch, last = None, None
    seen: set[str] = set()
    for row in document["results"]:
        if (
            not isinstance(row, dict) or set(row) != FoundResult.__required_keys__
            or not isinstance(row["batch_id"], str) or not IDENTIFIER.fullmatch(row["batch_id"])
            or not valid_text(row["task_id"], limit=_TASK_ID_LIMIT) or row["worker"] != worker
            or not isinstance(row["state"], str) or row["state"] not in RESULT_STATES
        ):
            raise invalid
        position = _result_position(row)
        review = validate_review(row["review"])
        if epoch is None:
            epoch = review["epoch"]
            if cursor is not None:
                last = decode_cursor(cursor, RESULT_CURSOR, epoch, worker, lo, hi)
                # A submission time never changes, so the anchor cannot come back at a later one.
                seen.add(last[1])
        if (
            not lo <= position[0] < hi or last is not None and position <= last
            or review["epoch"] != epoch or row["task_id"] in seen
        ):
            raise invalid
        seen.add(row["task_id"])
        last = position
    following = document["next_cursor"]
    if following is not None and (
        not isinstance(following, str) or len(document["results"]) != limit
        or decode_cursor(following, RESULT_CURSOR, epoch, worker, lo, hi) != last
    ):
        raise invalid
    return document
