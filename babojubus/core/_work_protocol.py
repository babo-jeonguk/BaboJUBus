"""Shared Hub work v1 wire contract: fixed paths, request fields and receipts.

This module handles JSON values and review-header values only. Authentication,
transport, local credentials, storage and worker registration remain in their
adapters.
"""

from __future__ import annotations

from typing import Any, Final, Literal

# Pydantic builds tool schemas from these types and rejects typing.TypedDict before Python 3.12.
from typing_extensions import TypedDict

from ._wire_rules import IDENTIFIER, NOTIFICATION_STATES, valid_display_name, valid_notice_detail, valid_text
from .errors import PublicBridgeError, RemoteOutcomeUnknown


WORK_PATHS: Final[dict[str, str]] = {
    "profiles": "/hub/v1/work/profiles",
    "resolve_worker": "/hub/v1/work/resolve-worker",
    "list_workers": "/hub/v1/work/list-workers",
    "submit": "/hub/v1/work/submit",
    "status": "/hub/v1/work/status",
    "ring": "/hub/v1/work/ring",
    "instruction": "/hub/v1/work/instruction",
    "reassign": "/hub/v1/work/reassign",
    "find_results": "/hub/v1/work/find-results",
    "set_result_review": "/hub/v1/work/set-result-review",
}

# Status alone negotiates: a node that sends this header gets review fields and the same header back.
REVIEW_HEADER: Final = "BB-Result-Review"
REVIEW_VERSION: Final = "1"
# A legacy document is the exact v1 shape without review fields; a modern one always carries them.
StatusRepresentation = Literal["legacy", "modern"]

WORK_BODY_KEYS: Final[dict[str, frozenset[str]]] = {
    "profiles": frozenset(),
    "resolve_worker": frozenset(),
    "list_workers": frozenset(),
    "submit": frozenset({"batch_id", "worker", "channel", "tasks"}),
    "status": frozenset({"batch_id"}),
    "ring": frozenset({"batch_id", "worker", "request_id", "channel"}),
    "instruction": frozenset({"task_id", "request_id", "instruction"}),
    "reassign": frozenset({"task_id", "request_id", "worker"}),
    "find_results": frozenset({"worker", "from_utc", "until_utc", "limit", "cursor"}),
    "set_result_review": frozenset({"task_id", "flagged", "expected_generation", "expected_epoch"}),
}


class RegisteredWorker(TypedDict):
    """What a Dispatcher may learn about one registration. Contacts, credentials and work stay out."""

    worker_id: str
    display_name: str | None
    suspended: bool


class WorkerDirectoryReply(TypedDict):
    workers: list[RegisteredWorker]


_RECEIPT_KEYS = frozenset({"id", "state", "detail"})
_MUTATION_OPERATIONS = frozenset({"submit", "ring", "instruction", "reassign"})
# These lookups change nothing, so a lost answer never leaves an uncertain write.
# Status is not listed although it changes nothing: its lost answer is reported as unknown.
_LOOKUP_OPERATIONS = frozenset({"profiles", "resolve_worker", "list_workers", "find_results"})


def check_fields(operation: str, document: Any, *, enveloped: bool) -> None:
    """Require the exact v1 request field set for one operation.

    Caller bodies never carry a destination. The actual request envelope has
    exactly one destination beside the operation's body fields.
    """
    if operation not in WORK_BODY_KEYS:
        raise ValueError("Unknown work operation.")
    if not isinstance(document, dict):
        raise ValueError("Invalid work request document.")
    expected = set(WORK_BODY_KEYS[operation])
    if enveloped:
        expected.add("destination")
    if set(document) != expected:
        raise ValueError("Invalid work request fields.")


def _safe_label(value: Any) -> str:
    if (
        isinstance(value, str) and 1 <= len(value) <= 128
        and not any(ord(char) < 32 or ord(char) == 127 for char in value)
    ):
        return value
    return "the original request"


def _guidance_for(operation: str, body: dict[str, Any]) -> str:
    if operation == "profiles":
        return "Could not read Hub profiles. Retry the profile lookup."
    if operation == "resolve_worker":
        return "Could not read the Worker selection from the Hub. Retry the lookup or pass an explicit Worker ID."
    if operation == "list_workers":
        return "Could not read the Worker directory from the Hub. Retry the lookup."
    if operation == "find_results":
        return "Could not read results from the Hub. Retry the same lookup."
    if operation == "set_result_review":
        return (
            "Outcome is unknown for this result review. Read status at the same destination. "
            "Retry only the same task, desired state, epoch and generation."
        )
    if operation == "submit":
        return (
            f"Outcome is unknown for batch {_safe_label(body.get('batch_id'))} "
            f"to Worker {_safe_label(body.get('worker'))}: the Hub may have accepted it. "
            "Check status for this batch first. To retry, repeat the identical submission with the same batch ID "
            "and this explicit Worker ID; do not create a new batch ID."
        )
    if operation == "ring":
        return (
            f"Outcome is unknown for reminder request {_safe_label(body.get('request_id'))}: "
            "check batch status or retry the identical ring request with the same request_id."
        )
    if operation in ("instruction", "reassign"):
        return (
            f"Outcome is unknown for change request {_safe_label(body.get('request_id'))}: "
            "check batch status or retry the identical request with the same request_id."
        )
    return "Status outcome is unknown; retry status, which does not change work."


def missing_reply_error(operation: str, body: dict[str, Any]) -> PublicBridgeError:
    """Describe a request that got no usable answer, with the safe way to retry it.

    The Hub may have committed anything but a lookup.
    """
    guidance = _guidance_for(operation, body)
    if operation in _LOOKUP_OPERATIONS:
        return PublicBridgeError("REMOTE_UNAVAILABLE", guidance)
    return RemoteOutcomeUnknown(guidance, worker=body["worker"] if operation == "submit" else None)


def announced_status_representation(values: list[str]) -> StatusRepresentation | None:
    """Read all review-header values: absent is legacy, one supported version is modern, anything else is invalid."""
    if not values:
        return "legacy"
    if values == [REVIEW_VERSION]:
        return "modern"
    return None


def document_status_representation(document: dict[str, Any]) -> StatusRepresentation:
    """Name the schema the status document claims, without validating its fields."""
    return "modern" if "review_support" in document else "legacy"


def sole_worker_reply(worker: str) -> dict[str, str]:
    return {"worker": worker, "reason": "sole_registered"}


def decode_sole_worker_reply(document: dict[str, Any]) -> str:
    """Return the only registered Worker ID. The Hub can give no other reason for its choice."""
    worker = document.get("worker")
    if not isinstance(worker, str) or not IDENTIFIER.fullmatch(worker) or document != sole_worker_reply(worker):
        raise ValueError("Invalid Worker selection response.")
    return worker


def decode_worker_directory_reply(document: Any) -> WorkerDirectoryReply:
    """Copy a complete directory. One unexpected field, value or repeated ID rejects all of it."""
    rows = document.get("workers") if isinstance(document, dict) and set(document) == {"workers"} else None
    if not isinstance(rows, list) or not rows:
        raise ValueError("Invalid Worker directory response.")
    workers: list[RegisteredWorker] = []
    for row in rows:
        if (
            not isinstance(row, dict) or set(row) != RegisteredWorker.__required_keys__
            or not isinstance(row["worker_id"], str) or not IDENTIFIER.fullmatch(row["worker_id"])
            or not valid_display_name(row["display_name"]) or type(row["suspended"]) is not bool
            # The Hub sorts by ID, so this also finds a repeated one.
            or workers and row["worker_id"] <= workers[-1]["worker_id"]
        ):
            raise ValueError("Invalid Worker directory response.")
        workers.append({key: row[key] for key in ("worker_id", "display_name", "suspended")})
    return {"workers": workers}


def valid_receipt(value: Any) -> bool:
    if not isinstance(value, dict) or set(value) != _RECEIPT_KEYS:
        return False
    return (
        valid_text(value.get("id"))
        and value.get("state") in NOTIFICATION_STATES
        and valid_notice_detail(value["detail"])
    )


def _receipt_copy(value: Any) -> dict[str, Any]:
    if not valid_receipt(value):
        raise ValueError("Invalid delivery receipt.")
    return {"id": value["id"], "state": value["state"], "detail": value["detail"]}


def submission_reply(batch_id: str, notification: dict[str, Any]) -> dict[str, Any]:
    return {"batch_id": batch_id, "notification": notification}


def change_reply(notifications: list[dict[str, Any]]) -> dict[str, Any]:
    return {"notifications": list(notifications)}


def _decode_change_reply(document: Any, *, counts: tuple[int, ...]) -> dict[str, Any]:
    if not isinstance(document, dict) or set(document) != {"notifications"}:
        raise ValueError("Invalid change response.")
    values = document["notifications"]
    if not isinstance(values, list) or len(values) not in counts:
        raise ValueError("Invalid change response.")
    receipts = [_receipt_copy(value) for value in values]
    if len({receipt["id"] for receipt in receipts}) != len(receipts):
        raise ValueError("Invalid change response.")
    return change_reply(receipts)


def decode_mutation_reply(
    operation: str, document: Any, *, batch_id: str | None = None,
) -> dict[str, Any]:
    """Validate one successful mutation response and return its public shape."""
    if operation not in _MUTATION_OPERATIONS:
        raise ValueError("Unknown mutation operation.")
    if operation == "submit":
        if (
            not isinstance(document, dict)
            or set(document) != {"batch_id", "notification"}
            or not isinstance(batch_id, str)
            or document["batch_id"] != batch_id
        ):
            raise ValueError("Invalid submission response.")
        notification = _receipt_copy(document["notification"])
        return submission_reply(batch_id, notification)
    if operation == "ring":
        return _receipt_copy(document)
    if operation == "instruction":
        return _decode_change_reply(document, counts=(1,))
    return _decode_change_reply(document, counts=(1, 2))
