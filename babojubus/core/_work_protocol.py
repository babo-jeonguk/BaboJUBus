"""Shared Hub work v1 wire contract: paths, request fields, replies and what each failed answer means.

This module handles JSON values, header values and received bytes only. Authentication,
transport, local credentials, storage and worker registration remain in their
adapters.
"""

from __future__ import annotations

from collections.abc import Callable
from typing import Any, Final

# Pydantic builds tool schemas from these types and rejects typing.TypedDict before Python 3.12.
from typing_extensions import TypedDict

from ._encoding import MAX_WORK_ERROR_BYTES, MAX_WORK_RESPONSE_BYTES, load_unique_json
from ._hub_status import (
    REVIEW_HEADER,
    REVIEW_VERSION,
    announced_status_representation,
    decode_status_reply,
    document_status_representation,
)
from ._incident_review import (
    INCIDENT_ERRORS,
    REVIEW_UNAVAILABLE,
    incident_error,
    validate_result_page,
    validate_review_receipt,
)
from ._profile_contract import MAX_PROFILES_BYTES
from ._wire_rules import IDENTIFIER, NOTIFICATION_STATES, valid_display_name, valid_notice_detail, valid_text
from .errors import PublicBridgeError, RemoteOutcomeUnknown


# Sends one operation with its body and returns the decoded, still unchecked reply document.
RawWorkCall = Callable[[str, dict[str, Any]], dict[str, Any]]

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

_WORK_BODY_KEYS: Final[dict[str, frozenset[str]]] = {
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
# None of these requests a write that must be reconciled before it is repeated.
# Status may still requeue expired claims.
_LOOKUP_OPERATIONS = frozenset({"profiles", "resolve_worker", "list_workers", "status", "find_results"})
# A malformed answer to these is reported as a Hub error. To any other operation it counts as a missing answer.
_MALFORMED_REPLIES = {
    "resolve_worker": "Hub returned an invalid Worker selection.",
    "list_workers": "Hub returned an invalid Worker directory.",
    "status": "Hub returned an invalid status response.",
    "find_results": "Hub returned an invalid result page.",
}
# The Hub's refusals that a Dispatcher repeats, each with its own fixed text and never the received one.
_CLIENT_REJECTIONS = {
    "BATCH_CONFLICT": "This batch ID was already used for a different submission.",
    "BATCH_EXPIRED": "This batch has expired.",
    "UNKNOWN_BATCH": "Unknown batch.",
    "UNKNOWN_WORKER": "Unknown worker.",
    "WORKER_SUSPENDED": "Worker access is suspended.",
    "WORKER_REQUIRED": "Several Workers are registered on the Hub; pass the exact ID of one or set remote.default_worker.",
    "REQUEST_CONFLICT": "This request ID was already used for a different request.",
    "REQUEST_EXPIRED": "This request has expired.",
    "TASK_UNAVAILABLE": "Expected an active task.",
    "NO_ACTIVE_TASKS": "No active tasks in this batch for the specified worker.",
    "REQUEST_REJECTED": "Hub rejected the request.",
    "INVALID_TASK": "Hub rejected an invalid task payload.",
    **{code: message for code, (_status, message) in INCIDENT_ERRORS.items()},
}


def check_fields(operation: str, document: Any, *, enveloped: bool) -> None:
    """Require the exact v1 request field set for one operation.

    Caller bodies never carry a destination. The actual request envelope has
    exactly one destination beside the operation's body fields.
    """
    if operation not in _WORK_BODY_KEYS:
        raise ValueError("Unknown work operation.")
    if not isinstance(document, dict):
        raise ValueError("Invalid work request document.")
    expected = set(_WORK_BODY_KEYS[operation])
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
    if operation == "status":
        return "Could not read the batch status from the Hub. Retry the same lookup."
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
    raise ValueError("Unknown work operation.")


def request_metadata(operation: str) -> tuple[str, dict[str, str]]:
    """Return the path of an operation and the headers it negotiates with."""
    if operation not in WORK_PATHS:
        raise PublicBridgeError("REMOTE_BODY_INVALID", "Remote work operation is invalid.")
    return WORK_PATHS[operation], {REVIEW_HEADER: REVIEW_VERSION} if operation == "status" else {}


def missing_reply_error(operation: str, body: dict[str, Any]) -> PublicBridgeError:
    """Describe a request that got no usable answer, with the safe way to retry it.

    The Hub may have committed anything but a lookup.
    """
    guidance = _guidance_for(operation, body)
    if operation in _LOOKUP_OPERATIONS:
        return PublicBridgeError("REMOTE_UNAVAILABLE", guidance)
    return RemoteOutcomeUnknown(guidance, worker=body["worker"] if operation == "submit" else None)


def _error_code(read_body: Callable[[int], bytes]) -> Any:
    try:
        document = load_unique_json(read_body(MAX_WORK_ERROR_BYTES).decode("utf-8"), document="Hub error response")
        return document["error"]["code"]
    except Exception:
        return None


def _rejection_error(operation: str, status: int, code: Any) -> PublicBridgeError:
    if isinstance(code, str) and code in _CLIENT_REJECTIONS:
        return PublicBridgeError(code, _CLIENT_REJECTIONS[code])
    if code == "DESTINATION_MISMATCH":
        return PublicBridgeError(
            "REMOTE_DESTINATION_MISMATCH", "The Hub reports that this node does not match the request destination.",
        )
    # Without a known code, these statuses mean that an older Hub has no such route.
    if status in (404, 405):
        if operation in ("find_results", "set_result_review"):
            return incident_error(REVIEW_UNAVAILABLE)
        if operation == "resolve_worker":
            return PublicBridgeError(
                "WORKER_RESOLUTION_UNSUPPORTED",
                "This Hub cannot select a Worker; pass an explicit Worker ID or upgrade the Hub.",
            )
        if operation == "list_workers":
            return PublicBridgeError(
                "WORKER_DISCOVERY_UNSUPPORTED",
                "This Hub cannot list its Workers; ask its operator for the exact Worker ID or upgrade the Hub.",
            )
    return PublicBridgeError("REMOTE_REJECTED", "Hub rejected the request.")


def read_http_document(
    operation: str, body: dict[str, Any], status: int,
    read_body: Callable[[int], bytes], header_values: Callable[[str], list[str]],
) -> dict[str, Any]:
    """Return the document of a successful HTTP answer, or raise what any other answer means.

    read_body gets the byte limit. If it fails on a successful answer, its error reaches the caller,
    which reports a missing reply as for any other transport failure.
    """
    if 300 <= status < 400:
        raise PublicBridgeError(
            "REMOTE_REDIRECTED", "Hub redirects are not accepted; use the canonical HTTPS origin.",
        )
    if status in (401, 403):
        raise PublicBridgeError("REMOTE_AUTH_REJECTED", "Hub rejected this node credential.")
    if 400 <= status < 500:
        raise _rejection_error(operation, status, _error_code(read_body))
    if operation == "profiles" and status == 503 and _error_code(read_body) == "PROFILES_UNAVAILABLE":
        raise PublicBridgeError(
            "PROFILES_UNAVAILABLE", "Hub shared profiles are unavailable. Check the Hub catalog.",
        )
    if status != 200:
        raise missing_reply_error(operation, body)
    raw = read_body(MAX_PROFILES_BYTES if operation == "profiles" else MAX_WORK_RESPONSE_BYTES)
    try:
        document = load_unique_json(raw.decode("utf-8"), document="Hub response")
    except (UnicodeError, ValueError, RecursionError):
        raise missing_reply_error(operation, body) from None
    if not isinstance(document, dict):
        if operation == "profiles":
            raise PublicBridgeError("REMOTE_HUB_ERROR", "Invalid Hub profiles response.")
        raise missing_reply_error(operation, body)
    # A Hub that announces review must send it, and only such a Hub may.
    if operation == "status" and (
        announced_status_representation(header_values(REVIEW_HEADER)) != document_status_representation(document)
    ):
        raise PublicBridgeError("REMOTE_HUB_ERROR", _MALFORMED_REPLIES[operation])
    return document


def sole_worker_reply(worker: str) -> dict[str, str]:
    return {"worker": worker, "reason": "sole_registered"}


def _decode_sole_worker(document: dict[str, Any]) -> str:
    """Return the only registered Worker ID. The Hub can give no other reason for its choice."""
    worker = document.get("worker")
    if not isinstance(worker, str) or not IDENTIFIER.fullmatch(worker) or document != sole_worker_reply(worker):
        raise ValueError("Invalid Worker selection response.")
    return worker


def _decode_worker_directory(document: Any) -> WorkerDirectoryReply:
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


def submission_reply(batch_id: str, notification: dict[str, Any]) -> dict[str, Any]:
    return {"batch_id": batch_id, "notification": notification}


def change_reply(notifications: list[dict[str, Any]]) -> dict[str, Any]:
    return {"notifications": list(notifications)}


def _receipt_copy(value: Any) -> dict[str, Any]:
    if (
        not isinstance(value, dict) or set(value) != _RECEIPT_KEYS or not valid_text(value["id"])
        or value["state"] not in NOTIFICATION_STATES or not valid_notice_detail(value["detail"])
    ):
        raise ValueError("Invalid delivery receipt.")
    return {"id": value["id"], "state": value["state"], "detail": value["detail"]}


def _decode_submission(document: Any, batch_id: str) -> dict[str, Any]:
    if (
        not isinstance(document, dict) or set(document) != {"batch_id", "notification"}
        or document["batch_id"] != batch_id
    ):
        raise ValueError("Invalid submission response.")
    return submission_reply(batch_id, _receipt_copy(document["notification"]))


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


def _decode_reply(operation: str, body: dict[str, Any], document: Any) -> Any:
    if operation == "resolve_worker":
        return _decode_sole_worker(document)
    if operation == "list_workers":
        return _decode_worker_directory(document)
    if operation == "submit":
        return _decode_submission(document, body["batch_id"])
    if operation == "status":
        return decode_status_reply(document, body["batch_id"])
    if operation == "ring":
        return _receipt_copy(document)
    if operation == "instruction":
        return _decode_change_reply(document, counts=(1,))
    if operation == "reassign":
        return _decode_change_reply(document, counts=(1, 2))
    if operation == "find_results":
        return validate_result_page(
            document, body["worker"], body["from_utc"], body["until_utc"], body["limit"], body["cursor"],
        )
    return validate_review_receipt(
        document, body["task_id"], body["flagged"], body["expected_generation"], body["expected_epoch"],
    )


def call_work(raw_call: RawWorkCall, operation: str, body: dict[str, Any]) -> Any:
    """Send one operation once and return its reply, checked against the request that it answers.

    resolve_worker returns the Worker ID, list_workers a WorkerDirectoryReply, status a BatchStatus,
    find_results a ResultPage and set_result_review a ReviewReceipt. ring returns one delivery receipt.
    submit returns it with the batch ID, instruction and reassign return a list under "notifications".
    The profile catalog has its own schema, so its reader uses the raw call.

    An error of the raw call passes unchanged. A malformed reply raises the final public error.
    """
    document = raw_call(operation, body)
    try:
        return _decode_reply(operation, body, document)
    except (ValueError, TypeError):
        if operation in _MALFORMED_REPLIES:
            raise PublicBridgeError("REMOTE_HUB_ERROR", _MALFORMED_REPLIES[operation]) from None
        raise missing_reply_error(operation, body) from None
