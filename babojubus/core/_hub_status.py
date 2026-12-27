"""Batch status shape and the validator for a status received from the Hub."""

from typing import Any, Final, Literal, TypedDict

from pydantic import TypeAdapter

from ._batch_admission import MAX_BATCH_TASKS
from ._delivery import NotificationStatus
from ._encoding import bounded_utf8
from ._incident_review import REVIEW_CLIENT_REQUIRED, Review, incident_error, validate_review
from ._task_outcome import Instruction, RESULT_STATES, Result, TASK_STATES, TaskState
from ._wire_rules import (
    DELIVERY_STATES,
    NOTIFICATION_STATES,
    valid_notice_detail,
    valid_text,
)


HUB_STATUS_NOTIFICATION_LIMIT: Final = 100
HUB_STATUS_ATTEMPT_LIMIT: Final = 20

# Status alone negotiates: a node that sends this header gets review fields and the same header back.
REVIEW_HEADER: Final = "BB-Result-Review"
REVIEW_VERSION: Final = "1"
# A legacy document is the exact v1 shape without review fields; a modern one always carries them.
StatusRepresentation = Literal["legacy", "modern"]


class TaskStatus(TypedDict):
    task_id: str
    worker: str
    state: TaskState
    revision: int
    claimed_at: int | None
    lease_until: int | None
    progress: str | None
    result: dict[str, Any] | None
    # None on a retained answer means its mark is unknown, never that it is clear.
    review: Review | None


class BatchStatus(TypedDict):
    batch_id: str
    tasks: list[TaskStatus]
    notifications: list[NotificationStatus]
    review_support: Literal["available", "unavailable"]


_instruction_adapter = TypeAdapter(Instruction)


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


def _valid_progress(value: Any) -> bool:
    if not bounded_utf8(value):
        return False
    try:
        return _instruction_adapter.validate_python(value) == value
    except ValueError:
        return False


def _valid_result_text(result: Result) -> bool:
    return all(
        bounded_utf8(value)
        for value in (result.body, result.model, result.effort, result.run_reference)
        if value is not None
    )


def _valid_notification_status(value: Any) -> bool:
    if not isinstance(value, dict):
        return False
    expected = {"id", "worker", "kind", "task", "state", "detail", "updated_at", "attempts"}
    if set(value) != expected:
        return False
    state = value["state"]
    if not (
        valid_text(value["id"]) and valid_text(value["worker"])
        and valid_text(value["kind"])
        and isinstance(state, str) and state in NOTIFICATION_STATES
        and isinstance(value["updated_at"], int) and not isinstance(value["updated_at"], bool)
        and (value["task"] is None or valid_text(value["task"]))
        and valid_notice_detail(value["detail"])
        and isinstance(value["attempts"], list)
        and len(value["attempts"]) <= HUB_STATUS_ATTEMPT_LIMIT
    ):
        return False
    for attempt in value["attempts"]:
        if not isinstance(attempt, dict):
            return False
        if set(attempt) != {"transport", "state", "detail", "updated_at"}:
            return False
        attempt_state = attempt["state"]
        if not (
            attempt["transport"] in ("mcp-events", "smtp", "unknown")
            and isinstance(attempt_state, str) and attempt_state in DELIVERY_STATES
            and valid_notice_detail(attempt["detail"])
            and isinstance(attempt["updated_at"], int) and not isinstance(attempt["updated_at"], bool)
        ):
            return False
    return True


def _valid_task_review(task: dict[str, Any]) -> bool:
    if task["state"] not in RESULT_STATES:
        return task["review"] is None
    try:
        validate_review(task["review"])
    except ValueError:
        return False
    return True


def _valid_task_status(value: Any, representation: StatusRepresentation) -> bool:
    if not isinstance(value, dict):
        return False
    expected = {
        "task_id", "worker", "state", "revision", "claimed_at",
        "lease_until", "progress", "result",
    }
    if representation == "modern":
        expected.add("review")
    if set(value) != expected:
        return False
    state = value["state"]
    result = value["result"]
    if not (
        valid_text(value["task_id"]) and valid_text(value["worker"])
        and isinstance(state, str) and state in TASK_STATES
        and isinstance(value["revision"], int) and not isinstance(value["revision"], bool)
        and (value["claimed_at"] is None or (
            isinstance(value["claimed_at"], int) and not isinstance(value["claimed_at"], bool)
        ))
        and (value["lease_until"] is None or (
            isinstance(value["lease_until"], int) and not isinstance(value["lease_until"], bool)
        ))
        and (value["progress"] is None or _valid_progress(value["progress"]))
    ):
        return False
    if state in RESULT_STATES:
        if not isinstance(result, dict):
            return False
        try:
            parsed = Result.model_validate(result)
        except (ValueError, TypeError):
            return False
        if parsed.outcome != state or not _valid_result_text(parsed):
            return False
        if any(getattr(parsed, key) != raw for key, raw in result.items()):
            return False
        if state == "completed" and (
            parsed.model is None or parsed.effort is None or parsed.run_reference is None
        ):
            return False
    elif result is not None:
        return False
    return representation == "legacy" or _valid_task_review(value)


def status_without_review(legacy: dict[str, Any]) -> BatchStatus:
    """Present a status from a Hub that predates review as unknown, not as unflagged."""
    return {
        **legacy, "review_support": "unavailable",
        "tasks": [{**task, "review": None} for task in legacy["tasks"]],
    }


def legacy_status(modern: BatchStatus) -> dict[str, Any]:
    """Return the exact v1 document that a node without review support accepts."""
    return {
        "batch_id": modern["batch_id"], "notifications": modern["notifications"],
        "tasks": [{key: value for key, value in task.items() if key != "review"} for task in modern["tasks"]],
    }


def validate_status(document: Any, batch_id: str, *, representation: StatusRepresentation) -> Any:
    expected = {"batch_id", "tasks", "notifications"}
    if representation == "modern":
        expected.add("review_support")
    if not isinstance(document, dict) or set(document) != expected:
        raise ValueError("Invalid batch status.")
    # Only a node says "unavailable", about a Hub that could not answer at all.
    if representation == "modern" and document["review_support"] != "available":
        raise ValueError("Invalid batch status.")
    if document["batch_id"] != batch_id:
        raise ValueError("Invalid batch status.")
    tasks = document["tasks"]
    notifications = document["notifications"]
    if (
        not isinstance(tasks, list) or not tasks or len(tasks) > MAX_BATCH_TASKS
        or not isinstance(notifications, list)
        or len(notifications) > HUB_STATUS_NOTIFICATION_LIMIT
    ):
        raise ValueError("Invalid batch status.")
    task_ids: set[str] = set()
    for task in tasks:
        if not _valid_task_status(task, representation) or task["task_id"] in task_ids:
            raise ValueError("Invalid batch status.")
        task_ids.add(task["task_id"])
    if len({task["review"]["epoch"] for task in tasks if task.get("review") is not None}) > 1:
        raise ValueError("Invalid batch status.")
    notification_ids: set[str] = set()
    for notice in notifications:
        if (
            not _valid_notification_status(notice) or notice["id"] in notification_ids
            or (notice["task"] is not None and notice["task"] not in task_ids)
        ):
            raise ValueError("Invalid batch status.")
        notification_ids.add(notice["id"])
    return document


def status_reply_for_node(
    document: Any, batch_id: str, *, representation: StatusRepresentation,
) -> tuple[dict[str, Any], dict[str, str]]:
    """Validate the Hub's status, then produce its wire document and review headers without hiding a set-aside answer."""
    modern = validate_status(document, batch_id, representation="modern")
    if representation == "modern":
        return modern, {REVIEW_HEADER: REVIEW_VERSION}
    # An older node cannot show the mark, so it must not show the answer as if it were clear.
    if any(task["review"] is not None and task["review"]["flagged"] for task in modern["tasks"]):
        raise incident_error(REVIEW_CLIENT_REQUIRED)
    return legacy_status(modern), {}


def decode_status_reply(document: dict[str, Any], batch_id: str) -> BatchStatus:
    """Validate a decoded work reply for this batch; expose marks from a legacy Hub as unknown."""
    representation = document_status_representation(document)
    valid = validate_status(document, batch_id, representation=representation)
    if representation == "legacy":
        return status_without_review(valid)
    return valid
