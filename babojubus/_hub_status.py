"""Batch status projection and the Hub's wire contract."""

import sqlite3
from typing import Any, Final, TypedDict, get_args

from pydantic import TypeAdapter

from . import _notifications
from ._encoding import bounded_utf8
from ._notifications import NotificationStatus
from ._task_outcome import Instruction, Result, TERMINAL_STATES, TaskState, TerminalOutcome


MAX_BATCH_TASKS: Final = 6
HUB_STATUS_NOTIFICATION_LIMIT: Final = 100
HUB_STATUS_ATTEMPT_LIMIT: Final = 20


class TaskStatus(TypedDict):
    task_id: str
    worker: str
    state: TaskState
    revision: int
    claimed_at: int | None
    lease_until: int | None
    progress: str | None
    result: dict[str, Any] | None


class BatchStatus(TypedDict):
    batch_id: str
    tasks: list[TaskStatus]
    notifications: list[NotificationStatus]


_instruction_adapter = TypeAdapter(Instruction)
_RESULT_STATES = get_args(TerminalOutcome)
_TASK_STATES = frozenset({
    "queued", "claimed", *TERMINAL_STATES,
})
_ID_LIMIT = 256
_DETAIL_LIMIT = 1024


def valid_text(value: Any, *, limit: int = _ID_LIMIT, allow_empty: bool = False) -> bool:
    return (
        bounded_utf8(value) and (allow_empty or bool(value))
        and len(value) <= limit and not any(ord(char) < 32 or ord(char) == 127 for char in value)
    )


def valid_notice_detail(value: Any) -> bool:
    """Validate a present detail field in a receipt, notification, or delivery attempt."""
    return value is None or valid_text(value, limit=_DETAIL_LIMIT, allow_empty=True)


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
        and isinstance(state, str) and state in _notifications._NOTIFICATION_STATES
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
            and isinstance(attempt_state, str) and attempt_state in _notifications._DELIVERY_STATES
            and valid_notice_detail(attempt["detail"])
            and isinstance(attempt["updated_at"], int) and not isinstance(attempt["updated_at"], bool)
        ):
            return False
    return True


def _valid_task_status(value: Any) -> bool:
    if not isinstance(value, dict):
        return False
    expected = {
        "task_id", "worker", "state", "revision", "claimed_at",
        "lease_until", "progress", "result",
    }
    if set(value) != expected:
        return False
    state = value["state"]
    result = value["result"]
    if not (
        valid_text(value["task_id"]) and valid_text(value["worker"])
        and isinstance(state, str) and state in _TASK_STATES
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
    if state in _RESULT_STATES:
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
    return True


def validate_status(document: Any, batch_id: str) -> BatchStatus:
    if not isinstance(document, dict) or set(document) != {"batch_id", "tasks", "notifications"}:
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
        if not _valid_task_status(task) or task["task_id"] in task_ids:
            raise ValueError("Invalid batch status.")
        task_ids.add(task["task_id"])
    notification_ids: set[str] = set()
    for notice in notifications:
        if (
            not _valid_notification_status(notice) or notice["id"] in notification_ids
            or (notice["task"] is not None and notice["task"] not in task_ids)
        ):
            raise ValueError("Invalid batch status.")
        notification_ids.add(notice["id"])
    return document


def project(
    db: sqlite3.Connection, batch_id: str, ref: str, tasks: list[TaskStatus], *, bounded: bool,
) -> BatchStatus:
    notifications = _notifications.project(
        db, ref,
        notification_limit=HUB_STATUS_NOTIFICATION_LIMIT if bounded else None,
        attempt_limit=HUB_STATUS_ATTEMPT_LIMIT if bounded else None,
    )
    return BatchStatus(batch_id=batch_id, tasks=tasks, notifications=notifications)
