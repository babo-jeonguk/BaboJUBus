"""Remote Dispatcher client backed by the Hub's authenticated work API."""

from __future__ import annotations

import asyncio
import time
from pathlib import Path
from typing import Any, get_args

from pydantic import TypeAdapter

from . import remote as remote_client
from ._encoding import bounded_utf8
from .config import Config, identifier
from .dispatcher import BatchSubmission, ChangeDelivery
from .doorbell import Channel, DeliveryReceipt
from .errors import BridgeError, BridgeRejection, PublicBridgeError
from .manifest import Destination, Remote as RemoteDestination
from .queue import (
    HUB_STATUS_ATTEMPT_LIMIT,
    HUB_STATUS_NOTIFICATION_LIMIT,
    LEGACY_TASK_ERROR,
    TERMINAL_STATES,
    AdmittedBatch,
    BatchStatus,
    Instruction,
    Result,
    Task,
    admit_batch,
)


_instruction_adapter = TypeAdapter(Instruction)
_RECEIPT_STATES = frozenset({
    "pending", "sending", "accepted", "failed", "uncertain", "disabled",
})
_TASK_STATES = frozenset({
    "queued", "claimed", "expired", "completed", "unverified", "blocked",
})
_ATTEMPT_STATES = frozenset({"sending", "accepted", "failed", "uncertain", "disabled"})
_ID_LIMIT = 256
_DETAIL_LIMIT = 1024


def _valid_text(value: Any, *, limit: int = _ID_LIMIT, allow_empty: bool = False) -> bool:
    return (
        bounded_utf8(value) and (allow_empty or bool(value))
        and len(value) <= limit and not any(ord(char) < 32 or ord(char) == 127 for char in value)
    )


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


def _valid_receipt(value: Any) -> bool:
    if not isinstance(value, dict) or set(value) != {"id", "state", "detail"}:
        return False
    detail = value.get("detail")
    return (
        _valid_text(value.get("id"))
        and value.get("state") in _RECEIPT_STATES
        and (detail is None or _valid_text(detail, limit=_DETAIL_LIMIT, allow_empty=True))
    )


def _receipt_copy(value: Any) -> DeliveryReceipt:
    if not _valid_receipt(value):
        raise ValueError("Invalid delivery receipt.")
    return {"id": value["id"], "state": value["state"], "detail": value["detail"]}


def _receipt_list(value: Any, *, counts: tuple[int, ...]) -> list[DeliveryReceipt]:
    if not isinstance(value, list) or len(value) not in counts:
        raise ValueError("Invalid change response.")
    receipts = [_receipt_copy(item) for item in value]
    if len({receipt["id"] for receipt in receipts}) != len(receipts):
        raise ValueError("Invalid change response.")
    return receipts


def _valid_notification_status(value: Any) -> bool:
    if not isinstance(value, dict):
        return False
    expected = {"id", "worker", "kind", "task", "state", "detail", "updated_at", "attempts"}
    if set(value) != expected:
        return False
    if not (
        _valid_text(value["id"]) and _valid_text(value["worker"])
        and _valid_text(value["kind"]) and value["state"] in _RECEIPT_STATES
        and isinstance(value["updated_at"], int) and not isinstance(value["updated_at"], bool)
        and (value["task"] is None or _valid_text(value["task"]))
        and (value["detail"] is None or _valid_text(value["detail"], limit=_DETAIL_LIMIT, allow_empty=True))
        and isinstance(value["attempts"], list)
        and len(value["attempts"]) <= HUB_STATUS_ATTEMPT_LIMIT
    ):
        return False
    for attempt in value["attempts"]:
        if not isinstance(attempt, dict):
            return False
        if set(attempt) != {"transport", "state", "detail", "updated_at"}:
            return False
        if not (
            attempt["transport"] in ("mcp-events", "smtp", "unknown")
            and attempt["state"] in _ATTEMPT_STATES
            and (attempt["detail"] is None or _valid_text(
                attempt["detail"], limit=_DETAIL_LIMIT, allow_empty=True,
            ))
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
        _valid_text(value["task_id"]) and _valid_text(value["worker"])
        and state in _TASK_STATES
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
    if state in ("completed", "unverified", "blocked"):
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


def _validate_status(document: Any, batch_id: str) -> BatchStatus:
    if not isinstance(document, dict) or set(document) != {"batch_id", "tasks", "notifications"}:
        raise ValueError("Invalid batch status.")
    if document["batch_id"] != batch_id:
        raise ValueError("Invalid batch status.")
    tasks = document["tasks"]
    notifications = document["notifications"]
    if (
        not isinstance(tasks, list) or not tasks or len(tasks) > 6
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


class RemoteDispatcher:
    """DispatcherOperations over one pinned, verified remote node destination."""

    def __init__(
        self, config: Config, config_path, expected_destination: RemoteDestination,
    ):
        if config.mode != "remote" or config.remote is None:
            raise BridgeError("REMOTE_MODE_REQUIRED", "Remote mode configuration is required.")
        if not isinstance(expected_destination, RemoteDestination):
            raise BridgeError("REMOTE_DESTINATION_REQUIRED", "A verified remote destination is required.")
        self._config_path = config_path
        self._destination = expected_destination

    def _call(self, operation: str, body: dict[str, Any]) -> dict[str, Any]:
        current = Config.load_verified(Path(self._config_path))
        if current.mode != "remote" or current.remote is None:
            raise PublicBridgeError("REMOTE_MODE_REQUIRED", "Remote mode configuration is required.")
        current_destination = remote_client.bound_destination(current, self._config_path)
        if current_destination != self._destination:
            raise PublicBridgeError(
                "REMOTE_DESTINATION_MISMATCH",
                "The current enrolled node identity does not match the pinned destination; no work was sent.",
            )
        return remote_client.work_call(
            current, self._config_path, self._destination, operation, body,
        )

    @staticmethod
    def _unknown(operation: str, body: dict[str, Any]) -> RemoteOutcomeUnknown:
        return remote_client.RemoteOutcomeUnknown(remote_client._guidance_for(operation, body))

    @staticmethod
    def _channel(channel: Channel) -> None:
        if channel not in get_args(Channel):
            raise BridgeRejection("Expected notification channel auto, events, smtp, or none.")

    @staticmethod
    def _bounded_identifier(value: Any, name: str) -> str:
        if not isinstance(value, str):
            raise BridgeRejection(f"Expected a bounded string for {name}.")
        identifier(value)
        return value

    @staticmethod
    def _bounded_task_id(value: Any) -> str:
        if not _valid_text(value, limit=512):
            raise BridgeRejection("Expected a bounded task ID.")
        return value

    async def batch_send(
        self, batch_id: str, worker: str, tasks: list[Task], *, channel: Channel,
        destination: Destination | None = None,
    ) -> BatchSubmission:
        if destination is not None and destination != self._destination:
            raise PublicBridgeError(
                "REMOTE_DESTINATION_MISMATCH",
                "The supplied destination does not match the pinned remote destination; no work was sent.",
            )
        self._channel(channel)
        if any(not isinstance(task, Task) for task in tasks):
            raise BridgeRejection("Expected Task instances.")
        if any(getattr(task, "task_version", None) != 2 for task in tasks):
            raise BridgeRejection(LEGACY_TASK_ERROR)
        admitted = admit_batch(batch_id, tasks)
        return await self.send_admitted(admitted, worker, channel=channel)

    async def send_admitted(
        self, batch: AdmittedBatch, worker: str, *, channel: Channel,
    ) -> BatchSubmission:
        if not isinstance(batch, AdmittedBatch):
            raise BridgeRejection("Expected an AdmittedBatch.")
        self._channel(channel)
        if not isinstance(worker, str) or not worker or len(worker) > 128:
            raise BridgeRejection("Expected a registered destination worker ID.")
        body = {
            "batch_id": batch.batch_id, "worker": worker,
            "channel": channel, "tasks": list(batch.payloads),
        }
        document = await asyncio.to_thread(self._call, "submit", body)
        try:
            if not isinstance(document, dict) or set(document) != {"batch_id", "notification"}:
                raise ValueError("Invalid submission response.")
            if document["batch_id"] != batch.batch_id:
                raise ValueError("Invalid submission response.")
            notification = _receipt_copy(document["notification"])
        except (ValueError, TypeError):
            raise self._unknown("submit", body) from None
        return {"batch_id": batch.batch_id, "notification": notification}

    async def ring_doorbell(
        self, batch_id: str, worker: str, request_id: str, *, channel: Channel,
    ) -> DeliveryReceipt:
        self._channel(channel)
        self._bounded_identifier(batch_id, "batch_id")
        self._bounded_identifier(request_id, "request_id")
        if not isinstance(worker, str) or not worker or len(worker) > 128:
            raise BridgeRejection("Expected a registered destination worker ID.")
        body = {
            "batch_id": batch_id, "worker": worker,
            "request_id": request_id, "channel": channel,
        }
        document = await asyncio.to_thread(self._call, "ring", body)
        try:
            return _receipt_copy(document)
        except (ValueError, TypeError):
            raise self._unknown("ring", body) from None

    async def add_instruction(self, task_id: str, request_id: str, instruction: Instruction) -> ChangeDelivery:
        normalized = _instruction_adapter.validate_python(instruction)
        self._bounded_task_id(task_id)
        self._bounded_identifier(request_id, "request_id")
        body = {"task_id": task_id, "request_id": request_id, "instruction": normalized}
        document = await asyncio.to_thread(self._call, "instruction", body)
        try:
            if not isinstance(document, dict) or set(document) != {"notifications"}:
                raise ValueError("Invalid change response.")
            return {"notifications": _receipt_list(document["notifications"], counts=(1,))}
        except (ValueError, TypeError):
            raise self._unknown("instruction", body) from None

    async def reassign_task(self, task_id: str, request_id: str, worker: str) -> ChangeDelivery:
        self._bounded_task_id(task_id)
        self._bounded_identifier(request_id, "request_id")
        if not isinstance(worker, str) or not worker or len(worker) > 128:
            raise BridgeRejection("Expected a registered destination worker ID.")
        body = {"task_id": task_id, "request_id": request_id, "worker": worker}
        document = await asyncio.to_thread(self._call, "reassign", body)
        try:
            if not isinstance(document, dict) or set(document) != {"notifications"}:
                raise ValueError("Invalid change response.")
            return {"notifications": _receipt_list(document["notifications"], counts=(1, 2))}
        except (ValueError, TypeError):
            raise self._unknown("reassign", body) from None

    def batch_status(self, batch_id: str, *, wait: int = 0) -> BatchStatus:
        if not isinstance(wait, int) or isinstance(wait, bool) or wait < 0:
            raise BridgeRejection("--wait must be zero or a positive number of seconds.")
        self._bounded_identifier(batch_id, "batch_id")
        deadline = time.monotonic() + wait
        while True:
            document = self._call("status", {"batch_id": batch_id})
            try:
                status = _validate_status(document, batch_id)
            except (ValueError, TypeError):
                raise PublicBridgeError("REMOTE_HUB_ERROR", "Hub returned an invalid status response.") from None
            if wait == 0 or all(task["state"] in TERMINAL_STATES for task in status["tasks"]):
                return status
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                return status
            time.sleep(min(2, remaining))
