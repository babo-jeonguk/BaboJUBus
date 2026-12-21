"""Remote Dispatcher client backed by the Hub's authenticated work API."""

from __future__ import annotations

import asyncio
import time
from pathlib import Path
from typing import Any, get_args

from pydantic import TypeAdapter

from . import remote as remote_client
from ._dispatch_target import Destination, Remote as RemoteDestination, require_supplied_destination
from ._hub_status import valid_notice_detail, valid_text, validate_status
from ._notifications import _NOTIFICATION_STATES
from .config import Config, identifier
from .dispatcher import BatchSubmission, ChangeDelivery
from .doorbell import Channel, DeliveryReceipt
from .errors import BridgeError, BridgeRejection, PublicBridgeError
from .queue import (
    LEGACY_TASK_ERROR,
    TERMINAL_STATES,
    AdmittedBatch,
    BatchStatus,
    Instruction,
    Task,
    admit_batch,
)


_instruction_adapter = TypeAdapter(Instruction)


def _valid_receipt(value: Any) -> bool:
    if not isinstance(value, dict) or set(value) != {"id", "state", "detail"}:
        return False
    return (
        valid_text(value.get("id"))
        and value.get("state") in _NOTIFICATION_STATES
        and valid_notice_detail(value["detail"])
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
        return remote_client.work_call(
            current, self._config_path, self._destination, operation, body, pinned=True,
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
        if not valid_text(value, limit=512):
            raise BridgeRejection("Expected a bounded task ID.")
        return value

    async def batch_send(
        self, batch_id: str, worker: str, tasks: list[Task], *, channel: Channel,
        destination: Destination | None = None,
    ) -> BatchSubmission:
        require_supplied_destination(self._destination, destination)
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
                status = validate_status(document, batch_id)
            except (ValueError, TypeError):
                raise PublicBridgeError("REMOTE_HUB_ERROR", "Hub returned an invalid status response.") from None
            if wait == 0 or all(task["state"] in TERMINAL_STATES for task in status["tasks"]):
                return status
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                return status
            time.sleep(min(2, remaining))
