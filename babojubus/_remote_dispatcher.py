"""Remote Dispatcher client backed by the Hub's authenticated work API."""

from __future__ import annotations

import asyncio
import time
from pathlib import Path
from typing import Any, get_args

from pydantic import TypeAdapter

from . import _work_protocol
from . import remote as remote_client
from ._batch_admission import AdmittedBatch, admit_submitted_tasks
from ._delivery import Channel, DeliveryReceipt
from ._destination import Destination, Remote as RemoteDestination, require_supplied_destination
from ._hub_status import BatchStatus, validate_status
from ._task_outcome import Instruction, TERMINAL_STATES
from ._wire_rules import valid_text
from .config import Config, identifier
from .dispatcher import BatchSubmission, ChangeDelivery
from .errors import BridgeError, BridgeRejection, PublicBridgeError
from .task_snapshot import Task


_instruction_adapter = TypeAdapter(Instruction)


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
        admitted = admit_submitted_tasks(batch_id, tasks)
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
            return _work_protocol.decode_mutation_reply(
                "submit", document, batch_id=batch.batch_id,
            )
        except (ValueError, TypeError):
            raise self._unknown("submit", body) from None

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
            return _work_protocol.decode_mutation_reply("ring", document)
        except (ValueError, TypeError):
            raise self._unknown("ring", body) from None

    async def add_instruction(self, task_id: str, request_id: str, instruction: Instruction) -> ChangeDelivery:
        normalized = _instruction_adapter.validate_python(instruction)
        self._bounded_task_id(task_id)
        self._bounded_identifier(request_id, "request_id")
        body = {"task_id": task_id, "request_id": request_id, "instruction": normalized}
        document = await asyncio.to_thread(self._call, "instruction", body)
        try:
            return _work_protocol.decode_mutation_reply("instruction", document)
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
            return _work_protocol.decode_mutation_reply("reassign", document)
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
