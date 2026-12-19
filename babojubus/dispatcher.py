import asyncio
import os
import time
from typing import Protocol, TypedDict, get_args

from pydantic import TypeAdapter

from .config import Config
from .doorbell import Channel, DeliveryReceipt, Doorbell
from .errors import BridgeRejection, PublicBridgeError
from .manifest import Destination, Standalone, standalone_destination
from .queue import (
    LEGACY_TASK_ERROR, TERMINAL_STATES, AdmittedBatch, BatchStatus, DispatcherQueue, Instruction, Task, admit_batch,
)


BatchSubmission = TypedDict("BatchSubmission", {"batch_id": str, "notification": DeliveryReceipt})
ChangeDelivery = TypedDict("ChangeDelivery", {"notifications": list[DeliveryReceipt]})

_instruction_adapter = TypeAdapter(Instruction)


class DispatcherOperations(Protocol):
    async def batch_send(
        self, batch_id: str, worker: str, tasks: list[Task], *, channel: Channel,
        destination: Destination | None = None,
    ) -> BatchSubmission: ...

    async def send_admitted(
        self, batch: AdmittedBatch, worker: str, *, channel: Channel,
    ) -> BatchSubmission: ...

    async def ring_doorbell(
        self, batch_id: str, worker: str, request_id: str, *, channel: Channel,
    ) -> DeliveryReceipt: ...

    async def add_instruction(
        self, task_id: str, request_id: str, instruction: Instruction,
    ) -> ChangeDelivery: ...

    async def reassign_task(self, task_id: str, request_id: str, worker: str) -> ChangeDelivery: ...

    def batch_status(self, batch_id: str, *, wait: int = 0) -> BatchStatus: ...


class Dispatcher:
    def __init__(
        self, queue: DispatcherQueue, config: Config, *, doorbell: Doorbell,
        config_path: str | os.PathLike[str] | None = None,
        destination: Standalone | None = None,
    ):
        self.queue = queue
        self.config = config
        self.doorbell = doorbell
        if destination is not None:
            self._standalone_destination = destination
        elif config_path is not None:
            self._standalone_destination = standalone_destination(os.fspath(config_path), config)
        else:
            self._standalone_destination = Standalone()

    def _validate_destination(
        self, worker: str, channel: Channel, destination: Destination | None = None,
    ) -> None:
        if channel not in get_args(Channel):
            raise BridgeRejection("Expected notification channel auto, events, smtp, or none.")
        if destination is not None and destination != self._standalone_destination:
            raise PublicBridgeError(
                "STANDALONE_DESTINATION_MISMATCH",
                "The supplied destination does not match the standalone Dispatcher; no work was sent.",
            )
        self.config.worker(worker)

    async def batch_send(
        self, batch_id: str, worker: str, tasks: list[Task], *, channel: Channel,
        destination: Destination | None = None,
    ) -> BatchSubmission:
        self._validate_destination(worker, channel, destination)
        if any(not isinstance(task, Task) for task in tasks):
            raise BridgeRejection("Expected Task instances.")
        if any(getattr(task, "task_version", None) != 2 for task in tasks):
            raise BridgeRejection(LEGACY_TASK_ERROR)
        admitted = await asyncio.to_thread(admit_batch, batch_id, tasks)
        return await self._store_and_deliver(admitted, worker, channel)

    async def send_admitted(self, batch: AdmittedBatch, worker: str, *, channel: Channel) -> BatchSubmission:
        """Submit an already validated batch from the raw dispatcher CLI."""
        self._validate_destination(worker, channel)
        return await self._store_and_deliver(batch, worker, channel)

    async def _store_and_deliver(self, batch: AdmittedBatch, worker: str, channel: Channel) -> BatchSubmission:
        notification_id = await asyncio.to_thread(self.queue.enqueue_admitted, batch, worker, channel)
        notification = await self.doorbell.deliver(notification_id)
        return {"batch_id": batch.batch_id, "notification": notification}

    async def ring_doorbell(self, batch_id: str, worker: str, request_id: str, *, channel: Channel) -> DeliveryReceipt:
        self._validate_destination(worker, channel)
        notification_id = await asyncio.to_thread(self.queue.ring, batch_id, worker, request_id, channel)
        return await self.doorbell.deliver(notification_id)

    async def add_instruction(self, task_id: str, request_id: str, instruction: Instruction) -> ChangeDelivery:
        normalized = _instruction_adapter.validate_python(instruction)
        notification_ids = await asyncio.to_thread(self.queue.change, task_id, request_id, "instruction", normalized)
        return {"notifications": await self._deliver_changes(notification_ids)}

    async def reassign_task(self, task_id: str, request_id: str, worker: str) -> ChangeDelivery:
        self.config.worker(worker)
        notification_ids = await asyncio.to_thread(self.queue.change, task_id, request_id, "reassign", worker)
        return {"notifications": await self._deliver_changes(notification_ids)}

    async def _deliver_changes(self, notification_ids: list[str]) -> list[DeliveryReceipt]:
        return [await self.doorbell.deliver(notification_id) for notification_id in notification_ids]

    def batch_status(self, batch_id: str, *, wait: int = 0) -> BatchStatus:
        if wait < 0:
            raise BridgeRejection("--wait must be zero or a positive number of seconds.")
        deadline = time.monotonic() + wait
        while True:
            status = self.queue.status(batch_id)
            if wait == 0 or all(task["state"] in TERMINAL_STATES for task in status["tasks"]):
                return status
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                return status
            time.sleep(min(2, remaining))
