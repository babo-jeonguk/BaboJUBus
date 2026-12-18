import asyncio
import time
from collections.abc import Callable
from typing import Protocol, TypedDict, get_args, runtime_checkable

from pydantic import TypeAdapter

from ._storage import _Store
from ._subscriptions import EventSubscriptions
from .config import Config
from .doorbell import Channel, DeliveryReceipt, Doorbell
from .errors import BridgeRejection
from .queue import LEGACY_TASK_ERROR, TERMINAL_STATES, AdmittedBatch, BatchStatus, Instruction, Queue, Task, admit_batch


BatchSubmission = TypedDict("BatchSubmission", {"batch_id": str, "notification": DeliveryReceipt})
ChangeDelivery = TypedDict("ChangeDelivery", {"notifications": list[DeliveryReceipt]})

_instruction_adapter = TypeAdapter(Instruction)


@runtime_checkable
class DispatcherBackend(Protocol):
    """Dispatcher operations shared by the CLI and the stdio MCP Dispatcher.

    The standalone implementation is `Dispatcher` (local SQLite queue and notification
    delivery). Callers depend only on this surface, so another backend can be substituted.
    """

    async def batch_send(self, batch_id: str, worker: str, tasks: list[Task], *, channel: Channel) -> BatchSubmission: ...

    async def send_admitted(self, batch: AdmittedBatch, worker: str, *, channel: Channel) -> BatchSubmission: ...

    async def ring_doorbell(self, batch_id: str, worker: str, request_id: str, *, channel: Channel) -> DeliveryReceipt: ...

    async def add_instruction(self, task_id: str, request_id: str, instruction: Instruction) -> ChangeDelivery: ...

    async def reassign_task(self, task_id: str, request_id: str, worker: str) -> ChangeDelivery: ...

    def batch_status(self, batch_id: str, *, wait: int = 0) -> BatchStatus: ...


def open_standalone(config: Config, *, clock: Callable[[], float] = time.time) -> DispatcherBackend:
    """Build the standalone backend: local queue, MCP Events subscriptions and doorbell."""
    store = _Store(config.database)
    queue = Queue(store, config.lease_seconds, clock=clock)
    events = EventSubscriptions(store, clock=clock)
    return Dispatcher(queue, config, doorbell=Doorbell(store, config, clock=clock, events=events))


def open_dispatcher(config: Config, *, clock: Callable[[], float] = time.time) -> DispatcherBackend:
    """Select the Dispatcher backend for a configuration. Every configuration is standalone today."""
    return open_standalone(config, clock=clock)


class Dispatcher:
    def __init__(self, queue: Queue, config: Config, *, doorbell: Doorbell):
        self.queue = queue
        self.config = config
        self.doorbell = doorbell

    def _validate_destination(self, worker: str, channel: Channel) -> None:
        if channel not in get_args(Channel):
            raise BridgeRejection("Expected notification channel auto, events, smtp, or none.")
        self.config.worker(worker)

    async def batch_send(self, batch_id: str, worker: str, tasks: list[Task], *, channel: Channel) -> BatchSubmission:
        self._validate_destination(worker, channel)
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
