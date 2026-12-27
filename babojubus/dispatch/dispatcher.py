import asyncio
import os
import time
from typing import get_args

from pydantic import TypeAdapter

from ..core._batch_admission import AdmittedBatch, admit_submitted_tasks
from ..core._delivery import Channel, DeliveryReceipt
from ._destination import Destination, Standalone, require_supplied_destination
from ._dispatch_target import list_workers, resolve_worker, standalone_destination
from ._dispatcher_contract import BatchSubmission, ChangeDelivery, WorkerDirectory, WorkerSelection
from ..core._hub_status import BatchStatus
from ..core._incident_review import DEFAULT_PAGE_LIMIT, ResultPage, ReviewReceipt
from ..core._task_outcome import Instruction, TERMINAL_STATES
from ..core.config import Config
from ..notify.doorbell import Doorbell
from ..core.errors import BridgeRejection
from ..queue.queue import DispatcherQueue
from ..core.task_snapshot import Task


_instruction_adapter = TypeAdapter(Instruction)


class Dispatcher:
    """DispatcherOperations over one local queue.

    The queue decides when a recipient must be registered. An identical retry returns its receipt without the check.
    """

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

    def _validate_destination(self, channel: Channel, destination: Destination | None = None) -> None:
        if channel not in get_args(Channel):
            raise BridgeRejection("Expected notification channel auto, events, smtp, or none.")
        require_supplied_destination(self._standalone_destination, destination)

    def list_workers(self) -> WorkerDirectory:
        return list_workers(self.config, None, self._standalone_destination)

    def resolve_worker(self) -> WorkerSelection:
        return resolve_worker(self.config, None, self._standalone_destination)

    async def batch_send(
        self, batch_id: str, worker: str | None, tasks: list[Task], *, channel: Channel,
        destination: Destination | None = None,
    ) -> BatchSubmission:
        self._validate_destination(channel, destination)
        if worker is None:
            worker = self.resolve_worker()["worker"]
        admitted = await asyncio.to_thread(admit_submitted_tasks, batch_id, tasks)
        return await self._store_and_deliver(admitted, worker, channel)

    async def send_admitted(self, batch: AdmittedBatch, worker: str, *, channel: Channel) -> BatchSubmission:
        """Submit an already validated batch from the raw dispatcher CLI."""
        self._validate_destination(channel)
        return await self._store_and_deliver(batch, worker, channel)

    async def _store_and_deliver(self, batch: AdmittedBatch, worker: str, channel: Channel) -> BatchSubmission:
        notification_id = await asyncio.to_thread(
            self.queue.enqueue_admitted, batch, worker, channel, validate_worker=self.config.worker,
        )
        notification = await self.doorbell.deliver(notification_id)
        return {"batch_id": batch.batch_id, "worker": worker, "notification": notification}

    async def ring_doorbell(self, batch_id: str, worker: str, request_id: str, *, channel: Channel) -> DeliveryReceipt:
        self._validate_destination(channel)
        notification_id = await asyncio.to_thread(
            self.queue.ring, batch_id, worker, request_id, channel, validate_worker=self.config.worker,
        )
        return await self.doorbell.deliver(notification_id)

    async def add_instruction(self, task_id: str, request_id: str, instruction: Instruction) -> ChangeDelivery:
        normalized = _instruction_adapter.validate_python(instruction)
        notification_ids = await asyncio.to_thread(self.queue.change, task_id, request_id, "instruction", normalized)
        return {"notifications": await self._deliver_changes(notification_ids)}

    async def reassign_task(self, task_id: str, request_id: str, worker: str) -> ChangeDelivery:
        notification_ids = await asyncio.to_thread(
            self.queue.change, task_id, request_id, "reassign", worker, validate_worker=self.config.worker,
        )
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

    def find_results(
        self, worker: str, start: str, until: str, *, limit: int = DEFAULT_PAGE_LIMIT, cursor: str | None = None,
    ) -> ResultPage:
        return self.queue.find_results(worker, start, until, limit=limit, cursor=cursor)

    def set_result_review(
        self, task_id: str, *, flagged: bool, expected_generation: int, expected_epoch: str,
    ) -> ReviewReceipt:
        return self.queue.set_result_review(
            task_id, flagged=flagged, expected_generation=expected_generation, expected_epoch=expected_epoch,
        )
