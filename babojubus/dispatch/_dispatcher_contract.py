"""The Dispatcher operations and results shared by the local and remote adapters."""

from __future__ import annotations

from typing import Literal, Protocol

# Pydantic builds tool schemas from these types and rejects typing.TypedDict before Python 3.12.
from typing_extensions import TypedDict

from ..core._batch_admission import AdmittedBatch
from ..core._delivery import Channel, DeliveryReceipt
from ._destination import Destination
from ..core._hub_status import BatchStatus
from ..core._incident_review import DEFAULT_PAGE_LIMIT, ResultPage, ReviewReceipt
from ..core._task_outcome import Instruction
from ..core._work_protocol import RegisteredWorker
from ..core.task_snapshot import Task


BatchSubmission = TypedDict("BatchSubmission", {"batch_id": str, "worker": str, "notification": DeliveryReceipt})
ChangeDelivery = TypedDict("ChangeDelivery", {"notifications": list[DeliveryReceipt]})


class WorkerSelection(TypedDict):
    worker: str
    reason: Literal["explicit", "remote_default", "standalone_default", "sole_registered"]


class WorkerListEntry(RegisteredWorker):
    is_default: bool


class WorkerDirectory(TypedDict):
    workers: list[WorkerListEntry]
    default_worker: str | None
    default_missing: bool


class DispatcherOperations(Protocol):
    def list_workers(self) -> WorkerDirectory:
        """List the Workers registered at this destination and mark this configuration's default."""
        ...

    def resolve_worker(self) -> WorkerSelection:
        """Select the Worker for new work that names none, without sending or storing anything."""
        ...

    async def batch_send(
        self, batch_id: str, worker: str | None, tasks: list[Task], *, channel: Channel,
        destination: Destination | None = None,
    ) -> BatchSubmission:
        """Submit tasks. Only raw work, without an approved destination, may leave the Worker to be selected.

        Name the original Worker when retrying, because the selection can have changed.
        """
        ...

    async def send_admitted(
        self, batch: AdmittedBatch, worker: str, *, channel: Channel,
    ) -> BatchSubmission:
        """Submit a batch admitted while it was read, to a Worker chosen before that."""
        ...

    async def ring_doorbell(
        self, batch_id: str, worker: str, request_id: str, *, channel: Channel,
    ) -> DeliveryReceipt: ...

    async def add_instruction(
        self, task_id: str, request_id: str, instruction: Instruction,
    ) -> ChangeDelivery: ...

    async def reassign_task(self, task_id: str, request_id: str, worker: str) -> ChangeDelivery: ...

    def batch_status(self, batch_id: str, *, wait: int = 0) -> BatchStatus: ...

    def find_results(
        self, worker: str, start: str, until: str, *, limit: int = DEFAULT_PAGE_LIMIT, cursor: str | None = None,
    ) -> ResultPage: ...

    def set_result_review(
        self, task_id: str, *, flagged: bool, expected_generation: int, expected_epoch: str,
    ) -> ReviewReceipt: ...
