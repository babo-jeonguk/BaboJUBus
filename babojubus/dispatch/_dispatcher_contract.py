"""The Dispatcher operations and results shared by the local and remote adapters."""

from __future__ import annotations

from typing import Protocol, TypedDict

from ..core._batch_admission import AdmittedBatch
from ..core._delivery import Channel, DeliveryReceipt
from ._destination import Destination
from ..core._hub_status import BatchStatus
from ..core._task_outcome import Instruction
from ..core.task_snapshot import Task


BatchSubmission = TypedDict("BatchSubmission", {"batch_id": str, "notification": DeliveryReceipt})
ChangeDelivery = TypedDict("ChangeDelivery", {"notifications": list[DeliveryReceipt]})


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
