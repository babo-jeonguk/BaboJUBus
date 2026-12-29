"""Remote Dispatcher client backed by the Hub's authenticated work API."""

from __future__ import annotations

import asyncio
import os
import time
from pathlib import Path
from typing import Any

from pydantic import TypeAdapter

from ..core._batch_admission import AdmittedBatch, admit_submitted_tasks
from ..core._delivery import Channel, DeliveryReceipt
from ._destination import Destination, Remote as RemoteDestination
from ._dispatch_target import (
    bind_dispatch_target,
    list_workers,
    resolve_worker,
    submission_worker,
    validate_channel,
)
from ._dispatcher_contract import BatchSubmission, ChangeDelivery, WorkerDirectory, WorkerSelection
from ..core._hub_status import BatchStatus
from ..core._incident_review import (
    DEFAULT_PAGE_LIMIT,
    ResultPage,
    ReviewReceipt,
    parse_window,
    validate_page_args,
    validate_review_request,
)
from ..core._task_outcome import Instruction, TERMINAL_STATES
from ..core._wire_rules import identifier, valid_text
from ..core._work_protocol import RawWorkCall, call_work
from ..core.config import Config
from ..core.errors import BridgeError, BridgeRejection
from .remote import PinnedWorkCall, public_config_errors
from ..core.task_snapshot import Task


_instruction_adapter = TypeAdapter(Instruction)


class RemoteDispatcher:
    """DispatcherOperations over one pinned, verified remote node destination."""

    def __init__(
        self, config: Config, config_path: str | os.PathLike[str],
        expected_destination: RemoteDestination, *,
        work_call: RawWorkCall | None = None,
    ) -> None:
        if config.mode != "remote" or config.remote is None:
            raise BridgeError("REMOTE_MODE_REQUIRED", "Remote mode configuration is required.")
        if not isinstance(expected_destination, RemoteDestination):
            raise BridgeError("REMOTE_DESTINATION_REQUIRED", "A verified remote destination is required.")
        self._config_path = config_path
        self._destination = expected_destination
        self._work_call = (
            PinnedWorkCall(config_path, expected_destination) if work_call is None else work_call
        )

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

    def _current_config(self) -> Config:
        # Honor a default edited since this Dispatcher started, but only for the same enrolled node.
        with public_config_errors():
            config = Config.load_verified(Path(self._config_path))
        bind_dispatch_target(config, self._config_path, self._destination)
        return config

    def list_workers(self) -> WorkerDirectory:
        return list_workers(
            self._current_config(), self._config_path, self._destination, work_call=self._work_call,
        )

    def resolve_worker(self) -> WorkerSelection:
        return resolve_worker(
            self._current_config(), self._config_path, self._destination, work_call=self._work_call,
        )

    async def batch_send(
        self, batch_id: str, worker: str | None, tasks: list[Task], *, channel: Channel,
        destination: Destination | None = None,
    ) -> BatchSubmission:
        worker = await submission_worker(
            worker, expected_destination=self._destination, destination=destination,
            channel=channel, resolve_new=self.resolve_worker,
        )
        admitted = admit_submitted_tasks(batch_id, tasks)
        return await self.send_admitted(admitted, worker, channel=channel)

    async def send_admitted(
        self, batch: AdmittedBatch, worker: str, *, channel: Channel,
    ) -> BatchSubmission:
        if not isinstance(batch, AdmittedBatch):
            raise BridgeRejection("Expected an AdmittedBatch.")
        validate_channel(channel)
        if not isinstance(worker, str) or not worker or len(worker) > 128:
            raise BridgeRejection("Expected a registered destination worker ID.")
        body = {
            "batch_id": batch.batch_id, "worker": worker,
            "channel": channel, "tasks": list(batch.payloads),
        }
        reply = await asyncio.to_thread(call_work, self._work_call, "submit", body)
        return {"batch_id": reply["batch_id"], "worker": worker, "notification": reply["notification"]}

    async def ring_doorbell(
        self, batch_id: str, worker: str, request_id: str, *, channel: Channel,
    ) -> DeliveryReceipt:
        validate_channel(channel)
        self._bounded_identifier(batch_id, "batch_id")
        self._bounded_identifier(request_id, "request_id")
        if not isinstance(worker, str) or not worker or len(worker) > 128:
            raise BridgeRejection("Expected a registered destination worker ID.")
        body = {
            "batch_id": batch_id, "worker": worker,
            "request_id": request_id, "channel": channel,
        }
        return await asyncio.to_thread(call_work, self._work_call, "ring", body)

    async def add_instruction(self, task_id: str, request_id: str, instruction: Instruction) -> ChangeDelivery:
        normalized = _instruction_adapter.validate_python(instruction)
        self._bounded_task_id(task_id)
        self._bounded_identifier(request_id, "request_id")
        body = {"task_id": task_id, "request_id": request_id, "instruction": normalized}
        return await asyncio.to_thread(call_work, self._work_call, "instruction", body)

    async def reassign_task(self, task_id: str, request_id: str, worker: str) -> ChangeDelivery:
        self._bounded_task_id(task_id)
        self._bounded_identifier(request_id, "request_id")
        if not isinstance(worker, str) or not worker or len(worker) > 128:
            raise BridgeRejection("Expected a registered destination worker ID.")
        body = {"task_id": task_id, "request_id": request_id, "worker": worker}
        return await asyncio.to_thread(call_work, self._work_call, "reassign", body)

    def batch_status(self, batch_id: str, *, wait: int = 0) -> BatchStatus:
        if not isinstance(wait, int) or isinstance(wait, bool) or wait < 0:
            raise BridgeRejection("--wait must be zero or a positive number of seconds.")
        self._bounded_identifier(batch_id, "batch_id")
        deadline = time.monotonic() + wait
        while True:
            status = call_work(self._work_call, "status", {"batch_id": batch_id})
            if wait == 0 or all(task["state"] in TERMINAL_STATES for task in status["tasks"]):
                return status
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                return status
            time.sleep(min(2, remaining))

    def find_results(
        self, worker: str, start: str, until: str, *, limit: int = DEFAULT_PAGE_LIMIT, cursor: str | None = None,
    ) -> ResultPage:
        self._bounded_identifier(worker, "worker")
        parse_window(start, until)
        validate_page_args(limit, cursor)
        return call_work(self._work_call, "find_results", {
            "worker": worker, "from_utc": start, "until_utc": until, "limit": limit, "cursor": cursor,
        })

    def set_result_review(
        self, task_id: str, *, flagged: bool, expected_generation: int, expected_epoch: str,
    ) -> ReviewReceipt:
        validate_review_request(
            task_id, flagged=flagged, expected_generation=expected_generation, expected_epoch=expected_epoch,
        )
        return call_work(self._work_call, "set_result_review", {
            "task_id": task_id, "flagged": flagged,
            "expected_generation": expected_generation, "expected_epoch": expected_epoch,
        })
