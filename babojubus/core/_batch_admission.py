"""Admit a batch: check its identity, then freeze each task into the exact JSON to store.

Callers hand over tasks in submission order and receive payloads in that order.
Changing a task afterwards cannot change what was admitted.
"""

from collections.abc import Iterable, Iterator
from dataclasses import InitVar, dataclass, field
from typing import Any, Final, Literal

from ._wire_rules import identifier
from .errors import BridgeRejection
from .task_snapshot import LEGACY_TASK_ERROR, Task, freeze_task, parse_task_json


MAX_BATCH_TASKS: Final[int] = 6


def validate_batch_identity(batch_id: str, task_count: int) -> None:
    identifier(batch_id)
    if not 1 <= task_count <= MAX_BATCH_TASKS:
        raise BridgeRejection("A batch must contain 1–6 tasks.")


@dataclass(frozen=True, slots=True)
class AdmittedBatch:
    """Package-internal batch of validated task JSON in submission order."""

    batch_id: str
    tasks: InitVar[list[Task]]
    payloads: tuple[str, ...] = field(init=False)

    def __post_init__(self, tasks: list[Task]) -> None:
        payloads = tuple(text for _, text in _validated_v2_payloads(self.batch_id, tasks))
        object.__setattr__(self, "payloads", payloads)


def _validated_v2_payloads(batch_id: str, tasks: list[Task]) -> Iterator[tuple[dict[str, Any], str]]:
    validate_batch_identity(batch_id, len(tasks))
    for task in tasks:
        frozen = freeze_task(task)
        yield frozen.payload, frozen.canonical_json


def admit_batch(batch_id: str, tasks: list[Task]) -> AdmittedBatch:
    """Validate each v2 task and freeze its exact storage JSON in submission order."""
    return AdmittedBatch(batch_id, tasks)


def validate_batch_submission(batch_id: str, tasks: list[Task]) -> list[dict[str, Any]]:
    return [payload for payload, _ in _validated_v2_payloads(batch_id, tasks)]


AdmissionStage = Literal["parse", "freeze"]


class TaskAdmissionError(ValueError):
    """Stage-tagged raw task admission failure for adapter-specific translation."""

    def __init__(self, stage: AdmissionStage, cause: BaseException):
        self.stage = stage
        self.cause = cause
        super().__init__(str(cause))


def admit_submitted_tasks(batch_id: str, tasks: list[Task]) -> AdmittedBatch:
    """Validate every Task type, then every v2 version, then admit the batch."""
    if any(not isinstance(task, Task) for task in tasks):
        raise BridgeRejection("Expected Task instances.")
    if any(getattr(task, "task_version", None) != 2 for task in tasks):
        raise BridgeRejection(LEGACY_TASK_ERROR)
    return admit_batch(batch_id, tasks)


def admit_task_documents(batch_id: str, documents: Iterable[str | bytes]) -> AdmittedBatch:
    """Strictly parse ordered raw task documents, then use the same freeze path."""
    tasks: list[Task] = []
    documents = iter(documents)
    while True:
        try:
            document = next(documents)
        except StopIteration:
            break
        try:
            tasks.append(parse_task_json(document))
        except (ValueError, UnicodeError, RecursionError) as error:
            raise TaskAdmissionError("parse", error) from error
    try:
        return admit_batch(batch_id, tasks)
    except (ValueError, BridgeRejection) as error:
        raise TaskAdmissionError("freeze", error) from error
