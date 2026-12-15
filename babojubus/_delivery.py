from dataclasses import dataclass
from typing import Literal


@dataclass(frozen=True)
class Notice:
    id: str
    worker: str
    batch: str
    kind: str
    task: str | None
    reserved_at: int


@dataclass(frozen=True)
class Outcome:
    state: Literal["accepted", "failed", "uncertain"]
    detail: str


@dataclass(frozen=True)
class EventOutcome(Outcome):
    retryable: bool = False
