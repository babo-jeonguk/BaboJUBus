import hashlib
import hmac
import json
import re
import secrets
import sqlite3
import time
from collections.abc import Callable, Iterator
from dataclasses import InitVar, dataclass, field
from json import JSONDecodeError
from pathlib import PurePosixPath
from typing import Annotated, Any, Final, Literal, NamedTuple, NotRequired, Protocol, TypedDict, get_args

from pydantic import BaseModel, ConfigDict, Field, StringConstraints, ValidationError, model_serializer, model_validator

from .errors import BridgeRejection, PublicBridgeError

from . import _notifications
from ._encoding import encoded as encoded, load_unique_json
from ._notifications import NotificationStatus
from ._hub_storage import DEFAULT_COMPLETED_RETENTION
from ._storage import SCHEMA as SCHEMA, _Store
from .config import identifier
from .model_catalog import EffortId, ModelId
from .profiles import ProfileId


Clock = Callable[[], float]
Parallelism = 6
HUB_STATUS_NOTIFICATION_LIMIT: Final = 100
HUB_STATUS_ATTEMPT_LIMIT: Final = 20
LEGACY_TASK_ERROR: Final = "Legacy task format; prepare and approve a new v2 task."
MAX_TASK_PATHS = 100
MAX_ARTIFACT_BYTES: Final = 512 * 1024
_UTF8_CHUNK_CHARS = 8192
DIFF_ARTIFACT = ".dot-bridge/diff.patch"
Instruction = Annotated[str, StringConstraints(strip_whitespace=True, min_length=1, max_length=16000)]
TerminalOutcome = Literal["completed", "unverified", "blocked"]
TaskState = Literal["queued", "claimed", "expired"] | TerminalOutcome
TERMINAL_STATES: Final[frozenset[str]] = frozenset(get_args(TerminalOutcome)) | {"expired"}


def validate_path(path: str):
    relative = PurePosixPath(path)
    if (
        relative.is_absolute() or not relative.parts or str(relative) != path
        or ".." in relative.parts or "\\" in path or any(ord(char) < 32 for char in path)
    ):
        raise ValueError("allowed_paths must contain normalized project-relative file paths.")


class Task(BaseModel):
    model_config = ConfigDict(extra="forbid", hide_input_in_errors=True)
    task_version: Literal[2] = Field(
        description="Application task wire version. Must be 2; legacy tasks must be reprepared and approved.",
    )
    project: Annotated[str, StringConstraints(strip_whitespace=True, min_length=1, max_length=160)] = Field(
        description="Project label only; not a repository locator or access grant.",
    )
    instruction: Instruction = Field(
        description="Approved objective and reporting contract; cannot expand repository, commit or path scope.",
    )
    model: ModelId = Field(description="Requested model, not execution evidence.")
    effort: EffortId = Field(description="Requested reasoning effort, not execution evidence.")
    allowed_paths: list[str] = Field(
        min_length=1, max_length=MAX_TASK_PATHS,
        description="1–100 unique normalized project-relative POSIX paths limiting artifact keys; not a permission boundary or sandbox and does not restrict independent access.",
    )
    artifacts: dict[str, str] = Field(
        min_length=1, max_length=MAX_TASK_PATHS,
        description="1–100 supplied untrusted primary review inputs keyed by allowed_paths; subset allowed, at most 512 KiB combined UTF-8.",
    )
    committed_paths: list[str] = Field(
        default_factory=list, max_length=MAX_TASK_PATHS,
        description="Subset of allowed_paths recorded by prepare from committed includes; scope metadata, not proof of repository identity or path provenance.",
    )
    profile_id: ProfileId | None = Field(
        default=None,
        description="Optional informational request-profile provenance resolved before approval; not a permission grant or execution evidence.",
    )

    @model_validator(mode="before")
    @classmethod
    def reject_legacy_shape(cls, data):
        if isinstance(data, dict):
            version = data.get("task_version")
            if "role" in data or "profile" in data:
                if version == 2:
                    raise ValueError("Task format v2 does not allow role or profile.")
                raise ValueError(LEGACY_TASK_ERROR)
            if "task_version" not in data or version == 1:
                raise ValueError(LEGACY_TASK_ERROR)
        return data

    @model_validator(mode="after")
    def validate_artifacts(self):
        if len(set(self.allowed_paths)) != len(self.allowed_paths):
            raise ValueError("allowed_paths contains duplicates.")
        for path in self.allowed_paths:
            validate_path(path)
        if set(self.artifacts) - set(self.allowed_paths):
            raise ValueError("Every artifact must be within the exact list of allowed_paths.")
        if len(set(self.committed_paths)) != len(self.committed_paths):
            raise ValueError("committed_paths contains duplicates.")
        for path in self.committed_paths:
            validate_path(path)
        if set(self.committed_paths) - set(self.allowed_paths):
            raise ValueError("Every committed path must be within allowed_paths.")
        if DIFF_ARTIFACT in self.committed_paths:
            raise ValueError("committed_paths cannot include the generated diff path.")
        if self.committed_paths:
            diff = self.artifacts.get(DIFF_ARTIFACT, "")
            match = re.match(r"Base commit ([0-9a-f]+)\nHead commit ([0-9a-f]+)\n", diff)
            if not match or len(match.group(1)) not in (40, 64) or len(match.group(1)) != len(match.group(2)):
                raise ValueError("committed_paths requires a valid prepared diff preamble.")
        total_bytes = 0
        for content in self.artifacts.values():
            for start in range(0, len(content), _UTF8_CHUNK_CHARS):
                chunk = content[start:start + _UTF8_CHUNK_CHARS]
                total_bytes += len(chunk.encode("utf-8"))
                if total_bytes > MAX_ARTIFACT_BYTES:
                    raise ValueError("Keep the task's text artifacts within 512 KiB.")
        return self

    @model_serializer(mode="wrap")
    def serialize_wire_payload(self, handler):
        data = handler(self)
        if self.profile_id is None:
            data.pop("profile_id", None)
        return data


def task_wire_payload(task: Task) -> dict[str, Any]:
    """Return the canonical v2 task payload without absent optional fields."""
    payload = task.model_dump()
    if payload.get("profile_id") is None:
        payload.pop("profile_id", None)
    if not payload.get("committed_paths"):
        payload.pop("committed_paths", None)
    return payload


def _is_legacy_error(error: ValidationError) -> bool:
    return any(
        issue.get("type") == "value_error" and LEGACY_TASK_ERROR in issue.get("msg", "")
        for issue in error.errors()
    )


def parse_task_json(raw: str | bytes) -> Task:
    """Parse strict v2 task JSON, rejecting duplicate keys and legacy tasks."""
    text = raw.decode("utf-8") if isinstance(raw, bytes) else raw
    try:
        load_unique_json(text, document="Task JSON")
    except JSONDecodeError:
        try:
            return Task.model_validate_json(text)
        except ValidationError as error:
            raise ValueError(_task_validation_reason(error)) from None
    except RecursionError:
        raise ValueError("Task JSON is not valid JSON.") from None
    try:
        return Task.model_validate_json(text)
    except ValidationError as error:
        if _is_legacy_error(error):
            raise ValueError(LEGACY_TASK_ERROR) from None
        raise ValueError(_task_validation_reason(error)) from None


def _task_validation_reason(error: ValidationError) -> str:
    details = error.errors(include_input=False, include_context=False, include_url=False)
    if details and details[0]["type"] == "json_invalid":
        return "Task JSON is not valid JSON."
    issues: list[str] = []
    for issue in details:
        location = ".".join(str(part) for part in issue["loc"]) or "task"
        message = issue["msg"]
        if message.startswith("Value error, "):
            message = message[len("Value error, "):]
        entry = f"{location}: {message}"
        if entry not in issues:
            issues.append(entry)
    return "Invalid task JSON: " + "; ".join(issues) + "."


def _stored_task(raw: str | bytes) -> Task:
    """Strictly validate a stored v2 payload without legacy defaults or tolerant parsing."""
    return parse_task_json(raw)


def validate_batch_identity(batch_id: str, task_count: int) -> None:
    identifier(batch_id)
    if not 1 <= task_count <= Parallelism:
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
        if not isinstance(task, Task) or getattr(task, "task_version", None) != 2:
            raise BridgeRejection(
                LEGACY_TASK_ERROR if not isinstance(task, Task) else "Task wire version must be 2.",
            )
        payload = task_wire_payload(task)
        canonical_json = encoded(payload)
        validated = _stored_task(canonical_json)
        if validated.task_version != 2:
            raise BridgeRejection("Task wire version must be 2.")
        yield payload, canonical_json


def admit_batch(batch_id: str, tasks: list[Task]) -> AdmittedBatch:
    """Validate each v2 task and freeze its exact storage JSON in submission order."""
    return AdmittedBatch(batch_id, tasks)


def validate_batch_submission(batch_id: str, tasks: list[Task]) -> list[dict[str, Any]]:
    return [payload for payload, _ in _validated_v2_payloads(batch_id, tasks)]


class Result(BaseModel):
    model_config = ConfigDict(extra="forbid", hide_input_in_errors=True)
    outcome: TerminalOutcome = Field(
        description="completed requires a substantive answer with independently verified matching actual model, effort and a verifiable completed-run reference. "
        "Use unverified when an answer exists but evidence is missing, partial or mismatched. "
        "Use blocked only when no answer was produced.",
    )
    body: Annotated[str, StringConstraints(strip_whitespace=True, min_length=1, max_length=100000)] = Field(
        description="Substantive findings or the blocker and any partial findings. "
        "Report start, answer, sources used, conflicts or limits, and evidence verification separately, explaining missing or mismatched evidence.",
    )
    model: ModelId | None = Field(
        default=None,
        description="Independently verified actual model. Omit if unknown or unsupported and explain mismatches in body.",
    )
    effort: EffortId | None = Field(
        default=None,
        description="Independently verified actual reasoning effort. Omit if unknown and explain mismatches in body.",
    )
    run_reference: Annotated[str, StringConstraints(strip_whitespace=True, min_length=1, max_length=500)] | None = Field(
        default=None, description="Verifiable completed-run reference, not a task ID or claim token; omit if unavailable.",
    )


class Claim(TypedDict):
    task_id: str
    batch_id: str
    revision: int
    claim_token: str
    lease_until: int
    task_version: Literal[2]
    project: str
    model: ModelId
    effort: EffortId
    profile_id: NotRequired[str]


class _TaskUpdate(TypedDict):
    revision: int
    instruction: str


class TaskView(TypedDict):
    task_version: Literal[2]
    project: str
    instruction: str
    model: ModelId
    effort: EffortId
    allowed_paths: list[str]
    artifacts: dict[str, str]
    committed_paths: list[str]
    profile_id: NotRequired[str]
    task_id: str
    batch_id: str
    revision: int
    lease_until: int
    updates: list[_TaskUpdate]


class ProgressReceipt(TypedDict):
    revision: int
    lease_until: int


class SubmitReceipt(TypedDict):
    task_id: str
    state: TerminalOutcome


class TaskStatus(TypedDict):
    task_id: str
    worker: str
    state: TaskState
    revision: int
    claimed_at: int | None
    lease_until: int | None
    progress: str | None
    result: dict[str, Any] | None


class BatchStatus(TypedDict):
    batch_id: str
    tasks: list[TaskStatus]
    notifications: list[NotificationStatus]


class DispatcherQueue(Protocol):
    """Queue capability used by Dispatcher submissions and follow-ups."""

    def enqueue_admitted(
        self, batch: AdmittedBatch, worker: str, channel: str, *,
        validate_worker: Callable[[str], None] | None = None,
    ) -> str: ...

    def status(self, batch: str) -> BatchStatus: ...

    def ring(
        self, batch: str, worker: str, request_id: str, channel: str, *,
        validate_worker: Callable[[str], None] | None = None,
    ) -> str: ...

    def change(
        self, task_id: str, request_id: str, operation: Literal["instruction", "reassign"], value: str, *,
        validate_worker: Callable[[str], None] | None = None,
    ) -> list[str]: ...


class _Changed(NamedTuple):
    batch: str
    worker: str
    revoked_worker: str | None


class _Claims:
    def __init__(
        self, db: sqlite3.Connection, now: int, lease_seconds: int,
        records=None,
    ):
        self._db = db
        self._now = now
        self._lease_seconds = lease_seconds
        self._records = records

    def acquire(self, worker: str, limit: int, batch: str | None) -> list[Claim]:
        self._expire(worker)
        active = self._db.execute(
            "SELECT count(*) FROM tasks WHERE worker = ? AND state = 'claimed'", (worker,)
        ).fetchone()[0]
        available = min(limit, max(0, Parallelism - active))
        if available == 0:
            return []
        rows = self._db.execute(
            """SELECT id, batch, revision, payload FROM tasks WHERE worker = ? AND state = 'queued'
               AND (? IS NULL OR batch = ?) ORDER BY rowid LIMIT ?""",
            (worker, batch, batch, available),
        ).fetchall()
        claims: list[Claim] = []
        expiration = self._now + self._lease_seconds
        for row in rows:
            payload = self._records.open_task_payload(row["id"], row["payload"])
            task = _stored_task(payload)
            token = secrets.token_urlsafe(24)
            stored_token = self._records.protect_claim(row["id"], worker, token)
            self._db.execute(
                """UPDATE tasks SET state = 'claimed', claim_token = ?, claimed_at = ?, lease_until = ?
                   WHERE id = ?""",
                (stored_token, self._now, expiration, row["id"]),
            )
            claim: Claim = {
                "task_version": task.task_version,
                "task_id": row["id"], "batch_id": row["batch"], "revision": row["revision"],
                "claim_token": token, "lease_until": expiration,
                "project": task.project, "model": task.model, "effort": task.effort,
            }
            if task.profile_id is not None:
                claim["profile_id"] = task.profile_id
            claims.append(claim)
        return claims

    def status(self, batch: str, *, expire_all: bool = True) -> list[TaskStatus]:
        if expire_all:
            self._expire()
        else:
            self._expire(batch=batch)
        tasks = []
        for row in self._db.execute(
            """SELECT id AS task_id, worker, state, revision, claimed_at, lease_until, progress, result
               FROM tasks WHERE batch = ? ORDER BY rowid""",
            (batch,),
        ):
            progress = None
            if row["progress"] is not None:
                progress = self._records.open_task_progress(row["task_id"], row["progress"])
            result = None
            if row["result"] is not None:
                result = json.loads(self._records.open_task_result(row["task_id"], row["result"]))
            tasks.append(TaskStatus(
                task_id=row["task_id"], worker=row["worker"], state=row["state"], revision=row["revision"],
                claimed_at=row["claimed_at"], lease_until=row["lease_until"], progress=progress,
                result=result,
            ))
        return tasks

    def _expire(self, worker: str | None = None, batch: str | None = None) -> None:
        self._db.execute(
            """UPDATE tasks SET state = 'queued', claim_token = NULL, lease_until = NULL, progress = NULL
               WHERE state = 'claimed' AND lease_until <= ?
                 AND (? IS NULL OR worker = ?) AND (? IS NULL OR batch = ?)""",
            (self._now, worker, worker, batch, batch),
        )

    def read(self, worker: str, task_id: str, token: str) -> TaskView:
        task = self._owned(worker, task_id, token)
        instructions = [
            _TaskUpdate(
                revision=row["revision"],
                instruction=self._records.open_change_value(row["request_id"], row["value"]),
            )
            for row in self._db.execute(
                """SELECT request_id, revision, value FROM changes
                   WHERE task = ? AND operation = 'instruction' ORDER BY revision""",
                (task_id,),
            )
        ]
        payload = _stored_task(self._records.open_task_payload(task_id, task["payload"]))
        view: TaskView = {
            "task_version": payload.task_version,
            "project": payload.project,
            "instruction": payload.instruction,
            "model": payload.model,
            "effort": payload.effort,
            "allowed_paths": list(payload.allowed_paths),
            "artifacts": dict(payload.artifacts),
            "committed_paths": list(payload.committed_paths),
            "task_id": task_id, "batch_id": task["batch"],
            "revision": task["revision"], "lease_until": task["lease_until"], "updates": instructions,
        }
        if payload.profile_id is not None:
            view["profile_id"] = payload.profile_id
        return view

    def renew(self, worker: str, task_id: str, token: str, progress: str) -> ProgressReceipt:
        task = self._owned(worker, task_id, token)
        expiration = self._now + self._lease_seconds
        stored_progress = self._records.seal_task_progress(task_id, progress)
        self._db.execute(
            "UPDATE tasks SET progress = ?, lease_until = ? WHERE id = ?",
            (stored_progress, expiration, task_id),
        )
        return {"revision": task["revision"], "lease_until": expiration}

    def finish(self, worker: str, task_id: str, token: str, revision: int, result: Result) -> SubmitReceipt:
        task = self._owned(worker, task_id, token, allow_terminal=True)
        if revision != task["revision"]:
            raise BridgeRejection("Task revision changed. Read the task again and incorporate the latest instructions.")
        body = encoded(result.model_dump())
        if task["result"] is not None:
            existing = self._records.open_task_result(task_id, task["result"])
            if body == existing:
                return {"task_id": task_id, "state": task["state"]}
            raise BridgeRejection("A different result was already submitted.")
        requested = _stored_task(self._records.open_task_payload(task_id, task["payload"]))
        matching = (
            result.model == requested.model
            and result.effort == requested.effort
            and bool(result.run_reference)
        )
        if result.outcome == "completed" and not matching:
            raise BridgeRejection(
                "Completed reviews need the requested model, effort and a run reference. "
                "Report unverified if an answer was produced, or blocked if not."
            )
        if result.outcome == "unverified" and matching:
            raise BridgeRejection(
                "Unverified reviews cannot include complete matching execution evidence. "
                "Report completed if verified, or omit unverifiable fields."
            )
        stored_result = self._records.seal_task_result(task_id, body)
        if self._records.is_hub:
            self._db.execute(
                """UPDATE tasks SET state = ?, result = ?, lease_until = NULL,
                          terminal_at = COALESCE(terminal_at, ?) WHERE id = ?""",
                (result.outcome, stored_result, self._now, task_id),
            )
        else:
            self._db.execute(
                "UPDATE tasks SET state = ?, result = ?, lease_until = NULL WHERE id = ?",
                (result.outcome, stored_result, task_id),
            )
        return {"task_id": task_id, "state": result.outcome}

    def change(
        self, task_id: str, request_id: str, operation: Literal["instruction", "reassign"], value: str,
        *, owner: str | None = None, validate_worker: Callable[[str], None] | None = None,
    ) -> _Changed | None:
        if operation not in ("instruction", "reassign"):
            raise BridgeRejection("Unknown task change operation.")
        task = None
        if owner is not None:
            # Authorize task existence by owning node before replaying a completed task's request,
            # but do not require the task to still be active until a new request is applied.
            task = self._db.execute(
                """SELECT tasks.* FROM tasks
                   JOIN dispatcher_batches ON tasks.batch = dispatcher_batches.ref
                   WHERE tasks.id = ? AND dispatcher_batches.owner = ?""",
                (task_id, owner),
            ).fetchone()
            if task is None:
                raise BridgeRejection("Expected an active task.")
        previous = self._db.execute("SELECT * FROM changes WHERE request_id = ?", (request_id,)).fetchone()
        if previous:
            previous_value = self._records.open_change_value(previous["request_id"], previous["value"])
            if (previous["task"], previous["operation"], previous_value) != (task_id, operation, value):
                raise BridgeRejection("This change request ID was already used.")
            return None
        if owner is None:
            task = self._db.execute("SELECT * FROM tasks WHERE id = ?", (task_id,)).fetchone()
        if task and task["state"] == "expired":
            raise BridgeRejection("This task has expired.")
        if operation == "reassign" and validate_worker is not None:
            validate_worker(value)
        if not task or task["state"] not in ("queued", "claimed"):
            raise BridgeRejection("Expected an active task.")
        revision = task["revision"] + 1
        if operation == "reassign" and task["worker"] == value:
            raise BridgeRejection("The task is already assigned to that worker.")
        stored_value = self._records.seal_change_value(request_id, value)
        self._db.execute(
            "INSERT INTO changes VALUES (?, ?, ?, ?, ?, ?)",
            (request_id, task_id, operation, stored_value, revision, self._now),
        )
        if operation == "reassign":
            self._db.execute(
                """UPDATE tasks SET worker = ?, revision = ?, state = 'queued', claim_token = NULL,
                       claimed_at = NULL, lease_until = NULL, progress = NULL WHERE id = ?""",
                (value, revision, task_id),
            )
            revoked_worker = task["worker"] if self._live(task) else None
            return _Changed(task["batch"], value, revoked_worker)
        self._db.execute("UPDATE tasks SET revision = ? WHERE id = ?", (revision, task_id))
        return _Changed(task["batch"], task["worker"], None)

    def _owned(
        self, worker: str, task_id: str, token: str, *, allow_terminal: bool = False,
    ) -> sqlite3.Row:
        task = self._db.execute(
            "SELECT * FROM tasks WHERE id = ? AND worker = ?",
            (task_id, worker),
        ).fetchone()
        if task is not None and task["state"] == "expired":
            if allow_terminal:
                raise BridgeRejection("Task result has expired.")
            raise BridgeRejection("Task claim is invalid, reassigned, expired, or already finished.")
        if task is not None and self._records.verify_claim(
            task_id, worker, token, task["claim_token"],
        ) and (
            self._live(task)
            or (allow_terminal and task["state"] in TERMINAL_STATES)
        ):
            # Every claim-bound operation, including progress renewal, must prove the stored
            # task is readable before mutating or renewing its lease.
            _stored_task(self._records.open_task_payload(task_id, task["payload"]))
            return task
        raise BridgeRejection("Task claim is invalid, reassigned, expired, or already finished.")

    def _live(self, task: sqlite3.Row) -> bool:
        return task["state"] == "claimed" and task["lease_until"] > self._now


def _new_hub_ref() -> str:
    return f"batch-{secrets.token_hex(16)}"


def _allocate_hub_ref(db: sqlite3.Connection) -> str:
    while True:
        ref = _new_hub_ref()
        if not db.execute("SELECT 1 FROM batches WHERE id = ?", (ref,)).fetchone():
            return ref


class _DispatcherCore:
    """Shared dispatcher operations; subclasses bind storage identity and ownership."""

    def __init__(
        self, store: _Store, lease_seconds: int, *, clock: Clock = time.time, owner: str | None = None,
        authorize: Callable[[sqlite3.Connection], None] | None = None,
    ):
        self._store = store
        self.database: str = store.database
        self.lease_seconds = lease_seconds
        self._clock = clock
        self._owner = owner
        self._authorize = authorize

    def _authorize_in(self, db: sqlite3.Connection) -> None:
        if self._authorize is not None:
            self._authorize(db)

    @property
    def owner(self) -> str | None:
        return self._owner

    def _require_dispatcher(self) -> None:
        if self._store.is_hub and self._owner is None:
            raise BridgeRejection("A Hub dispatcher queue requires a bound node identity.")

    def _prune_in(self, db: sqlite3.Connection, now: int, local_id: str) -> None:
        if self._store.is_hub:
            ref = self._batch_ref(db, local_id)
            self._store.prune_completed_in(db, now, limit=20, priority=ref)

    def _batch_ref(self, db: sqlite3.Connection, local_id: str) -> str | None:
        if self._store.is_hub:
            row = db.execute(
                "SELECT ref FROM dispatcher_batches WHERE owner = ? AND local_id = ?",
                (self._owner, local_id),
            ).fetchone()
            return row["ref"] if row else None
        row = db.execute("SELECT id FROM batches WHERE id = ?", (local_id,)).fetchone()
        return row["id"] if row else None

    def _allocate_batch_ref(self, db: sqlite3.Connection, local_id: str) -> str:
        return _allocate_hub_ref(db) if self._store.is_hub else local_id

    def _bind_batch(self, db: sqlite3.Connection, local_id: str, ref: str) -> None:
        if self._store.is_hub:
            db.execute(
                "INSERT INTO dispatcher_batches(owner, local_id, ref) VALUES (?, ?, ?)",
                (self._owner, local_id, ref),
            )

    def _event(self, namespace: str, key: str) -> str:
        if self._store.is_hub:
            return self._store.event_tag(self._owner, namespace, key)
        return f"{namespace}:{key}"

    def _change_keys(self, request_id: str) -> tuple[str, str]:
        event = self._event("change", request_id)
        if self._store.is_hub:
            return self._store.change_tag(self._owner, request_id), event
        return request_id, event

    def _ring_target(self, db: sqlite3.Connection, local_id: str, request_id: str) -> tuple[str, str]:
        if self._store.is_hub:
            ref = self._batch_ref(db, local_id)
            if ref is None:
                raise BridgeRejection("No active tasks in this batch for the specified worker.")
            return ref, self._event("ring", request_id)
        return local_id, self._event("ring", request_id)

    def enqueue(self, batch: str, worker: str, tasks: list[Task], channel: str) -> str:
        return self.enqueue_admitted(admit_batch(batch, tasks), worker, channel)

    def enqueue_admitted(
        self, batch: AdmittedBatch, worker: str, channel: str, *,
        validate_worker: Callable[[str], None] | None = None,
    ) -> str:
        """Store a batch from admit_batch and reserve its notification atomically."""
        self._require_dispatcher()
        with self._store.transaction() as db:
            self._authorize_in(db)
            now = int(self._clock())
            self._prune_in(db, now, batch.batch_id)
            return self._enqueue_admitted_in(
                db, batch, worker, channel, now, validate_worker=validate_worker,
            )

    def _enqueue_admitted_in(
        self, db: sqlite3.Connection, batch: AdmittedBatch, worker: str, channel: str, now: int,
        *, validate_worker: Callable[[str], None] | None = None,
    ) -> str:
        local_id = batch.batch_id
        payloads = batch.payloads
        records = self._store.accessor(db)
        if self._store.is_hub:
            expired_lookup = records.tombstone_lookup("batch", self._owner, local_id)
            if records.is_tombstoned("batch", expired_lookup):
                raise PublicBridgeError("BATCH_EXPIRED", "This batch has expired.")
        fingerprint = records.admission_fingerprint(
            self._owner, local_id, worker, payloads, channel,
        )
        ref = self._batch_ref(db, local_id)
        if ref is not None:
            previous = db.execute("SELECT submission_hash FROM batches WHERE id = ?", (ref,)).fetchone()
            if previous is None or not hmac.compare_digest(
                str(previous["submission_hash"]), str(fingerprint),
            ):
                raise PublicBridgeError("BATCH_CONFLICT", "This batch ID was already used for a different submission.")
        else:
            if validate_worker is not None:
                validate_worker(worker)
            ref = self._allocate_batch_ref(db, local_id)
            db.execute("INSERT INTO batches VALUES (?, ?, ?)", (ref, fingerprint, now))
            self._bind_batch(db, local_id, ref)
            db.executemany(
                "INSERT INTO tasks(id, batch, worker, payload) VALUES (?, ?, ?, ?)",
                [(f"{ref}:{index}", ref, worker, records.seal_task_payload(f"{ref}:{index}", payload))
                 for index, payload in enumerate(payloads, 1)],
            )
        return _notifications.reserve(
            db, now=now, event=self._event("batch", ref), batch=ref, worker=worker, kind="new", channel=channel,
        )

    def ring(
        self, batch: str, worker: str, request_id: str, channel: str, *,
        validate_worker: Callable[[str], None] | None = None,
    ) -> str:
        identifier(request_id)
        self._require_dispatcher()
        with self._store.transaction() as db:
            self._authorize_in(db)
            now = int(self._clock())
            self._prune_in(db, now, batch)
            return self._ring_in(
                db, batch, worker, request_id, channel, now, validate_worker=validate_worker,
            )

    def _ring_in(
        self, db: sqlite3.Connection, batch: str, worker: str, request_id: str, channel: str, now: int,
        *, validate_worker: Callable[[str], None] | None = None,
    ) -> str:
        records = self._store.accessor(db)
        if self._store.is_hub:
            event = self._event("ring", request_id)
            batch_lookup = records.tombstone_lookup("batch", self._owner, batch)
            if records.is_tombstoned("batch", batch_lookup):
                raise PublicBridgeError("BATCH_EXPIRED", "This batch has expired.")
            ring_lookup = records.tombstone_lookup("ring", self._owner, event)
            if records.is_tombstoned("ring", ring_lookup):
                raise BridgeRejection("This ring request has expired.")
        ref, event = self._ring_target(db, batch, request_id)
        previous = _notifications.replay_ring(db, event=event, batch=ref, worker=worker, channel=channel)
        if previous is not None:
            return previous
        if validate_worker is not None:
            validate_worker(worker)
        if not db.execute(
            "SELECT 1 FROM tasks WHERE batch = ? AND worker = ? AND state IN ('queued', 'claimed')",
            (ref, worker),
        ).fetchone():
            raise BridgeRejection("No active tasks in this batch for the specified worker.")
        return _notifications.reserve(
            db, now=now, event=event, batch=ref, worker=worker, kind="manual", channel=channel,
        )

    def change(
        self, task_id: str, request_id: str, operation: Literal["instruction", "reassign"], value: str, *,
        validate_worker: Callable[[str], None] | None = None,
    ) -> list[str]:
        identifier(request_id)
        self._require_dispatcher()
        with self._store.transaction() as db:
            self._authorize_in(db)
            now = int(self._clock())
            self._store.prune_completed_in(db, now, limit=20, priority=task_id.partition(":")[0])
            return self._change_in(
                db, task_id, request_id, operation, value, now, validate_worker=validate_worker,
            )

    def _change_in(
        self, db: sqlite3.Connection, task_id: str, request_id: str,
        operation: Literal["instruction", "reassign"], value: str, now: int,
        *, validate_worker: Callable[[str], None] | None = None,
    ) -> list[str]:
        change_key, event = self._change_keys(request_id)
        records = self._store.accessor(db)
        if self._store.is_hub:
            lookup = records.tombstone_lookup("change", self._owner, change_key)
            if records.is_tombstoned("change", lookup):
                raise BridgeRejection("This change request has expired.")
        changed = _Claims(db, now, self.lease_seconds, records).change(
            task_id, change_key, operation, value,
            owner=self._owner if self._store.is_hub else None,
            validate_worker=validate_worker if operation == "reassign" else None,
        )
        if changed is None:
            return _notifications.ids_for_event(db, event)
        ids = [_notifications.reserve(
            db, now=now, event=event, batch=changed.batch, worker=changed.worker,
            kind="new_assignment" if operation == "reassign" else "update", channel="auto", task=task_id,
        )]
        if changed.revoked_worker is not None:
            ids.append(_notifications.reserve(
                db, now=now, event=event, batch=changed.batch, worker=changed.revoked_worker,
                kind="revoked", channel="auto", task=task_id,
            ))
        return ids

    def status(self, batch: str) -> BatchStatus:
        self._require_dispatcher()
        with self._store.transaction() as db:
            self._authorize_in(db)
            now = int(self._clock())
            self._prune_in(db, now, batch)
            return self._status_in(db, batch, now)

    def _status_in(self, db: sqlite3.Connection, batch: str, now: int) -> BatchStatus:
        ref = self._batch_ref(db, batch)
        if ref is None:
            raise PublicBridgeError("UNKNOWN_BATCH", "Unknown batch.")
        records = self._store.accessor(db)
        tasks = _Claims(db, now, self.lease_seconds, records).status(
            ref, expire_all=not self._store.is_hub,
        )
        if self._store.is_hub:
            notifications = _notifications.project(
                db, ref, notification_limit=HUB_STATUS_NOTIFICATION_LIMIT,
                attempt_limit=HUB_STATUS_ATTEMPT_LIMIT,
            )
        else:
            notifications = _notifications.project(db, ref)
        return {"batch_id": batch, "tasks": tasks, "notifications": notifications}


class Queue(_DispatcherCore):
    def __init__(
        self, database: str | _Store, lease_seconds: int, *, clock: Clock = time.time,
    ):
        store = database if isinstance(database, _Store) else _Store(database)
        super().__init__(store, lease_seconds, clock=clock)

    def claim(self, worker: str, limit: int, batch: str | None = None) -> list[Claim]:
        if not 1 <= limit <= Parallelism:
            raise BridgeRejection("Claim 1–6 tasks at a time.")
        with self._store.transaction() as db:
            now = int(self._clock())
            self._store.prune_completed_in(db, now, limit=20)
            records = self._store.accessor(db)
            return _Claims(db, now, self.lease_seconds, records).acquire(worker, limit, batch)

    def get_task(self, worker: str, task_id: str, claim_token: str) -> TaskView:
        with self._store.transaction(read_only=True) as db:
            now = int(self._clock())
            records = self._store.accessor(db)
            return _Claims(db, now, self.lease_seconds, records).read(worker, task_id, claim_token)

    def progress(self, worker: str, task_id: str, claim_token: str, progress: str) -> ProgressReceipt:
        with self._store.transaction() as db:
            now = int(self._clock())
            self._store.prune_completed_in(db, now, limit=20)
            records = self._store.accessor(db)
            return _Claims(db, now, self.lease_seconds, records).renew(worker, task_id, claim_token, progress)

    def submit(self, worker: str, task_id: str, claim_token: str, revision: int, result: Result) -> SubmitReceipt:
        with self._store.transaction() as db:
            now = int(self._clock())
            self._store.prune_completed_in(db, now, limit=20, priority=task_id.partition(":")[0])
            records = self._store.accessor(db)
            return _Claims(db, now, self.lease_seconds, records).finish(
                worker, task_id, claim_token, revision, result,
            )


class HubQueue(_DispatcherCore):
    """Dispatcher queue bound once to one trusted Hub node owner."""

    def __init__(
        self, database: str | _Store, lease_seconds: int, owner: str, *, clock: Clock = time.time,
        key_source: Any = None, completed_retention: Any = DEFAULT_COMPLETED_RETENTION,
        authorize: Callable[[sqlite3.Connection], None] | None = None,
    ):
        if not isinstance(owner, str) or not owner:
            raise ValueError("A Hub dispatcher queue requires a non-empty owner identity.")
        if isinstance(database, _Store):
            store = database
            if not store.is_hub:
                raise ValueError("A Hub dispatcher queue requires a Hub database store.")
        else:
            store = _Store(
                database, mode="hub", key_source=key_source,
                completed_retention=completed_retention, clock=clock,
            )
        super().__init__(store, lease_seconds, clock=clock, owner=owner, authorize=authorize)
