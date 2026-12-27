import json
import secrets
import sqlite3
import time
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from typing import Any, Literal, NotRequired, Protocol, TypedDict

from ..notify import _notifications
from ..core._batch_admission import AdmittedBatch, admit_batch
from ..storage._claim_leases import MAX_ACTIVE_CLAIMS, ClaimLeases
from ..core._encoding import encoded
from ._hub_replay import DispatcherReplay, batch_ref
from ..core._hub_status import (
    BatchStatus,
    HUB_STATUS_ATTEMPT_LIMIT,
    HUB_STATUS_NOTIFICATION_LIMIT,
    TaskStatus,
)
from ..core._incident_review import (
    DEFAULT_PAGE_LIMIT,
    INVALID_INCIDENT_PAGE,
    INVALID_INCIDENT_WINDOW,
    MAX_GENERATION,
    RESULT_CURSOR,
    RESULT_EXPIRED,
    RESULT_NOT_READY,
    REVIEW_CONFLICT,
    REVIEW_LIMIT,
    UNKNOWN_RESULT,
    ResultPage,
    ResultReason,
    ReviewReceipt,
    decode_cursor,
    encode_cursor,
    format_utc,
    incident_error,
    parse_window,
    review_value,
    validate_page_args,
    validate_review_request,
)
from ..core._retention_policy import DEFAULT_COMPLETED_RETENTION, answer_due_through
from ..storage._hub_storage import RESULT_STATES_SQL
from ..storage._incident_audit import AuditInput, append_events_in, review_epoch_in
from ..storage._storage import _Store
from ..storage._worker_access import require_worker_in
from ..core._task_outcome import RESULT_STATES, Result, TERMINAL_STATES, TerminalOutcome
from ..core.config import identifier
from ..core.errors import BridgeRejection, PublicBridgeError
from ..core.model_catalog import EffortId, ModelId
from ..core.task_snapshot import (
    ArtifactChunk,
    ArtifactIndexEntry,
    Task,
    parse_stored_task_json,
    project_claim_artifacts,
    read_artifact_range,
)


Clock = Callable[[], float]


def _stored_task(raw: str | bytes) -> Task:
    """Strictly validate a stored v2 payload without legacy defaults or tolerant parsing."""
    return parse_stored_task_json(raw)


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
    artifact_index: NotRequired[list[ArtifactIndexEntry]]
    committed_paths: list[str]
    profile_id: NotRequired[str]
    indexed: NotRequired[Literal[True]]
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

    def find_results(
        self, worker: str, start: str, until: str, *, limit: int = DEFAULT_PAGE_LIMIT, cursor: str | None = None,
    ) -> ResultPage: ...

    def set_result_review(
        self, task_id: str, *, flagged: bool, expected_generation: int, expected_epoch: str,
    ) -> ReviewReceipt: ...


class _Claims:
    def __init__(
        self, db: sqlite3.Connection, now: int, lease_seconds: int,
        records=None,
    ):
        self._db = db
        self._now = now
        self._lease_seconds = lease_seconds
        self._records = records
        self._leases = ClaimLeases(db, now)

    def acquire(self, worker: str, limit: int, batch: str | None) -> list[Claim]:
        self._leases.expire(worker=worker)
        available = min(limit, self._leases.available(worker))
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
                """UPDATE tasks SET state = 'claimed', claim_token = ?, claimed_at = ?, lease_until = ?,
                          progress = NULL WHERE id = ?""",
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
        if self._records.is_hub:
            append_events_in(self._db, self._now, [
                AuditInput("claim_granted", worker, claim["task_id"]) for claim in claims
            ])
        return claims

    def status(self, batch: str, *, review_epoch: str, expire_all: bool = True) -> list[TaskStatus]:
        if expire_all:
            self._leases.expire()
        else:
            self._leases.expire(batch=batch)
        tasks = []
        for row in self._db.execute(
            """SELECT id AS task_id, worker, state, revision, claimed_at, lease_until, progress, result,
                      review_generation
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
                review=None if result is None else review_value(review_epoch, row["review_generation"]),
            ))
        return tasks

    def read(self, worker: str, task_id: str, token: str) -> TaskView:
        task, payload = self._owned(worker, task_id, token)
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
        projection = project_claim_artifacts(payload)
        view: TaskView = {
            "task_version": payload.task_version,
            "project": payload.project,
            "instruction": payload.instruction,
            "model": payload.model,
            "effort": payload.effort,
            "allowed_paths": list(payload.allowed_paths),
            "artifacts": projection.artifacts,
            "committed_paths": list(payload.committed_paths),
            "task_id": task_id, "batch_id": task["batch"],
            "revision": task["revision"], "lease_until": task["lease_until"], "updates": instructions,
        }
        if payload.profile_id is not None:
            view["profile_id"] = payload.profile_id
        if projection.indexed:
            view["indexed"] = True
            view["artifact_index"] = projection.index
        return view

    def read_artifact(
        self, worker: str, task_id: str, token: str, revision: int,
        path: str, offset: int, limit: int,
    ) -> ArtifactChunk:
        task, payload = self._owned(worker, task_id, token)
        if type(revision) is not int or revision != task["revision"]:
            raise BridgeRejection("Task revision changed. Read the task again and incorporate the latest instructions.")
        return read_artifact_range(payload, path, offset, limit)

    def renew(self, worker: str, task_id: str, token: str, progress: str) -> ProgressReceipt:
        task, _payload = self._owned(worker, task_id, token)
        expiration = self._now + self._lease_seconds
        stored_progress = self._records.seal_task_progress(task_id, progress)
        self._db.execute(
            "UPDATE tasks SET progress = ?, lease_until = ? WHERE id = ?",
            (stored_progress, expiration, task_id),
        )
        return {"revision": task["revision"], "lease_until": expiration}

    def finish(self, worker: str, task_id: str, token: str, revision: int, result: Result) -> SubmitReceipt:
        task, requested = self._owned(worker, task_id, token, allow_terminal=True)
        if revision != task["revision"]:
            raise BridgeRejection("Task revision changed. Read the task again and incorporate the latest instructions.")
        body = encoded(result.model_dump())
        if task["result"] is not None:
            existing = self._records.open_task_result(task_id, task["result"])
            if body == existing:
                return {"task_id": task_id, "state": task["state"]}
            raise BridgeRejection("A different result was already submitted.")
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
        self._db.execute(
            "UPDATE tasks SET state = ?, result = ?, lease_until = NULL, terminal_at = ? WHERE id = ?",
            (result.outcome, stored_result, self._now, task_id),
        )
        return {"task_id": task_id, "state": result.outcome}

    def _owned(
        self, worker: str, task_id: str, token: str, *, allow_terminal: bool = False,
    ) -> tuple[sqlite3.Row, Task]:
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
            payload = _stored_task(self._records.open_task_payload(task_id, task["payload"]))
            return task, payload
        raise BridgeRejection("Task claim is invalid, reassigned, expired, or already finished.")

    def _live(self, task: sqlite3.Row) -> bool:
        return self._leases.is_live(task)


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
            raise PublicBridgeError("REQUEST_REJECTED", "A Hub dispatcher queue requires a bound node identity.")

    def _prune_in(self, db: sqlite3.Connection, now: int, local_id: str) -> None:
        if self._store.is_hub:
            ref = batch_ref(db, self._owner, local_id)
            self._store.prune_completed_in(db, now, limit=20, priority=ref)

    def enqueue(self, batch: str, worker: str, tasks: list[Task], channel: str) -> str:
        return self.enqueue_admitted(admit_batch(batch, tasks), worker, channel)

    @contextmanager
    def _mutation(self, *, batch: str | None = None, task_id: str | None = None) -> Iterator[DispatcherReplay]:
        self._require_dispatcher()
        with self._store.transaction() as db:
            self._authorize_in(db)
            now = int(self._clock())
            if task_id is not None:
                self._store.prune_completed_in(db, now, limit=20, priority=task_id.partition(":")[0])
            elif batch is not None:
                self._prune_in(db, now, batch)
            yield DispatcherReplay(self._store, db, self._owner, now)

    def enqueue_admitted(
        self, batch: AdmittedBatch, worker: str, channel: str, *,
        validate_worker: Callable[[str], None] | None = None,
    ) -> str:
        """Store a batch from admit_batch and reserve its notification atomically."""
        with self._mutation(batch=batch.batch_id) as replay:
            return replay.submit(batch, worker, channel, validate_worker=validate_worker)

    def ring(
        self, batch: str, worker: str, request_id: str, channel: str, *,
        validate_worker: Callable[[str], None] | None = None,
    ) -> str:
        identifier(request_id)
        with self._mutation(batch=batch) as replay:
            return replay.ring(batch, worker, request_id, channel, validate_worker=validate_worker)

    def change(
        self, task_id: str, request_id: str, operation: Literal["instruction", "reassign"], value: str, *,
        validate_worker: Callable[[str], None] | None = None,
    ) -> list[str]:
        identifier(request_id)
        with self._mutation(task_id=task_id) as replay:
            return replay.change(task_id, request_id, operation, value, validate_worker=validate_worker)

    def status(self, batch: str) -> BatchStatus:
        self._require_dispatcher()
        with self._store.transaction() as db:
            self._authorize_in(db)
            now = int(self._clock())
            self._prune_in(db, now, batch)
            return self._status_in(db, batch, now)

    def _status_in(self, db: sqlite3.Connection, batch: str, now: int) -> BatchStatus:
        ref = batch_ref(db, self._owner, batch)
        if ref is None:
            raise PublicBridgeError("UNKNOWN_BATCH", "Unknown batch.")
        records = self._store.accessor(db)
        tasks = _Claims(db, now, self.lease_seconds, records).status(
            ref, review_epoch=review_epoch_in(db).epoch, expire_all=not self._store.is_hub,
        )
        bounded = self._store.is_hub
        notifications = _notifications.project(
            db, ref,
            notification_limit=HUB_STATUS_NOTIFICATION_LIMIT if bounded else None,
            attempt_limit=HUB_STATUS_ATTEMPT_LIMIT if bounded else None,
        )
        return BatchStatus(
            batch_id=batch, tasks=tasks, notifications=notifications, review_support="available",
        )

    def _owned_tasks(self) -> tuple[str, str]:
        """Return the only tasks this Dispatcher may see and the column with its own batch ID."""
        if self._store.is_hub:
            return "tasks t JOIN dispatcher_batches d ON d.ref = t.batch AND d.owner = :owner", "d.local_id"
        return "tasks t", "t.batch"

    def _retention_cutoff(self, now: int) -> int:
        """Use -1 as the review comparison floor when answers do not expire by age."""
        cutoff = answer_due_through(now, self._store.completed_retention)
        return -1 if cutoff is None else cutoff

    def find_results(
        self, worker: str, start: str, until: str, *, limit: int = DEFAULT_PAGE_LIMIT, cursor: str | None = None,
    ) -> ResultPage:
        """Page this owner's retained answers by the Worker that submitted them in a closed window.

        No answer is opened here. Coverage describes the whole window, whatever the page holds.
        """
        self._require_dispatcher()
        with self._store.transaction(read_only=True) as db:
            self._authorize_in(db)
            now = int(self._clock())
            identifier(worker)
            lo, hi = parse_window(start, until)
            if hi > now:
                raise incident_error(INVALID_INCIDENT_WINDOW)
            validate_page_args(limit, cursor)
            history = review_epoch_in(db)
            relation, local_id = self._owned_tasks()
            named = {
                "owner": self._owner, "worker": worker, "start": lo, "until": hi, "low": lo, "last": "",
                "due": self._retention_cutoff(now), "limit": limit + 1,
            }
            if cursor is not None:
                named["low"], named["last"] = decode_cursor(cursor, RESULT_CURSOR, history.epoch, worker, lo, hi)
                # The anchor may have expired since, but it must be this owner's.
                if db.execute(
                    f"""SELECT 1 FROM {relation} WHERE t.id = :last AND t.worker = :worker AND t.terminal_at = :low
                          AND t.unknown_by IS NULL AND t.state NOT IN ('queued', 'claimed')""",
                    named,
                ).fetchone() is None:
                    raise incident_error(INVALID_INCIDENT_PAGE)
            rows = db.execute(
                f"""SELECT {local_id} AS batch_id, t.id AS task_id, t.worker, t.state, t.terminal_at,
                           t.review_generation
                    FROM {relation}
                    WHERE t.worker = :worker AND t.unknown_by IS NULL
                      AND t.terminal_at >= :low AND t.terminal_at < :until
                      AND t.state IN ({RESULT_STATES_SQL}) AND t.terminal_at > :due
                      AND (t.terminal_at, t.id) > (:low, :last)
                    ORDER BY t.terminal_at, t.id LIMIT :limit""",
                named,
            ).fetchall()
            unknown, expired = db.execute(
                f"""SELECT EXISTS(SELECT 1 FROM {relation}
                               WHERE t.worker = :worker AND t.unknown_by >= :start
                                 AND t.state NOT IN ('queued', 'claimed')),
                           EXISTS(SELECT 1 FROM {relation}
                               WHERE t.worker = :worker AND t.unknown_by IS NULL
                                 AND t.terminal_at >= :start AND t.terminal_at < :until
                                 AND (t.state = 'expired' OR t.terminal_at <= :due))""",
                named,
            ).fetchone()
        reasons: list[ResultReason] = []
        if lo < history.started_at:
            reasons.append("before_tracking")
        if history.restored_after(lo):
            reasons.append("restored_history")
        if unknown:
            reasons.append("unknown_submission_time")
        if expired:
            reasons.append("result_expired")
        page = rows[:limit]
        return {
            "worker": worker, "from_utc": format_utc(lo), "until_utc": format_utc(hi),
            "results": [{
                "batch_id": row["batch_id"], "task_id": row["task_id"], "worker": row["worker"],
                "state": row["state"], "submitted_at": format_utc(row["terminal_at"]),
                "review": review_value(history.epoch, row["review_generation"]),
            } for row in page],
            "coverage": {
                "complete": not reasons, "reasons": reasons,
                "completed_retention_seconds": self._store.completed_retention,
            },
            "next_cursor": None if len(rows) <= limit else encode_cursor(
                RESULT_CURSOR, history.epoch, worker, lo, hi, page[-1]["terminal_at"], page[-1]["task_id"],
            ),
        }

    def set_result_review(
        self, task_id: str, *, flagged: bool, expected_generation: int, expected_epoch: str,
    ) -> ReviewReceipt:
        """Set aside or release one retained answer, leaving the answer and its evidence untouched.

        The caller names the review state it read, so a retry after a lost response converges and a
        stale request cannot undo a newer decision.
        """
        self._require_dispatcher()
        validate_review_request(
            task_id, flagged=flagged, expected_generation=expected_generation, expected_epoch=expected_epoch,
        )
        with self._store.transaction() as db:
            self._authorize_in(db)
            cutoff = self._retention_cutoff(int(self._clock()))
            relation, _local_id = self._owned_tasks()
            row = db.execute(
                f"SELECT t.state, t.terminal_at, t.review_generation FROM {relation} WHERE t.id = :task",
                {"owner": self._owner, "task": task_id},
            ).fetchone()
            if row is None:
                raise incident_error(UNKNOWN_RESULT)
            if row["state"] not in TERMINAL_STATES:
                raise incident_error(RESULT_NOT_READY)
            if row["state"] not in RESULT_STATES or row["terminal_at"] is not None and row["terminal_at"] <= cutoff:
                raise incident_error(RESULT_EXPIRED)
            epoch = review_epoch_in(db).epoch
            current = row["review_generation"]
            settled = current % 2 == flagged and current in (expected_generation, expected_generation + 1)
            if epoch != expected_epoch or not settled and current != expected_generation:
                raise incident_error(REVIEW_CONFLICT)
            if not settled:
                if current == MAX_GENERATION:
                    raise incident_error(REVIEW_LIMIT)
                current += 1
                db.execute(
                    "UPDATE tasks SET review_generation = ? WHERE id = ? AND review_generation = ?",
                    (current, task_id, expected_generation),
                )
        return {"task_id": task_id, "review": review_value(epoch, current)}


class Queue(_DispatcherCore):
    def __init__(
        self, database: str | _Store, lease_seconds: int, *, clock: Clock = time.time,
    ):
        store = database if isinstance(database, _Store) else _Store(database)
        super().__init__(store, lease_seconds, clock=clock)

    @contextmanager
    def _worker_transaction(self, worker: str, *, read_only: bool = False) -> Iterator[sqlite3.Connection]:
        """Admit the Worker on the same snapshot that its operation reads or writes."""
        with self._store.transaction(read_only=read_only) as db:
            require_worker_in(db, worker, hub=self._store.is_hub)
            yield db

    def claim(self, worker: str, limit: int, batch: str | None = None) -> list[Claim]:
        if not 1 <= limit <= MAX_ACTIVE_CLAIMS:
            raise BridgeRejection(f"Claim 1–{MAX_ACTIVE_CLAIMS} tasks at a time.")
        with self._worker_transaction(worker) as db:
            now = int(self._clock())
            self._store.prune_completed_in(db, now, limit=20)
            records = self._store.accessor(db)
            return _Claims(db, now, self.lease_seconds, records).acquire(worker, limit, batch)

    def get_task(self, worker: str, task_id: str, claim_token: str) -> TaskView:
        with self._worker_transaction(worker, read_only=True) as db:
            now = int(self._clock())
            records = self._store.accessor(db)
            return _Claims(db, now, self.lease_seconds, records).read(worker, task_id, claim_token)

    def read_artifact(
        self, worker: str, task_id: str, claim_token: str, revision: int,
        path: str, offset: int, limit: int,
    ) -> ArtifactChunk:
        with self._worker_transaction(worker, read_only=True) as db:
            now = int(self._clock())
            records = self._store.accessor(db)
            return _Claims(db, now, self.lease_seconds, records).read_artifact(
                worker, task_id, claim_token, revision, path, offset, limit,
            )

    def progress(self, worker: str, task_id: str, claim_token: str, progress: str) -> ProgressReceipt:
        with self._worker_transaction(worker) as db:
            now = int(self._clock())
            self._store.prune_completed_in(db, now, limit=20)
            records = self._store.accessor(db)
            return _Claims(db, now, self.lease_seconds, records).renew(worker, task_id, claim_token, progress)

    def submit(self, worker: str, task_id: str, claim_token: str, revision: int, result: Result) -> SubmitReceipt:
        with self._worker_transaction(worker) as db:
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
