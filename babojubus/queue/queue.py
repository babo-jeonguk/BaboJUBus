import sqlite3
import time
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from typing import Any, Literal, Protocol

from ..notify import _notifications
from ..core._batch_admission import AdmittedBatch, admit_batch
from ..storage._claim_leases import (
    MAX_ACTIVE_CLAIMS,
    Claim,
    ClaimLeases,
    ProgressReceipt,
    SubmitReceipt,
    TaskView,
)
from ._hub_replay import DispatcherReplay, batch_ref
from ..core._hub_status import (
    BatchStatus,
    HUB_STATUS_ATTEMPT_LIMIT,
    HUB_STATUS_NOTIFICATION_LIMIT,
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
    build_result_page,
    decode_cursor,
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
from ..core._task_outcome import RESULT_STATES, Result, TERMINAL_STATES
from ..core.config import identifier
from ..core.errors import BridgeRejection, PublicBridgeError
from ..core.task_snapshot import ArtifactChunk, Task


Clock = Callable[[], float]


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
        tasks = ClaimLeases(db, now).status(ref, review_epoch=review_epoch_in(db).epoch, records=records)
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
        coverage_facts: dict[ResultReason, bool] = {
            "before_tracking": lo < history.started_at,
            "restored_history": history.restored_after(lo),
            "unknown_submission_time": bool(unknown),
            "result_expired": bool(expired),
        }
        return build_result_page(
            worker, (lo, hi), history.epoch, [dict(row) for row in rows], limit=limit,
            coverage_facts=coverage_facts, completed_retention_seconds=self._store.completed_retention,
        )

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
            claims = ClaimLeases(db, now).acquire(
                worker, limit, batch, records=records, lease_seconds=self.lease_seconds,
            )
            if records.is_hub and claims:
                append_events_in(db, now, [
                    AuditInput("claim_granted", worker, claim["task_id"]) for claim in claims
                ])
            return claims

    def get_task(self, worker: str, task_id: str, claim_token: str) -> TaskView:
        with self._worker_transaction(worker, read_only=True) as db:
            now = int(self._clock())
            records = self._store.accessor(db)
            return ClaimLeases(db, now).read(worker, task_id, claim_token, records=records)

    def read_artifact(
        self, worker: str, task_id: str, claim_token: str, revision: int,
        path: str, offset: int, limit: int,
    ) -> ArtifactChunk:
        with self._worker_transaction(worker, read_only=True) as db:
            now = int(self._clock())
            records = self._store.accessor(db)
            return ClaimLeases(db, now).read_artifact(
                worker, task_id, claim_token, revision, path, offset, limit, records=records,
            )

    def progress(self, worker: str, task_id: str, claim_token: str, progress: str) -> ProgressReceipt:
        with self._worker_transaction(worker) as db:
            now = int(self._clock())
            self._store.prune_completed_in(db, now, limit=20)
            records = self._store.accessor(db)
            return ClaimLeases(db, now).renew(
                worker, task_id, claim_token, progress, records=records, lease_seconds=self.lease_seconds,
            )

    def submit(self, worker: str, task_id: str, claim_token: str, revision: int, result: Result) -> SubmitReceipt:
        with self._worker_transaction(worker) as db:
            now = int(self._clock())
            self._store.prune_completed_in(db, now, limit=20, priority=task_id.partition(":")[0])
            records = self._store.accessor(db)
            return ClaimLeases(db, now).finish(
                worker, task_id, claim_token, revision, result, records=records,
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
