"""Replay or apply Dispatcher mutations inside the queue's authorized transaction.

Each refusal names its stable code here, so no caller has to read the message.
"""

from __future__ import annotations

import hmac
import secrets
import sqlite3
from collections.abc import Callable
from typing import Literal, TypeVar

from ..notify import _notifications
from ..core._batch_admission import AdmittedBatch
from ..storage._claim_leases import ClaimLeases
from ..storage._storage import _Store
from ..storage._worker_access import require_worker_in
from ..core.errors import PublicBridgeError


_Receipt = TypeVar("_Receipt", str, list[str])


def _replay_or_apply(previous: _Receipt | None, apply: Callable[[], _Receipt]) -> _Receipt:
    """Only enter the write path when the operation has no committed receipt."""
    return previous if previous is not None else apply()


def _new_hub_ref() -> str:
    return f"batch-{secrets.token_hex(16)}"


def _allocate_hub_ref(db: sqlite3.Connection) -> str:
    while True:
        ref = _new_hub_ref()
        if not db.execute("SELECT 1 FROM batches WHERE id = ?", (ref,)).fetchone():
            return ref


def batch_ref(db: sqlite3.Connection, owner: str | None, local_id: str) -> str | None:
    if owner is not None:
        row = db.execute(
            "SELECT ref FROM dispatcher_batches WHERE owner = ? AND local_id = ?",
            (owner, local_id),
        ).fetchone()
        return row["ref"] if row else None
    row = db.execute("SELECT id FROM batches WHERE id = ?", (local_id,)).fetchone()
    return row["id"] if row else None


class DispatcherReplay:
    def __init__(self, store: _Store, db: sqlite3.Connection, owner: str | None, now: int):
        self._store = store
        self._db = db
        self._owner = owner
        self._now = now
        self._records = store.accessor(db)

    def _reject_expired(
        self, kind: Literal["batch", "ring", "change"], key: str, error: PublicBridgeError,
    ) -> None:
        if self._records.is_hub:
            lookup = self._records.tombstone_lookup(kind, self._owner, key)
            if self._records.is_tombstoned(kind, lookup):
                raise error

    def _require_live_batch(self, batch: str) -> None:
        self._reject_expired("batch", batch, PublicBridgeError("BATCH_EXPIRED", "This batch has expired."))

    def _bind_batch(self, local_id: str, ref: str) -> None:
        if self._records.is_hub:
            self._db.execute(
                "INSERT INTO dispatcher_batches(owner, local_id, ref) VALUES (?, ?, ?)",
                (self._owner, local_id, ref),
            )

    def _event(self, namespace: str, key: str) -> str:
        if self._records.is_hub:
            return self._store.event_tag(self._owner, namespace, key)
        return f"{namespace}:{key}"

    def _change_keys(self, request_id: str) -> tuple[str, str]:
        event = self._event("change", request_id)
        if self._records.is_hub:
            return self._store.change_tag(self._owner, request_id), event
        return request_id, event

    def _replay_ring(self, *, event: str, batch: str, worker: str, channel: str) -> str | None:
        binding = _notifications.ring_binding(self._db, event)
        if binding is None:
            return None
        receipt_id, previous_batch, previous_worker, previous_channel = binding
        if (previous_batch, previous_worker, previous_channel) != (batch, worker, channel):
            raise PublicBridgeError("REQUEST_CONFLICT", "This ring request ID was already used.")
        return receipt_id

    def submit(
        self, batch: AdmittedBatch, worker: str, channel: str,
        *, validate_worker: Callable[[str], None] | None = None,
    ) -> str:
        local_id = batch.batch_id
        payloads = batch.payloads
        self._require_live_batch(local_id)
        fingerprint = self._records.admission_fingerprint(
            self._owner, local_id, worker, payloads, channel,
        )
        ref = batch_ref(self._db, self._owner, local_id)
        receipt = None
        if ref is not None:
            previous = self._db.execute("SELECT submission_hash FROM batches WHERE id = ?", (ref,)).fetchone()
            if previous is None or not hmac.compare_digest(
                str(previous["submission_hash"]), str(fingerprint),
            ):
                raise PublicBridgeError("BATCH_CONFLICT", "This batch ID was already used for a different submission.")
            receipt = _notifications.event_worker_id(self._db, self._event("batch", ref), worker)

        def apply() -> str:
            target = ref
            # An imported batch may have no submission notice. Fill it in without
            # treating the replay as a new batch or revalidating its worker.
            if target is None:
                if validate_worker is not None:
                    validate_worker(worker)
                require_worker_in(self._db, worker, hub=self._records.is_hub)
                target = _allocate_hub_ref(self._db) if self._records.is_hub else local_id
                self._db.execute("INSERT INTO batches VALUES (?, ?, ?)", (target, fingerprint, self._now))
                self._bind_batch(local_id, target)
                self._db.executemany(
                    "INSERT INTO tasks(id, batch, worker, payload) VALUES (?, ?, ?, ?)",
                    [(f"{target}:{index}", target, worker,
                      self._records.seal_task_payload(f"{target}:{index}", payload))
                     for index, payload in enumerate(payloads, 1)],
                )
            return _notifications.reserve(
                self._db, store=self._store, now=self._now, event=self._event("batch", target),
                batch=target, worker=worker, kind="new", channel=channel,
            )

        return _replay_or_apply(receipt, apply)

    def ring(
        self, batch: str, worker: str, request_id: str, channel: str,
        *, validate_worker: Callable[[str], None] | None = None,
    ) -> str:
        event = self._event("ring", request_id)
        self._require_live_batch(batch)
        self._reject_expired("ring", event, PublicBridgeError("REQUEST_EXPIRED", "This ring request has expired."))
        ref = batch_ref(self._db, self._owner, batch) if self._records.is_hub else batch
        if ref is None:
            raise PublicBridgeError("NO_ACTIVE_TASKS", "No active tasks in this batch for the specified worker.")
        previous = self._replay_ring(event=event, batch=ref, worker=worker, channel=channel)

        def apply() -> str:
            if validate_worker is not None:
                validate_worker(worker)
            if not self._db.execute(
                "SELECT 1 FROM tasks WHERE batch = ? AND worker = ? AND state IN ('queued', 'claimed')",
                (ref, worker),
            ).fetchone():
                raise PublicBridgeError("NO_ACTIVE_TASKS", "No active tasks in this batch for the specified worker.")
            return _notifications.reserve(
                self._db, store=self._store, now=self._now, event=event, batch=ref, worker=worker, kind="manual", channel=channel,
            )

        return _replay_or_apply(previous, apply)

    def change(
        self, task_id: str, request_id: str, operation: Literal["instruction", "reassign"], value: str,
        *, validate_worker: Callable[[str], None] | None = None,
    ) -> list[str]:
        request_id, event = self._change_keys(request_id)
        self._reject_expired("change", request_id, PublicBridgeError("REQUEST_EXPIRED", "This change request has expired."))
        if operation not in ("instruction", "reassign"):
            raise PublicBridgeError("REQUEST_REJECTED", "Unknown task change operation.")
        task = None
        if self._owner is not None:
            # Authorize task existence by owning node before replaying a completed task's request,
            # but do not require the task to still be active until a new request is applied.
            task = self._db.execute(
                """SELECT tasks.* FROM tasks
                   JOIN dispatcher_batches ON tasks.batch = dispatcher_batches.ref
                   WHERE tasks.id = ? AND dispatcher_batches.owner = ?""",
                (task_id, self._owner),
            ).fetchone()
            if task is None:
                raise PublicBridgeError("TASK_UNAVAILABLE", "Expected an active task.")
        previous = self._db.execute("SELECT * FROM changes WHERE request_id = ?", (request_id,)).fetchone()
        receipt = None
        if previous:
            previous_value = self._records.open_change_value(previous["request_id"], previous["value"])
            if (previous["task"], previous["operation"], previous_value) != (task_id, operation, value):
                raise PublicBridgeError("REQUEST_CONFLICT", "This change request ID was already used.")
            receipt = _notifications.ids_for_event(self._db, event)

        def apply() -> list[str]:
            target = task
            if self._owner is None:
                target = self._db.execute("SELECT * FROM tasks WHERE id = ?", (task_id,)).fetchone()
            if target and target["state"] == "expired":
                raise PublicBridgeError("REQUEST_EXPIRED", "This task has expired.")
            if operation == "reassign" and validate_worker is not None:
                validate_worker(value)
            if not target or target["state"] not in ("queued", "claimed"):
                raise PublicBridgeError("TASK_UNAVAILABLE", "Expected an active task.")
            revision = target["revision"] + 1
            if operation == "reassign" and target["worker"] == value:
                raise PublicBridgeError("REQUEST_REJECTED", "The task is already assigned to that worker.")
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
            else:
                self._db.execute("UPDATE tasks SET revision = ? WHERE id = ?", (revision, task_id))
            ids = [_notifications.reserve(
                self._db, store=self._store, now=self._now, event=event, batch=target["batch"],
                worker=value if operation == "reassign" else target["worker"],
                kind="new_assignment" if operation == "reassign" else "update",
                channel="auto", task=task_id,
            )]
            if operation == "reassign" and ClaimLeases(self._db, self._now).is_live(target):
                ids.append(_notifications.reserve(
                    self._db, store=self._store, now=self._now, event=event, batch=target["batch"], worker=target["worker"],
                    kind="revoked", channel="auto", task=task_id,
                ))
            return ids

        return _replay_or_apply(receipt, apply)
