"""Single owner for what a claim allows, from its grant until it is finished, expires or is revoked.

Only this module proves a claim token or changes what a claim holds. Online retention, offline
migration and image inspection keep their own rules for stored tasks.

The connection, its transaction and timestamp, and the record accessor belong to the caller.
Admitting the Worker or the batch owner comes first and is not checked here.
"""

from __future__ import annotations

import json
import secrets
import sqlite3
from typing import Final, Literal, NotRequired, TypedDict

from ._hub_storage import RecordAccessor
from ..core._encoding import encoded
from ..core._hub_status import TaskStatus
from ..core._incident_review import review_value
from ..core._task_outcome import Result, TERMINAL_STATES, TerminalOutcome
from ..core.errors import BridgeRejection
from ..core.model_catalog import EffortId, ModelId
from ..core.task_snapshot import (
    ArtifactChunk,
    ArtifactIndexEntry,
    Task,
    parse_stored_task_json,
    project_claim_artifacts,
    read_artifact_range,
)


# Worker-wide live lease cap, independent of the batch-size admission policy.
MAX_ACTIVE_CLAIMS: Final = 6

_LIVE_PREDICATE = "state = 'claimed' AND lease_until > ?"
_QUEUED_PREDICATE = "state = 'queued'"
_EXPIRED_CLAIM_PREDICATE = "state = 'claimed' AND lease_until <= ?"
_LOGICAL_QUEUED_PREDICATE = f"({_QUEUED_PREDICATE} OR ({_EXPIRED_CLAIM_PREDICATE}))"
_ROWID_WINDOW_PREDICATE = "rowid > ? AND rowid <= ?"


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


class ClaimLeases:
    def __init__(self, db: sqlite3.Connection, now: int):
        self._db = db
        self._now = now

    def acquire(
        self, worker: str, limit: int, batch: str | None, *, records: RecordAccessor, lease_seconds: int,
    ) -> list[Claim]:
        self._expire(worker=worker)
        available = min(limit, self._available(worker))
        if available == 0:
            return []
        rows = self._db.execute(
            """SELECT id, batch, revision, payload FROM tasks WHERE worker = ? AND state = 'queued'
               AND (? IS NULL OR batch = ?) ORDER BY rowid LIMIT ?""",
            (worker, batch, batch, available),
        ).fetchall()
        claims: list[Claim] = []
        expiration = self._now + lease_seconds
        for row in rows:
            task = parse_stored_task_json(records.open_task_payload(row["id"], row["payload"]))
            token = secrets.token_urlsafe(24)
            stored_token = records.protect_claim(row["id"], worker, token)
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
        return claims

    def read(self, worker: str, task_id: str, token: str, *, records: RecordAccessor) -> TaskView:
        task, payload = self._owned(worker, task_id, token, records=records)
        instructions = [
            _TaskUpdate(
                revision=row["revision"],
                instruction=records.open_change_value(row["request_id"], row["value"]),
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
        path: str, offset: int, limit: int, *, records: RecordAccessor,
    ) -> ArtifactChunk:
        task, payload = self._owned(worker, task_id, token, records=records)
        if type(revision) is not int or revision != task["revision"]:
            raise BridgeRejection("Task revision changed. Read the task again and incorporate the latest instructions.")
        return read_artifact_range(payload, path, offset, limit)

    def renew(
        self, worker: str, task_id: str, token: str, progress: str, *,
        records: RecordAccessor, lease_seconds: int,
    ) -> ProgressReceipt:
        task, _payload = self._owned(worker, task_id, token, records=records)
        expiration = self._now + lease_seconds
        stored_progress = records.seal_task_progress(task_id, progress)
        self._db.execute(
            "UPDATE tasks SET progress = ?, lease_until = ? WHERE id = ?",
            (stored_progress, expiration, task_id),
        )
        return {"revision": task["revision"], "lease_until": expiration}

    def finish(
        self, worker: str, task_id: str, token: str, revision: int, result: Result, *,
        records: RecordAccessor,
    ) -> SubmitReceipt:
        task, requested = self._owned(worker, task_id, token, records=records, allow_terminal=True)
        if revision != task["revision"]:
            raise BridgeRejection("Task revision changed. Read the task again and incorporate the latest instructions.")
        body = encoded(result.model_dump())
        if task["result"] is not None:
            existing = records.open_task_result(task_id, task["result"])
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
        stored_result = records.seal_task_result(task_id, body)
        self._db.execute(
            "UPDATE tasks SET state = ?, result = ?, lease_until = NULL, terminal_at = ? WHERE id = ?",
            (result.outcome, stored_result, self._now, task_id),
        )
        return {"task_id": task_id, "state": result.outcome}

    def status(self, batch: str, *, review_epoch: str, records: RecordAccessor) -> list[TaskStatus]:
        # A Hub batch belongs to one node, whose status request must not write to another node's work.
        self._expire(batch=batch if records.is_hub else None)
        tasks = []
        for row in self._db.execute(
            """SELECT id AS task_id, worker, state, revision, claimed_at, lease_until, progress, result,
                      review_generation
               FROM tasks WHERE batch = ? ORDER BY rowid""",
            (batch,),
        ):
            progress = None
            if row["progress"] is not None:
                progress = records.open_task_progress(row["task_id"], row["progress"])
            result = None
            if row["result"] is not None:
                result = json.loads(records.open_task_result(row["task_id"], row["result"]))
            tasks.append(TaskStatus(
                task_id=row["task_id"], worker=row["worker"], state=row["state"], revision=row["revision"],
                claimed_at=row["claimed_at"], lease_until=row["lease_until"], progress=progress,
                result=result,
                review=None if result is None else review_value(review_epoch, row["review_generation"]),
            ))
        return tasks

    def reassign(self, task_id: str, worker: str, revision: int) -> None:
        # Unlike expiry or suspension, this also drops claimed_at, which belongs to the former Worker.
        self._db.execute(
            """UPDATE tasks SET worker = ?, revision = ?, state = 'queued', claim_token = NULL,
                   claimed_at = NULL, lease_until = NULL, progress = NULL WHERE id = ?""",
            (worker, revision, task_id),
        )

    def revoke_worker(self, worker: str) -> None:
        # Progress and claimed_at stay as the owner's record of what was last reported.
        self._db.execute(
            """UPDATE tasks SET state = 'queued', claim_token = NULL, lease_until = NULL
               WHERE worker = ? AND state = 'claimed'""",
            (worker,),
        )
        # A finished task keeps its verifier for identical retries. That replay is authority too.
        self._db.execute(
            "UPDATE tasks SET claim_token = NULL WHERE worker = ? AND claim_token IS NOT NULL", (worker,),
        )

    def is_live(self, row: sqlite3.Row) -> bool:
        lease_until = row["lease_until"]
        return (
            row["state"] == "claimed"
            and lease_until is not None
            and lease_until > self._now
        )

    def reminder_has_room(self, batch: str, worker: str) -> bool:
        if self._db.execute(
            f"""SELECT 1 FROM tasks WHERE batch = ? AND worker = ?
                AND {_LOGICAL_QUEUED_PREDICATE} LIMIT 1""",
            (batch, worker, self._now),
        ).fetchone() is None:
            return False
        if self._db.execute(
            f"""SELECT 1 FROM tasks WHERE batch = ? AND worker = ?
                AND {_LIVE_PREDICATE} LIMIT 1""",
            (batch, worker, self._now),
        ).fetchone() is not None:
            return False
        return self._available(worker) > 0

    def candidate_page(
        self, after: int, through: int, limit: int,
    ) -> list[sqlite3.Row]:
        return self._db.execute(
            f"""SELECT rowid AS task_rowid, batch, worker FROM tasks
                WHERE {_LOGICAL_QUEUED_PREDICATE}
                  AND {_ROWID_WINDOW_PREDICATE}
                ORDER BY rowid LIMIT ?""",
            (self._now, after, through, limit),
        ).fetchall()

    def _expire(self, *, worker: str | None = None, batch: str | None = None) -> None:
        self._db.execute(
            f"""UPDATE tasks SET state = 'queued', claim_token = NULL,
                       lease_until = NULL, progress = NULL
                WHERE {_EXPIRED_CLAIM_PREDICATE}
                  AND (? IS NULL OR worker = ?) AND (? IS NULL OR batch = ?)""",
            (self._now, worker, worker, batch, batch),
        )

    def _available(self, worker: str) -> int:
        row = self._db.execute(
            f"SELECT count(*) FROM tasks WHERE worker = ? AND {_LIVE_PREDICATE}",
            (worker, self._now),
        ).fetchone()
        return max(0, MAX_ACTIVE_CLAIMS - row[0])

    def _owned(
        self, worker: str, task_id: str, token: str, *,
        records: RecordAccessor, allow_terminal: bool = False,
    ) -> tuple[sqlite3.Row, Task]:
        task = self._db.execute(
            "SELECT * FROM tasks WHERE id = ? AND worker = ?",
            (task_id, worker),
        ).fetchone()
        if task is not None and task["state"] == "expired":
            if allow_terminal:
                raise BridgeRejection("Task result has expired.")
            raise BridgeRejection("Task claim is invalid, reassigned, expired, or already finished.")
        if task is not None and records.verify_claim(
            task_id, worker, token, task["claim_token"],
        ) and (
            self.is_live(task)
            or (allow_terminal and task["state"] in TERMINAL_STATES)
        ):
            # Every claim-bound operation, including progress renewal, must prove the stored
            # task is readable before mutating or renewing its lease.
            payload = parse_stored_task_json(records.open_task_payload(task_id, task["payload"]))
            return task, payload
        raise BridgeRejection("Task claim is invalid, reassigned, expired, or already finished.")
