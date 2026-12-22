"""Single owner for claim lease liveness, expiry and worker capacity predicates.

The connection and transaction timestamp belong to the caller. Every method
uses fixed SQL predicates and never writes during read-only observations.
"""

from __future__ import annotations

import sqlite3
from typing import Any, Final


# Worker-wide live lease cap, independent of the batch-size admission policy.
MAX_ACTIVE_CLAIMS: Final = 6

_LIVE_PREDICATE = "state = 'claimed' AND lease_until > ?"
_QUEUED_PREDICATE = "state = 'queued'"
_EXPIRED_CLAIM_PREDICATE = "state = 'claimed' AND lease_until <= ?"
_LOGICAL_QUEUED_PREDICATE = f"({_QUEUED_PREDICATE} OR ({_EXPIRED_CLAIM_PREDICATE}))"
_ROWID_WINDOW_PREDICATE = "rowid > ? AND rowid <= ?"


class ClaimLeases:
    def __init__(self, db: sqlite3.Connection, now: int):
        self._db = db
        self._now = now

    def is_live(self, row: Any) -> bool:
        lease_until = row["lease_until"]
        return (
            row["state"] == "claimed"
            and lease_until is not None
            and lease_until > self._now
        )

    def expire(self, *, worker: str | None = None, batch: str | None = None) -> None:
        self._db.execute(
            f"""UPDATE tasks SET state = 'queued', claim_token = NULL,
                       lease_until = NULL, progress = NULL
                WHERE {_EXPIRED_CLAIM_PREDICATE}
                  AND (? IS NULL OR worker = ?) AND (? IS NULL OR batch = ?)""",
            (self._now, worker, worker, batch, batch),
        )

    def available(self, worker: str) -> int:
        row = self._db.execute(
            f"SELECT count(*) FROM tasks WHERE worker = ? AND {_LIVE_PREDICATE}",
            (worker, self._now),
        ).fetchone()
        return max(0, MAX_ACTIVE_CLAIMS - row[0])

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
        return self.available(worker) > 0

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
