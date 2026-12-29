"""Single owner for reading one owner's results by submission time and for changing their marks.

The connection, its transaction and the authorization belong to the caller, which also validates the
request. Every query sees only the owner's tasks. No owner means a standalone queue, never a Hub.
"""

from __future__ import annotations

import sqlite3
from typing import Any

from ..core._incident_review import (
    INVALID_INCIDENT_PAGE,
    MAX_GENERATION,
    RESULT_CURSOR,
    RESULT_EXPIRED,
    RESULT_NOT_READY,
    REVIEW_CONFLICT,
    REVIEW_LIMIT,
    UNKNOWN_RESULT,
    ResultReason,
    decode_cursor,
    incident_error,
)
from ..core._task_outcome import RESULT_STATES, TERMINAL_STATES
from ._hub_storage import RESULT_STATES_SQL
from ._incident_audit import review_epoch_in


def _owned_tasks(owner: str | None) -> tuple[str, str]:
    """Return the only tasks this owner may see and the column with its own batch ID."""
    if owner is None:
        return "tasks t", "t.batch"
    return "tasks t JOIN dispatcher_batches d ON d.ref = t.batch AND d.owner = :owner", "d.local_id"


def find_results_in(
    db: sqlite3.Connection, owner: str | None, worker: str, window: tuple[int, int],
    limit: int, cursor: str | None, due: int,
) -> tuple[list[dict[str, Any]], str, dict[ResultReason, bool]]:
    """Return up to limit + 1 rows after the cursor, the review epoch and the facts about coverage.

    Answers up to and including the due second count as expired. No answer is opened here. Coverage
    describes the whole window, whatever the page holds.
    """
    lo, hi = window
    history = review_epoch_in(db)
    relation, local_id = _owned_tasks(owner)
    named = {
        "owner": owner, "worker": worker, "start": lo, "until": hi, "low": lo, "last": "",
        "due": due, "limit": limit + 1,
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
    return [dict(row) for row in rows], history.epoch, {
        "before_tracking": lo < history.started_at,
        "restored_history": history.restored_after(lo),
        "unknown_submission_time": bool(unknown),
        "result_expired": bool(expired),
    }


def set_review_in(
    db: sqlite3.Connection, owner: str | None, task_id: str, flagged: bool,
    expected_generation: int, expected_epoch: str, due: int,
) -> tuple[str, int]:
    """Move one retained answer to the requested mark and return its epoch and generation.

    A repeated request finds its own change already made. The decision holds once the caller commits.
    """
    relation, _local_id = _owned_tasks(owner)
    row = db.execute(
        f"SELECT t.state, t.terminal_at, t.review_generation FROM {relation} WHERE t.id = :task",
        {"owner": owner, "task": task_id},
    ).fetchone()
    if row is None:
        raise incident_error(UNKNOWN_RESULT)
    if row["state"] not in TERMINAL_STATES:
        raise incident_error(RESULT_NOT_READY)
    if row["state"] not in RESULT_STATES or row["terminal_at"] is not None and row["terminal_at"] <= due:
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
    return epoch, current
