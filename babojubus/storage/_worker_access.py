"""Single owner for which Workers a Hub operator has suspended, and what that revokes.

A row denies one Worker ID; its absence proves neither registration nor authentication. The
connection and transaction belong to the caller, so a denial shares one commit with whatever
it admits, refuses or invalidates.
"""

from __future__ import annotations

import sqlite3

from ._incident_audit import AuditInput, append_events_in
from ..core._delivery import ATTEMPT_STATES_STRONGEST_FIRST, SUSPENDED_ATTEMPT_DETAIL, SUSPENDED_NOTICE_DETAIL
from ..core.errors import PublicBridgeError


def is_suspended_in(db: sqlite3.Connection, worker: str, *, hub: bool) -> bool:
    """Look up one Worker on the caller's snapshot; a standalone queue has nothing to look up."""
    return hub and db.execute(
        "SELECT 1 FROM hub_worker_suspensions WHERE worker = ?", (worker,),
    ).fetchone() is not None


def require_worker_in(db: sqlite3.Connection, worker: str, *, hub: bool) -> None:
    if is_suspended_in(db, worker, hub=hub):
        raise PublicBridgeError("WORKER_SUSPENDED", "Worker access is suspended.")


def suspended_ids_in(db: sqlite3.Connection) -> set[str]:
    return {row["worker"] for row in db.execute("SELECT worker FROM hub_worker_suspensions")}


def set_suspended_in(db: sqlite3.Connection, worker: str, suspended: bool, now: int) -> bool:
    """Move one Worker to the requested state and report whether that changed anything.

    Suspending also revokes, in the caller's transaction, every grant the Worker holds. Resuming
    only lifts the denial, so nothing revoked here comes back.
    """
    if not suspended:
        removed = db.execute("DELETE FROM hub_worker_suspensions WHERE worker = ?", (worker,)).rowcount == 1
        if removed:
            append_events_in(db, now, [AuditInput("worker_resumed", worker)])
        return removed
    added = db.execute(
        "INSERT INTO hub_worker_suspensions(worker) VALUES (?) ON CONFLICT(worker) DO NOTHING", (worker,),
    ).rowcount == 1
    if added:
        _revoke_grants(db, worker)
        _settle_notices(db, worker, now)
        append_events_in(db, now, [AuditInput("worker_suspended", worker)])
    return added


def _revoke_grants(db: sqlite3.Connection, worker: str) -> None:
    # Progress and claimed_at stay as the owner's record of what was last reported.
    db.execute(
        """UPDATE tasks SET state = 'queued', claim_token = NULL, lease_until = NULL
           WHERE worker = ? AND state = 'claimed'""",
        (worker,),
    )
    # A finished task keeps its verifier for identical retries. That replay is authority too.
    db.execute("UPDATE tasks SET claim_token = NULL WHERE worker = ? AND claim_token IS NOT NULL", (worker,))
    db.execute("DELETE FROM event_verifications WHERE worker = ?", (worker,))
    db.execute("DELETE FROM event_subscriptions WHERE worker = ?", (worker,))


def _settle_notices(db: sqlite3.Connection, worker: str, now: int) -> None:
    db.execute(
        """UPDATE deliveries SET state = 'uncertain', detail = ?, updated_at = ?
           WHERE state = 'sending' AND notification IN (SELECT id FROM notifications WHERE worker = ?)""",
        (SUSPENDED_ATTEMPT_DETAIL, now, worker),
    )
    db.execute(
        """UPDATE notifications SET state = 'disabled', detail = ?, updated_at = ?
           WHERE worker = ? AND state = 'pending'""",
        (SUSPENDED_NOTICE_DETAIL, now, worker),
    )
    sending = db.execute(
        "SELECT id FROM notifications WHERE worker = ? AND state = 'sending'", (worker,),
    ).fetchall()
    for notice in sending:
        best = db.execute(
            """SELECT state, detail FROM deliveries WHERE notification = ?
               ORDER BY CASE state WHEN ? THEN 0 WHEN ? THEN 1
                                   WHEN ? THEN 2 ELSE 3 END, sequence DESC LIMIT 1""",
            (notice["id"], *ATTEMPT_STATES_STRONGEST_FIRST),
        ).fetchone()
        if best is not None and best["state"] in ("accepted", "failed"):
            state, detail = best["state"], best["detail"]
        elif best is not None and best["state"] == "uncertain":
            state, detail = "uncertain", SUSPENDED_ATTEMPT_DETAIL
        else:
            # The attempt row is written before any transport call, so nothing was sent.
            state, detail = "disabled", SUSPENDED_NOTICE_DETAIL
        db.execute(
            """UPDATE notifications SET state = ?, detail = ?, updated_at = ?
               WHERE id = ? AND worker = ? AND state = 'sending'""",
            (state, detail, now, notice["id"], worker),
        )
