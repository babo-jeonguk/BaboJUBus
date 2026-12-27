"""Single owner for which Workers a Hub operator has suspended, and what that revokes.

A row denies one Worker ID; its absence proves neither registration nor authentication. The
connection and transaction belong to the caller, so a denial shares one commit with whatever
it admits, refuses or invalidates.
"""

from __future__ import annotations

import sqlite3

from ._claim_leases import ClaimLeases
from ._incident_audit import AuditInput, append_events_in
from ._notice_settlement import settle_worker_in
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
        ClaimLeases(db, now).revoke_worker(worker)
        db.execute("DELETE FROM event_verifications WHERE worker = ?", (worker,))
        db.execute("DELETE FROM event_subscriptions WHERE worker = ?", (worker,))
        settle_worker_in(db, worker, now)
        append_events_in(db, now, [AuditInput("worker_suspended", worker)])
    return added
