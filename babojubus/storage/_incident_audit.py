"""Single owner for how far recorded history reaches, and for the Hub's bounded access history.

The connection and transaction belong to the caller. Nothing here holds task content, addresses,
credentials or signing keys: identifiers, fixed event kinds and times only.
"""

from __future__ import annotations

import re
import secrets
import sqlite3
from dataclasses import dataclass
from typing import Final


AUDIT_AGE_SECONDS: Final = 2_592_000
AUDIT_MAX_ROWS: Final = 10_000
_AUDIT_PRUNE_LIMIT: Final = 256
# A restored copy keeps this fence until its first authoritative service start.
RESTORE_PENDING: Final = -1

_EPOCH = re.compile(r"[0-9a-f]{32}")
_SUBSCRIPTION_SUBJECT = re.compile(r"sub_[0-9a-f]{64}")


@dataclass(frozen=True, slots=True)
class ReviewEpoch:
    """One continuous lineage of recorded review state."""

    epoch: str
    started_at: int
    restored_from: int | None

    def restored_after(self, start: int) -> bool:
        """Report whether a restore may have dropped records from a window that begins here."""
        return self.restored_from is not None and (
            self.restored_from == RESTORE_PENDING or start < self.restored_from
        )


def start_review_epoch_in(db: sqlite3.Connection, now: int) -> None:
    db.execute(
        "INSERT INTO review_epoch(singleton, epoch, started_at, restored_from) VALUES ('1', ?, ?, NULL)",
        (secrets.token_hex(16), now),
    )


def review_epoch_in(db: sqlite3.Connection) -> ReviewEpoch:
    row = db.execute("SELECT epoch, started_at, restored_from FROM review_epoch").fetchone()
    if row is None:
        raise ValueError("Review history record is invalid.")
    return ReviewEpoch(row["epoch"], row["started_at"], row["restored_from"])


def mark_restored_in(db: sqlite3.Connection) -> None:
    """Fence a restored copy, so requests prepared against the original history stop matching."""
    db.execute(
        "UPDATE review_epoch SET epoch = ?, restored_from = ?", (secrets.token_hex(16), RESTORE_PENDING),
    )


def resume_review_lineage_in(db: sqlite3.Connection, now: int) -> None:
    """Begin recorded history again when a restored copy first serves; the whole second is excluded."""
    db.execute("UPDATE review_epoch SET restored_from = ? WHERE restored_from = ?", (now + 1, RESTORE_PENDING))


def record_history_loss_in(db: sqlite3.Connection, through: int) -> None:
    """Admit that access up to this second is missing. The boundary never moves back."""
    db.execute("UPDATE hub_incident_loss SET lost_through = MAX(COALESCE(lost_through, 0), ?)", (through,))


def audit_due_count_in(db: sqlite3.Connection, now: int) -> int:
    return db.execute(
        "SELECT COUNT(*) FROM hub_incident_events WHERE at <= ?", (now - AUDIT_AGE_SECONDS,),
    ).fetchone()[0]


def prune_audit_age_in(db: sqlite3.Connection, now: int, limit: int = _AUDIT_PRUNE_LIMIT) -> int:
    """Delete one bounded chunk of events past the age limit and return how many it removed."""
    due = db.execute(
        "SELECT seq, at FROM hub_incident_events WHERE at <= ? ORDER BY at, seq LIMIT ?",
        (now - AUDIT_AGE_SECONDS, limit),
    ).fetchall()
    if due:
        record_history_loss_in(db, due[-1]["at"])
        db.executemany("DELETE FROM hub_incident_events WHERE seq = ?", [(row["seq"],) for row in due])
    return len(due)


def validate_review_image_in(db: sqlite3.Connection, *, hub: bool) -> None:
    """Check what the current schema alone cannot express about review metadata."""
    invalid = ValueError("Review history record is invalid.")
    epochs = db.execute("SELECT epoch FROM review_epoch").fetchall()
    if len(epochs) != 1 or not isinstance(epochs[0]["epoch"], str) or not _EPOCH.fullmatch(epochs[0]["epoch"]):
        raise invalid
    # A Hub keeps the retention time of an unobserved submission; a standalone queue never had one.
    observed = "(unknown_by IS NULL OR typeof(unknown_by) = 'integer' AND unknown_by >= 0)" if hub else (
        "(terminal_at IS NULL) = (unknown_by IS NOT NULL)"
        " AND (unknown_by IS NULL OR typeof(unknown_by) = 'integer' AND unknown_by >= 0)"
    )
    recorded = "typeof(terminal_at) = 'integer' AND terminal_at >= 0"
    if not hub:
        recorded = f"(terminal_at IS NULL OR {recorded})"
    if db.execute(
        f"""SELECT 1 FROM tasks WHERE NOT CASE
               WHEN state IN ('queued', 'claimed')
                 THEN terminal_at IS NULL AND unknown_by IS NULL AND review_generation = 0
               ELSE {recorded} AND {observed} AND (state != 'expired' OR review_generation = 0)
             END LIMIT 1""",
    ).fetchone() is not None:
        raise invalid
    if hub:
        _validate_events(db, invalid)


def _validate_events(db: sqlite3.Connection, invalid: ValueError) -> None:
    losses = db.execute("SELECT COUNT(*) FROM hub_incident_loss").fetchone()[0]
    count, last = db.execute("SELECT COUNT(*), COALESCE(MAX(seq), 0) FROM hub_incident_events").fetchone()
    sequence = db.execute("SELECT seq FROM sqlite_sequence WHERE name = 'hub_incident_events'").fetchone()
    allocated = 0 if sequence is None else sequence["seq"]
    if losses != 1 or count > AUDIT_MAX_ROWS or type(allocated) is not int or allocated < last:
        raise invalid
    if db.execute(
        """SELECT 1 FROM hub_incident_events e WHERE kind = 'claim_granted'
             AND NOT EXISTS (SELECT 1 FROM tasks WHERE id = e.subject) LIMIT 1""",
    ).fetchone() is not None or any(
        not _SUBSCRIPTION_SUBJECT.fullmatch(row["subject"]) for row in db.execute(
            "SELECT DISTINCT subject FROM hub_incident_events WHERE kind LIKE 'subscription%'",
        )
    ):
        raise invalid
