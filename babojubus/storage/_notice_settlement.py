"""Single owner for how a stored notice and its attempts open, settle and are forgotten.

An attempt is recorded before anything is sent, so a stored `sending` or `uncertain` means the
message may be out. No later write may replace a settled outcome, and no cleanup may drop that
evidence. Offline migration imports history and does not go through here.

The connection, its writable transaction and the timestamp belong to the caller, and so do the
rules on who may be notified. A caller that prunes expired work does so first.
"""

from __future__ import annotations

import sqlite3
import uuid
from collections.abc import Callable
from dataclasses import dataclass
from typing import Final, Literal, TypeVar

from ..core._delivery import (
    ATTEMPT_STATES_STRONGEST_FIRST,
    DELIVERY_FAILED_DETAIL,
    SUSPENDED_ATTEMPT_DETAIL,
    SUSPENDED_NOTICE_DETAIL,
    DeliveryReceipt,
    Notice,
    Outcome,
    Transport,
    safe_detail,
    safe_state,
    safe_transport,
)


_AdmittedT = TypeVar("_AdmittedT")

# A message in one of these states may have been sent. A pending notice has not started.
UNRESOLVED_TRANSPORT_STATES: Final[tuple[str, str]] = ("sending", "uncertain")


@dataclass(frozen=True)
class Refusal:
    """Why a notice is closed without sending, as it will be stored."""

    state: Literal["disabled", "failed"]
    detail: str


def receipt_from_row(row: sqlite3.Row) -> DeliveryReceipt:
    state = safe_state(row["state"], delivery=False)
    return {"id": row["id"], "state": state, "detail": safe_detail(state, row["detail"])}


def expired_receipt(notification_id: str) -> DeliveryReceipt:
    return {
        "id": notification_id, "state": "disabled",
        "detail": "Notification suppressed because the work expired.",
    }


def reserve_in(
    db: sqlite3.Connection, *, now: int, event: str, batch: str, worker: str, kind: str, channel: str,
    task: str | None = None, disabled_detail: str | None = None,
) -> str:
    """Reserve one notice per event and Worker, already closed if a disabled detail is given."""
    db.execute(
        """INSERT INTO notifications(id, event, batch, worker, kind, channel, task, state, detail, updated_at)
           VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?) ON CONFLICT(event, worker) DO NOTHING""",
        (
            str(uuid.uuid4()), event, batch, worker, kind, channel, task,
            "pending" if disabled_detail is None else "disabled", disabled_detail, now,
        ),
    )
    return db.execute(
        "SELECT id FROM notifications WHERE event = ? AND worker = ?", (event, worker),
    ).fetchone()["id"]


def claim_in(
    db: sqlite3.Connection, row: sqlite3.Row, now: int, *, admit: Callable[[], _AdmittedT | Refusal],
) -> tuple[Notice, str, _AdmittedT] | DeliveryReceipt:
    """Open a pending notice for sending with what `admit` returned, or return its receipt.

    `row` is the whole notice as this transaction last read it. Only a pending one is put to `admit`.
    """
    if row["state"] != "pending":
        return receipt_from_row(row)
    admitted = admit()
    if isinstance(admitted, Refusal):
        update = db.execute(
            "UPDATE notifications SET state = ?, detail = ?, updated_at = ? WHERE id = ? AND state = 'pending'",
            (admitted.state, admitted.detail, now, row["id"]),
        )
    else:
        update = db.execute(
            "UPDATE notifications SET state = 'sending', updated_at = ? WHERE id = ? AND state = 'pending'",
            (now, row["id"]),
        )
    if update.rowcount != 1:
        raise RuntimeError("Expected a pending notification.")
    if isinstance(admitted, Refusal):
        return receipt_from_row(db.execute(
            "SELECT id, state, detail FROM notifications WHERE id = ?", (row["id"],),
        ).fetchone())
    notice = Notice(
        id=row["id"], worker=row["worker"], batch=row["batch"], kind=row["kind"],
        task=row["task"], reserved_at=row["updated_at"],
    )
    return notice, row["channel"], admitted


def begin_attempt_in(
    db: sqlite3.Connection, notification_id: str, transport: Transport, now: int, *,
    permitted: Callable[[str], bool],
) -> int | None:
    """Record one attempt as the permission to send it, or None once the notice is closed.

    `permitted` decides for the notice's Worker, and only while the notice is open.
    """
    row = db.execute(
        "SELECT state, worker FROM notifications WHERE id = ?", (notification_id,),
    ).fetchone()
    if row is not None and row["state"] == "pending":
        raise RuntimeError("Expected a sending notification.")
    if row is None or row["state"] != "sending" or not permitted(row["worker"]):
        return None
    sequence = db.execute(
        "SELECT COALESCE(MAX(sequence), 0) + 1 FROM deliveries WHERE notification = ?", (notification_id,),
    ).fetchone()[0]
    db.execute(
        """INSERT INTO deliveries(notification, sequence, transport, state, detail, updated_at)
           VALUES (?, ?, ?, 'sending', NULL, ?)""",
        (notification_id, sequence, safe_transport(transport), now),
    )
    return sequence


def finish_attempt_in(
    db: sqlite3.Connection, notification_id: str, sequence: int, outcome: Outcome, now: int,
) -> None:
    state = safe_state(outcome.state, delivery=True)
    detail = safe_detail(state, outcome.detail)
    update = db.execute(
        """UPDATE deliveries SET state = ?, detail = ?, updated_at = ?
           WHERE notification = ? AND sequence = ? AND state = 'sending'""",
        (state, detail, now, notification_id, sequence),
    )
    # Suspension may have settled this attempt, and expiry may have removed its notice. A late
    # answer changes neither.
    if update.rowcount != 1 and db.execute(
        """SELECT 1 FROM notifications WHERE id = ? AND NOT EXISTS (
               SELECT 1 FROM deliveries WHERE notification = notifications.id AND sequence = ?
           )""",
        (notification_id, sequence),
    ).fetchone():
        raise RuntimeError("Expected a sending delivery attempt.")


def finalize_in(
    db: sqlite3.Connection, notification_id: str, state: str, detail: str, now: int, *, hub: bool,
) -> DeliveryReceipt:
    """Settle a sent notice and return its receipt, even if its expired work removes it here."""
    state = safe_state(state, delivery=False)
    detail = safe_detail(state, detail)
    # A notice that was closed during the send keeps that earlier decision.
    db.execute(
        "UPDATE notifications SET state = ?, detail = ?, updated_at = ? WHERE id = ? AND state = 'sending'",
        (state, detail, now, notification_id),
    )
    row = db.execute(
        "SELECT id, batch, task, state, detail FROM notifications WHERE id = ?", (notification_id,),
    ).fetchone()
    if row is None:
        return expired_receipt(notification_id)
    if row["state"] == "pending":
        raise RuntimeError("Expected a sending notification.")
    receipt = receipt_from_row(row)
    # Pruning kept this notice while its send was open. Standalone work never expires.
    if hub and _is_expired_in(db, row["batch"], row["task"]):
        _forget_in(db, row["batch"], row["task"], notification_id=notification_id)
    return receipt


def settle_interrupted_in(db: sqlite3.Connection, now: int) -> None:
    """Settle every send that an earlier Hub process left open, and forget what expired work no longer needs.

    Only the Hub that owns the database may call this, before it sends: any open send is then a dead one.
    """
    _settle_started_in(
        db, now, worker=None, uncertain_detail=DELIVERY_FAILED_DETAIL,
        unsent=Refusal("failed", DELIVERY_FAILED_DETAIL),
    )
    _forget_expired_in(db, worker=None)


def settle_worker_in(db: sqlite3.Connection, worker: str, now: int) -> None:
    """Close every open notice of a Worker that is being suspended, keeping what may have been sent."""
    _settle_started_in(
        db, now, worker=worker, uncertain_detail=SUSPENDED_ATTEMPT_DETAIL,
        unsent=Refusal("disabled", SUSPENDED_NOTICE_DETAIL),
    )
    db.execute(
        """UPDATE notifications SET state = 'disabled', detail = ?, updated_at = ?
           WHERE worker = ? AND state = 'pending'""",
        (SUSPENDED_NOTICE_DETAIL, now, worker),
    )
    _forget_expired_in(db, worker=worker)


def _settle_started_in(
    db: sqlite3.Connection, now: int, *, worker: str | None, uncertain_detail: str, unsent: Refusal,
) -> None:
    """Settle open attempts, then each `sending` notice by its strongest attempt or as `unsent`.

    Without a Worker this covers all of them.
    """
    db.execute(
        """UPDATE deliveries SET state = 'uncertain', detail = ?, updated_at = ?
           WHERE state = 'sending' AND notification IN (
               SELECT id FROM notifications WHERE ? IS NULL OR worker = ?
           )""",
        (uncertain_detail, now, worker, worker),
    )
    sending = db.execute(
        "SELECT id FROM notifications WHERE (? IS NULL OR worker = ?) AND state = 'sending'", (worker, worker),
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
            state, detail = "uncertain", uncertain_detail
        else:
            # The attempt row is written before any transport call, so nothing was sent.
            state, detail = unsent.state, unsent.detail
        db.execute(
            "UPDATE notifications SET state = ?, detail = ?, updated_at = ? WHERE id = ? AND state = 'sending'",
            (state, detail, now, notice["id"]),
        )


def forget_expiring_in(db: sqlite3.Connection, batch: str, task: str | None = None) -> None:
    """Drop the notices of a task or whole batch that this transaction expires, except unresolved ones."""
    _forget_in(db, batch, task)


def _forget_expired_in(db: sqlite3.Connection, *, worker: str | None) -> None:
    """Drop the settled notices of work that expired while their send was open."""
    # Asking about each live batch would search all tasks again, so skip batches without expired work.
    for row in db.execute(
        """SELECT id, batch, task FROM notifications WHERE (? IS NULL OR worker = ?)
           AND batch IN (SELECT batch FROM tasks WHERE state = 'expired')""",
        (worker, worker),
    ).fetchall():
        if _is_expired_in(db, row["batch"], row["task"]):
            _forget_in(db, row["batch"], row["task"], notification_id=row["id"])


def _is_expired_in(db: sqlite3.Connection, batch: str, task: str | None) -> bool:
    if task is not None:
        return db.execute(
            "SELECT 1 FROM tasks WHERE id = ? AND state = 'expired'", (task,),
        ).fetchone() is not None
    return db.execute(
        "SELECT 1 FROM tasks WHERE batch = ? AND state != 'expired' LIMIT 1", (batch,),
    ).fetchone() is None


def _forget_in(
    db: sqlite3.Connection, batch: str, task: str | None, *, notification_id: str | None = None,
) -> None:
    # A sender may still need its receipt. The receipt never needs task content.
    rows = db.execute(
        """SELECT id FROM notifications WHERE batch = ? AND (? IS NULL OR task = ?)
           AND (? IS NULL OR id = ?) AND state NOT IN (?, ?) AND NOT EXISTS (
               SELECT 1 FROM deliveries
               WHERE notification = notifications.id AND state IN (?, ?)
           )""",
        (
            batch, task, task, notification_id, notification_id,
            *UNRESOLVED_TRANSPORT_STATES, *UNRESOLVED_TRANSPORT_STATES,
        ),
    ).fetchall()
    for row in rows:
        db.execute("DELETE FROM deliveries WHERE notification = ?", (row["id"],))
        db.execute("DELETE FROM notifications WHERE id = ?", (row["id"],))
