import sqlite3
import uuid
from typing import TypedDict


class DeliveryReceipt(TypedDict):
    id: str
    state: str
    detail: str | None


class AttemptStatus(TypedDict):
    transport: str
    state: str
    detail: str | None
    updated_at: int


class NotificationStatus(DeliveryReceipt):
    worker: str
    kind: str
    task: str | None
    updated_at: int
    attempts: list[AttemptStatus]


def _receipt(row: sqlite3.Row) -> DeliveryReceipt:
    return {"id": row["id"], "state": row["state"], "detail": row["detail"]}


def reserve(
    db: sqlite3.Connection, *, now: int, event: str, batch: str, worker: str,
    kind: str, channel: str, task: str | None = None,
) -> str:
    db.execute(
        """INSERT INTO notifications(id, event, batch, worker, kind, channel, task, updated_at)
           VALUES (?, ?, ?, ?, ?, ?, ?, ?) ON CONFLICT(event, worker) DO NOTHING""",
        (str(uuid.uuid4()), event, batch, worker, kind, channel, task, now),
    )
    return db.execute(
        "SELECT id FROM notifications WHERE event = ? AND worker = ?", (event, worker),
    ).fetchone()["id"]


def replay_ring(db: sqlite3.Connection, *, event: str, batch: str, worker: str, channel: str) -> str | None:
    row = db.execute(
        "SELECT id, batch, worker, channel FROM notifications WHERE event = ?", (event,),
    ).fetchone()
    if row is None:
        return None
    if (row["batch"], row["worker"], row["channel"]) != (batch, worker, channel):
        raise ValueError("This ring request ID was already used.")
    return row["id"]


def ids_for_event(db: sqlite3.Connection, event: str) -> list[str]:
    return [row["id"] for row in db.execute("SELECT id FROM notifications WHERE event = ? ORDER BY rowid", (event,))]


def project(db: sqlite3.Connection, batch: str) -> list[NotificationStatus]:
    notifications = []
    for row in db.execute(
        """SELECT id, worker, kind, task, state, detail, updated_at FROM notifications
           WHERE batch = ? ORDER BY rowid""",
        (batch,),
    ):
        receipt = _receipt(row)
        attempts = [
            AttemptStatus(
                transport=attempt["transport"], state=attempt["state"],
                detail=attempt["detail"], updated_at=attempt["updated_at"],
            )
            for attempt in db.execute(
                """SELECT transport, state, detail, updated_at FROM deliveries
                   WHERE notification = ? ORDER BY sequence""",
                (row["id"],),
            )
        ]
        notifications.append(NotificationStatus(
            id=receipt["id"], worker=row["worker"], kind=row["kind"], task=row["task"],
            state=receipt["state"], detail=receipt["detail"], updated_at=row["updated_at"], attempts=attempts,
        ))
    return notifications
