import asyncio
import sqlite3
import uuid
from collections.abc import Awaitable, Callable
from typing import Literal, Protocol, TypedDict, TypeVar

from ._delivery import Notice, Outcome
from ._storage import _Store
from .config import Worker
from .errors import BridgeRejection


Transport = Literal["mcp-events", "smtp"]
_OutcomeT = TypeVar("_OutcomeT", bound=Outcome)


class Attempt(Protocol):
    async def __call__(self, transport: Transport, send_one: Callable[[], _OutcomeT]) -> _OutcomeT: ...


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
        raise BridgeRejection("This ring request ID was already used.")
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


class Delivery:
    def __init__(self, store: _Store, *, clock: Callable[[], float]):
        self._store = store
        self._clock = clock

    async def deliver_once(
        self, notification_id: str, *, worker_for: Callable[[str], Worker],
        send_channels: Callable[[Notice, str, Worker, Attempt], Awaitable[tuple[str, str]]],
    ) -> DeliveryReceipt:
        claimed = await asyncio.to_thread(self._claim, notification_id, worker_for)
        if not isinstance(claimed, tuple):
            return claimed
        notice, channel, worker = claimed

        async def attempt(transport: Transport, send_one: Callable[[], _OutcomeT]) -> _OutcomeT:
            sequence = await asyncio.to_thread(self._begin_attempt, notification_id, transport)
            outcome = await asyncio.to_thread(send_one)
            await asyncio.to_thread(self._finish_attempt, notification_id, sequence, outcome)
            return outcome

        # A failed write or interrupted send leaves the notice in sending for replay.
        state, detail = await send_channels(notice, channel, worker, attempt)
        return await asyncio.to_thread(self._finalize, notification_id, state, detail)

    def _claim(
        self, notification_id: str, worker_for: Callable[[str], Worker],
    ) -> tuple[Notice, str, Worker] | DeliveryReceipt:
        with self._store.transaction() as db:
            row = db.execute("SELECT * FROM notifications WHERE id = ?", (notification_id,)).fetchone()
            if row is None:
                raise ValueError("Unknown notification.")
            if row["state"] != "pending":
                return _receipt(row)
            worker = worker_for(row["worker"])
            notice = Notice(
                id=row["id"], worker=row["worker"], batch=row["batch"], kind=row["kind"],
                task=row["task"], reserved_at=row["updated_at"],
            )
            update = db.execute(
                "UPDATE notifications SET state = 'sending', updated_at = ? WHERE id = ? AND state = 'pending'",
                (int(self._clock()), notification_id),
            )
            if update.rowcount != 1:
                raise RuntimeError("Expected a pending notification.")
            return notice, row["channel"], worker

    def _begin_attempt(self, notification_id: str, transport: Transport) -> int:
        with self._store.transaction() as db:
            now = int(self._clock())
            if not db.execute(
                "SELECT 1 FROM notifications WHERE id = ? AND state = 'sending'", (notification_id,),
            ).fetchone():
                raise RuntimeError("Expected a sending notification.")
            sequence = db.execute(
                "SELECT COALESCE(MAX(sequence), 0) + 1 FROM deliveries WHERE notification = ?", (notification_id,),
            ).fetchone()[0]
            db.execute(
                """INSERT INTO deliveries(notification, sequence, transport, state, detail, updated_at)
                   VALUES (?, ?, ?, 'sending', NULL, ?)""",
                (notification_id, sequence, transport, now),
            )
            return sequence

    def _finish_attempt(self, notification_id: str, sequence: int, outcome: Outcome) -> None:
        with self._store.transaction() as db:
            now = int(self._clock())
            update = db.execute(
                """UPDATE deliveries SET state = ?, detail = ?, updated_at = ?
                   WHERE notification = ? AND sequence = ? AND state = 'sending'""",
                (outcome.state, outcome.detail, now, notification_id, sequence),
            )
            if update.rowcount != 1:
                raise RuntimeError("Expected a sending delivery attempt.")

    def _finalize(self, notification_id: str, state: str, detail: str) -> DeliveryReceipt:
        with self._store.transaction() as db:
            now = int(self._clock())
            update = db.execute(
                "UPDATE notifications SET state = ?, detail = ?, updated_at = ? WHERE id = ? AND state = 'sending'",
                (state, detail, now, notification_id),
            )
            if update.rowcount != 1:
                raise RuntimeError("Expected a sending notification.")
            row = db.execute("SELECT id, state, detail FROM notifications WHERE id = ?", (notification_id,)).fetchone()
            return _receipt(row)
