import asyncio
import hmac
import re
import sqlite3
import uuid
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from typing import Literal, Protocol, TypedDict, TypeVar

from ._delivery import Notice, Outcome
from ._storage import _Store
from ._task_outcome import TERMINAL_STATES
from .config import Worker
from .errors import PublicBridgeError


Transport = Literal["mcp-events", "smtp"]
_OutcomeT = TypeVar("_OutcomeT", bound=Outcome)
_RESIDUAL_REMINDER_NAMESPACE = "residual-reminder"
RESIDUAL_REMINDER_IDLE_SECONDS = 300
RESIDUAL_REMINDER_MAX_ACTIVE_CLAIMS = 6
_REMINDER_CHANNELS = ("auto", "smtp", "events")
_REMINDER_TERMINAL_SQL = ", ".join(f"'{state}'" for state in sorted(TERMINAL_STATES))
_SAFE_DETAILS = frozenset({
    "Notification suppressed by channel=none.",
    "SMTP notification is disabled.",
    "No active MCP Events subscription.",
    "SMTP is not configured for this worker and no MCP Events subscription is active.",
    "No SMTP credential is configured for this Dot's ChatGPT owner address.",
    "SMTP accepted the message. Check task claim status separately.",
    "MCP event delivery was not acknowledged.",
    "MCP event destination failed validation.",
    "Notification delivery failed.",
    "Worker is not registered; notification failed.",
    "Residual reminder canceled because the batch state changed.",
})
_SAFE_EXCEPTION_NAMES = frozenset({
    "OSError", "SSLError", "SMTPServerDisconnected", "SMTPDataError",
    "SMTPRecipientsRefused", "SMTPSenderRefused", "TimeoutError",
    "ConnectionError", "ConnectionResetError", "BrokenPipeError",
    "RuntimeError", "TypeError", "ValueError",
})
_SAFE_DETAIL_PATTERNS = (
    re.compile(r"^MCP event acknowledged \(HTTP (?:200|201|202|203|204|205|206)\)\.$"),
    re.compile(r"^MCP event rejected \(HTTP [1-5][0-9]{2}\)\.$"),
    re.compile(
        r"^SMTP (?:rejected the message|did not confirm delivery) \((?:"
        r"OSError|SSLError|SMTPServerDisconnected|SMTPDataError|SMTPRecipientsRefused|"
        r"SMTPSenderRefused|TimeoutError|ConnectionError|ConnectionResetError|"
        r"BrokenPipeError|RuntimeError|TypeError|ValueError)\)\.$"
    ),
)
_NOTIFICATION_STATES = frozenset({"pending", "sending", "accepted", "failed", "uncertain", "disabled"})
_DELIVERY_STATES = frozenset({"sending", "accepted", "failed", "uncertain", "disabled"})
_TRANSPORTS = frozenset({"mcp-events", "smtp"})
_MISSING_WORKER_DETAIL = "Worker is not registered; notification failed."
_RESIDUAL_REMINDER_CANCELED_DETAIL = "Residual reminder canceled because the batch state changed."
DRAIN_PAGE_SIZE = 100
DRAIN_MAX_SENDS = 20


def _safe_transport(transport: object) -> str:
    return transport if isinstance(transport, str) and transport in _TRANSPORTS else "unknown"


def _safe_state(state: object, *, delivery: bool) -> str:
    allowed = _DELIVERY_STATES if delivery else _NOTIFICATION_STATES
    return state if isinstance(state, str) and state in allowed else "failed"


def _safe_detail(state: str, detail: object) -> str | None:
    if detail is None:
        return None
    if isinstance(detail, str) and (
        detail in _SAFE_DETAILS or detail in _SAFE_EXCEPTION_NAMES
        or any(pattern.fullmatch(detail) for pattern in _SAFE_DETAIL_PATTERNS)
    ):
        return detail
    return "Notification delivery failed."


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
    state = _safe_state(row["state"], delivery=False)
    return {"id": row["id"], "state": state, "detail": _safe_detail(state, row["detail"])}


def receipt(db: sqlite3.Connection, notification_id: str) -> DeliveryReceipt | None:
    row = db.execute(
        "SELECT id, state, detail FROM notifications WHERE id = ?", (notification_id,),
    ).fetchone()
    return None if row is None else _receipt(row)


def pending_ids(db: sqlite3.Connection, limit: int) -> list[str]:
    return [
        row["id"] for row in db.execute(
            "SELECT id FROM notifications WHERE state = 'pending' ORDER BY rowid LIMIT ?",
            (limit,),
        )
    ]


def reminder_event(store: _Store, batch: str, worker: str) -> str:
    """Deterministic protected event key for one batch/worker automatic reminder."""
    return store.protected_tag("event", _RESIDUAL_REMINDER_NAMESPACE, batch, worker)


def is_automatic_reminder(store: _Store, row: sqlite3.Row) -> bool:
    """Classify Hub automatic reminders by manual kind plus the protected tag only."""
    if not store.is_hub or row["kind"] != "manual":
        return False
    event = row["event"]
    if not isinstance(event, str):
        return False
    expected = reminder_event(store, row["batch"], row["worker"])
    return hmac.compare_digest(event, expected)


def _initial_channel(db: sqlite3.Connection, batch: str, worker: str) -> str | None:
    initial = db.execute(
        """SELECT id, channel FROM notifications
           WHERE batch = ? AND worker = ? AND kind = 'new' AND state = 'accepted'
           ORDER BY rowid LIMIT 1""",
        (batch, worker),
    ).fetchone()
    if initial is None or initial["channel"] not in _REMINDER_CHANNELS:
        return None
    if initial["channel"] in ("smtp", "events"):
        return initial["channel"]
    # For channel=auto, pin the reminder to the transport that actually accepted
    # the initial notice instead of re-evaluating auto if configuration changes.
    attempt = db.execute(
        """SELECT transport FROM deliveries
           WHERE notification = ? AND state = 'accepted'
           ORDER BY sequence DESC LIMIT 1""",
        (initial["id"],),
    ).fetchone()
    if attempt is None:
        return None
    return {"smtp": "smtp", "mcp-events": "events"}.get(attempt["transport"])


def eligible_channel(
    db: sqlite3.Connection, now: int, batch: str, worker: str, *,
    exclude_notification_id: str | None = None,
) -> str | None:
    channel = _initial_channel(db, batch, worker)
    if channel is None:
        return None
    if db.execute(
        """SELECT 1 FROM tasks WHERE batch = ? AND worker = ?
           AND (state = 'queued' OR (state = 'claimed' AND lease_until <= ?))
           LIMIT 1""",
        (batch, worker, now),
    ).fetchone() is None:
        return None
    terminal_at = db.execute(
        f"""SELECT MAX(terminal_at) FROM tasks
            WHERE batch = ? AND worker = ? AND state IN ({_REMINDER_TERMINAL_SQL})
              AND terminal_at IS NOT NULL""",
        (batch, worker),
    ).fetchone()[0]
    if terminal_at is None:
        return None
    if db.execute(
        """SELECT 1 FROM tasks
           WHERE batch = ? AND worker = ? AND state = 'claimed' AND lease_until > ? LIMIT 1""",
        (batch, worker, now),
    ).fetchone() is not None:
        return None
    active_worker_claims = db.execute(
        "SELECT COUNT(*) FROM tasks WHERE worker = ? AND state = 'claimed' AND lease_until > ?",
        (worker, now),
    ).fetchone()[0]
    if active_worker_claims >= RESIDUAL_REMINDER_MAX_ACTIVE_CLAIMS:
        return None
    activity_values = [
        terminal_at,
        db.execute(
            "SELECT MAX(claimed_at) FROM tasks WHERE batch = ? AND worker = ?",
            (batch, worker),
        ).fetchone()[0],
        db.execute(
            """SELECT MAX(updated_at) FROM notifications
               WHERE batch = ? AND worker = ? AND (? IS NULL OR id != ?)""",
            (batch, worker, exclude_notification_id, exclude_notification_id),
        ).fetchone()[0],
        db.execute(
            """SELECT MAX(ch.created_at) FROM changes ch
               JOIN tasks ct ON ct.id = ch.task
               WHERE ct.batch = ? AND ct.worker = ?""",
            (batch, worker),
        ).fetchone()[0],
        db.execute(
            """SELECT MAX(d.updated_at) FROM deliveries d
               JOIN notifications dn ON dn.id = d.notification
               WHERE dn.batch = ? AND dn.worker = ? AND (? IS NULL OR dn.id != ?)""",
            (batch, worker, exclude_notification_id, exclude_notification_id),
        ).fetchone()[0],
    ]
    last_activity = max(value for value in activity_values if value is not None)
    if now - last_activity < RESIDUAL_REMINDER_IDLE_SECONDS:
        return None
    existing = db.execute(
        """SELECT 1 FROM notifications
           WHERE batch = ? AND worker = ? AND (? IS NULL OR id != ?)
             AND (kind = 'manual' OR state IN ('pending', 'sending', 'uncertain') OR channel = 'none')
           LIMIT 1""",
        (batch, worker, exclude_notification_id, exclude_notification_id),
    ).fetchone()
    if existing is not None:
        return None
    unresolved = db.execute(
        """SELECT 1 FROM deliveries d
           JOIN notifications n ON n.id = d.notification
           WHERE n.batch = ? AND n.worker = ? AND (? IS NULL OR n.id != ?)
             AND d.state IN ('sending', 'uncertain')
           LIMIT 1""",
        (batch, worker, exclude_notification_id, exclude_notification_id),
    ).fetchone()
    if unresolved is not None:
        return None
    return channel


@dataclass(frozen=True)
class _LanePolicy:
    automatic: bool
    guard: Callable[[sqlite3.Connection, int, sqlite3.Row], bool] | None

    def matches(self, store: _Store, row: sqlite3.Row) -> bool:
        return is_automatic_reminder(store, row) == self.automatic

    def permits(self, db: sqlite3.Connection, now: int, row: sqlite3.Row) -> bool:
        if not self.automatic:
            return True
        if self.guard is None:
            return False
        return self.guard(db, now, row)


def _automatic_guard(
    *, enabled: bool,
) -> Callable[[sqlite3.Connection, int, sqlite3.Row], bool]:
    def guard(db: sqlite3.Connection, now: int, row: sqlite3.Row) -> bool:
        if not enabled:
            return False
        channel = eligible_channel(
            db, int(now), row["batch"], row["worker"],
            exclude_notification_id=row["id"],
        )
        return channel is not None and channel == row["channel"]

    return guard


@dataclass
class DrainCursor:
    after_rowid: int = 0
    cycle_max: int | None = None


def next_drain_ids(
    db: sqlite3.Connection, cursor: DrainCursor, *, wants: Callable[[sqlite3.Row], bool],
    limit: int, page_size: int | None = None,
) -> list[str]:
    """Scan physical notification rows in bounded pages and return matching pending IDs."""
    if page_size is None:
        page_size = DRAIN_PAGE_SIZE

    def fetch(bound: int) -> list[sqlite3.Row]:
        return db.execute(
            """SELECT rowid AS notice_rowid, id, batch, worker, kind, event, state
               FROM notifications WHERE rowid > ? AND rowid <= ?
               ORDER BY rowid LIMIT ?""",
            (cursor.after_rowid, bound, page_size),
        ).fetchall()

    bound = cursor.cycle_max
    if bound is None:
        bound = db.execute("SELECT COALESCE(MAX(rowid), 0) FROM notifications").fetchone()[0]
        cursor.cycle_max = bound
    rows = fetch(bound)
    if not rows and cursor.after_rowid != 0:
        cursor.after_rowid = 0
        cursor.cycle_max = None
        bound = db.execute("SELECT COALESCE(MAX(rowid), 0) FROM notifications").fetchone()[0]
        cursor.cycle_max = bound
        rows = fetch(bound)
    if not rows:
        cursor.after_rowid = 0
        cursor.cycle_max = None
        return []

    page_complete = len(rows) < page_size or rows[-1]["notice_rowid"] >= bound
    selected: list[str] = []
    last_examined = cursor.after_rowid
    for row in rows:
        last_examined = row["notice_rowid"]
        if row["state"] == "pending" and wants(row):
            selected.append(row["id"])
            if len(selected) >= limit:
                if page_complete and last_examined == rows[-1]["notice_rowid"]:
                    cursor.after_rowid = 0
                    cursor.cycle_max = None
                else:
                    cursor.after_rowid = last_examined
                return selected
    if page_complete:
        cursor.after_rowid = 0
        cursor.cycle_max = None
    else:
        cursor.after_rowid = last_examined
    return selected


def event_worker_id(db: sqlite3.Connection, event: str, worker: str) -> str | None:
    row = db.execute(
        "SELECT id FROM notifications WHERE event = ? AND worker = ?", (event, worker),
    ).fetchone()
    return None if row is None else row["id"]


def ring_binding(db: sqlite3.Connection, event: str) -> tuple[str, str, str, str] | None:
    """Read the receipt ID and original batch, worker, and channel for a ring."""
    row = db.execute(
        "SELECT id, batch, worker, channel FROM notifications WHERE event = ?", (event,),
    ).fetchone()
    return None if row is None else (row["id"], row["batch"], row["worker"], row["channel"])


def ids_for_event(db: sqlite3.Connection, event: str) -> list[str]:
    return [row["id"] for row in db.execute("SELECT id FROM notifications WHERE event = ? ORDER BY rowid", (event,))]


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


def project(
    db: sqlite3.Connection, batch: str, *,
    notification_limit: int | None = None, attempt_limit: int | None = None,
) -> list[NotificationStatus]:
    if notification_limit is None:
        rows = db.execute(
            """SELECT id, worker, kind, task, state, detail, updated_at FROM notifications
               WHERE batch = ? ORDER BY rowid""",
            (batch,),
        )
    else:
        rows = db.execute(
            """SELECT id, worker, kind, task, state, detail, updated_at FROM (
                   SELECT rowid AS position, id, worker, kind, task, state, detail, updated_at
                   FROM notifications WHERE batch = ? ORDER BY rowid DESC LIMIT ?
               ) ORDER BY position""",
            (batch, notification_limit),
        )
    notifications = []
    for row in rows:
        receipt = _receipt(row)
        if attempt_limit is None:
            attempt_rows = db.execute(
                """SELECT transport, state, detail, updated_at FROM deliveries
                   WHERE notification = ? ORDER BY sequence""",
                (row["id"],),
            )
        else:
            attempt_rows = db.execute(
                """SELECT transport, state, detail, updated_at FROM (
                       SELECT sequence, transport, state, detail, updated_at FROM deliveries
                       WHERE notification = ? ORDER BY sequence DESC LIMIT ?
                   ) ORDER BY sequence""",
                (row["id"], attempt_limit),
            )
        attempts = []
        for attempt in attempt_rows:
            attempt_state = _safe_state(attempt["state"], delivery=True)
            attempts.append(AttemptStatus(
                transport=_safe_transport(attempt["transport"]), state=attempt_state,
                detail=_safe_detail(attempt_state, attempt["detail"]),
                updated_at=attempt["updated_at"],
            ))
        notifications.append(NotificationStatus(
            id=receipt["id"], worker=row["worker"], kind=row["kind"], task=row["task"],
            state=receipt["state"], detail=receipt["detail"], updated_at=row["updated_at"], attempts=attempts,
        ))
    return notifications


class Delivery:
    def __init__(
        self, store: _Store, *, clock: Callable[[], float], automatic_enabled: bool = True,
    ):
        self._store = store
        self._clock = clock
        self._lanes = {
            "ordinary": _LanePolicy(automatic=False, guard=None),
            "automatic": _LanePolicy(
                automatic=True,
                guard=_automatic_guard(enabled=automatic_enabled),
            ),
        }

    async def deliver_once(
        self, notification_id: str, *, worker_for: Callable[[str], Worker],
        send_channels: Callable[[Notice, str, Worker, Attempt], Awaitable[tuple[str, str]]],
        lane: Literal["ordinary", "automatic"] = "ordinary",
    ) -> DeliveryReceipt | None:
        try:
            policy = self._lanes[lane]
        except KeyError:
            raise ValueError("Unknown notification lane.") from None
        claimed = await asyncio.to_thread(
            self._claim, notification_id, worker_for, policy,
        )
        if claimed is None:
            return None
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
        self, notification_id: str, worker_for: Callable[[str], Worker], lane: _LanePolicy,
    ) -> tuple[Notice, str, Worker] | DeliveryReceipt | None:
        with self._store.transaction() as db:
            now = int(self._clock())
            row = db.execute("SELECT * FROM notifications WHERE id = ?", (notification_id,)).fetchone()
            if row is None:
                raise ValueError("Unknown notification.")
            if self._store.is_hub:
                self._store.prune_completed_in(db, now, limit=20, priority=row["batch"])
                row = db.execute("SELECT * FROM notifications WHERE id = ?", (notification_id,)).fetchone()
                if row is None:
                    return {
                        "id": notification_id, "state": "disabled",
                        "detail": "Notification suppressed because the work expired.",
                    }
            if not lane.matches(self._store, row):
                return None
            if row["state"] != "pending":
                return _receipt(row)
            if not lane.permits(db, now, row):
                update = db.execute(
                    """UPDATE notifications SET state = 'disabled', detail = ?, updated_at = ?
                       WHERE id = ? AND state = 'pending'""",
                    (_RESIDUAL_REMINDER_CANCELED_DETAIL, now, notification_id),
                )
                if update.rowcount != 1:
                    raise RuntimeError("Expected a pending notification.")
                row = db.execute(
                    "SELECT id, state, detail FROM notifications WHERE id = ?", (notification_id,),
                ).fetchone()
                return _receipt(row)
            try:
                worker = worker_for(row["worker"])
            except PublicBridgeError as error:
                if not self._store.is_hub or error.code != "UNKNOWN_WORKER":
                    raise
                update = db.execute(
                    """UPDATE notifications SET state = 'failed', detail = ?, updated_at = ?
                       WHERE id = ? AND state = 'pending'""",
                    (_MISSING_WORKER_DETAIL, now, notification_id),
                )
                if update.rowcount != 1:
                    raise RuntimeError("Expected a pending notification.")
                return {
                    "id": notification_id, "state": "failed", "detail": _MISSING_WORKER_DETAIL,
                }
            notice = Notice(
                id=row["id"], worker=row["worker"], batch=row["batch"], kind=row["kind"],
                task=row["task"], reserved_at=row["updated_at"],
            )
            update = db.execute(
                "UPDATE notifications SET state = 'sending', updated_at = ? WHERE id = ? AND state = 'pending'",
                (now, notification_id),
            )
            if update.rowcount != 1:
                raise RuntimeError("Expected a pending notification.")
            return notice, row["channel"], worker

    def _begin_attempt(self, notification_id: str, transport: Transport) -> int:
        with self._store.transaction() as db:
            now = int(self._clock())
            self._store.prune_completed_in(db, now, limit=20)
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
                (notification_id, sequence, _safe_transport(transport), now),
            )
            return sequence

    def _finish_attempt(self, notification_id: str, sequence: int, outcome: Outcome) -> None:
        with self._store.transaction() as db:
            now = int(self._clock())
            self._store.prune_completed_in(db, now, limit=20)
            state = _safe_state(outcome.state, delivery=True)
            detail = _safe_detail(state, outcome.detail)
            update = db.execute(
                """UPDATE deliveries SET state = ?, detail = ?, updated_at = ?
                   WHERE notification = ? AND sequence = ? AND state = 'sending'""",
                (state, detail, now, notification_id, sequence),
            )
            if update.rowcount != 1:
                raise RuntimeError("Expected a sending delivery attempt.")

    def _finalize(self, notification_id: str, state: str, detail: str) -> DeliveryReceipt:
        with self._store.transaction() as db:
            now = int(self._clock())
            self._store.prune_completed_in(db, now, limit=20)
            safe_state = _safe_state(state, delivery=False)
            safe_detail = _safe_detail(safe_state, detail)
            update = db.execute(
                "UPDATE notifications SET state = ?, detail = ?, updated_at = ? WHERE id = ? AND state = 'sending'",
                (safe_state, safe_detail, now, notification_id),
            )
            if update.rowcount != 1:
                raise RuntimeError("Expected a sending notification.")
            row = db.execute("SELECT id, state, detail FROM notifications WHERE id = ?", (notification_id,)).fetchone()
            receipt = _receipt(row)
            # Now that the receipt is finalized, remove this settled notice if
            # its task or whole batch has already expired, within the same transaction.
            self._store.forget_settled_notice(db, notification_id)
            return receipt
