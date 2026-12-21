"""Opt-in Hub-only reminders for residual queued work after partial completion."""

from __future__ import annotations

import asyncio
import hmac
import sqlite3
import time
from collections.abc import Callable
from typing import TYPE_CHECKING

from . import _notifications
from ._hub_status import MAX_BATCH_TASKS
from ._notifications import DeliveryReceipt
from ._storage import _Store
from ._task_outcome import TERMINAL_STATES

if TYPE_CHECKING:
    from .doorbell import Doorbell


RESIDUAL_REMINDER_IDLE_SECONDS = 300
RESIDUAL_REMINDER_SCAN_LIMIT = 20
RESIDUAL_REMINDER_MAX_SCAN_LIMIT = 100
RESIDUAL_REMINDER_SCAN_PAGE_SIZE = 100
RESIDUAL_REMINDER_MAX_ACTIVE_CLAIMS = MAX_BATCH_TASKS
_RESIDUAL_REMINDER_NAMESPACE = "residual-reminder"
_CHANNELS = ("auto", "smtp", "events")
_TERMINAL_SQL = ", ".join(f"'{state}'" for state in sorted(TERMINAL_STATES))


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
    if initial is None or initial["channel"] not in _CHANNELS:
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


def _eligible_channel(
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
            WHERE batch = ? AND worker = ? AND state IN ({_TERMINAL_SQL})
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


def delivery_guard(
    store: _Store, *, enabled: bool = True,
) -> Callable[[sqlite3.Connection, int, sqlite3.Row], bool]:
    """Recheck an automatic reminder inside the notification claim transaction."""

    def guard(db: sqlite3.Connection, now: int, row: sqlite3.Row) -> bool:
        if not is_automatic_reminder(store, row):
            return True
        if not enabled:
            return False
        channel = _eligible_channel(
            db, int(now), row["batch"], row["worker"],
            exclude_notification_id=row["id"],
        )
        return channel is not None and channel == row["channel"]

    return guard


class ResidualReminderScanner:
    """Bounded periodic scan that reserves and sends at most one reminder per batch/worker."""

    def __init__(
        self, store: _Store, doorbell: Doorbell, *, clock: Callable[[], float] = time.time,
        worker_registered: Callable[[str], bool] | None = None,
    ):
        self._store = store
        self._doorbell = doorbell
        self._clock = clock
        self._worker_registered = worker_registered
        self._cursor = 0
        self._cycle_max: int | None = None

    def _scan_page(
        self, cursor: int, cycle_max: int | None, now: int, page_size: int,
    ) -> tuple[int, list[sqlite3.Row]]:
        with self._store.transaction(read_only=True) as db:
            if cycle_max is None:
                cycle_max = db.execute(
                    "SELECT COALESCE(MAX(rowid), 0) FROM tasks",
                ).fetchone()[0]
            rows = db.execute(
                """SELECT rowid AS task_rowid, batch, worker FROM tasks
                   WHERE (state = 'queued' OR (state = 'claimed' AND lease_until <= ?))
                     AND rowid > ? AND rowid <= ?
                   ORDER BY rowid LIMIT ?""",
                (now, cursor, cycle_max, page_size),
            ).fetchall()
            return cycle_max, rows

    def _reserve(self, batch: str, worker: str) -> str | None:
        with self._store.transaction() as db:
            now = int(self._clock())
            self._store.prune_completed_in(db, now, limit=20, priority=batch)
            channel = _eligible_channel(db, now, batch, worker)
            if channel is None:
                return None
            event = reminder_event(self._store, batch, worker)
            if db.execute(
                "SELECT 1 FROM notifications WHERE event = ? AND worker = ?",
                (event, worker),
            ).fetchone() is not None:
                return None
            return _notifications.reserve(
                db, now=now, event=event, batch=batch, worker=worker,
                kind="manual", channel=channel,
            )

    async def scan_once(self, *, limit: int = RESIDUAL_REMINDER_SCAN_LIMIT) -> list[DeliveryReceipt]:
        if isinstance(limit, bool) or not isinstance(limit, int) or limit <= 0:
            raise ValueError("Residual reminder scan limit must be a positive integer.")
        if not self._store.is_hub:
            return []
        bounded = min(limit, RESIDUAL_REMINDER_MAX_SCAN_LIMIT)
        now = int(self._clock())
        cycle_max, rows = await asyncio.to_thread(
            self._scan_page, self._cursor, self._cycle_max, now,
            RESIDUAL_REMINDER_SCAN_PAGE_SIZE,
        )
        if not rows and self._cursor != 0:
            self._cursor = 0
            self._cycle_max = None
            cycle_max, rows = await asyncio.to_thread(
                self._scan_page, 0, None, now, RESIDUAL_REMINDER_SCAN_PAGE_SIZE,
            )
        if not rows:
            self._cursor = 0
            self._cycle_max = None
            return []
        self._cycle_max = cycle_max
        page_complete = (
            len(rows) < RESIDUAL_REMINDER_SCAN_PAGE_SIZE
            or rows[-1]["task_rowid"] >= cycle_max
        )
        receipts: list[DeliveryReceipt] = []
        seen: set[tuple[str, str]] = set()
        processed = 0
        for row in rows:
            key = (row["batch"], row["worker"])
            if key in seen:
                continue
            seen.add(key)
            if self._worker_registered is not None and not self._worker_registered(key[1]):
                continue
            notification_id = await asyncio.to_thread(self._reserve, *key)
            if notification_id is None:
                continue
            processed += 1
            try:
                receipt = await self._doorbell.deliver_automatic(notification_id)
                if receipt is not None:
                    receipts.append(receipt)
            except ValueError:
                # Expiry or a concurrent delivery removed/settled the reservation.
                pass
            except asyncio.CancelledError:
                raise
            except Exception:
                # Leave the reservation for the regular drain/recheck path and continue scanning.
                pass
            if processed >= bounded:
                if page_complete and row["task_rowid"] == rows[-1]["task_rowid"]:
                    self._cursor = 0
                    self._cycle_max = None
                else:
                    self._cursor = row["task_rowid"]
                return receipts
        if page_complete:
            self._cursor = 0
            self._cycle_max = None
        else:
            self._cursor = rows[-1]["task_rowid"]
        return receipts
