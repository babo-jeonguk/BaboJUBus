"""Opt-in Hub-only reminders for residual queued work after partial completion."""

from __future__ import annotations

import asyncio
import sqlite3
import time
from collections.abc import Callable
from typing import TYPE_CHECKING

from . import _notifications
from ._notifications import (
    DeliveryReceipt,
    RESIDUAL_REMINDER_IDLE_SECONDS as RESIDUAL_REMINDER_IDLE_SECONDS,
    RESIDUAL_REMINDER_MAX_ACTIVE_CLAIMS as RESIDUAL_REMINDER_MAX_ACTIVE_CLAIMS,
    eligible_channel as _eligible_channel,
    is_automatic_reminder as is_automatic_reminder,
    reminder_event as reminder_event,
)
from ._storage import _Store

if TYPE_CHECKING:
    from .doorbell import Doorbell


RESIDUAL_REMINDER_SCAN_LIMIT = 20
RESIDUAL_REMINDER_MAX_SCAN_LIMIT = 100
RESIDUAL_REMINDER_SCAN_PAGE_SIZE = 100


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
