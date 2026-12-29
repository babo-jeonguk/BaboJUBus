"""Single owner of Hub background notification recovery and optional scanning."""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable
from contextlib import asynccontextmanager

from . import _notifications
from ..core._delivery import DeliveryReceipt
from ._notifications import DrainCursor, next_drain_ids
from ..storage._storage import _Store
from ..configuration.settings import Config
from .doorbell import Doorbell
from .residual_reminder import RESIDUAL_REMINDER_SCAN_LIMIT, ResidualReminderScanner


_HUB_DRAIN_LIMIT = _notifications.DRAIN_MAX_SENDS
_HUB_DRAIN_INTERVAL = 0.25
_HUB_RESIDUAL_SCAN_INTERVAL = 60.0


class _NotificationLane:
    """One durable-scan lane with its own bounded physical-row cursor."""

    def __init__(
        self, store, *, automatic: bool, deliver: Callable[[str], Awaitable[DeliveryReceipt | None]],
    ):
        self._store = store
        self._automatic = automatic
        self._deliver = deliver
        self._cursor = DrainCursor()

    async def recover(self, limit: int) -> list[DeliveryReceipt]:
        notification_ids = await asyncio.to_thread(self._next_ids, limit)
        receipts: list[DeliveryReceipt] = []
        for notification_id in notification_ids:
            try:
                receipt = await self._deliver(notification_id)
                if receipt is not None:
                    receipts.append(receipt)
            except ValueError:
                # Expiry or a concurrent delivery removed/settled the reservation.
                continue
        return receipts

    def _next_ids(self, limit: int) -> list[str]:
        store = self._store
        automatic = self._automatic
        with store.transaction(read_only=True) as db:
            return next_drain_ids(
                db,
                self._cursor,
                wants=lambda row: _notifications.is_automatic_reminder(store, row) == automatic,
                limit=limit,
            )


class HubDelivery:
    """Own the Hub ordinary recovery, automatic recovery and residual scan tasks."""

    def __init__(
        self, store: _Store, doorbell: Doorbell, config: Config | None = None, *,
        clock: Callable[[], float],
        scanner: ResidualReminderScanner | None = None,
    ):
        self._store = store
        self._doorbell = doorbell
        self._clock = clock
        self._ordinary = _NotificationLane(
            self._store,
            automatic=False,
            deliver=lambda notification_id: self._doorbell.deliver(notification_id),
        )
        self._automatic = _NotificationLane(
            self._store,
            automatic=True,
            deliver=lambda notification_id: self._doorbell.deliver_automatic(notification_id),
        )
        if scanner is None and config is not None and config.residual_reminder.enabled:
            workers = config.workers
            scanner = ResidualReminderScanner(
                self._store, self._doorbell, clock=self._clock,
                worker_registered=lambda worker: worker in workers,
            )
        self._scanner = scanner
        self._wake_event = asyncio.Event()
        self._loop: asyncio.AbstractEventLoop | None = None

    def wake(self) -> None:
        """Signal that work was committed; a missed signal still falls back to recovery."""
        loop = self._loop
        if loop is None or not loop.is_running():
            self._wake_event.set()
            return
        try:
            running = asyncio.get_running_loop()
        except RuntimeError:
            running = None
        if running is loop:
            self._wake_event.set()
        else:
            loop.call_soon_threadsafe(self._wake_event.set)

    @asynccontextmanager
    async def running(self):
        loop = asyncio.get_running_loop()
        self._loop = loop
        tasks = [
            asyncio.create_task(self._ordinary_loop()),
            asyncio.create_task(self._automatic_loop()),
        ]
        if self._scanner is not None:
            tasks.append(asyncio.create_task(self._scanner_loop()))
        try:
            yield
        finally:
            for task in tasks:
                if not task.done():
                    task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
            if self._loop is loop:
                self._loop = None

    async def _ordinary_loop(self) -> None:
        while True:
            try:
                await self._ordinary.recover(_HUB_DRAIN_LIMIT)
            except asyncio.CancelledError:
                raise
            except Exception:
                pass
            try:
                # On Python 3.11 wait_for() can swallow a cancellation that meets a wake.
                async with asyncio.timeout(_HUB_DRAIN_INTERVAL):
                    await self._wake_event.wait()
            except TimeoutError:
                pass
            self._wake_event.clear()

    async def _automatic_loop(self) -> None:
        while True:
            try:
                await self._automatic.recover(_HUB_DRAIN_LIMIT)
            except asyncio.CancelledError:
                raise
            except Exception:
                pass
            try:
                await asyncio.sleep(_HUB_DRAIN_INTERVAL)
            except asyncio.CancelledError:
                raise

    async def _scanner_loop(self) -> None:
        scanner = self._scanner
        if scanner is None:
            return
        last_scan: float | None = None
        while True:
            moment = self._clock()
            if last_scan is None or moment - last_scan >= _HUB_RESIDUAL_SCAN_INTERVAL:
                last_scan = moment
                try:
                    await scanner.scan_once(limit=RESIDUAL_REMINDER_SCAN_LIMIT)
                except asyncio.CancelledError:
                    raise
                except Exception:
                    pass
                continue
            try:
                await asyncio.sleep(_HUB_DRAIN_INTERVAL)
            except asyncio.CancelledError:
                raise
