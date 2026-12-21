import asyncio
import os
import smtplib
import sqlite3
import ssl
import sys
from email.message import EmailMessage
from typing import Literal, Protocol

from . import _notifications, residual_reminder
from ._delivery import EventOutcome, Notice, Outcome
from ._notifications import DeliveryReceipt as DeliveryReceipt
from ._storage import _Store
from ._subscriptions import EventSubscriptions
from ._webhook import Clock, PreparedEvent
from .config import Config, SmtpFacts, Worker, smtp_facts


Channel = Literal["auto", "events", "smtp", "none"]


class SMTPFactory(Protocol):
    def __call__(
        self, host: str, port: int, *, timeout: int, implicit_tls: bool, context: ssl.SSLContext,
    ) -> smtplib.SMTP: ...


def _open_smtp(
    host: str, port: int, *, timeout: int, implicit_tls: bool, context: ssl.SSLContext,
) -> smtplib.SMTP:
    if implicit_tls:
        return smtplib.SMTP_SSL(host, port, timeout=timeout, context=context)
    return smtplib.SMTP(host, port, timeout=timeout)


NOTICE = {
    "new": "New tasks have been queued.",
    "manual": "Please check the queued tasks.",
    "update": "Additional instructions were added to a task. Check the latest revision for the in-progress task.",
    "new_assignment": "A task has been reassigned to you.",
    "revoked": "Task assignment was revoked. Stop any work running under the previous claim.",
}


def _message(notice: Notice) -> tuple[str, str]:
    batch = notice.batch
    task = notice.task
    title = f"[dot-bridge] {NOTICE[notice.kind]} ({batch})"
    lines = [title, f"Batch ID: {batch}"]
    if task:
        lines.append(f"Task ID: {task}")
    lines.append(
        "Check tasks only through the connected dot-bridge MCP server. Claim new tasks with bridge_claim_tasks, "
        "and check updated instructions on in-progress tasks with bridge_get_task."
    )
    return title, "\n".join(lines)


class Doorbell:
    def __init__(
        self, store: _Store, config: Config, *, clock: Clock, events: EventSubscriptions,
        smtp_factory: SMTPFactory = _open_smtp,
    ):
        self._delivery = _notifications.Delivery(store, clock=clock)
        self._store = store
        self._config = config
        self._events = events
        self._smtp_factory = smtp_factory
        self._delivery_guard = (
            residual_reminder.delivery_guard(store, enabled=config.residual_reminder.enabled)
            if store.is_hub else None
        )
        self._drain_cursor = _notifications.DrainCursor()
        self._automatic_cursor = _notifications.DrainCursor()

    async def deliver(self, notification_id: str) -> DeliveryReceipt | None:
        """Deliver an ordinary notice; automatic reminders are skipped unchanged."""
        return await self._delivery.deliver_once(
            notification_id, worker_for=self._config.worker, send_channels=self._send_channels,
            automatic=False,
        )

    async def deliver_automatic(self, notification_id: str) -> DeliveryReceipt | None:
        """Deliver an automatic reminder; ordinary notices are skipped unchanged."""
        return await self._delivery.deliver_once(
            notification_id, worker_for=self._config.worker, send_channels=self._send_channels,
            guard=self._delivery_guard, automatic=True,
        )

    def notification_receipt(self, notification_id: str) -> DeliveryReceipt:
        """Read the committed durable state of one reserved notification."""
        with self._store.transaction(read_only=True) as db:
            receipt = _notifications.receipt(db, notification_id)
            if receipt is None:
                return {
                    "id": notification_id, "state": "disabled",
                    "detail": "Notification suppressed because the work expired.",
                }
            return receipt

    async def drain_pending(self, limit: int = 20) -> list[DeliveryReceipt]:
        """Deliver ordinary pending reservations without touching automatic reminders."""
        if isinstance(limit, bool) or not isinstance(limit, int) or limit <= 0:
            raise ValueError("Drain limit must be a positive integer.")
        if not self._store.is_hub:
            bounded = min(limit, 100)
            notification_ids = await asyncio.to_thread(self._pending_ids, bounded)
            receipts: list[DeliveryReceipt] = []
            for notification_id in notification_ids:
                try:
                    receipt = await self.deliver(notification_id)
                    if receipt is not None:
                        receipts.append(receipt)
                except ValueError:
                    continue
            return receipts
        return await self._drain(False, limit)

    async def drain_automatic(self, limit: int = 20) -> list[DeliveryReceipt]:
        """Recover Hub automatic reminders without touching ordinary notices."""
        if isinstance(limit, bool) or not isinstance(limit, int) or limit <= 0:
            raise ValueError("Drain limit must be a positive integer.")
        if not self._store.is_hub:
            return []
        return await self._drain(True, limit)

    async def _drain(self, automatic: bool, limit: int) -> list[DeliveryReceipt]:
        bounded = min(limit, _notifications.DRAIN_MAX_SENDS)
        notification_ids = await asyncio.to_thread(self._drain_ids, automatic, bounded)
        deliveries = self.deliver_automatic if automatic else self.deliver
        receipts: list[DeliveryReceipt] = []
        for notification_id in notification_ids:
            try:
                receipt = await deliveries(notification_id)
                if receipt is not None:
                    receipts.append(receipt)
            except ValueError:
                # Expiry or a concurrent delivery removed/settled the reservation.
                continue
        return receipts

    def _pending_ids(self, limit: int) -> list[str]:
        with self._store.transaction(read_only=True) as db:
            return _notifications.pending_ids(db, limit)

    def _drain_ids(self, automatic: bool, limit: int) -> list[str]:
        with self._store.transaction(read_only=True) as db:
            if automatic:
                wants = lambda row: residual_reminder.is_automatic_reminder(self._store, row)
                cursor = self._automatic_cursor
            else:
                wants = lambda row: not residual_reminder.is_automatic_reminder(self._store, row)
                cursor = self._drain_cursor
            return _notifications.next_drain_ids(db, cursor, wants=wants, limit=limit)

    async def _send_channels(
        self, notice: Notice, channel: str, worker: Worker, attempt: _notifications.Attempt,
    ) -> tuple[str, str]:
        mail = smtp_facts(self._config, worker)

        outcome = None
        if channel in ("auto", "smtp") and mail.config and mail.sender and mail.recipient:
            outcome = await attempt("smtp", lambda: self._smtp_outcome(mail, notice))
        elif channel in ("auto", "events"):
            async def post_one(prepared: PreparedEvent) -> EventOutcome:
                return await attempt("mcp-events", prepared.post)

            outcome = await self._events.deliver(notice, send=post_one)

        if outcome is not None:
            return outcome.state, outcome.detail
        return "disabled", {
            "auto": "SMTP is not configured for this worker and no MCP Events subscription is active.",
            "smtp": "SMTP notification is disabled.",
            "events": "No active MCP Events subscription.",
            "none": "Notification suppressed by channel=none.",
        }[channel]

    def _smtp_outcome(self, mail: SmtpFacts, notice: Notice) -> Outcome:
        try:
            return self._send_smtp(mail, notice)
        except sqlite3.Error:
            raise
        except Exception as error:
            return Outcome("uncertain", type(error).__name__)

    def _send_smtp(self, mail: SmtpFacts, notice: Notice) -> Outcome:
        config = mail.config
        sender = mail.sender
        password = mail.credential(os.environ)
        if not password:
            return Outcome("failed", "No SMTP credential is configured for this Dot's ChatGPT owner address.")
        title, body = _message(notice)
        email = EmailMessage()
        email["From"] = sender
        email["To"] = mail.recipient
        email["Subject"] = title
        email["Message-ID"] = f"<{notice.id}@{sender.rsplit('@', 1)[1]}>"
        email.set_content(body)
        client = None
        submitted = False
        try:
            tls = ssl.create_default_context()
            client = self._smtp_factory(config.host, config.port, timeout=10, implicit_tls=config.implicit_tls, context=tls)
            if not config.implicit_tls:
                client.starttls(context=tls)
                client.ehlo()
            client.login(sender, password)
            submitted = True
            client.send_message(email, from_addr=sender, to_addrs=[mail.recipient])
        except (smtplib.SMTPDataError, smtplib.SMTPRecipientsRefused, smtplib.SMTPSenderRefused) as error:
            return Outcome("failed", f"SMTP rejected the message ({type(error).__name__}).")
        except (OSError, smtplib.SMTPException) as error:
            state = "uncertain" if submitted else "failed"
            return Outcome(state, f"SMTP did not confirm delivery ({type(error).__name__}).")
        finally:
            if client is not None:
                pending = sys.exception()
                try:
                    client.close()
                except sqlite3.Error:
                    raise
                except Exception:
                    if not isinstance(pending, (sqlite3.Error, asyncio.CancelledError)):
                        raise
        return Outcome("accepted", "SMTP accepted the message. Check task claim status separately.")
