import asyncio
import os
import smtplib
import sqlite3
import ssl
import sys
from collections.abc import Callable
from email.message import EmailMessage
from typing import Literal, Protocol, TypeVar

from . import _notifications
from ._delivery import EventOutcome, Notice, Outcome
from ._notifications import DeliveryReceipt as DeliveryReceipt
from ._storage import _Store
from ._subscriptions import EventSubscriptions
from ._webhook import Clock, PreparedEvent
from .config import Config, Worker


Channel = Literal["auto", "events", "smtp", "none"]
_OutcomeT = TypeVar("_OutcomeT", bound=Outcome)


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
        self._store = store
        self._clock = clock
        self._config = config
        self._events = events
        self._smtp_factory = smtp_factory

    async def deliver(self, notification_id: str) -> DeliveryReceipt:
        claimed = await asyncio.to_thread(self._claim, notification_id)
        if not isinstance(claimed, tuple):
            return claimed
        notice, channel, worker = claimed
        smtp_ready = bool(self._config.smtp and worker.dot_email and worker.owner_email)

        outcome = None
        if channel in ("auto", "smtp") and smtp_ready:
            outcome = await self._attempt(notification_id, "smtp", lambda: self._smtp_outcome(worker, notice))
        elif channel in ("auto", "events"):
            async def _send_event(prepared: PreparedEvent) -> EventOutcome:
                return await self._attempt(notice.id, "mcp-events", prepared.post)

            outcome = await self._events.deliver(notice, send=_send_event)

        if outcome is not None:
            state, detail = outcome.state, outcome.detail
        else:
            state = "disabled"
            detail = {
                "auto": "SMTP is not configured for this worker and no MCP Events subscription is active.",
                "smtp": "SMTP notification is disabled.",
                "events": "No active MCP Events subscription.",
                "none": "Notification suppressed by channel=none.",
            }[channel]
        return await asyncio.to_thread(self._finalize, notification_id, state, detail)

    async def _attempt(
        self, notification_id: str, transport: Literal["mcp-events", "smtp"], perform: Callable[[], _OutcomeT],
    ) -> _OutcomeT:
        sequence = await asyncio.to_thread(self._begin_attempt, notification_id, transport)
        outcome = await asyncio.to_thread(perform)
        await asyncio.to_thread(self._finish_attempt, notification_id, sequence, outcome)
        return outcome

    def _claim(self, notification_id: str) -> tuple[Notice, str, Worker] | DeliveryReceipt:
        with self._store.transaction() as db:
            row = db.execute("SELECT * FROM notifications WHERE id = ?", (notification_id,)).fetchone()
            if row is None:
                raise ValueError("Unknown notification.")
            if row["state"] != "pending":
                return _notifications._receipt(row)
            worker = self._config.worker(row["worker"])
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

    def _begin_attempt(self, notification_id: str, transport: str) -> int:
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
            return _notifications._receipt(row)

    def _smtp_outcome(self, worker: Worker, notice: Notice) -> Outcome:
        try:
            return self._send_smtp(worker, notice)
        except sqlite3.Error:
            raise
        except Exception as error:
            return Outcome("uncertain", type(error).__name__)

    def _send_smtp(self, worker: Worker, notice: Notice) -> Outcome:
        config = self._config.smtp
        sender = worker.owner_email
        password_env = config.password_env_by_sender.get(sender.lower())
        password = os.environ.get(password_env) if password_env else None
        if not password:
            return Outcome("failed", "No SMTP credential is configured for this Dot's ChatGPT owner address.")
        title, body = _message(notice)
        email = EmailMessage()
        email["From"] = sender
        email["To"] = worker.dot_email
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
            client.send_message(email, from_addr=sender, to_addrs=[worker.dot_email])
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
