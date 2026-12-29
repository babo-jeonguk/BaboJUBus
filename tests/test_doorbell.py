import asyncio
import os
import smtplib
import sqlite3
import ssl
import tempfile
import threading
import unittest
from contextlib import closing
from pathlib import Path
from unittest.mock import patch

from babojubus.storage import _notice_settlement
from babojubus.storage._storage import _Store
from babojubus.core._delivery import Outcome
from babojubus.configuration.settings import Config
from babojubus.dispatch.dispatcher import Dispatcher
from babojubus.doctor import diagnose
from babojubus.notify.doorbell import Doorbell
from babojubus.hub.mcp_events import EventSubscriptions, event_time
from babojubus.queue.queue import Queue
from babojubus.core.task_snapshot import Task
from test_mcp_events import KEY, NEW_KEY, URL, ScriptedCallback, signing_secret


TASK = Task(
    task_version=2, project="Example", instruction="Review the artifact.",
    model="gpt-6.3-astra", effort="high", allowed_paths=["main.py"], artifacts={"main.py": "pass\n"},
)
SENDER = "OWNER@Example.com"
INBOX = "receiver@workspace.dotmail.com"
PASSWORD_ENV = "DOORBELL_TEST_PASSWORD"
AUTO_DISABLED = "SMTP is not configured for this worker and no MCP Events subscription is active."


class ScriptedSMTPFactory:
    def __init__(self, *, error_at=None, error=None):
        self.calls = []
        self.error_at = error_at
        self.error = error
        self.message = None

    def record(self, operation, *args):
        self.calls.append((operation, *args))
        if operation == self.error_at:
            raise self.error

    def __call__(self, host, port, *, timeout, implicit_tls, context):
        self.record("connect", host, port, timeout, implicit_tls, context)
        return self

    def starttls(self, *, context):
        self.record("starttls", context)

    def ehlo(self):
        self.record("ehlo")

    def login(self, sender, password):
        self.record("login", sender, password)

    def send_message(self, message, *, from_addr, to_addrs):
        self.message = message
        self.record("send_message", from_addr, to_addrs)

    def close(self):
        self.record("close")


class DoorbellTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        directory = self.enterContext(tempfile.TemporaryDirectory())
        self.database = str(Path(directory) / "queue.sqlite")
        self.now = 10_000
        self.clock = lambda: self.now
        self.store = _Store(self.database)
        self.queue = Queue(self.store, 1800, clock=self.clock)
        self.config = self.make_config()
        self.callback = ScriptedCallback()
        self.events = EventSubscriptions(self.store, clock=self.clock, callback=self.callback)
        self.factory = ScriptedSMTPFactory()
        self.sleeps = []
        self.doorbell = self.make_doorbell()

    def make_doorbell(self, store=None, *, config=None, sleeper=None, smtp_factory=None):
        store = self.store if store is None else store
        events = EventSubscriptions(
            store, clock=self.clock, callback=self.callback,
            sleeper=self.advance_time if sleeper is None else sleeper,
        )
        return Doorbell(
            store, self.config if config is None else config, clock=self.clock, events=events,
            smtp_factory=self.factory if smtp_factory is None else smtp_factory,
        )

    async def advance_time(self, seconds):
        self.sleeps.append(seconds)
        self.now += seconds

    def make_config(self, *, tls=True, smtp=True):
        return Config(
            database=self.database,
            workers={"dot": {"dot_email": INBOX, "owner_email": SENDER}, "other": {}},
            smtp={"host": "smtp.example.com", "port": 465 if tls else 587, "implicit_tls": tls,
                  "password_env_by_sender": {"owner@example.com": PASSWORD_ENV}} if smtp else None,
        )

    async def subscribe(self, url=URL, *, worker="dot", ttl_ms=None):
        return await self.events.subscribe(worker, url=url, secret=signing_secret(), ttl_ms=ttl_ms)

    async def test_gate_and_replay(self):
        await self.subscribe()
        started = asyncio.Event()
        release = threading.Event()
        loop = asyncio.get_running_loop()

        def blocked(*_):
            loop.call_soon_threadsafe(started.set)
            if not release.wait(3):
                raise AssertionError("Delivery was not released")
            return 204, b""

        self.callback.delivery = blocked
        notice = self.queue.enqueue("batch", "dot", [TASK], "events")
        store = _Store(self.database)
        reopened = Queue(store, 1800, clock=self.clock)
        replay = self.make_doorbell(store)
        contenders = [
            asyncio.create_task(doorbell.deliver(notice)) for doorbell in (self.doorbell, replay)
        ]
        try:
            await asyncio.wait_for(started.wait(), 2)
            done, pending = await asyncio.wait(contenders, timeout=2, return_when=asyncio.FIRST_COMPLETED)
            loser, = done
            self.assertEqual(len(pending), 1)
            self.assertEqual(loser.result(), {"id": notice, "state": "sending", "detail": None})
            current = reopened.status("batch")["notifications"][0]
            self.assertEqual((current["state"], current["detail"]), ("sending", None))
            self.assertEqual([(a["state"], a["detail"]) for a in current["attempts"]], [("sending", None)])
            self.assertEqual(await replay.deliver(notice), {"id": notice, "state": "sending", "detail": None})
        finally:
            release.set()
            receipts = await asyncio.gather(*contenders)
        result, = [receipt for receipt in receipts if receipt["state"] == "accepted"]
        self.assertEqual(result["state"], "accepted")
        self.assertEqual(await replay.deliver(notice), result)
        self.assertEqual(len(self.callback.calls), 2)
        ring = self.queue.ring("batch", "dot", "manual", "events")
        self.assertNotEqual(ring, notice)
        self.assertEqual((await replay.deliver(ring))["state"], "accepted")
        self.assertEqual(len(self.callback.calls), 3)

    async def test_unknown_notification_and_worker(self):
        with self.assertRaisesRegex(ValueError, "Unknown notification"):
            await self.doorbell.deliver("missing")
        notice = self.queue.enqueue("unknown-worker", "missing", [TASK], "none")
        for _ in range(2):
            with self.assertRaisesRegex(ValueError, "^Unknown worker\\.$"):
                await self.doorbell.deliver(notice)
            status, = self.queue.status("unknown-worker")["notifications"]
            self.assertEqual((status["id"], status["state"], status["attempts"]), (notice, "pending", []))
        restored = self.make_doorbell(config=Config(database=self.database, workers={"missing": {}}))
        receipt = {"id": notice, "state": "disabled", "detail": "Notification suppressed by channel=none."}
        self.assertEqual(await restored.deliver(notice), receipt)
        self.assertEqual(await self.doorbell.deliver(notice), receipt)

    def test_only_an_open_notice_accepts_an_attempt_or_an_outcome(self):
        def never(*_):
            self.fail("Asked who may be notified about a notice that is not open.")

        accepted = Outcome("accepted", "MCP event acknowledged (HTTP 202).")
        late = Outcome("failed", "MCP event rejected (HTTP 503).")
        notice = self.queue.enqueue("order", "dot", [TASK], "events")
        reserved_at = self.now
        with _Store(self.database).transaction() as db:
            def begin(notification_id, permitted):
                return _notice_settlement.begin_attempt_in(
                    db, notification_id, "mcp-events", self.now, permitted=permitted,
                )

            def finish(notification_id, sequence, outcome):
                _notice_settlement.finish_attempt_in(db, notification_id, sequence, outcome, self.now)

            def finalize(notification_id):
                return _notice_settlement.finalize_in(db, notification_id, "failed", late.detail, self.now, hub=False)

            def claim(row, admit):
                return _notice_settlement.claim_in(db, row, self.now, admit=admit)

            def stored():
                return db.execute("SELECT * FROM notifications WHERE id = ?", (notice,)).fetchone()

            pending = stored()
            for too_early in (lambda: begin(notice, never), lambda: finalize(notice)):
                with self.assertRaisesRegex(RuntimeError, "^Expected a sending notification\\.$"):
                    too_early()
            self.now += 5
            claimed, channel, admitted = claim(pending, lambda: "worker")
            self.assertEqual((claimed.id, claimed.reserved_at, channel, admitted), (notice, reserved_at, "events", "worker"))
            self.assertEqual(claim(stored(), never), {"id": notice, "state": "sending", "detail": None})
            with self.assertRaisesRegex(RuntimeError, "^Expected a pending notification\\.$"):
                claim(pending, lambda: "worker")

            self.assertIsNone(begin(notice, lambda worker: worker != "dot"))
            self.assertEqual(begin(notice, lambda worker: worker == "dot"), 1)
            with self.assertRaisesRegex(RuntimeError, "^Expected a sending delivery attempt\\.$"):
                finish(notice, 2, accepted)
            for outcome in (accepted, late):
                finish(notice, 1, outcome)
            # Expiry can remove a notice before its sender reports back.
            self.assertIsNone(begin("removed", never))
            finish("removed", 1, accepted)
            self.assertEqual(finalize("removed"), {
                "id": "removed", "state": "disabled", "detail": "Notification suppressed because the work expired.",
            })
        status, = self.queue.status("order")["notifications"]
        self.assertEqual([(a["state"], a["detail"]) for a in status["attempts"]], [("accepted", accepted.detail)])

    async def test_cancel_during_transport(self):
        await self.subscribe()
        started = asyncio.Event()
        release = threading.Event()
        loop = asyncio.get_running_loop()

        def blocked(*_):
            loop.call_soon_threadsafe(started.set)
            release.wait(3)
            return 204, b""

        self.callback.delivery = blocked
        notice = self.queue.enqueue("interrupted", "dot", [TASK], "events")
        running = asyncio.create_task(self.doorbell.deliver(notice))
        try:
            await asyncio.wait_for(started.wait(), 2)
            running.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await running
        finally:
            release.set()
            await asyncio.gather(running, return_exceptions=True)
        store = _Store(self.database)
        reopened = Queue(store, 1800, clock=self.clock)
        self.assertEqual(await self.make_doorbell(store).deliver(notice),
                         {"id": notice, "state": "sending", "detail": None})
        self.assertEqual(reopened.status("interrupted")["notifications"][0]["attempts"][0]["state"], "sending")

    async def test_unexpected_transport_failure(self):
        await self.subscribe()
        self.queue.enqueue("unexpected", "dot", [TASK], "none")
        for error in (RuntimeError("unexpected"), sqlite3.OperationalError("callback storage")):
            def broken(*_):
                raise error

            self.callback.delivery = broken
            ring = self.queue.ring("unexpected", "dot", type(error).__name__, "events")
            with self.assertRaises(type(error)) as caught:
                await self.doorbell.deliver(ring)
            self.assertIs(caught.exception, error)
            self.assertEqual(await self.doorbell.deliver(ring), {"id": ring, "state": "sending", "detail": None})
            self.assertEqual(self.queue.status("unexpected")["notifications"][-1]["attempts"], [{
                "transport": "mcp-events", "state": "sending", "detail": None, "updated_at": self.now,
            }])
        self.assertEqual(len(self.callback.calls), 3)
        self.assertEqual(self.sleeps, [])

    async def test_channel_matrix(self):
        self.enterContext(patch.dict(os.environ, {PASSWORD_ENV: "fixture"}))
        await self.subscribe()
        for channel, state, transports in (
            ("auto", "accepted", ["smtp"]),
            ("smtp", "accepted", ["smtp"]),
            ("events", "accepted", ["mcp-events"]),
            ("none", "disabled", []),
        ):
            with self.subTest(channel=channel):
                self.factory.calls.clear()
                self.callback.calls.clear()
                notice = self.queue.enqueue(channel, "dot", [TASK], channel)
                result = await self.doorbell.deliver(notice)
                self.assertEqual(result["state"], state)
                attempts = self.queue.status(channel)["notifications"][0]["attempts"]
                self.assertEqual([attempt["transport"] for attempt in attempts], transports)
                self.assertEqual(len(self.callback.calls), transports.count("mcp-events"))
                self.assertEqual([op for op, *_ in self.factory.calls].count("send_message"),
                                 transports.count("smtp"))
                self.assertEqual([op for op, *_ in self.factory.calls].count("connect"), transports.count("smtp"))

        self.events.unsubscribe("dot", url=URL)
        self.factory.calls.clear()
        self.callback.calls.clear()
        self.config = self.make_config(smtp=False)
        doorbell = self.make_doorbell()
        for channel, detail in (
            ("auto", AUTO_DISABLED),
            ("smtp", "SMTP notification is disabled."),
            ("events", "No active MCP Events subscription."),
            ("none", "Notification suppressed by channel=none."),
        ):
            with self.subTest(disabled=channel):
                batch = f"disabled-{channel}"
                notice = self.queue.enqueue(batch, "dot", [TASK], channel)
                self.assertEqual(await doorbell.deliver(notice), {"id": notice, "state": "disabled", "detail": detail})
                self.assertEqual(self.queue.status(batch)["notifications"][0]["attempts"], [])
        self.assertEqual(self.factory.calls, [])
        self.assertEqual(self.callback.calls, [])

    async def test_doctor_and_auto_delivery_agree_on_smtp_credentials_without_event_fallback(self):
        await self.subscribe()
        self.callback.calls.clear()
        config_path = Path(self.database).with_name("config.json")
        missing = "No SMTP credential is configured for this Dot's ChatGPT owner address."
        accepted = "SMTP accepted the message. Check task claim status separately."
        password = "local-password-fixture"
        for batch, environment, check, state, detail in (
            ("missing-mapping", {PASSWORD_ENV: password}, "SMTP_SENDER_MISSING", "failed", missing),
            ("missing-password", {}, "SMTP_PASSWORD_MISSING", "failed", missing),
            ("empty-password", {PASSWORD_ENV: ""}, "SMTP_PASSWORD_MISSING", "failed", missing),
            ("present-password", {PASSWORD_ENV: password}, "SMTP_PASSWORD_PRESENT", "accepted", accepted),
        ):
            with self.subTest(batch=batch), patch.dict(os.environ):
                self.config = self.make_config()
                if batch == "missing-mapping":
                    self.config.smtp.password_env_by_sender.clear()
                config_path.write_text(self.config.model_dump_json(), encoding="utf-8")
                config_path.chmod(0o600)
                os.environ.pop(PASSWORD_ENV, None)
                os.environ.update(environment)
                ready = state == "accepted"
                report = diagnose(str(config_path))
                self.assertEqual(report["ok"], ready)
                self.assertIn({"code": check, "status": "passed" if ready else "failed"}, report["checks"])
                self.assertNotIn(password, str(report))

                notice = self.queue.enqueue(batch, "dot", [TASK], "auto")
                self.factory.calls.clear()
                with patch.object(os.environ, "get", wraps=os.environ.get) as get:
                    receipt = await self.make_doorbell(config=Config.load(config_path)).deliver(notice)
                reads = [call for call in get.call_args_list if call.args == (PASSWORD_ENV,)]
                self.assertEqual(len(reads), 0 if batch == "missing-mapping" else 1)
                self.assertEqual(receipt, {
                    "id": notice, "state": state, "detail": detail,
                })
                self.assertEqual(self.queue.status(batch)["notifications"][0]["attempts"], [{
                    "transport": "smtp", "state": state, "detail": detail, "updated_at": self.now,
                }])
                self.assertEqual([op for op, *_ in self.factory.calls],
                                 ["connect", "login", "send_message", "close"] if ready else [])
                if ready:
                    self.assertEqual(self.factory.calls[1], ("login", SENDER, password))
                self.assertEqual(self.callback.calls, [])

    async def test_auto_events_when_smtp_unconfigured(self):
        self.enterContext(patch.dict(os.environ, {PASSWORD_ENV: "fixture"}))

        def timeout(*_):
            raise TimeoutError("private receiver")

        for worker, config in (("dot", self.make_config(smtp=False)), ("other", self.config)):
            self.config = config
            await self.subscribe(worker=worker)
            doorbell = self.make_doorbell()
            for delivery, state, count in (
                (lambda *_: (204, b""), "accepted", 1),
                (lambda *_: (400, b""), "failed", 1),
                (timeout, "uncertain", 3),
            ):
                with self.subTest(worker=worker, state=state):
                    self.callback.calls.clear()
                    self.sleeps.clear()
                    self.callback.delivery = delivery
                    batch = f"{worker}-{state}"
                    notice = self.queue.enqueue(batch, worker, [TASK], "auto")
                    self.assertEqual((await doorbell.deliver(notice))["state"], state)
                    attempts = self.queue.status(batch)["notifications"][0]["attempts"]
                    self.assertEqual([(a["transport"], a["state"]) for a in attempts],
                                     [("mcp-events", state)] * count)
                    self.assertEqual(len(self.callback.calls), count)
                    self.assertEqual(self.sleeps, [1, 2] if count == 3 else [])
            self.events.unsubscribe(worker, url=URL)
            self.callback.calls.clear()
            batch = f"{worker}-unsubscribed"
            notice = self.queue.enqueue(batch, worker, [TASK], "auto")
            self.assertEqual(await doorbell.deliver(notice), {"id": notice, "state": "disabled", "detail": AUTO_DISABLED})
            self.assertEqual(self.queue.status(batch)["notifications"][0]["attempts"], [])
            self.assertEqual(self.callback.calls, [])
        self.assertEqual(self.factory.calls, [])

    async def test_retry_skips_expired_or_unsubscribed_event_and_preserves_first_failure(self):
        self.config = self.make_config(smtp=False)
        self.callback.delivery = lambda *_: (503, b"")
        detail = "MCP event rejected (HTTP 503)."
        for batch in ("expiry", "unsubscribe"):
            with self.subTest(change=batch):
                self.callback.calls.clear()
                self.sleeps.clear()
                ttl_ms = 1000 if batch == "expiry" else 60_000
                subscription = await self.subscribe(ttl_ms=ttl_ms)
                first_attempt = {
                    "transport": "mcp-events", "state": "failed", "detail": detail, "updated_at": self.now,
                }

                async def change_subscription(delay):
                    self.assertEqual(self.queue.status(batch)["notifications"][0]["attempts"], [first_attempt])
                    if batch == "unsubscribe":
                        self.events.unsubscribe("dot", url=URL)
                    await self.advance_time(delay)
                    if batch == "expiry":
                        self.assertEqual(self.now, subscription.expires_at)

                notice = self.queue.enqueue(batch, "dot", [TASK], "auto")
                doorbell = self.make_doorbell(sleeper=change_subscription)
                receipt = {"id": notice, "state": "failed", "detail": detail}
                self.assertEqual(await doorbell.deliver(notice), receipt)
                self.assertEqual(await doorbell.deliver(notice), receipt)
                self.assertEqual(self.queue.status(batch)["notifications"][0]["attempts"], [first_attempt])
                self.assertEqual(sum(not call[-1] for call in self.callback.calls), 1)
                self.assertEqual(self.sleeps, [1])
        self.assertEqual(self.factory.calls, [])

    async def test_retry_uses_rotated_keys_with_stable_event_id_and_durable_receipts(self):
        await self.subscribe()
        self.callback.delivery = lambda *call: (202 if call[4][0] == NEW_KEY else 503, b"private response")

        async def rotate(delay):
            await self.advance_time(delay)
            await self.events.subscribe("dot", url=URL, secret=signing_secret(NEW_KEY))

        notice = self.queue.enqueue("rotate", "dot", [TASK], "events")
        receipt = await self.make_doorbell(sleeper=rotate).deliver(notice)
        self.assertEqual(receipt, {
            "id": notice, "state": "accepted", "detail": "MCP event acknowledged (HTTP 202).",
        })
        first, retry = [call for call in self.callback.calls if not call[-1]]
        self.assertEqual(first[1:4], retry[1:4])
        self.assertEqual(first[2], first[3]["eventId"])
        self.assertEqual((first[4], retry[4]), ((KEY,), (NEW_KEY, KEY)))
        self.assertEqual(self.sleeps, [1])

        store = _Store(self.database)
        reopened = Queue(store, 1800, clock=self.clock)
        snapshot = reopened.status("rotate")
        self.assertEqual(snapshot["notifications"][0]["attempts"], [
            {"transport": "mcp-events", "state": "failed",
             "detail": "MCP event rejected (HTTP 503).", "updated_at": self.now - 1},
            {"transport": "mcp-events", "state": "accepted", "detail": receipt["detail"], "updated_at": self.now},
        ])
        self.assertEqual(await self.make_doorbell(store).deliver(notice), receipt)
        self.assertEqual(reopened.status("rotate"), snapshot)
        self.assertEqual(len(self.callback.calls), 4)

    async def test_preexisting_sending_and_terminal_rows_project_and_replay(self):
        accepted = "MCP event acknowledged (HTTP 202)."
        with closing(sqlite3.connect(self.database)) as db, db:
            db.execute("INSERT INTO batches VALUES ('old', 'fingerprint', 9000)")
            db.executemany(
                """INSERT INTO notifications(id, event, batch, worker, kind, channel, state, detail, updated_at)
                   VALUES (?, ?, 'old', 'dot', 'manual', 'events', ?, ?, ?)""",
                [("incomplete", "ring:old1", "sending", None, 9001),
                 ("acknowledged", "ring:old2", "accepted", accepted, 9004)],
            )
            db.executemany("INSERT INTO deliveries VALUES (?, ?, 'mcp-events', ?, ?, ?)", [
                ("incomplete", 1, "sending", None, 9002),
                ("acknowledged", 2, "accepted", accepted, 9004),
                ("acknowledged", 1, "failed", "MCP event rejected (HTTP 503).", 9003),
            ])
        await self.subscribe()
        self.callback.calls.clear()
        store = _Store(self.database)
        reopened = Queue(store, 1800, clock=self.clock)
        doorbell = self.make_doorbell(store)
        expected = [
            {"id": "incomplete", "state": "sending", "detail": None, "updated_at": 9001, "attempts": [
                {"transport": "mcp-events", "state": "sending", "detail": None, "updated_at": 9002},
            ]},
            {"id": "acknowledged", "state": "accepted", "detail": accepted, "updated_at": 9004, "attempts": [
                {"transport": "mcp-events", "state": "failed",
                 "detail": "MCP event rejected (HTTP 503).", "updated_at": 9003},
                {"transport": "mcp-events", "state": "accepted", "detail": accepted, "updated_at": 9004},
            ]},
        ]
        for row in expected:
            receipt = {key: row[key] for key in ("id", "state", "detail")}
            self.assertEqual(await doorbell.deliver(row["id"]), receipt)
        self.assertEqual(reopened.status("old")["notifications"], [
            {**row, "worker": "dot", "kind": "manual", "task": None} for row in expected
        ])
        self.assertEqual(self.callback.calls, [])

    async def test_pending_replay_after_reopen(self):
        self.enterContext(patch.dict(os.environ, {PASSWORD_ENV: "fixture"}))
        await self.subscribe()
        pending = {
            channel: self.queue.enqueue("pending-" + channel, "dot", [TASK], channel)
            for channel in ("auto", "events")
        }
        in_flight = self.queue.enqueue("in-flight", "dot", [TASK], "auto")
        reserved_at = self.now
        started = asyncio.Event()
        release = threading.Event()
        loop = asyncio.get_running_loop()
        send_message = self.factory.send_message

        def pause(*args, **kwargs):
            send_message(*args, **kwargs)
            loop.call_soon_threadsafe(started.set)
            if not release.wait(3):
                raise AssertionError("SMTP send was not released")

        self.factory.send_message = pause
        running = asyncio.create_task(self.doorbell.deliver(in_flight))
        try:
            await asyncio.wait_for(started.wait(), 2)
            running.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await running
        finally:
            release.set()
            await asyncio.gather(running, return_exceptions=True)

        self.now += 5
        self.config = self.make_config(smtp=False)
        store = _Store(self.database)
        reopened = Queue(store, 1800, clock=self.clock)
        dispatcher = Dispatcher(reopened, self.config, doorbell=self.make_doorbell(store))
        receipts = {}
        for channel, notice in pending.items():
            batch = "pending-" + channel
            self.assertEqual(reopened.status(batch)["notifications"][0]["state"], "pending")
            receipts[batch] = await dispatcher.batch_send(batch, "dot", [TASK], channel=channel)
            self.assertEqual(receipts[batch], {"batch_id": batch, "worker": "dot", "notification": {
                "id": notice, "state": "accepted", "detail": "MCP event acknowledged (HTTP 202).",
            }})
            attempt, = reopened.status(batch)["notifications"][0]["attempts"]
            self.assertEqual((attempt["transport"], attempt["state"]), ("mcp-events", "accepted"))
        deliveries = [call for call in self.callback.calls if not call[-1]]
        self.assertEqual([call[3]["timestamp"] for call in deliveries], [event_time(reserved_at)] * 2)

        snapshots = {batch: reopened.status(batch) for batch in (*receipts, "in-flight")}
        for batch, channel in (("pending-auto", "auto"), ("pending-events", "events")):
            self.assertEqual(await dispatcher.batch_send(batch, "dot", [TASK], channel=channel), receipts[batch])
        self.assertEqual(await dispatcher.batch_send("in-flight", "dot", [TASK], channel="auto"), {
            "batch_id": "in-flight", "worker": "dot", "notification": {"id": in_flight, "state": "sending", "detail": None},
        })
        self.assertEqual({batch: reopened.status(batch) for batch in snapshots}, snapshots)
        self.assertEqual([op for op, *_ in self.factory.calls].count("send_message"), 1)
        self.assertEqual(len(self.callback.calls), 3)

    async def test_interrupted_reassignment_replays_only_pending_id(self):
        self.enterContext(patch.dict(os.environ, {PASSWORD_ENV: "fixture"}))
        await self.subscribe(worker="other")
        self.queue.enqueue("batch", "dot", [TASK], "none")
        claim, = self.queue.claim("dot", 1)
        task = claim["task_id"]

        def fail_assignment(*_):
            raise RuntimeError("transport interrupted")

        self.callback.delivery = fail_assignment
        dispatcher = Dispatcher(self.queue, self.config, doorbell=self.doorbell)
        with self.assertRaisesRegex(RuntimeError, "transport interrupted"):
            await dispatcher.reassign_task(task, "move", "other")
        store = _Store(self.database)
        reopened = Queue(store, 1800, clock=self.clock)
        assignment, revoked = reopened.status("batch")["notifications"][1:]
        self.assertEqual((assignment["state"], revoked["state"]), ("sending", "pending"))
        self.assertEqual([(a["transport"], a["state"]) for a in assignment["attempts"]], [("mcp-events", "sending")])
        self.assertEqual(revoked["attempts"], [])
        self.assertEqual(self.factory.calls, [])
        dispatcher = Dispatcher(reopened, self.config, doorbell=self.make_doorbell(store))
        replay = await dispatcher.reassign_task(task, "move", "other")
        self.assertEqual(replay, {"notifications": [
            {"id": assignment["id"], "state": "sending", "detail": None},
            {"id": revoked["id"], "state": "accepted",
             "detail": "SMTP accepted the message. Check task claim status separately."},
        ]})
        self.assertEqual(await dispatcher.reassign_task(task, "move", "other"), replay)
        self.assertEqual([call[3]["data"]["kind"] for call in self.callback.calls if not call[-1]], ["new_assignment"])
        attempts = reopened.status("batch")["notifications"][-1]["attempts"]
        self.assertEqual([(a["transport"], a["state"]) for a in attempts], [("smtp", "accepted")])
        self.assertEqual([op for op, *_ in self.factory.calls].count("send_message"), 1)
        self.assertIn("Task assignment was revoked.", self.factory.message["Subject"])

    async def test_auto_smtp_gate_cancellation_and_reopen(self):
        await self.subscribe()
        self.callback.calls.clear()
        self.enterContext(patch.dict(os.environ, {PASSWORD_ENV: "fixture"}))
        started = asyncio.Event()
        release = threading.Event()
        closed = threading.Event()
        loop = asyncio.get_running_loop()
        send_message = self.factory.send_message
        close = self.factory.close

        def blocked(*args, **kwargs):
            send_message(*args, **kwargs)
            loop.call_soon_threadsafe(started.set)
            if not release.wait(5):
                raise AssertionError("SMTP send was not released")

        def mark_closed():
            close()
            closed.set()

        self.factory.send_message = blocked
        self.factory.close = mark_closed
        notice = self.queue.enqueue("cancel-smtp", "dot", [TASK], "auto")
        running = asyncio.create_task(self.doorbell.deliver(notice))
        expected = {"id": notice, "state": "sending", "detail": None}
        try:
            await asyncio.wait_for(started.wait(), 2)
            self.assertEqual(await self.make_doorbell().deliver(notice), expected)
            snapshot = self.queue.status("cancel-smtp")
            self.assertEqual(snapshot["notifications"][0]["attempts"], [{
                "transport": "smtp", "state": "sending", "detail": None, "updated_at": self.now,
            }])
            running.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await running
        finally:
            release.set()
            await asyncio.gather(running, return_exceptions=True)
        self.assertTrue(await asyncio.to_thread(closed.wait, 2))
        store = _Store(self.database)
        reopened = Queue(store, 1800, clock=self.clock)
        self.assertEqual(await self.make_doorbell(store).deliver(notice), expected)
        self.assertEqual(reopened.status("cancel-smtp"), snapshot)
        self.assertEqual([op for op, *_ in self.factory.calls], ["connect", "login", "send_message", "close"])
        self.assertEqual(self.callback.calls, [])

    async def test_storage_failures_preserve_durable_progress_without_resending(self):
        await self.subscribe()
        self.enterContext(patch.dict(os.environ, {PASSWORD_ENV: "fixture"}))
        for channel, transport, accepted_detail in (
            ("auto", "smtp", "SMTP accepted the message. Check task claim status separately."),
            ("events", "mcp-events", "MCP event acknowledged (HTTP 202)."),
        ):
            for stage, mutation, attempts, sends in (
                ("start", "INSERT ON deliveries", [], 0),
                ("finish", "UPDATE OF state ON deliveries WHEN NEW.state != 'sending'", [("sending", None)], 1),
                ("finalize", "UPDATE OF state ON notifications WHEN OLD.state = 'sending'",
                 [("accepted", accepted_detail)], 1),
            ):
                with self.subTest(channel=channel, stage=stage):
                    self.factory.calls.clear()
                    self.callback.calls.clear()
                    status = 503 if stage == "finish" else 202
                    self.callback.delivery = lambda *_: (status, b"")
                    batch = channel + "-" + stage
                    notice = self.queue.enqueue(batch, "dot", [TASK], channel)
                    with closing(sqlite3.connect(self.database)) as db:
                        db.execute(f"""CREATE TRIGGER reject_write BEFORE {mutation}
                                       BEGIN SELECT RAISE(ABORT, 'delivery storage unavailable'); END""")
                        try:
                            with self.assertRaisesRegex(sqlite3.IntegrityError, "delivery storage unavailable"):
                                await self.doorbell.deliver(notice)
                        finally:
                            db.execute("DROP TRIGGER reject_write")

                    store = _Store(self.database)
                    reopened = Queue(store, 1800, clock=self.clock)
                    snapshot = reopened.status(batch)
                    notification, = snapshot["notifications"]
                    self.assertEqual((notification["state"], notification["detail"]), ("sending", None))
                    self.assertEqual(notification["attempts"], [
                        {"transport": transport, "state": state, "detail": detail, "updated_at": self.now}
                        for state, detail in attempts
                    ])
                    operations = [op for op, *_ in self.factory.calls]
                    smtp_sends = sends if transport == "smtp" else 0
                    self.assertEqual(operations.count("connect"), smtp_sends)
                    self.assertEqual(operations.count("send_message"), smtp_sends)
                    self.assertEqual(len(self.callback.calls), sends - smtp_sends)
                    calls_before_replay = (self.factory.calls.copy(), self.callback.calls.copy())
                    self.assertEqual(await self.make_doorbell(store).deliver(notice),
                                     {"id": notice, "state": "sending", "detail": None})
                    self.assertEqual(reopened.status(batch), snapshot)
                    self.assertEqual((self.factory.calls, self.callback.calls), calls_before_replay)
                    self.assertEqual(self.sleeps, [])

    async def test_callback_failure_cancels_sibling_in_backoff(self):
        await self.subscribe()
        await self.subscribe(URL + "/broken")
        backing_off = threading.Event()
        reaped = asyncio.Event()
        error = RuntimeError("unexpected callback failure")

        def send(url, *_):
            if url == URL:
                return 503, b""
            if not backing_off.wait(3):
                raise AssertionError("Sibling did not reach backoff")
            raise error

        async def hold(seconds):
            self.assertEqual(seconds, 1)
            backing_off.set()
            try:
                await asyncio.Future()
            finally:
                reaped.set()

        self.callback.delivery = send
        self.callback.calls.clear()
        notice = self.queue.enqueue("siblings", "dot", [TASK], "events")
        with self.assertRaises(RuntimeError) as caught:
            await asyncio.wait_for(self.make_doorbell(sleeper=hold).deliver(notice), 5)
        self.assertIs(caught.exception, error)
        self.assertTrue(reaped.is_set())
        store = _Store(self.database)
        reopened = Queue(store, 1800, clock=self.clock)
        snapshot = reopened.status("siblings")
        self.assertCountEqual([(a["state"], a["detail"]) for a in snapshot["notifications"][0]["attempts"]], [
            ("failed", "MCP event rejected (HTTP 503)."), ("sending", None),
        ])
        self.assertEqual(await self.make_doorbell(store).deliver(notice),
                         {"id": notice, "state": "sending", "detail": None})
        self.assertEqual(reopened.status("siblings"), snapshot)
        self.assertCountEqual([call[0] for call in self.callback.calls], [URL, URL + "/broken"])

    async def test_cancel_during_backoff_preserves_finished_attempt(self):
        await self.subscribe()
        self.callback.delivery = lambda *_: (503, b"")
        waiting = asyncio.Event()

        async def hold(seconds):
            self.assertEqual(seconds, 1)
            waiting.set()
            await asyncio.Future()

        notice = self.queue.enqueue("backoff", "dot", [TASK], "events")
        running = asyncio.create_task(self.make_doorbell(sleeper=hold).deliver(notice))
        store = _Store(self.database)
        reopened = Queue(store, 1800, clock=self.clock)
        try:
            await asyncio.wait_for(waiting.wait(), 2)
            snapshot = reopened.status("backoff")["notifications"][0]
            self.assertEqual(snapshot["state"], "sending")
            self.assertEqual(snapshot["attempts"], [{
                "transport": "mcp-events", "state": "failed",
                "detail": "MCP event rejected (HTTP 503).", "updated_at": self.now,
            }])
        finally:
            running.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await running
        self.assertEqual(reopened.status("backoff")["notifications"][0], snapshot)
        self.assertEqual(await self.make_doorbell(store).deliver(notice),
                         {"id": notice, "state": "sending", "detail": None})
        self.assertEqual(len(self.callback.calls), 2)

    async def test_event_retries_are_three_durable_attempts(self):
        await self.subscribe()
        responses = iter((408, OSError("connection interrupted"), 503))

        def send(*_):
            response = next(responses)
            if isinstance(response, OSError):
                raise response
            return response, b""

        self.callback.delivery = send
        notice = self.queue.enqueue("retry", "dot", [TASK], "events")
        receipt = {"id": notice, "state": "uncertain", "detail": "MCP event delivery was not acknowledged."}
        self.assertEqual(await self.doorbell.deliver(notice), receipt)
        store = _Store(self.database)
        reopened = Queue(store, 1800, clock=self.clock)
        self.assertEqual(await self.make_doorbell(store).deliver(notice), receipt)
        snapshot, = reopened.status("retry")["notifications"]
        self.assertEqual((snapshot["state"], snapshot["detail"]), (receipt["state"], receipt["detail"]))
        self.assertEqual(snapshot["attempts"], [
            {"transport": "mcp-events", "state": "failed", "detail": "MCP event rejected (HTTP 408).",
             "updated_at": 10_000},
            {"transport": "mcp-events", "state": "uncertain", "detail": receipt["detail"],
             "updated_at": 10_001},
            {"transport": "mcp-events", "state": "failed", "detail": "MCP event rejected (HTTP 503).",
             "updated_at": 10_003},
        ])
        self.assertEqual(self.sleeps, [1, 2])

    async def test_latest_tied_attempt_wins_and_nonretryable_response_stops_delivery(self):
        await self.subscribe()
        responses = iter((503, 401))
        self.callback.delivery = lambda *_: (next(responses), b"")
        notice = self.queue.enqueue("tied-failures", "dot", [TASK], "events")
        receipt = {"id": notice, "state": "failed", "detail": "MCP event rejected (HTTP 401)."}
        self.assertEqual(await self.doorbell.deliver(notice), receipt)
        self.assertEqual(await self.doorbell.deliver(notice), receipt)
        notification, = self.queue.status("tied-failures")["notifications"]
        self.assertEqual([(attempt["state"], attempt["detail"]) for attempt in notification["attempts"]], [
            ("failed", "MCP event rejected (HTTP 503)."), ("failed", receipt["detail"]),
        ])
        self.assertEqual(self.sleeps, [1])
        self.assertEqual(sum(not call[-1] for call in self.callback.calls), 2)

    async def test_retry_skip_preserves_attempt_order_and_live_sibling_delivery(self):
        live_url = URL + "/live"
        await self.subscribe(live_url, ttl_ms=120_000)
        loop = asyncio.get_running_loop()
        for reason, ttl_ms in (("expiry", 1000), ("unsubscribe", 60_000)):
            with self.subTest(reason=reason):
                subscription = await self.subscribe(ttl_ms=ttl_ms)
                first_attempt_time = self.now
                self.callback.calls.clear()
                self.sleeps.clear()
                live_started = asyncio.Event()
                live_release = threading.Event()
                subscription_changed = asyncio.Event()

                def send(url, *_):
                    if url == live_url:
                        loop.call_soon_threadsafe(live_started.set)
                        if not live_release.wait(3):
                            raise AssertionError("Live sibling delivery was not released")
                        return 204, b""
                    return 503, b""

                async def change_during_backoff(seconds):
                    if reason == "unsubscribe":
                        self.events.unsubscribe("dot", url=URL)
                    await self.advance_time(seconds)
                    if reason == "expiry":
                        self.assertEqual(self.now, subscription.expires_at)
                    subscription_changed.set()

                self.callback.delivery = send
                batch = f"sibling-{reason}"
                notice = self.queue.enqueue(batch, "dot", [TASK], "events")
                doorbell = self.make_doorbell(sleeper=change_during_backoff)
                running = asyncio.create_task(doorbell.deliver(notice))
                try:
                    await asyncio.wait_for(live_started.wait(), 2)
                    await asyncio.wait_for(subscription_changed.wait(), 2)
                    in_flight, = self.queue.status(batch)["notifications"]
                    self.assertEqual(in_flight["state"], "sending")
                    states = [attempt["state"] for attempt in in_flight["attempts"]]
                    self.assertCountEqual(states, ["sending", "failed"])
                finally:
                    live_release.set()
                    receipt = await running

                accepted = "MCP event acknowledged (HTTP 204)."
                self.assertEqual(receipt, {"id": notice, "state": "accepted", "detail": accepted})
                store = _Store(self.database)
                reopened = Queue(store, 1800, clock=self.clock)
                snapshot = reopened.status(batch)
                attempts = {
                    "sending": {"transport": "mcp-events", "state": "accepted",
                                "detail": accepted, "updated_at": self.now},
                    "failed": {"transport": "mcp-events", "state": "failed",
                               "detail": "MCP event rejected (HTTP 503).", "updated_at": first_attempt_time},
                }
                self.assertEqual(snapshot["notifications"][0]["attempts"], [attempts[state] for state in states])
                self.assertEqual(await self.make_doorbell(store).deliver(notice), receipt)
                self.assertEqual(reopened.status(batch), snapshot)
                self.assertCountEqual([call[0] for call in self.callback.calls], [URL, live_url])
                self.assertEqual(self.sleeps, [1])

    async def test_expired_subscription_leaves_no_attempts(self):
        self.config = self.make_config(smtp=False)
        subscription = await self.subscribe(ttl_ms=1000)
        self.now = subscription.expires_at
        for channel, detail in (("auto", AUTO_DISABLED), ("events", "No active MCP Events subscription.")):
            with self.subTest(channel=channel):
                batch = "expiry-" + channel
                notice = self.queue.enqueue(batch, "dot", [TASK], channel)
                self.assertEqual(await self.make_doorbell().deliver(notice),
                                 {"id": notice, "state": "disabled", "detail": detail})
                self.assertEqual(self.queue.status(batch)["notifications"][0]["attempts"], [])
        self.assertEqual(len(self.callback.calls), 1)
        self.assertTrue(self.callback.calls[0][-1])
        self.assertEqual(self.factory.calls, [])

    async def test_smtp_matrix_and_envelope(self):
        await self.subscribe()
        self.callback.calls.clear()
        self.enterContext(patch.dict(os.environ, {PASSWORD_ENV: "fixture"}))
        for index, (tls, stage, error, state, detail) in enumerate((
            (True, None, None, "accepted", "SMTP accepted the message. Check task claim status separately."),
            (False, None, None, "accepted", "SMTP accepted the message. Check task claim status separately."),
            (True, "connect", OSError(), "failed", "SMTP did not confirm delivery (OSError)."),
            (True, "login", smtplib.SMTPServerDisconnected(), "failed",
             "SMTP did not confirm delivery (SMTPServerDisconnected)."),
            (True, "send_message", OSError(), "uncertain", "SMTP did not confirm delivery (OSError)."),
            (True, "send_message", TimeoutError("private SMTP response"), "uncertain",
             "SMTP did not confirm delivery (TimeoutError)."),
            (True, "send_message", smtplib.SMTPServerDisconnected(), "uncertain",
             "SMTP did not confirm delivery (SMTPServerDisconnected)."),
            (True, "send_message", smtplib.SMTPDataError(451, b"hidden"), "failed",
             "SMTP rejected the message (SMTPDataError)."),
            (True, "send_message", smtplib.SMTPRecipientsRefused({}), "failed",
             "SMTP rejected the message (SMTPRecipientsRefused)."),
            (True, "send_message", smtplib.SMTPSenderRefused(550, b"hidden", SENDER), "failed",
             "SMTP rejected the message (SMTPSenderRefused)."),
            (True, "send_message", RuntimeError(), "uncertain", "RuntimeError"),
            (True, "close", TypeError(), "uncertain", "TypeError"),
        )):
            with self.subTest(stage=stage, error=error):
                config = self.make_config(tls=tls)
                factory = ScriptedSMTPFactory(error_at=stage, error=error)
                batch = f"smtp-{index}"
                notice = self.queue.enqueue(batch, "dot", [TASK], "auto")
                doorbell = self.make_doorbell(config=config, smtp_factory=factory)
                result = await doorbell.deliver(notice)
                self.assertEqual(result, {"id": notice, "state": state, "detail": detail})
                snapshot = self.queue.status(batch)
                attempt, = snapshot["notifications"][0]["attempts"]
                self.assertEqual((attempt["transport"], attempt["state"], attempt["detail"]), ("smtp", state, detail))
                calls = factory.calls.copy()
                store = _Store(self.database)
                replay = self.make_doorbell(store, config=config, smtp_factory=factory)
                self.assertEqual(await replay.deliver(notice), result)
                self.assertEqual(Queue(store, 1800, clock=self.clock).status(batch), snapshot)
                self.assertEqual(factory.calls, calls)
                self.assertEqual([op for op, *_ in calls].count("connect"), 1)
                if stage == "send_message":
                    self.assertEqual([op for op, *_ in calls].count("send_message"), 1)
                connect = factory.calls[0]
                self.assertEqual(connect[:5], ("connect", "smtp.example.com", config.smtp.port, 10, tls))
                self.assertIsInstance(connect[5], ssl.SSLContext)
                if stage is None:
                    handshake = [] if tls else [("starttls", connect[5]), ("ehlo",)]
                    self.assertEqual(factory.calls[1:], [
                        *handshake, ("login", SENDER, "fixture"), ("send_message", SENDER, [INBOX]), ("close",),
                    ])
                if stage != "connect":
                    self.assertEqual(factory.calls[-1], ("close",))

        config = self.config.model_copy(update={"workers": dict.fromkeys(("dot", "other"), self.config.worker("dot"))})
        factory = ScriptedSMTPFactory()
        doorbell = self.make_doorbell(config=config, smtp_factory=factory)
        batch = "templates"
        initial = self.queue.enqueue(batch, "dot", [TASK], "smtp")
        manual = self.queue.ring(batch, "dot", "manual", "smtp")
        claim = self.queue.claim("dot", 1, batch)[0]
        task = claim["task_id"]
        update, = self.queue.change(task, "update", "instruction", "Review again.")
        assignment, revoked = self.queue.change(task, "move", "reassign", "other")
        for notice, template, task_id in (
            (initial, "New tasks have been queued.", None),
            (manual, "Please check the queued tasks.", None),
            (update, "Additional instructions were added to a task. Check the latest revision for the in-progress task.", task),
            (assignment, "A task has been reassigned to you.", task),
            (revoked, "Task assignment was revoked. Stop any work running under the previous claim.", task),
        ):
            self.assertEqual((await doorbell.deliver(notice))["state"], "accepted")
            message = factory.message
            subject = f"[dot-bridge] {template} ({batch})"
            self.assertEqual((message["From"], message["To"], message["Subject"], message["Message-ID"]),
                             (SENDER, INBOX, subject, f"<{notice}@Example.com>"))
            task_line = f"Task ID: {task_id}\n" if task_id else ""
            self.assertEqual(message.get_content(), (
                f"{subject}\nBatch ID: {batch}\n{task_line}"
                "Check tasks only through the connected dot-bridge MCP server. Claim new tasks with bridge_claim_tasks, "
                "and check updated instructions on in-progress tasks with bridge_get_task.\n"
            ))

        for error in (sqlite3.OperationalError("storage"), asyncio.CancelledError()):
            factory = ScriptedSMTPFactory(error_at="close", error=error)
            notice = self.queue.ring("smtp-0", "dot", type(error).__name__, "auto")
            with self.assertRaises(type(error)):
                await self.make_doorbell(smtp_factory=factory).deliver(notice)
            self.assertEqual((await self.doorbell.deliver(notice))["state"], "sending")
        self.assertEqual(self.callback.calls, [])

    async def test_status_projection(self):
        await self.subscribe()
        self.callback.delivery = lambda *_: (200, b"")
        first = self.queue.enqueue("projection", "dot", [TASK], "events")
        second = self.queue.ring("projection", "dot", "manual", "none")
        await self.doorbell.deliver(first)
        await self.doorbell.deliver(second)
        status = self.queue.status("projection")
        self.assertEqual(set(status), {"batch_id", "tasks", "notifications", "review_support"})
        self.assertEqual(status["tasks"], [{
            "task_id": "projection:1", "worker": "dot", "state": "queued", "revision": 1,
            "claimed_at": None, "lease_until": None, "progress": None, "result": None,
            "review": None,
        }])
        notifications = status["notifications"]
        self.assertEqual([notice["id"] for notice in notifications], [first, second])
        for notice, task_kind in zip(notifications, ("new", "manual")):
            self.assertEqual(set(notice), {"id", "worker", "kind", "task", "state", "detail", "updated_at", "attempts"})
            self.assertEqual((notice["kind"], notice["task"]), (task_kind, None))
            self.assertIsInstance(notice["updated_at"], int)
        attempt, = notifications[0]["attempts"]
        self.assertEqual(set(attempt), {"transport", "state", "detail", "updated_at"})
        self.assertIsInstance(attempt["updated_at"], int)
        self.assertEqual(notifications[1]["attempts"], [])
