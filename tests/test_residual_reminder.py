import asyncio
import base64
import json
import os
import tempfile
import threading
import unittest
from contextlib import asynccontextmanager
from pathlib import Path
from unittest.mock import patch

from pydantic import ValidationError

from babojubus import runtime
from babojubus.notify._notifications import DrainCursor, next_drain_ids
from babojubus.storage._storage import _Store
from babojubus.storage._worker_access import set_suspended_in
from babojubus.notify._subscriptions import EventSubscriptions
from babojubus.core.config import Config
from babojubus.core.errors import PublicBridgeError
from babojubus.notify.doorbell import Doorbell
from babojubus.notify.hub_delivery import HubDelivery
from babojubus.queue.queue import HubQueue, Queue
from babojubus.core._task_outcome import Result
from babojubus.core.task_snapshot import Task
from babojubus.notify.residual_reminder import (
    RESIDUAL_REMINDER_IDLE_SECONDS,
    ResidualReminderScanner,
    is_automatic_reminder,
    reminder_event,
)


EVENT_URL = "https://receiver.example.test/callback"
EVENT_SECRET = "whsec_" + base64.b64encode(b"r" * 32).decode("ascii")
CANCELED_DETAIL = "Residual reminder canceled because the batch state changed."
HELD_DETAIL = "Notification suppressed while Worker access was suspended."


def make_task(marker: str) -> Task:
    return Task(
        task_version=2, project="Residual",
        instruction=f"Review the residual reminder fixture for {marker}.",
        model="gpt-6.3-astra", effort="high", allowed_paths=["main.py"],
        artifacts={"main.py": f"value = {marker!r}\n"},
    )


class RecordingSMTPFactory:
    def __init__(self):
        self.calls = []

    def __call__(self, host, port, *, timeout, implicit_tls, context):
        return self

    def starttls(self, *, context):
        self.calls.append("starttls")

    def ehlo(self):
        self.calls.append("ehlo")

    def login(self, sender, password):
        self.calls.append(("login", sender))

    def send_message(self, message, *, from_addr, to_addrs):
        self.calls.append(("send_message", from_addr, tuple(to_addrs)))

    def close(self):
        self.calls.append("close")


class RecordingCallback:
    def __init__(self):
        self.calls = []
        self.delivery = None

    def __call__(self, url, subscription_id, event_id, payload, keys, *, read_challenge=False):
        self.calls.append((url, subscription_id, event_id, payload.copy(), tuple(keys), read_challenge))
        if read_challenge:
            return 200, json.dumps({"challenge": payload["challenge"]}).encode("utf-8")
        if self.delivery is not None:
            return self.delivery(
                url, subscription_id, event_id, payload, keys, read_challenge=read_challenge,
            )
        return 202, b""

    @property
    def deliveries(self) -> int:
        return sum(not call[-1] for call in self.calls)


class ResidualReminderConfigTests(unittest.TestCase):
    def test_config_defaults_on_and_accepts_explicit_overrides(self):
        default = Config(workers={"dot": {}})
        self.assertTrue(default.residual_reminder.enabled)
        for setting in (False, {"enabled": False}):
            self.assertFalse(Config(workers={"dot": {}}, residual_reminder=setting).residual_reminder.enabled)
        self.assertTrue(Config(workers={"dot": {}}, residual_reminder=True).residual_reminder.enabled)
        self.assertTrue(
            Config(workers={"dot": {}}, residual_reminder={"enabled": True}).residual_reminder.enabled,
        )
        with self.assertRaises(ValidationError):
            Config(workers={"dot": {}}, residual_reminder={"enabled": "yes"})
        with self.assertRaises(ValidationError):
            Config(workers={"dot": {}}, residual_reminder={"enabled": True, "extra": True})
        with self.assertRaises(ValidationError) as caught:
            Config(
                mode="remote",
                remote={"origin": "https://hub.example.test", "credential_file": "credential.json"},
                residual_reminder=True,
            )
        self.assertIn("residual_reminder", str(caught.exception))

    def test_standalone_scanner_is_inert(self):
        root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        store = _Store(str(root / "standalone.sqlite3"))
        scanner = ResidualReminderScanner(store, object())
        self.assertEqual(asyncio.run(scanner.scan_once()), [])


class ResidualReminderTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.database = str(self.root / "hub.sqlite3")
        self.key = bytes(range(32))
        self.now = 10_000
        self.clock = lambda: self.now
        self.store = _Store(self.database, mode="hub", key_source=self.key, clock=self.clock)
        self.config = Config(
            database=self.database,
            workers={"dot": {}, "other": {}},
            residual_reminder=True,
        )
        self.callback = RecordingCallback()
        self.events = EventSubscriptions(self.store, clock=self.clock, callback=self.callback)
        self.doorbell = Doorbell(self.store, self.config, clock=self.clock, events=self.events)
        self.queue = HubQueue(self.store, "node-a", clock=self.clock)
        self.worker = Queue(self.store, 1800, clock=self.clock)
        self.scanner = ResidualReminderScanner(self.store, self.doorbell, clock=self.clock)
        self._subscribed = False

    async def subscribe(self):
        if not self._subscribed:
            await self.events.subscribe("dot", url=EVENT_URL, secret=EVENT_SECRET)
            self.callback.calls.clear()
            self._subscribed = True

    async def accepted_batch(self, batch: str, count: int = 2, *, channel: str = "events", worker: str = "dot"):
        await self.subscribe()
        tasks = [make_task(f"{batch}-{index}") for index in range(count)]
        initial = self.queue.enqueue(batch, worker, tasks, channel)
        receipt = await self.doorbell.deliver(initial)
        return batch, tasks, initial, receipt

    def batch_ref(self, batch: str) -> str:
        return self.queue.status(batch)["tasks"][0]["task_id"].rsplit(":", 1)[0]

    def notifications(self, batch: str):
        return self.queue.status(batch)["notifications"]

    def complete_one(self, batch_ref: str, *, run_reference: str = "run-1", worker: str = "dot"):
        claim, = self.worker.claim(worker, 1, batch_ref)
        self.worker.submit(
            worker, claim["task_id"], claim["claim_token"], claim["revision"],
            Result(
                outcome="completed", body="Completed one task.",
                model=claim["model"], effort=claim["effort"], run_reference=run_reference,
            ),
        )
        return claim

    async def prepare_eligible(self, batch: str, *, count: int = 2):
        _, tasks, initial, receipt = await self.accepted_batch(batch, count)
        self.assertEqual(receipt["state"], "accepted")
        ref = self.batch_ref(batch)
        self.now += 10
        claim = self.complete_one(ref, run_reference=f"run-{batch}")
        completed_at = self.now
        self.now = completed_at + RESIDUAL_REMINDER_IDLE_SECONDS
        return tasks, initial, ref

    def notice_row(self, notification_id: str):
        with self.store.transaction(read_only=True) as db:
            return db.execute(
                "SELECT * FROM notifications WHERE id = ?", (notification_id,),
            ).fetchone()

    def delivery_count(self, notification_id: str) -> int:
        with self.store.transaction(read_only=True) as db:
            return db.execute(
                "SELECT COUNT(*) FROM deliveries WHERE notification = ?", (notification_id,),
            ).fetchone()[0]

    def recovery(self, *, store=None, doorbell=None, config=None, scanner=None) -> HubDelivery:
        return HubDelivery(
            self.store if store is None else store,
            self.doorbell if doorbell is None else doorbell,
            config, clock=self.clock, scanner=scanner,
        )

    @asynccontextmanager
    async def observe_recovery_passes(
        self, delivery, *, lanes=("ordinary", "automatic"), timeout: float = 30.0,
    ):
        """Await one complete real recovery pass from each requested lane."""
        completed = {name: asyncio.Event() for name in lanes}
        lane_objects = {"ordinary": delivery._ordinary, "automatic": delivery._automatic}
        for name in lanes:
            lane = lane_objects[name]
            real_recover = lane.recover

            async def observe_recover(limit, *, _name=name, _real=real_recover):
                receipts = await _real(limit)
                completed[_name].set()
                return receipts

            lane.recover = observe_recover

        async def wait_for_passes():
            await asyncio.wait_for(
                asyncio.gather(*(completed[name].wait() for name in lanes)),
                timeout,
            )

        yield wait_for_passes

    @asynccontextmanager
    async def recovery_passes(
        self, *, store=None, doorbell=None, lanes=("ordinary", "automatic"), timeout: float = 30.0,
    ):
        """Run recovery and await one complete real pass from each requested lane."""
        delivery = self.recovery(store=store, doorbell=doorbell)
        async with self.observe_recovery_passes(
            delivery, lanes=lanes, timeout=timeout,
        ) as wait_for_passes:
            async with delivery.running():
                yield wait_for_passes

    async def wait_for(self, predicate, *, timeout: float = 30.0):
        deadline = asyncio.get_running_loop().time() + timeout
        while asyncio.get_running_loop().time() < deadline:
            result = predicate()
            if result:
                return result
            await asyncio.sleep(0.01)
        self.fail("Timed out waiting for Hub delivery state.")

    async def wait_for_state(self, doorbell, notification_id: str, state: str, *, timeout: float = 30.0):
        return await self.wait_for(
            lambda: (
                receipt if (receipt := doorbell.notification_receipt(notification_id))["state"] == state
                else None
            ),
            timeout=timeout,
        )

    async def reserve_pending_auto(self, batch: str) -> tuple[str, str]:
        _, _, ref = await self.prepare_eligible(batch)
        with patch.object(
            self.doorbell, "deliver_automatic", side_effect=RuntimeError("simulated crash"),
        ):
            await self.scanner.scan_once()
        with self.store.transaction(read_only=True) as db:
            row = db.execute(
                "SELECT id FROM notifications WHERE batch = ? AND kind = 'manual'",
                (ref,),
            ).fetchone()
        return row["id"], ref

    async def test_reminds_once_after_partial_completion_and_idle_boundary(self):
        _, tasks, initial, receipt = await self.accepted_batch("boundary", 2)
        self.assertEqual(receipt["state"], "accepted")
        self.assertEqual(self.callback.deliveries, 1)
        ref = self.batch_ref("boundary")
        self.now += 10
        self.complete_one(ref, run_reference="run-boundary")
        completed_at = self.now

        self.now = completed_at + RESIDUAL_REMINDER_IDLE_SECONDS - 1
        self.assertEqual(await self.scanner.scan_once(), [])
        self.assertEqual([item["kind"] for item in self.notifications("boundary")], ["new"])

        self.now = completed_at + RESIDUAL_REMINDER_IDLE_SECONDS
        receipts = await self.scanner.scan_once()
        self.assertEqual(len(receipts), 1)
        reminder = receipts[0]
        self.assertNotEqual(reminder["id"], initial)
        self.assertEqual(reminder["state"], "accepted")
        self.assertEqual(self.callback.deliveries, 2)
        notices = self.notifications("boundary")
        self.assertEqual(
            [(item["kind"], item["state"]) for item in notices],
            [("new", "accepted"), ("manual", "accepted")],
        )
        with self.store.transaction(read_only=True) as db:
            row = db.execute(
                "SELECT channel, event FROM notifications WHERE id = ?", (reminder["id"],),
            ).fetchone()
        self.assertEqual(row["channel"], "events")
        self.assertEqual(row["event"], reminder_event(self.store, ref, "dot"))
        self.assertEqual(self.queue.status("boundary")["tasks"][0]["worker"], "dot")
        self.assertEqual(
            [task["state"] for task in self.queue.status("boundary")["tasks"]],
            ["completed", "queued"],
        )

        self.now += RESIDUAL_REMINDER_IDLE_SECONDS
        self.assertEqual(await self.scanner.scan_once(), [])
        self.assertEqual(self.callback.deliveries, 2)
        self.assertEqual(len(self.notifications("boundary")), 2)

    async def test_skips_none_channel_and_failed_initial_notice(self):
        _, _, initial, receipt = await self.accepted_batch("none-channel", 2, channel="none")
        self.assertEqual(receipt["state"], "disabled")
        ref = self.batch_ref("none-channel")
        self.now += 10
        self.complete_one(ref, run_reference="run-none")
        self.now += RESIDUAL_REMINDER_IDLE_SECONDS
        self.assertEqual(await self.scanner.scan_once(), [])
        self.assertEqual([item["kind"] for item in self.notifications("none-channel")], ["new"])

        await self.subscribe()
        self.callback.delivery = lambda *args, **kwargs: (400, b"")
        _, _, failed_initial, failed_receipt = await self.accepted_batch("failed-initial", 2)
        self.assertEqual(failed_receipt["state"], "failed")
        ref = self.batch_ref("failed-initial")
        self.now += 10
        self.complete_one(ref, run_reference="run-failed")
        self.now += RESIDUAL_REMINDER_IDLE_SECONDS
        self.assertEqual(await self.scanner.scan_once(), [])
        self.assertEqual([item["kind"] for item in self.notifications("failed-initial")], ["new"])

    async def test_skips_existing_reminder_pending_sending_uncertain_and_none_notices(self):
        # Existing manual reminder, even after successful delivery, blocks automatic reminders.
        await self.prepare_eligible("existing-reminder")
        manual = self.queue.ring("existing-reminder", "dot", "manual-existing", "events")
        self.assertEqual((await self.doorbell.deliver(manual))["state"], "accepted")
        deliveries_before = self.callback.deliveries
        self.assertEqual(await self.scanner.scan_once(), [])
        self.assertEqual(self.callback.deliveries, deliveries_before)
        self.assertEqual(
            [item["kind"] for item in self.notifications("existing-reminder")],
            ["new", "manual"],
        )

        for state in ("pending", "sending", "uncertain"):
            with self.subTest(blocking_state=state):
                batch = f"blocked-{state}"
                await self.prepare_eligible(batch)
                ref = self.batch_ref(batch)
                task_id = next(
                    task["task_id"] for task in self.queue.status(batch)["tasks"]
                    if task["state"] == "queued"
                )
                update, = self.queue.change(task_id, f"update-{state}", "instruction", "More guidance.")
                if state != "pending":
                    with self.store.transaction() as db:
                        db.execute(
                            "UPDATE notifications SET state = ?, detail = NULL, updated_at = ? WHERE id = ?",
                            (state, self.now, update),
                        )
                # The update counts as activity. Past the idle time, only its state still blocks.
                self.now += RESIDUAL_REMINDER_IDLE_SECONDS
                deliveries_before = self.callback.deliveries
                self.assertEqual(await self.scanner.scan_once(), [])
                self.assertEqual(self.callback.deliveries, deliveries_before)
                self.assertEqual(
                    [item["kind"] for item in self.notifications(batch)],
                    ["new", "update"],
                )
                self.assertEqual(self.notifications(batch)[-1]["id"], update)

        # A notice reserved with channel=none also blocks the automatic reminder.
        batch = "blocked-none"
        await self.prepare_eligible(batch)
        task_id = next(
            task["task_id"] for task in self.queue.status(batch)["tasks"]
            if task["state"] == "queued"
        )
        update, = self.queue.change(task_id, "update-none", "instruction", "More guidance.")
        with self.store.transaction() as db:
            db.execute(
                "UPDATE notifications SET channel = 'none', state = 'failed', detail = NULL, updated_at = ? WHERE id = ?",
                (self.now, update),
            )
        self.now += RESIDUAL_REMINDER_IDLE_SECONDS
        self.assertEqual(await self.scanner.scan_once(), [])
        self.assertEqual([item["kind"] for item in self.notifications(batch)], ["new", "update"])

    async def test_requires_no_active_claim_in_batch(self):
        await self.accepted_batch("active-claim", 3)
        ref = self.batch_ref("active-claim")
        self.now += 10
        self.complete_one(ref, run_reference="run-active")
        completed_at = self.now
        second = self.worker.claim("dot", 1, ref)
        self.assertEqual(len(second), 1)
        self.now = completed_at + RESIDUAL_REMINDER_IDLE_SECONDS
        self.assertEqual(await self.scanner.scan_once(), [])
        self.assertEqual([item["kind"] for item in self.notifications("active-claim")], ["new"])

        self.now = second[0]["lease_until"]
        receipts = await self.scanner.scan_once()
        self.assertEqual([receipt["state"] for receipt in receipts], ["accepted"])
        self.assertEqual(
            [item["kind"] for item in self.notifications("active-claim")],
            ["new", "manual"],
        )

    async def test_scan_deadline_boundaries_match_logical_queued_claims(self):
        for offset in (-1, 0, 1):
            with self.subTest(offset=offset):
                batch = f"scan-boundary-{offset}"
                self.now += 1000
                base = self.now
                await self.accepted_batch(batch, 2)
                self.now = base + 10
                ref = self.batch_ref(batch)
                self.complete_one(ref, run_reference=f"run-boundary-{offset}")
                remaining, = self.worker.claim("dot", 1, ref)
                self.now = remaining["lease_until"] + offset
                receipts = await self.scanner.scan_once()
                if offset < 0:
                    self.assertEqual(receipts, [])
                    self.assertEqual(
                        [item["kind"] for item in self.notifications(batch)], ["new"],
                    )
                    self.worker.submit(
                        "dot", remaining["task_id"], remaining["claim_token"], remaining["revision"],
                        Result(
                            outcome="completed", body="Done.", model=remaining["model"],
                            effort=remaining["effort"], run_reference=f"run-finish-{offset}",
                        ),
                    )
                else:
                    self.assertEqual([receipt["state"] for receipt in receipts], ["accepted"])
                    self.assertEqual(
                        [item["kind"] for item in self.notifications(batch)],
                        ["new", "manual"],
                    )

    async def test_expired_claim_scan_observation_is_read_only(self):
        await self.accepted_batch("read-only", 2)
        ref = self.batch_ref("read-only")
        self.now += 10
        self.complete_one(ref, run_reference="run-readonly")
        claim, = self.worker.claim("dot", 1, ref)
        self.now = claim["lease_until"]
        query = (
            "SELECT state, claim_token, claimed_at, lease_until, progress FROM tasks WHERE id = ?"
        )
        with self.store.transaction(read_only=True) as db:
            before = tuple(db.execute(query, (claim["task_id"],)).fetchone())
            notices_before = db.execute(
                "SELECT COUNT(*) FROM notifications WHERE batch = ?", (ref,),
            ).fetchone()[0]
            deliveries_before = db.execute("SELECT COUNT(*) FROM deliveries").fetchone()[0]
        observer = ResidualReminderScanner(
            self.store, self.doorbell, clock=self.clock, worker_registered=lambda worker: False,
        )
        self.assertEqual(await observer.scan_once(), [])
        with self.store.transaction(read_only=True) as db:
            after = tuple(db.execute(query, (claim["task_id"],)).fetchone())
            notices_after = db.execute(
                "SELECT COUNT(*) FROM notifications WHERE batch = ?", (ref,),
            ).fetchone()[0]
            deliveries_after = db.execute("SELECT COUNT(*) FROM deliveries").fetchone()[0]
        self.assertEqual(after, before)
        self.assertEqual((notices_after, deliveries_after), (notices_before, deliveries_before))

    async def test_requires_worker_capacity(self):
        await self.prepare_eligible("capacity")
        other_batches = []
        for index in range(6):
            batch = f"other-{index}"
            task = make_task(batch)
            self.queue.enqueue(batch, "dot", [task], "none")
            other_batches.append(batch)
        # Fill all six leases for the worker after the target batch became idle.
        claims = []
        for batch in other_batches:
            claim, = self.worker.claim("dot", 1, self.batch_ref(batch))
            claims.append(claim)
        self.assertEqual(len(claims), 6)
        self.now += 1
        self.assertEqual(await self.scanner.scan_once(), [])
        self.assertEqual([item["kind"] for item in self.notifications("capacity")], ["new"])

        # Completing one other task releases capacity immediately.
        first = claims[0]
        self.worker.submit(
            "dot", first["task_id"], first["claim_token"], first["revision"],
            Result(
                outcome="completed", body="Released capacity.",
                model=first["model"], effort=first["effort"], run_reference="run-capacity",
            ),
        )
        receipts = await self.scanner.scan_once()
        self.assertEqual([receipt["state"] for receipt in receipts], ["accepted"])
        self.assertEqual(
            [item["kind"] for item in self.notifications("capacity")],
            ["new", "manual"],
        )

    async def test_requires_both_terminal_and_queued_tasks(self):
        await self.accepted_batch("no-completion", 2)
        self.now += RESIDUAL_REMINDER_IDLE_SECONDS
        with patch(
            "babojubus.notify._notifications.ClaimLeases.reminder_has_room",
            side_effect=AssertionError("worker capacity scan before terminal check"),
        ):
            self.assertEqual(await self.scanner.scan_once(), [])
        self.assertEqual(
            [item["kind"] for item in self.notifications("no-completion")], ["new"],
        )

        await self.subscribe()
        await self.accepted_batch("no-residual", 1)
        ref = self.batch_ref("no-residual")
        self.now += 10
        self.complete_one(ref, run_reference="run-complete")
        self.now += RESIDUAL_REMINDER_IDLE_SECONDS
        self.assertEqual(await self.scanner.scan_once(), [])
        self.assertEqual([item["kind"] for item in self.notifications("no-residual")], ["new"])

    async def test_concurrent_scanners_and_restart_keep_one_reminder(self):
        await self.prepare_eligible("concurrent")
        reopened_store = _Store(self.database, mode="hub", key_source=self.key, clock=self.clock)
        reopened_events = EventSubscriptions(reopened_store, clock=self.clock, callback=self.callback)
        reopened_doorbell = Doorbell(reopened_store, self.config, clock=self.clock, events=reopened_events)
        other_scanner = ResidualReminderScanner(reopened_store, reopened_doorbell, clock=self.clock)

        first, second = await asyncio.gather(
            self.scanner.scan_once(), other_scanner.scan_once(),
        )
        receipts = [*first, *second]
        self.assertEqual(len(receipts), 1)
        self.assertEqual(receipts[0]["state"], "accepted")
        self.assertEqual(self.callback.deliveries, 2)
        self.assertEqual(
            [item["kind"] for item in self.notifications("concurrent")],
            ["new", "manual"],
        )

        # Restarting the Hub/store after the reminder must not create another one.
        restarted_store = _Store(self.database, mode="hub", key_source=self.key, clock=self.clock)
        restarted_events = EventSubscriptions(restarted_store, clock=self.clock, callback=self.callback)
        restarted_doorbell = Doorbell(restarted_store, self.config, clock=self.clock, events=restarted_events)
        restarted_scanner = ResidualReminderScanner(restarted_store, restarted_doorbell, clock=self.clock)
        self.now += RESIDUAL_REMINDER_IDLE_SECONDS * 2
        self.assertEqual(await restarted_scanner.scan_once(), [])
        self.assertEqual(self.callback.deliveries, 2)
        self.assertEqual(len([
            item for item in self.notifications("concurrent") if item["kind"] == "manual"
        ]), 1)

    async def test_restart_drains_pending_reminder_once_and_rechecks_before_send(self):
        await self.prepare_eligible("restart-eligible")
        with patch.object(
            self.doorbell, "deliver_automatic", side_effect=RuntimeError("simulated pre-send crash"),
        ):
            self.assertEqual(await self.scanner.scan_once(), [])
        pending = [
            item for item in self.notifications("restart-eligible") if item["kind"] == "manual"
        ]
        self.assertEqual([(item["kind"], item["state"]) for item in pending], [("manual", "pending")])
        manual_id = pending[0]["id"]
        self.assertEqual(self.callback.deliveries, 1)

        restarted_store = _Store(self.database, mode="hub", key_source=self.key, clock=self.clock)
        restarted_events = EventSubscriptions(restarted_store, clock=self.clock, callback=self.callback)
        restarted_doorbell = Doorbell(restarted_store, self.config, clock=self.clock, events=restarted_events)
        async with self.recovery(store=restarted_store, doorbell=restarted_doorbell).running():
            receipt = await self.wait_for_state(restarted_doorbell, manual_id, "accepted")
        self.assertEqual(receipt["state"], "accepted")
        self.assertEqual(self.callback.deliveries, 2)
        restarted_scanner = ResidualReminderScanner(restarted_store, restarted_doorbell, clock=self.clock)
        self.assertEqual(await restarted_scanner.scan_once(), [])
        self.assertEqual(self.callback.deliveries, 2)
        self.assertEqual(self.delivery_count(manual_id), 1)

        # A pending reminder whose state changed before restart is canceled instead of sent.
        await self.subscribe()
        await self.prepare_eligible("restart-canceled")
        with patch.object(
            self.doorbell, "deliver_automatic", side_effect=RuntimeError("simulated pre-send crash"),
        ):
            self.assertEqual(await self.scanner.scan_once(), [])
        ref = self.batch_ref("restart-canceled")
        self.worker.claim("dot", 1, ref)
        canceled_store = _Store(self.database, mode="hub", key_source=self.key, clock=self.clock)
        canceled_events = EventSubscriptions(canceled_store, clock=self.clock, callback=self.callback)
        canceled_doorbell = Doorbell(canceled_store, self.config, clock=self.clock, events=canceled_events)
        canceled_manual = next(
            item for item in self.notifications("restart-canceled") if item["kind"] == "manual"
        )
        async with self.recovery(store=canceled_store, doorbell=canceled_doorbell).running():
            canceled = await self.wait_for_state(canceled_doorbell, canceled_manual["id"], "disabled")
        self.assertEqual((canceled["state"], canceled["detail"]), ("disabled", CANCELED_DETAIL))
        notices = self.notifications("restart-canceled")
        manual = next(item for item in notices if item["kind"] == "manual")
        self.assertEqual((manual["state"], manual["detail"]), ("disabled", CANCELED_DETAIL))
        self.assertEqual(manual["attempts"], [])
        self.assertEqual(self.callback.deliveries, 3)
        self.assertEqual(self.delivery_count(canceled_manual["id"]), 0)

    async def test_suspension_closes_a_pending_reminder_and_reserves_no_other(self):
        def set_suspended(suspended):
            with self.store.transaction() as db:
                set_suspended_in(db, "dot", suspended, self.now)

        pending, _ = await self.reserve_pending_auto("pending")
        await self.prepare_eligible("fresh")
        await self.events.subscribe("other", url=EVENT_URL, secret=EVENT_SECRET)
        await self.accepted_batch("unaffected", worker="other")
        self.complete_one(self.batch_ref("unaffected"), worker="other")
        self.now += RESIDUAL_REMINDER_IDLE_SECONDS
        self.callback.calls.clear()

        def reminders(batch):
            return [notice["state"] for notice in self.notifications(batch) if notice["kind"] == "manual"]

        set_suspended(True)
        async with self.recovery_passes() as wait_for_passes:
            await wait_for_passes()
        reminded, = await self.scanner.scan_once()
        self.assertEqual(reminded["state"], "accepted")
        self.assertEqual(
            [reminders(batch) for batch in ("pending", "fresh", "unaffected")], [["disabled"], [], ["accepted"]],
        )
        self.assertEqual(self.callback.deliveries, 1)

        # Recovery never reopens the spent reminder. The held batch simply becomes eligible again.
        set_suspended(False)
        self._subscribed = False
        await self.subscribe()
        await self.scanner.scan_once()
        self.assertEqual(await self.scanner.scan_once(), [])
        self.assertEqual(self.notice_row(pending)["state"], "disabled")
        self.assertEqual(self.delivery_count(pending), 0)
        self.assertEqual([reminders(batch) for batch in ("pending", "fresh")], [["disabled"], ["accepted"]])
        self.assertEqual(self.callback.deliveries, 1)

    async def test_pending_reminder_closes_for_the_first_reason_that_applies(self):
        def doorbell(*, enabled):
            # Nobody is registered here, so a missing Worker is always one of the reasons.
            config = self.config.model_copy(update={
                "workers": {}, "residual_reminder": type(self.config.residual_reminder)(enabled=enabled),
            })
            return Doorbell(self.store, config, clock=self.clock, events=self.events)

        held, _ = await self.reserve_pending_auto("held")
        with patch.object(Config, "worker", side_effect=PublicBridgeError("OTHER", "Lookup failed.")), \
                self.assertRaisesRegex(PublicBridgeError, "Lookup failed"):
            await self.doorbell.deliver_automatic(held)
        self.assertEqual(self.notice_row(held)["state"], "pending")
        # Suspending closes pending notices itself, so only a bare hold can meet one here.
        with self.store.transaction() as db:
            db.execute("INSERT INTO hub_worker_suspensions(worker) VALUES ('dot')")
        self.assertIsNone(await doorbell(enabled=False).deliver(held))
        self.assertEqual(self.notice_row(held)["state"], "pending")
        receipts = [await doorbell(enabled=False).deliver_automatic(held)]
        with self.store.transaction() as db:
            db.execute("DELETE FROM hub_worker_suspensions")
        canceled, _ = await self.reserve_pending_auto("canceled")
        receipts.append(await doorbell(enabled=False).deliver_automatic(canceled))
        missing, _ = await self.reserve_pending_auto("missing")
        deliveries = self.callback.deliveries
        receipts.append(await doorbell(enabled=True).deliver_automatic(missing))
        self.assertEqual(receipts, [
            {"id": held, "state": "disabled", "detail": HELD_DETAIL},
            {"id": canceled, "state": "disabled", "detail": CANCELED_DETAIL},
            {"id": missing, "state": "failed", "detail": "Worker is not registered; notification failed."},
        ])
        self.assertEqual([self.doorbell.notification_receipt(receipt["id"]) for receipt in receipts], receipts)
        self.assertEqual([self.delivery_count(receipt["id"]) for receipt in receipts], [0, 0, 0])
        self.assertEqual(self.callback.deliveries, deliveries)

    async def test_disabled_config_cancels_pending_automatic_reminder_on_restart(self):
        await self.prepare_eligible("restart-disabled")
        with patch.object(
            self.doorbell, "deliver_automatic", side_effect=RuntimeError("simulated pre-send crash"),
        ):
            self.assertEqual(await self.scanner.scan_once(), [])
        manual = next(
            item for item in self.notifications("restart-disabled") if item["kind"] == "manual"
        )
        disabled_config = self.config.model_copy(
            update={"residual_reminder": type(self.config.residual_reminder)(enabled=False)},
        )
        restarted_store = _Store(self.database, mode="hub", key_source=self.key, clock=self.clock)
        restarted_events = EventSubscriptions(restarted_store, clock=self.clock, callback=self.callback)
        restarted_doorbell = Doorbell(
            restarted_store, disabled_config, clock=self.clock, events=restarted_events,
        )
        async with self.recovery(
            store=restarted_store, doorbell=restarted_doorbell, config=disabled_config,
        ).running():
            receipt = await self.wait_for_state(restarted_doorbell, manual["id"], "disabled")
        self.assertEqual((receipt["state"], receipt["detail"]), ("disabled", CANCELED_DETAIL))
        self.assertEqual(self.callback.deliveries, 1)
        notices = self.notifications("restart-disabled")
        canceled = next(item for item in notices if item["kind"] == "manual")
        self.assertEqual((canceled["state"], canceled["detail"]), ("disabled", CANCELED_DETAIL))
        self.assertEqual(canceled["attempts"], [])
        self.assertEqual(self.delivery_count(manual["id"]), 0)

    async def test_guard_rechecks_state_immediately_before_sending(self):
        _, initial, ref = await self.prepare_eligible("pre-send")
        self.assertEqual(self.callback.deliveries, 1)
        real_deliver = self.doorbell.deliver_automatic

        async def mutate_then_deliver(notification_id):
            self.worker.claim("dot", 1, ref)
            return await real_deliver(notification_id)

        with patch.object(self.doorbell, "deliver_automatic", new=mutate_then_deliver):
            receipts = await self.scanner.scan_once()
        self.assertEqual(len(receipts), 1)
        self.assertEqual(
            receipts[0],
            {"id": receipts[0]["id"], "state": "disabled", "detail": CANCELED_DETAIL},
        )
        self.assertNotEqual(receipts[0]["id"], initial)
        self.assertEqual(self.callback.deliveries, 1)
        notices = self.notifications("pre-send")
        self.assertEqual(
            [(item["kind"], item["state"], item["detail"]) for item in notices],
            [("new", "accepted", "MCP event acknowledged (HTTP 202)."),
             ("manual", "disabled", CANCELED_DETAIL)],
        )
        self.assertEqual(notices[-1]["attempts"], [])
        self.now += RESIDUAL_REMINDER_IDLE_SECONDS * 2
        self.assertEqual(await self.scanner.scan_once(), [])

    async def test_scan_limit_is_bounded(self):
        await self.prepare_eligible("bounded-a")
        await self.subscribe()
        await self.prepare_eligible("bounded-b")
        for invalid in (0, -1, True):
            with self.subTest(limit=invalid), self.assertRaises(ValueError):
                await self.scanner.scan_once(limit=invalid)

        first = await self.scanner.scan_once(limit=1)
        self.assertEqual(len(first), 1)
        self.assertEqual(self.callback.deliveries, 3)  # two initial notices plus one reminder
        second = await self.scanner.scan_once(limit=1)
        self.assertEqual(len(second), 1)
        self.assertEqual(self.callback.deliveries, 4)
        self.assertEqual(await self.scanner.scan_once(limit=1), [])

    async def test_expired_claimed_residual_is_logically_queued_without_status_call(self):
        await self.accepted_batch("expired-claim", 2)
        ref = self.batch_ref("expired-claim")
        self.now += 10
        self.complete_one(ref, run_reference="run-expired-claim")
        claim, = self.worker.claim("dot", 1, ref)
        self.now = claim["lease_until"]
        with self.store.transaction(read_only=True) as db:
            row = db.execute(
                "SELECT state, lease_until FROM tasks WHERE id = ?", (claim["task_id"],),
            ).fetchone()
        self.assertEqual((row["state"], row["lease_until"] <= self.now), ("claimed", True))

        receipts = await self.scanner.scan_once()
        self.assertEqual([receipt["state"] for receipt in receipts], ["accepted"])
        self.assertEqual(self.callback.deliveries, 2)
        with self.store.transaction(read_only=True) as db:
            manual = db.execute(
                "SELECT kind, channel, state FROM notifications WHERE batch = ? AND kind = 'manual'",
                (ref,),
            ).fetchone()
        self.assertEqual(tuple(manual), ("manual", "events", "accepted"))

    async def test_revalidation_treats_lease_expired_claim_as_logically_queued(self):
        _, initial, ref = await self.prepare_eligible("expired-recheck")
        real_deliver = self.doorbell.deliver_automatic

        async def claim_and_expire_then_deliver(notification_id):
            claim, = self.worker.claim("dot", 1, ref)
            self.now = claim["lease_until"]
            return await real_deliver(notification_id)

        with patch.object(self.doorbell, "deliver_automatic", new=claim_and_expire_then_deliver):
            receipts = await self.scanner.scan_once()
        self.assertEqual(len(receipts), 1)
        self.assertNotEqual(receipts[0]["id"], initial)
        self.assertEqual(receipts[0]["state"], "accepted")
        self.assertEqual(self.callback.deliveries, 2)

    async def test_cycle_upper_bound_prevents_starvation_under_new_tasks(self):
        await self.prepare_eligible("cycle-old")
        await self.subscribe()
        await self.accepted_batch("cycle-filler", 2, channel="none")
        filler_ref = self.batch_ref("cycle-filler")
        self.now += 10
        self.complete_one(filler_ref, run_reference="run-filler")

        scanner = ResidualReminderScanner(self.store, self.doorbell, clock=self.clock)
        with patch("babojubus.notify.residual_reminder.RESIDUAL_REMINDER_SCAN_PAGE_SIZE", 1):
            first = await scanner.scan_once(limit=1)
            self.assertEqual(len(first), 1)
            fixed_max = scanner._cycle_max
            self.assertIsNotNone(fixed_max)
            self.assertGreater(scanner._cursor, 0)

            await self.prepare_eligible("cycle-new")
            self.assertEqual(scanner._cycle_max, fixed_max)

            # Finish the fixed cycle without letting newly appended rows extend it.
            wrapped = await scanner.scan_once(limit=1)
            self.assertEqual(wrapped, [])
            self.assertIsNone(scanner._cycle_max)
            self.assertEqual(scanner._cursor, 0)

            delivered = []
            for _ in range(4):
                delivered.extend(await scanner.scan_once(limit=1))
                if delivered:
                    break
            self.assertEqual(len(delivered), 1)
            self.assertEqual(delivered[0]["state"], "accepted")
            self.assertEqual(self.callback.deliveries, 4)
            new_ref = self.batch_ref("cycle-new")
            with self.store.transaction(read_only=True) as db:
                kinds = [
                    row["kind"] for row in db.execute(
                        "SELECT kind FROM notifications WHERE batch = ? ORDER BY rowid",
                        (new_ref,),
                    )
                ]
            self.assertEqual(kinds, ["new", "manual"])

    async def test_scan_cursor_pages_and_wraps_without_missing_candidates(self):
        await self.prepare_eligible("cursor-a")
        await self.subscribe()
        await self.prepare_eligible("cursor-b")
        scanner = ResidualReminderScanner(self.store, self.doorbell, clock=self.clock)
        with patch("babojubus.notify.residual_reminder.RESIDUAL_REMINDER_SCAN_PAGE_SIZE", 1):
            first = await scanner.scan_once(limit=1)
            self.assertEqual(len(first), 1)
            self.assertGreater(scanner._cursor, 0)
            second = await scanner.scan_once(limit=1)
            self.assertEqual(len(second), 1)
            self.assertNotEqual(first[0]["id"], second[0]["id"])
            self.assertEqual(await scanner.scan_once(limit=1), [])
            self.assertEqual(self.callback.deliveries, 4)

        # Wrapping from a cursor past every row still finds a queued candidate.
        wrapped = ResidualReminderScanner(self.store, self.doorbell, clock=self.clock)
        wrapped._cursor = 10**9
        self.now += RESIDUAL_REMINDER_IDLE_SECONDS
        await self.subscribe()
        await self.prepare_eligible("cursor-wrap")
        receipts = await wrapped.scan_once(limit=1)
        self.assertEqual(len(receipts), 1)
        self.assertEqual(self.callback.deliveries, 6)

    async def test_committed_reserve_is_not_claimed_by_normal_drain(self):
        _, _, ref = await self.prepare_eligible("reserve-barrier")
        reserved = asyncio.Event()
        release = asyncio.Event()
        real_deliver_automatic = self.doorbell.deliver_automatic

        async def barrier(notification_id):
            reserved.set()
            await release.wait()
            return await real_deliver_automatic(notification_id)

        with patch.object(self.doorbell, "deliver_automatic", new=barrier):
            scan_task = asyncio.create_task(self.scanner.scan_once())
            try:
                await asyncio.wait_for(reserved.wait(), 2)
                with self.store.transaction(read_only=True) as db:
                    manual = db.execute(
                        """SELECT id, state FROM notifications
                           WHERE batch = ? AND kind = 'manual'""",
                        (ref,),
                    ).fetchone()
                manual_id = manual["id"]
                self.assertEqual(manual["state"], "pending")
                self.assertEqual(self.delivery_count(manual_id), 0)
                ordinary_calls = []
                real_deliver = self.doorbell.deliver

                async def spy_deliver(notification_id):
                    ordinary_calls.append(notification_id)
                    return await real_deliver(notification_id)

                with patch.object(self.doorbell, "deliver", new=spy_deliver):
                    calls_before = len(self.callback.calls)
                    async with self.recovery_passes(lanes=("ordinary",)) as wait_for_passes:
                        await wait_for_passes()
                        self.assertEqual(ordinary_calls, [])
                        self.assertEqual(self.notice_row(manual_id)["state"], "pending")
                        self.assertEqual(self.delivery_count(manual_id), 0)
                        self.assertEqual(len(self.callback.calls), calls_before)
                self.assertIsNone(await self.doorbell.deliver(manual_id))
                self.assertEqual(self.notice_row(manual_id)["state"], "pending")
                self.assertEqual(self.delivery_count(manual_id), 0)
            finally:
                release.set()
            receipts = await scan_task
        self.assertEqual([item["state"] for item in receipts], ["accepted"])
        self.assertEqual(self.callback.deliveries, 2)
        self.assertEqual(self.delivery_count(manual_id), 1)

    async def test_reverse_paths_skip_without_state_change_and_classification(self):
        await self.accepted_batch("explicit-path", 2)
        explicit_id = self.queue.ring("explicit-path", "dot", "ring-path", "events")
        self.assertIsNone(await self.doorbell.deliver_automatic(explicit_id))
        explicit = self.notice_row(explicit_id)
        self.assertEqual(explicit["state"], "pending")
        self.assertEqual(self.delivery_count(explicit_id), 0)
        async with self.recovery().running():
            explicit_receipt = await self.wait_for_state(self.doorbell, explicit_id, "accepted")
        self.assertEqual(explicit_receipt["state"], "accepted")
        self.assertEqual(self.delivery_count(explicit_id), 1)

        auto_id, _ = await self.reserve_pending_auto("auto-path")
        with self.store.transaction(read_only=True) as db:
            explicit_row = db.execute(
                "SELECT * FROM notifications WHERE id = ?", (explicit_id,),
            ).fetchone()
            auto_row = db.execute(
                "SELECT * FROM notifications WHERE id = ?", (auto_id,),
            ).fetchone()
        self.assertFalse(is_automatic_reminder(self.store, explicit_row))
        self.assertTrue(is_automatic_reminder(self.store, auto_row))
        calls_before = len(self.callback.calls)
        self.assertIsNone(await self.doorbell.deliver(auto_id))
        self.assertEqual(self.notice_row(auto_id)["state"], "pending")
        self.assertEqual(self.delivery_count(auto_id), 0)
        self.assertEqual(len(self.callback.calls), calls_before)
        async with self.recovery().running():
            auto_receipt = await self.wait_for_state(self.doorbell, auto_id, "accepted")
        self.assertEqual(auto_receipt["state"], "accepted")
        self.assertEqual(self.delivery_count(auto_id), 1)

    async def test_automatic_lane_fails_closed_when_disabled(self):
        auto_id, _ = await self.reserve_pending_auto("no-guard")
        disabled_config = self.config.model_copy(
            update={"residual_reminder": type(self.config.residual_reminder)(enabled=False)},
        )
        disabled_doorbell = Doorbell(
            self.store, disabled_config, clock=self.clock, events=self.events,
        )
        calls_before = len(self.callback.calls)
        receipt = await disabled_doorbell.deliver_automatic(auto_id)
        self.assertEqual(
            (receipt["state"], receipt["detail"]), ("disabled", CANCELED_DETAIL),
        )
        self.assertEqual(self.delivery_count(auto_id), 0)
        self.assertEqual(len(self.callback.calls), calls_before)

    async def test_automatic_claim_is_single_and_sending_uncertain_not_retried(self):
        auto_id, _ = await self.reserve_pending_auto("auto-claim")
        started = threading.Event()
        release = threading.Event()

        def blocked(*args, **kwargs):
            started.set()
            release.wait(5)
            return 202, b""

        self.callback.delivery = blocked
        first = asyncio.create_task(self.doorbell.deliver_automatic(auto_id))
        self.assertTrue(await asyncio.to_thread(started.wait, 2))
        second = await self.doorbell.deliver_automatic(auto_id)
        self.assertEqual(second["state"], "sending")
        release.set()
        self.assertEqual((await first)["state"], "accepted")
        self.assertEqual(self.delivery_count(auto_id), 1)
        self.callback.delivery = None

        for index, state in enumerate(("sending", "uncertain")):
            batch = f"no-retry-{state}"
            manual_id, _ = await self.reserve_pending_auto(batch)
            with self.store.transaction() as db:
                db.execute(
                    "UPDATE notifications SET state = ?, detail = NULL, updated_at = ? WHERE id = ?",
                    (state, self.now + index, manual_id),
                )
                db.execute(
                    """INSERT INTO deliveries(notification, sequence, transport, state, detail, updated_at)
                       VALUES (?, 1, 'mcp-events', ?, NULL, ?)""",
                    (manual_id, state, self.now + index),
                )
            calls_before = len(self.callback.calls)
            receipt = await self.doorbell.deliver_automatic(manual_id)
            self.assertEqual((receipt["state"], receipt["detail"]), (state, None))
            async with self.recovery_passes() as wait_for_passes:
                await wait_for_passes()
                self.assertEqual(len(self.callback.calls), calls_before)
                self.assertEqual(self.notice_row(manual_id)["state"], state)
                self.assertEqual(self.delivery_count(manual_id), 1)

    async def test_new_and_explicit_manual_accepted_while_auto_transport_blocked(self):
        _, _, auto_ref = await self.prepare_eligible("auto-blocked")
        await self.accepted_batch("manual-blocked", 2)
        manual_id = self.queue.ring("manual-blocked", "dot", "ring-while-blocked", "events")
        new_id = self.queue.enqueue("new-while-blocked", "dot", [make_task("new")], "events")
        started = threading.Event()
        release = threading.Event()
        finished = threading.Event()

        def blocked(url, subscription_id, event_id, payload, keys, *, read_challenge=False):
            data = payload.get("data", {})
            if data.get("batch_id") == auto_ref and data.get("kind") == "manual":
                started.set()
                release.wait(3600)  # Beyond the wait limit, so the other notices cannot wait it out.
                finished.set()
            return 202, b""

        self.callback.delivery = blocked
        scan_task = asyncio.create_task(self.scanner.scan_once())
        try:
            self.assertTrue(await asyncio.to_thread(started.wait, 2))
            delivery = self.recovery()
            async with delivery.running():
                delivery.wake()
                await self.wait_for(
                    lambda: (
                        self.doorbell.notification_receipt(manual_id)["state"] == "accepted"
                        and self.doorbell.notification_receipt(new_id)["state"] == "accepted"
                    ),
                )
                self.assertEqual(self.doorbell.notification_receipt(manual_id)["state"], "accepted")
                self.assertEqual(self.doorbell.notification_receipt(new_id)["state"], "accepted")
                self.assertFalse(scan_task.done())
        finally:
            scan_task.cancel()
            release.set()
            await asyncio.gather(scan_task, return_exceptions=True)
            self.assertTrue(await asyncio.to_thread(finished.wait, 2))

        with self.store.transaction(read_only=True) as db:
            auto_pending = db.execute(
                "SELECT id, state FROM notifications WHERE batch = ? AND kind = 'manual'",
                (auto_ref,),
            ).fetchone()
        self.assertEqual(auto_pending["state"], "sending")
        calls_before_restart = len(self.callback.calls)
        restarted_store = _Store(self.database, mode="hub", key_source=self.key, clock=self.clock)
        restarted_events = EventSubscriptions(
            restarted_store, clock=self.clock, callback=self.callback,
        )
        restarted_doorbell = Doorbell(
            restarted_store, self.config, clock=self.clock, events=restarted_events,
        )
        async with self.recovery_passes(
            store=restarted_store, doorbell=restarted_doorbell,
        ) as wait_for_passes:
            await wait_for_passes()
            self.assertEqual(len(self.callback.calls), calls_before_restart)
            self.assertEqual(self.notice_row(auto_pending["id"])["state"], "sending")
            self.assertEqual(self.delivery_count(auto_pending["id"]), 1)

    async def test_hub_delivery_pages_physical_rows_for_long_history(self):
        await self.prepare_eligible("auto-history")
        auto_ref = self.batch_ref("auto-history")
        await self.accepted_batch("history", 1)
        history_ref = self.batch_ref("history")
        self.callback.calls.clear()
        with self.store.transaction() as db:
            db.executemany(
                """INSERT INTO notifications(id, event, batch, worker, kind, channel,
                                             state, detail, updated_at)
                   VALUES (?, ?, ?, 'dot', 'new', 'events', 'accepted', NULL, ?)""",
                (
                    (f"hist-{index}", f"hist-event-{index}", history_ref, self.now)
                    for index in range(120)
                ),
            )
            db.executemany(
                """INSERT INTO notifications(id, event, batch, worker, kind, channel,
                                             state, detail, updated_at)
                   VALUES (?, ?, ?, 'dot', 'new', 'events', 'pending', NULL, ?)""",
                (
                    ("normal-long-1", "normal-long-event-1", history_ref, self.now),
                    ("normal-long-2", "normal-long-event-2", history_ref, self.now),
                ),
            )
            db.execute(
                """INSERT INTO notifications(id, event, batch, worker, kind, channel,
                                             state, detail, updated_at)
                   VALUES ('auto-long', ?, ?, 'dot', 'manual', 'events', 'pending', NULL, ?)""",
                (reminder_event(self.store, auto_ref, "dot"), auto_ref, self.now),
            )

        started = asyncio.Event()
        release = asyncio.Event()
        real_deliver_automatic = self.doorbell.deliver_automatic

        async def blocked_automatic(notification_id):
            if notification_id == "auto-long":
                started.set()
                await release.wait()
            return await real_deliver_automatic(notification_id)

        with patch.object(self.doorbell, "deliver_automatic", new=blocked_automatic), patch(
            "babojubus.notify.hub_delivery._HUB_DRAIN_INTERVAL", 0.01,
        ):
            async with self.recovery().running():
                try:
                    await asyncio.wait_for(started.wait(), 2)
                    await self.wait_for(
                        lambda: all(
                            self.notice_row(item)["state"] == "accepted"
                            for item in ("normal-long-1", "normal-long-2")
                        ),
                    )
                    self.assertEqual(self.notice_row("normal-long-1")["state"], "accepted")
                    self.assertEqual(self.notice_row("normal-long-2")["state"], "accepted")
                    self.assertEqual(self.notice_row("auto-long")["state"], "pending")
                    self.assertEqual(self.delivery_count("auto-long"), 0)
                    self.assertEqual(self.callback.deliveries, 2)
                finally:
                    release.set()
                await self.wait_for_state(self.doorbell, "auto-long", "accepted")
        self.assertEqual(self.callback.deliveries, 3)

    async def test_hub_delivery_sends_at_most_20_per_path_tick(self):
        await self.subscribe()
        notifications = [
            self.queue.enqueue(f"normal-limit-{index}", "dot", [make_task(f"n{index}")], "events")
            for index in range(25)
        ]
        delivery = self.recovery()
        # Beyond the wait limit, so only wake() can start the second pass.
        with patch("babojubus.notify.hub_delivery._HUB_DRAIN_INTERVAL", 3600.0):
            async with self.observe_recovery_passes(
                delivery, lanes=("ordinary",),
            ) as wait_for_passes:
                async with delivery.running():
                    await wait_for_passes()
                    self.assertEqual(
                        sum(
                            self.notice_row(item)["state"] == "accepted"
                            for item in notifications
                        ),
                        20,
                    )
                    self.assertEqual(
                        [self.notice_row(item)["state"] for item in notifications[20:]],
                        ["pending"] * 5,
                    )
                    delivery.wake()
                    await self.wait_for(
                        lambda: all(
                            self.notice_row(item)["state"] == "accepted"
                            for item in notifications
                        ),
                    )
        self.assertEqual(self.callback.deliveries, 25)

        # The automatic lane has its own independent cap; periodic scanning stays disabled.
        automatic = []
        for index in range(25):
            auto_id, _ = await self.reserve_pending_auto(f"auto-limit-{index}")
            automatic.append(auto_id)
        deliveries_before = self.callback.deliveries
        delivery = self.recovery()
        allow_next_pass = asyncio.Event()
        automatic_passes = 0
        real_automatic_recover = delivery._automatic.recover

        async def gated_automatic_recover(limit):
            nonlocal automatic_passes
            automatic_passes += 1
            if automatic_passes == 2:
                await allow_next_pass.wait()
            return await real_automatic_recover(limit)

        delivery._automatic.recover = gated_automatic_recover
        with patch("babojubus.notify.hub_delivery._HUB_DRAIN_INTERVAL", 0.01):
            async with self.observe_recovery_passes(
                delivery, lanes=("automatic",),
            ) as wait_for_passes:
                async with delivery.running():
                    await wait_for_passes()
                    self.assertEqual(
                        sum(
                            self.notice_row(item)["state"] == "accepted"
                            for item in automatic
                        ),
                        20,
                    )
                    self.assertEqual(
                        [self.notice_row(item)["state"] for item in automatic[20:]],
                        ["pending"] * 5,
                    )
                    allow_next_pass.set()
                    await self.wait_for(
                        lambda: all(
                            self.notice_row(item)["state"] == "accepted"
                            for item in automatic
                        ),
                    )
        self.assertEqual(self.callback.deliveries, deliveries_before + 25)

    async def test_drain_cycles_fix_upper_bound_and_wrap_for_both_paths(self):
        await self.accepted_batch("wrap-normal", 1)
        normal_ref = self.batch_ref("wrap-normal")
        with self.store.transaction() as db:
            db.execute(
                """INSERT INTO notifications(id, event, batch, worker, kind, channel,
                                             state, detail, updated_at)
                   VALUES ('normal-A', 'normal-event-A', ?, 'dot', 'new', 'events',
                           'pending', NULL, ?)""",
                (normal_ref, self.now),
            )
            db.execute(
                """INSERT INTO notifications(id, event, batch, worker, kind, channel,
                                             state, detail, updated_at)
                   VALUES ('normal-filler', 'normal-event-filler', ?, 'dot', 'new', 'events',
                           'accepted', NULL, ?)""",
                (normal_ref, self.now),
            )
        delivery = self.recovery()
        loop = asyncio.get_running_loop()
        first_scans = asyncio.Event()
        scans_remaining = [2]
        scan_lock = threading.Lock()
        real_next_drain_ids = next_drain_ids

        def observe_next_drain_ids(*args, **kwargs):
            selected = real_next_drain_ids(*args, **kwargs)
            with scan_lock:
                if scans_remaining[0] > 0:
                    scans_remaining[0] -= 1
                    if scans_remaining[0] == 0:
                        loop.call_soon_threadsafe(first_scans.set)
            return selected

        with patch("babojubus.notify._notifications.DRAIN_PAGE_SIZE", 1), patch(
            "babojubus.notify.hub_delivery._HUB_DRAIN_INTERVAL", 3600.0,
        ), patch("babojubus.notify.hub_delivery.next_drain_ids", new=observe_next_drain_ids):
            async with delivery.running():
                await asyncio.wait_for(first_scans.wait(), 2)
                # Both lanes have scanned their first page and fixed the cycle high-water mark at row 3.
                with self.store.transaction() as db:
                    db.execute(
                        """INSERT INTO notifications(id, event, batch, worker, kind, channel,
                                                     state, detail, updated_at)
                           VALUES ('normal-B', 'normal-event-B', ?, 'dot', 'new', 'events',
                                   'pending', NULL, ?)""",
                        (normal_ref, self.now),
                    )
                delivery.wake()
                await self.wait_for_state(self.doorbell, "normal-A", "accepted")
                self.assertEqual(self.notice_row("normal-B")["state"], "pending")
                for _ in range(10):
                    if self.notice_row("normal-B")["state"] == "accepted":
                        break
                    delivery.wake()
                    await asyncio.sleep(0.05)
                self.assertEqual(self.notice_row("normal-B")["state"], "accepted")

        # The automatic lane has its own cursor and wraps across later reservations too.
        auto_a, _ = await self.reserve_pending_auto("wrap-auto-a")
        self.callback.calls.clear()
        auto_delivery = self.recovery()
        with patch("babojubus.notify._notifications.DRAIN_PAGE_SIZE", 1), patch(
            "babojubus.notify.hub_delivery._HUB_DRAIN_INTERVAL", 0.01,
        ):
            async with auto_delivery.running():
                await self.wait_for_state(self.doorbell, auto_a, "accepted")
                auto_b, _ = await self.reserve_pending_auto("wrap-auto-b")
                await self.wait_for_state(self.doorbell, auto_b, "accepted")
        self.assertEqual(self.notice_row(auto_a)["state"], "accepted")
        self.assertEqual(self.notice_row(auto_b)["state"], "accepted")

    async def test_next_drain_ids_excludes_new_row_until_original_cycle_wraps(self):
        with self.store.transaction() as db:
            db.execute(
                "INSERT INTO batches(id, submission_hash, created_at) VALUES ('cycle', 'hash', ?)",
                (self.now,),
            )
            db.execute(
                """INSERT INTO notifications(id, event, batch, worker, kind, channel,
                                             state, detail, updated_at)
                   VALUES ('normal-A', 'normal-event-A', 'cycle', 'dot', 'new', 'events',
                           'pending', NULL, ?)""",
                (self.now,),
            )
            db.execute(
                """INSERT INTO notifications(id, event, batch, worker, kind, channel,
                                             state, detail, updated_at)
                   VALUES ('normal-filler', 'normal-event-filler', 'cycle', 'dot', 'new', 'events',
                           'accepted', NULL, ?)""",
                (self.now,),
            )
            original_max = db.execute("SELECT MAX(rowid) FROM notifications").fetchone()[0]
        cursor = DrainCursor()
        wants_pending = lambda row: row["state"] == "pending"

        def next_page():
            with self.store.transaction(read_only=True) as db:
                return next_drain_ids(
                    db, cursor, wants=wants_pending, limit=20, page_size=1,
                )

        self.assertEqual(next_page(), ["normal-A"])
        self.assertEqual(cursor.cycle_max, original_max)
        with self.store.transaction() as db:
            db.execute("UPDATE notifications SET state = 'accepted' WHERE id = 'normal-A'")
            db.execute(
                """INSERT INTO notifications(id, event, batch, worker, kind, channel,
                                             state, detail, updated_at)
                   VALUES ('normal-B', 'normal-event-B', 'cycle', 'dot', 'new', 'events',
                           'pending', NULL, ?)""",
                (self.now,),
            )
            self.assertGreater(
                db.execute("SELECT MAX(rowid) FROM notifications").fetchone()[0],
                original_max,
            )

        # The inserted row is beyond the fixed high-water mark, so it must wait for a wrap.
        self.assertEqual(next_page(), [])
        self.assertIsNone(cursor.cycle_max)
        self.assertEqual(next_page(), [])
        self.assertEqual(next_page(), [])
        self.assertEqual(next_page(), ["normal-B"])

    async def test_pins_reminder_to_actual_accepted_transport_not_auto(self):
        smtp_config = Config(
            database=self.database,
            workers={
                "dot": {
                    "dot_email": "receiver@workspace.dotmail.com",
                    "owner_email": "owner@example.com",
                },
            },
            smtp={
                "host": "smtp.example.test",
                "implicit_tls": True,
                "password_env_by_sender": {"owner@example.com": "RESIDUAL_SMTP_PASSWORD"},
            },
            residual_reminder=True,
        )
        smtp_factory = RecordingSMTPFactory()
        self.enterContext(patch.dict(os.environ, {"RESIDUAL_SMTP_PASSWORD": "fixture"}))
        await self.events.subscribe("dot", url=EVENT_URL, secret=EVENT_SECRET)
        self.callback.calls.clear()
        smtp_doorbell = Doorbell(
            self.store, smtp_config, clock=self.clock, events=self.events, smtp_factory=smtp_factory,
        )
        initial = self.queue.enqueue("transport-pinned", "dot", [make_task("one"), make_task("two")], "auto")
        self.assertEqual((await smtp_doorbell.deliver(initial))["state"], "accepted")
        self.assertEqual(self.callback.deliveries, 0)
        ref = self.batch_ref("transport-pinned")
        self.now += 10
        claim, = self.worker.claim("dot", 1, ref)
        self.worker.submit(
            "dot", claim["task_id"], claim["claim_token"], claim["revision"],
            Result(
                outcome="completed", body="Done.", model=claim["model"],
                effort=claim["effort"], run_reference="run-transport",
            ),
        )
        self.now += RESIDUAL_REMINDER_IDLE_SECONDS

        no_smtp_config = smtp_config.model_copy(update={"smtp": None})
        no_smtp_events = EventSubscriptions(self.store, clock=self.clock, callback=self.callback)
        no_smtp_doorbell = Doorbell(
            self.store, no_smtp_config, clock=self.clock, events=no_smtp_events,
        )
        receipts = await ResidualReminderScanner(
            self.store, no_smtp_doorbell, clock=self.clock,
        ).scan_once()
        self.assertEqual(len(receipts), 1)
        self.assertEqual(
            (receipts[0]["state"], receipts[0]["detail"]),
            ("disabled", "SMTP notification is disabled."),
        )
        self.assertEqual(self.callback.deliveries, 0)
        with self.store.transaction(read_only=True) as db:
            row = db.execute(
                "SELECT channel FROM notifications WHERE id = ?", (receipts[0]["id"],),
            ).fetchone()
        self.assertEqual(row["channel"], "smtp")


class ResidualReminderRuntimeTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.database = str(self.root / "hub.sqlite3")
        self.key = bytes(range(32))
        self.now = 10_000
        self.clock = lambda: self.now
        self.store = _Store(self.database, mode="hub", key_source=self.key, clock=self.clock)
        self.callback = RecordingCallback()
        self.events = EventSubscriptions(self.store, clock=self.clock, callback=self.callback)
        self.config = Config(
            database=self.database, workers={"dot": {}},
        )
        self.doorbell = Doorbell(self.store, self.config, clock=self.clock, events=self.events)
        self.queue = HubQueue(self.store, "node-a", clock=self.clock)
        self.worker = Queue(self.store, 1800, clock=self.clock)

    async def make_eligible(self, batch: str):
        await self.events.subscribe("dot", url=EVENT_URL, secret=EVENT_SECRET)
        self.callback.calls.clear()
        initial = self.queue.enqueue(batch, "dot", [make_task("one"), make_task("two")], "events")
        self.assertEqual((await self.doorbell.deliver(initial))["state"], "accepted")
        ref = self.queue.status(batch)["tasks"][0]["task_id"].rsplit(":", 1)[0]
        self.now += 10
        claim, = self.worker.claim("dot", 1, ref)
        self.worker.submit(
            "dot", claim["task_id"], claim["claim_token"], claim["revision"],
            Result(
                outcome="completed", body="Done.", model=claim["model"],
                effort=claim["effort"], run_reference="run-runtime",
            ),
        )
        self.now += RESIDUAL_REMINDER_IDLE_SECONDS

    def manual_notices(self, batch: str):
        return [item for item in self.queue.status(batch)["notifications"] if item["kind"] == "manual"]

    async def wait_for(self, predicate, *, timeout: float = 30.0):
        deadline = asyncio.get_running_loop().time() + timeout
        while asyncio.get_running_loop().time() < deadline:
            result = predicate()
            if result:
                return result
            await asyncio.sleep(0.01)
        self.fail("Timed out waiting for Hub delivery state.")

    async def wait_for_state(self, doorbell, notification_id: str, state: str, *, timeout: float = 30.0):
        def current():
            receipt = doorbell.notification_receipt(notification_id)
            return receipt if receipt["state"] == state else None
        return await self.wait_for(current, timeout=timeout)

    async def reserve_pending_automatic(self, batch: str):
        await self.make_eligible(batch)
        scanner = ResidualReminderScanner(self.store, self.doorbell, clock=self.clock)
        with patch.object(
            self.doorbell, "deliver_automatic", side_effect=RuntimeError("simulated crash"),
        ):
            await scanner.scan_once()
        ref = self.queue.status(batch)["tasks"][0]["task_id"].rsplit(":", 1)[0]
        with self.store.transaction(read_only=True) as db:
            manual = db.execute(
                "SELECT id FROM notifications WHERE batch = ? AND kind = 'manual'",
                (ref,),
            ).fetchone()
        return manual["id"], ref

    async def test_hub_loop_scans_by_default_and_respects_opt_out(self):
        await self.make_eligible("enabled")
        delivery = HubDelivery(self.store, self.doorbell, self.config, clock=self.clock)
        async with delivery.running():
            await self.wait_for(
                lambda: any(item["state"] == "accepted" for item in self.manual_notices("enabled")),
            )
            self.assertEqual(
                [(item["kind"], item["state"]) for item in self.queue.status("enabled")["notifications"]],
                [("new", "accepted"), ("manual", "accepted")],
            )
            self.assertEqual(self.callback.deliveries, 2)

        await self.events.subscribe("dot", url=EVENT_URL, secret=EVENT_SECRET)
        self.callback.calls.clear()
        initial = self.queue.enqueue("disabled", "dot", [make_task("one"), make_task("two")], "events")
        self.assertEqual((await self.doorbell.deliver(initial))["state"], "accepted")
        ref = self.queue.status("disabled")["tasks"][0]["task_id"].rsplit(":", 1)[0]
        self.now += 10
        claim, = self.worker.claim("dot", 1, ref)
        self.worker.submit(
            "dot", claim["task_id"], claim["claim_token"], claim["revision"],
            Result(
                outcome="completed", body="Done.", model=claim["model"],
                effort=claim["effort"], run_reference="run-disabled",
            ),
        )
        self.now += RESIDUAL_REMINDER_IDLE_SECONDS
        disabled_config = Config(database=self.database, workers={"dot": {}}, residual_reminder=False)
        self.assertFalse(disabled_config.residual_reminder.enabled)
        disabled_doorbell = Doorbell(
            self.store, disabled_config, clock=self.clock, events=self.events,
        )
        delivery = HubDelivery(self.store, disabled_doorbell, disabled_config, clock=self.clock)
        async with delivery.running():
            await asyncio.sleep(0.35)
            self.assertEqual(self.manual_notices("disabled"), [])
            self.assertEqual(self.callback.deliveries, 1)

    async def test_slow_scan_runs_once_without_blocking_drain_and_cancels_cleanly(self):
        await self.events.subscribe("dot", url=EVENT_URL, secret=EVENT_SECRET)
        self.callback.calls.clear()

        class SlowScanner:
            def __init__(self):
                self.calls = 0
                self.cancelled = 0
                self.finished = 0
                self.first_started = asyncio.Event()
                self.second_started = asyncio.Event()
                self.release_first = asyncio.Event()

            async def scan_once(self, *, limit):
                self.calls += 1
                call = self.calls
                try:
                    if call == 1:
                        self.first_started.set()
                        await self.release_first.wait()
                    else:
                        self.second_started.set()
                        await asyncio.Event().wait()
                except asyncio.CancelledError:
                    self.cancelled += 1
                    raise
                finally:
                    self.finished += 1

        clock_now = [self.now]
        clock = lambda: clock_now[0]
        scanner = SlowScanner()
        delivery = HubDelivery(self.store, self.doorbell, clock=clock, scanner=scanner)
        async with delivery.running():
            await asyncio.wait_for(scanner.first_started.wait(), 2)
            pending = self.queue.enqueue("slow-drain", "dot", [make_task("slow")], "events")
            await self.wait_for_state(self.doorbell, pending, "accepted")
            self.assertEqual(self.callback.deliveries, 1)

            clock_now[0] += 120
            await asyncio.sleep(0.35)
            self.assertEqual(scanner.calls, 1)

            scanner.release_first.set()
            await asyncio.wait_for(scanner.second_started.wait(), 2)
            self.assertEqual(scanner.calls, 2)
        self.assertEqual(scanner.cancelled, 1)
        self.assertEqual(scanner.finished, 2)

    async def test_automatic_recovery_is_independent_and_cancels_on_shutdown(self):
        auto_id, ref = await self.reserve_pending_automatic("automatic-slow")
        started = asyncio.Event()
        cancelled = asyncio.Event()

        async def slow_deliver_automatic(notification_id):
            if notification_id == auto_id:
                started.set()
                try:
                    await asyncio.Event().wait()
                except asyncio.CancelledError:
                    cancelled.set()
                    raise
            return await real_deliver_automatic(notification_id)

        real_deliver_automatic = self.doorbell.deliver_automatic
        with patch.object(self.doorbell, "deliver_automatic", new=slow_deliver_automatic):
            delivery = HubDelivery(self.store, self.doorbell, clock=self.clock)
            async with delivery.running():
                await asyncio.wait_for(started.wait(), 2)
                pending = self.queue.enqueue("automatic-slow-normal", "dot", [make_task("slow")], "events")
                delivery.wake()
                await self.wait_for_state(self.doorbell, pending, "accepted")
                self.assertEqual(self.callback.deliveries, 2)
                self.assertEqual(
                    self.doorbell.notification_receipt(auto_id)["state"], "pending",
                )
        self.assertTrue(cancelled.is_set())

    async def test_automatic_recovery_cancels_pending_when_disabled_on_startup(self):
        manual_id, _ = await self.reserve_pending_automatic("disabled-startup")
        disabled_config = Config(database=self.database, workers={"dot": {}}, residual_reminder=False)
        self.assertFalse(disabled_config.residual_reminder.enabled)
        disabled_doorbell = Doorbell(
            self.store, disabled_config, clock=self.clock, events=self.events,
        )
        delivery = HubDelivery(self.store, disabled_doorbell, disabled_config, clock=self.clock)
        async with delivery.running():
            await self.wait_for_state(disabled_doorbell, manual_id, "disabled")
            with self.store.transaction(read_only=True) as db:
                row = db.execute(
                    "SELECT state, detail FROM notifications WHERE id = ?",
                    (manual_id,),
                ).fetchone()
                attempts = db.execute(
                    "SELECT COUNT(*) FROM deliveries WHERE notification = ?",
                    (manual_id,),
                ).fetchone()[0]
            self.assertEqual((row["state"], row["detail"]), ("disabled", CANCELED_DETAIL))
            self.assertEqual(attempts, 0)
            self.assertEqual(self.callback.deliveries, 1)

    async def test_reopened_automatic_pending_recovers_while_normal_notices_drain(self):
        await self.make_eligible("auto-restart-slow")
        ref = self.queue.status("auto-restart-slow")["tasks"][0]["task_id"].rsplit(":", 1)[0]
        scanner = ResidualReminderScanner(self.store, self.doorbell, clock=self.clock)
        with patch.object(
            self.doorbell, "deliver_automatic", side_effect=RuntimeError("simulated crash"),
        ):
            await scanner.scan_once()
        with self.store.transaction(read_only=True) as db:
            manual = db.execute(
                "SELECT id, state FROM notifications WHERE batch = ? AND kind = 'manual'",
                (ref,),
            ).fetchone()
        self.assertEqual(manual["state"], "pending")

        reopened_store = _Store(self.database, mode="hub", key_source=self.key, clock=self.clock)
        callback = RecordingCallback()
        reopened_events = EventSubscriptions(reopened_store, clock=self.clock, callback=callback)
        reopened_doorbell = Doorbell(
            reopened_store, self.config, clock=self.clock, events=reopened_events,
        )
        reopened_queue = HubQueue(reopened_store, "node-a", clock=self.clock)
        started = threading.Event()
        release = threading.Event()
        finished = threading.Event()

        def blocked(url, subscription_id, event_id, payload, keys, *, read_challenge=False):
            data = payload.get("data", {})
            if data.get("batch_id") == ref and data.get("kind") == "manual":
                started.set()
                release.wait(3600)  # Beyond the wait limit, so the other notices cannot wait it out.
                finished.set()
            return 202, b""

        callback.delivery = blocked
        delivery = HubDelivery(reopened_store, reopened_doorbell, self.config, clock=self.clock)
        try:
            async with delivery.running():
                try:
                    self.assertTrue(await asyncio.to_thread(started.wait, 2))
                    self.assertEqual(reopened_doorbell.notification_receipt(manual["id"])["state"], "sending")
                    new_id = reopened_queue.enqueue(
                        "normal-restart-slow", "dot", [make_task("normal")], "events",
                    )
                    ring_id = reopened_queue.ring(
                        "normal-restart-slow", "dot", "ring-restart-slow", "events",
                    )
                    delivery.wake()
                    await self.wait_for(
                        lambda: (
                            reopened_doorbell.notification_receipt(new_id)["state"] == "accepted"
                            and reopened_doorbell.notification_receipt(ring_id)["state"] == "accepted"
                        ),
                    )
                    self.assertEqual(reopened_doorbell.notification_receipt(new_id)["state"], "accepted")
                    self.assertEqual(reopened_doorbell.notification_receipt(ring_id)["state"], "accepted")
                    self.assertEqual(reopened_doorbell.notification_receipt(manual["id"])["state"], "sending")
                    self.assertFalse(release.is_set())

                    release.set()
                    self.assertTrue(await asyncio.to_thread(finished.wait, 2))
                    await self.wait_for_state(reopened_doorbell, manual["id"], "accepted")
                    await asyncio.sleep(0.35)
                    self.assertEqual(reopened_doorbell.notification_receipt(manual["id"])["state"], "accepted")
                    with reopened_store.transaction(read_only=True) as db:
                        attempts = db.execute(
                            "SELECT COUNT(*) FROM deliveries WHERE notification = ?",
                            (manual["id"],),
                        ).fetchone()[0]
                        manual_count = db.execute(
                            "SELECT COUNT(*) FROM notifications WHERE batch = ? AND kind = 'manual'",
                            (ref,),
                        ).fetchone()[0]
                    self.assertEqual((attempts, manual_count), (1, 1))
                finally:
                    release.set()
        finally:
            release.set()

    async def test_scanner_errors_do_not_block_existing_notification_drain(self):
        await self.events.subscribe("dot", url=EVENT_URL, secret=EVENT_SECRET)
        self.callback.calls.clear()
        pending = self.queue.enqueue("pending-drain", "dot", [make_task("pending")], "events")

        scanner_called = asyncio.Event()

        class BrokenScanner:
            async def scan_once(self, *, limit):
                scanner_called.set()
                raise RuntimeError("simulated scanner failure")

        delivery = HubDelivery(
            self.store, self.doorbell, clock=self.clock, scanner=BrokenScanner(),
        )
        async with delivery.running():
            await self.wait_for_state(self.doorbell, pending, "accepted")
            self.assertEqual(self.callback.deliveries, 1)
            await asyncio.wait_for(scanner_called.wait(), 2)
            another = self.queue.enqueue("pending-drain-2", "dot", [make_task("pending")], "events")
            delivery.wake()
            await self.wait_for_state(self.doorbell, another, "accepted")
            self.assertEqual(self.callback.deliveries, 2)


if __name__ == "__main__":
    unittest.main()
