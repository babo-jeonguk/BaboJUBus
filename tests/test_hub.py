import asyncio
import gc
import os
import shutil
import sqlite3
import tempfile
import threading
import unittest
from contextlib import closing, nullcontext
from functools import partial
from pathlib import Path
from unittest.mock import patch

from babojubus.maintenance._image_inspection import inspect_hub_database
from babojubus import runtime
from babojubus.core._hub_status import legacy_status
from babojubus.core._incident_review import encode_cursor, format_utc
from babojubus.core._retention_policy import DISABLED_COMPLETED_RETENTION
from babojubus.notify._subscriptions import CallbackError
from babojubus.storage._incident_audit import (
    AUDIT_AGE_SECONDS, AuditInput, append_events_in, mark_restored_in, prune_audit_age_in, read_audit_in,
    resume_review_lineage_in,
)
from babojubus.storage._worker_access import set_suspended_in
from babojubus.storage._storage import (
    HUB_STORAGE_APPLICATION_ID, HUB_STORAGE_VERSION, STORAGE_APPLICATION_ID, _Store,
)
from babojubus.configuration.settings import Config
from babojubus.dispatch.dispatcher import Dispatcher
from babojubus.notify._notifications import RESIDUAL_REMINDER_IDLE_SECONDS, Delivery
from babojubus.notify.doorbell import Doorbell
from babojubus.core.errors import BridgeRejection, PublicBridgeError
from babojubus.hub._hub_nodes import HubNodes
from babojubus.hub.mcp_events import EventSubscriptions
from babojubus.queue.queue import HubQueue, Queue
from babojubus.core._batch_admission import admit_batch
from babojubus.core._task_outcome import Result
from babojubus.core.task_snapshot import Task
from babojubus.core._work_protocol import call_work
from babojubus.hub.worker_mcp import worker_server
from hub_delivery_waits import wait_until
from old_formats import rewrite_as
from test_bridge import OTHER, TOKEN, sdk_http_client
from test_doorbell import INBOX, PASSWORD_ENV, SENDER, TASK, ScriptedSMTPFactory
from test_mcp_events import URL, ScriptedCallback, echo_challenge, signing_secret, simulated_receiver


COMPLETED_A = Result(
    outcome="completed", body="Node A findings.", model=TASK.model, effort=TASK.effort, run_reference="run-a",
)
COMPLETED_B = Result(
    outcome="completed", body="Node B findings.", model=TASK.model, effort=TASK.effort, run_reference="run-b",
)

HELD_NOTICE = "Notification suppressed while Worker access was suspended."
HELD_ATTEMPT = "Delivery may have started before Worker access was suspended."
NOT_CONFIRMED = "Notification delivery failed."
INDEXED = TASK.model_copy(update={"indexed": True})


def changed_task(instruction: str) -> Task:
    return TASK.model_copy(update={"instruction": instruction})


class HubTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.database = str(self.root / "hub.sqlite")
        self.key = bytes(range(32))
        self.now = 10_000
        self.clock = lambda: self.now
        self.store = _Store(self.database, mode="hub", key_source=self.key, clock=self.clock)
        self.config = Config(
            database=self.database,
            workers={
                "dot": {"token_env": "DOT_TEST_TOKEN"},
                "other": {"token_env": "OTHER_TEST_TOKEN"},
            },
        )
        self.callback = ScriptedCallback()
        self.events = EventSubscriptions(self.store, clock=self.clock, callback=self.callback)
        self.a_queue = HubQueue(self.store, "node-a", clock=self.clock)
        self.b_queue = HubQueue(self.store, "node-b", clock=self.clock)
        self.worker_queue = Queue(self.store, 1800, clock=self.clock)
        self.a = self.open_dispatcher(self.a_queue)
        self.b = self.open_dispatcher(self.b_queue)

    def open_dispatcher(self, queue, *, events=None, **smtp):
        events = self.events if events is None else events
        doorbell = Doorbell(
            self.store, self.config, clock=self.clock, events=events, **smtp,
        )
        return Dispatcher(queue, self.config, doorbell=doorbell)

    async def subscribe(self, worker="dot"):
        await self.events.subscribe(worker, url=URL, secret=signing_secret())
        self.callback.calls.clear()

    def notice_batches(self):
        return [call[3]["data"]["batch_id"] for call in self.callback.calls]

    async def test_two_nodes_same_local_ids_stay_independent_through_worker_mcp_contract(self):
        await self.subscribe()
        task_a = changed_task("Review node A content.")
        task_b = changed_task("Review node B content.")
        sent_a = await self.a.batch_send("shared", "dot", [task_a], channel="events")
        sent_b = await self.b.batch_send("shared", "dot", [task_b], channel="events")
        self.assertEqual((sent_a["batch_id"], sent_b["batch_id"]), ("shared", "shared"))
        self.assertNotEqual(sent_a["notification"]["id"], sent_b["notification"]["id"])

        ref_a, ref_b = self.notice_batches()
        self.assertEqual(len(self.notice_batches()), 2)
        self.assertNotEqual(ref_a, ref_b)
        self.assertNotIn("shared", self.notice_batches())

        status_a = self.a.batch_status("shared")
        status_b = self.b.batch_status("shared")
        task_id_a = status_a["tasks"][0]["task_id"]
        task_id_b = status_b["tasks"][0]["task_id"]
        self.assertNotEqual(task_id_a, task_id_b)
        self.assertEqual(status_a["batch_id"], "shared")
        self.assertEqual(status_b["batch_id"], "shared")

        with patch.dict(os.environ, {"DOT_TEST_TOKEN": TOKEN, "OTHER_TEST_TOKEN": OTHER}):
            app = worker_server(
                self.worker_queue, self.config, 8731, events=self.events,
            ).streamable_http_app()
        headers = {"Authorization": f"Bearer {TOKEN}"}
        async with app.router.lifespan_context(app), sdk_http_client(
            app, "http://localhost:8731/mcp", headers=headers,
        ) as worker:
            # A targeted Worker claim uses the notice's Hub-wide reference.
            claimed_a = await worker.call_tool("bridge_claim_tasks", {"limit": 1, "batch_id": ref_a})
            claimed_b = await worker.call_tool("bridge_claim_tasks", {"limit": 1, "batch_id": ref_b})
            self.assertFalse(claimed_a.is_error)
            self.assertFalse(claimed_b.is_error)
            claim_a, = claimed_a.structured_content["tasks"]
            claim_b, = claimed_b.structured_content["tasks"]
            self.assertEqual((claim_a["batch_id"], claim_b["batch_id"]), (ref_a, ref_b))
            self.assertEqual((claim_a["task_id"], claim_b["task_id"]), (task_id_a, task_id_b))

            keys_a = {key: claim_a[key] for key in ("task_id", "claim_token")}
            keys_b = {key: claim_b[key] for key in ("task_id", "claim_token")}
            read_a = await worker.call_tool("bridge_get_task", keys_a)
            read_b = await worker.call_tool("bridge_get_task", keys_b)
            self.assertFalse(read_a.is_error)
            self.assertFalse(read_b.is_error)
            self.assertEqual(read_a.structured_content["instruction"], "Review node A content.")
            self.assertEqual(read_b.structured_content["instruction"], "Review node B content.")

            progress_a = await worker.call_tool(
                "bridge_report_progress", {**keys_a, "progress": "A busy"},
            )
            progress_b = await worker.call_tool(
                "bridge_report_progress", {**keys_b, "progress": "B busy"},
            )
            self.assertFalse(progress_a.is_error)
            self.assertFalse(progress_b.is_error)
            self.assertEqual(progress_a.structured_content["revision"], 1)
            self.assertEqual(progress_b.structured_content["revision"], 1)

            submit_a = await worker.call_tool("bridge_submit_result", {
                **keys_a, "revision": claim_a["revision"], "result": COMPLETED_A.model_dump(),
            })
            submit_b = await worker.call_tool("bridge_submit_result", {
                **keys_b, "revision": claim_b["revision"], "result": COMPLETED_B.model_dump(),
            })
            self.assertFalse(submit_a.is_error)
            self.assertFalse(submit_b.is_error)
            self.assertEqual(submit_a.structured_content, {"task_id": task_id_a, "state": "completed"})
            self.assertEqual(submit_b.structured_content, {"task_id": task_id_b, "state": "completed"})

        result_a = self.a.batch_status("shared")["tasks"][0]["result"]
        result_b = self.b.batch_status("shared")["tasks"][0]["result"]
        self.assertEqual(result_a["body"], "Node A findings.")
        self.assertEqual(result_b["body"], "Node B findings.")

    async def test_follow_up_request_ids_are_owner_scoped_and_replay_after_restart(self):
        await self.subscribe()
        await self.a.batch_send("shared", "dot", [changed_task("A task")], channel="events")
        await self.b.batch_send("shared", "dot", [changed_task("B task")], channel="events")
        task_a = self.a.batch_status("shared")["tasks"][0]["task_id"]
        task_b = self.b.batch_status("shared")["tasks"][0]["task_id"]
        sent_calls = len(self.callback.calls)

        ring_a = await self.a.ring_doorbell("shared", "dot", "remind", channel="events")
        ring_b = await self.b.ring_doorbell("shared", "dot", "remind", channel="events")
        self.assertNotEqual(ring_a["id"], ring_b["id"])
        update_a = await self.a.add_instruction(task_a, "update", "A guidance.")
        update_b = await self.b.add_instruction(task_b, "update", "B guidance.")
        self.assertNotEqual(update_a["notifications"][0]["id"], update_b["notifications"][0]["id"])
        move_a = await self.a.reassign_task(task_a, "move", "other")
        self.assertEqual(move_a["notifications"][0]["state"], "disabled")
        # Same request ID in a separate owner's change namespace remains available.
        move_b = await self.b.reassign_task(task_b, "move", "other")
        self.assertEqual(move_b["notifications"][0]["state"], "disabled")
        self.assertGreater(len(self.callback.calls), sent_calls)

        # Authorized replay survives completion, while new requests still require active tasks.
        claimed_b, = self.worker_queue.claim("other", 1, task_b.rsplit(":", 1)[0])
        self.worker_queue.submit(
            "other", task_b, claimed_b["claim_token"], claimed_b["revision"], COMPLETED_B,
        )
        self.assertEqual(await self.b.add_instruction(task_b, "update", "B guidance."), update_b)
        self.assertEqual(await self.b.reassign_task(task_b, "move", "other"), move_b)
        with self.assertRaisesRegex(ValueError, "Expected an active task"):
            await self.b.add_instruction(task_b, "new-after-done", "Too late.")

        # Same request ID in the shared instruction/reassignment namespace conflicts within one node.
        with self.assertRaisesRegex(ValueError, "already used"):
            await self.a.add_instruction(task_a, "move", "Different operation.")
        with self.assertRaisesRegex(ValueError, "already used"):
            await self.b.reassign_task(task_b, "update", "dot")

        reopened_store = _Store(self.database, mode="hub", key_source=self.key, clock=self.clock)
        reopened_a = HubQueue(reopened_store, "node-a", clock=self.clock)
        reopened_b = HubQueue(reopened_store, "node-b", clock=self.clock)
        dispatcher_a = self.open_dispatcher(reopened_a, events=EventSubscriptions(
            reopened_store, clock=self.clock, callback=self.callback,
        ))
        dispatcher_b = self.open_dispatcher(reopened_b, events=EventSubscriptions(
            reopened_store, clock=self.clock, callback=self.callback,
        ))
        calls_before = len(self.callback.calls)
        counts_before = self.table_counts()
        self.assertEqual(await dispatcher_a.ring_doorbell("shared", "dot", "remind", channel="events"), ring_a)
        self.assertEqual(await dispatcher_b.ring_doorbell("shared", "dot", "remind", channel="events"), ring_b)
        self.assertEqual(await dispatcher_a.add_instruction(task_a, "update", "A guidance."), update_a)
        self.assertEqual(await dispatcher_b.add_instruction(task_b, "update", "B guidance."), update_b)
        self.assertEqual(await dispatcher_a.reassign_task(task_a, "move", "other"), move_a)
        self.assertEqual(await dispatcher_b.reassign_task(task_b, "move", "other"), move_b)
        self.assertEqual(len(self.callback.calls), calls_before)
        self.assertEqual(self.table_counts(), counts_before)

        with self.assertRaisesRegex(ValueError, "already used"):
            await dispatcher_a.ring_doorbell("shared", "other", "remind", channel="events")
        self.assertEqual(self.table_counts(), counts_before)

    async def test_foreign_and_unknown_denials_are_identical_without_side_effects(self):
        await self.a.batch_send("only-a", "dot", [changed_task("Secret A")], channel="none")
        await self.b.batch_send("only-b", "dot", [changed_task("Own B")], channel="none")
        task_a = self.a.batch_status("only-a")["tasks"][0]["task_id"]
        ref_a = task_a.rsplit(":", 1)[0]
        task_b = self.b.batch_status("only-b")["tasks"][0]["task_id"]
        await self.b.add_instruction(task_b, "used", "B update.")
        reminder_b = await self.b.ring_doorbell("only-b", "dot", "used-ring", channel="none")

        before_a_status = self.a.batch_status("only-a")
        before_status = self.b.batch_status("only-b")
        before_state = self.state_snapshot()
        errors = []
        for batch in ("only-a", ref_a, "missing"):
            with self.assertRaises(PublicBridgeError) as caught:
                self.b.batch_status(batch)
            errors.append((type(caught.exception), caught.exception.code, str(caught.exception)))
        self.assertEqual(errors[0], errors[1])
        self.assertEqual(errors[0], errors[2])
        self.assertEqual(self.state_snapshot(), before_state)

        # Used request IDs do not unlock a foreign target or reveal replay state. Cover the
        # reminder namespace separately with a persisted reminder receipt, as well as an
        # instruction request ID.
        ring_errors = []
        for request_id in ("used", "used-ring"):
            for batch in ("only-a", ref_a, "missing"):
                with self.assertRaises(PublicBridgeError) as caught:
                    await self.b.ring_doorbell(batch, "dot", request_id, channel="none")
                ring_errors.append((caught.exception.code, str(caught.exception)))
            self.assertEqual(self.state_snapshot(), before_state)
        self.assertEqual(set(ring_errors), {
            ("NO_ACTIVE_TASKS", "No active tasks in this batch for the specified worker."),
        })
        # The owner's persisted reminder receipt still replays without side effects.
        self.assertEqual(
            await self.b.ring_doorbell("only-b", "dot", "used-ring", channel="none"), reminder_b,
        )
        self.assertEqual(self.state_snapshot(), before_state)

        change_errors = []
        for task_id in (task_a, "missing-task"):
            for operation in ("instruction", "reassign"):
                with self.assertRaises(PublicBridgeError) as caught:
                    if operation == "instruction":
                        await self.b.add_instruction(task_id, "used", "B update.")
                    else:
                        await self.b.reassign_task(task_id, "used", "other")
                change_errors.append((caught.exception.code, str(caught.exception)))
        self.assertEqual(set(change_errors), {("TASK_UNAVAILABLE", "Expected an active task.")})
        self.assertEqual(self.a.batch_status("only-a"), before_a_status)
        self.assertEqual(self.b.batch_status("only-b"), before_status)
        self.assertEqual(self.state_snapshot(), before_state)

        # Unknown local IDs and known global references are both refused for reminders.
        with self.assertRaises(PublicBridgeError):
            self.a.batch_status("missing")

    async def test_reassignment_preserves_owner_and_invalidates_old_claim(self):
        await self.a.batch_send("owned", "dot", [changed_task("A task")], channel="none")
        task = self.a.batch_status("owned")["tasks"][0]["task_id"]
        claim, = self.worker_queue.claim("dot", 1, task.rsplit(":", 1)[0])
        moved = await self.a.reassign_task(task, "move", "other")
        self.assertEqual(moved["notifications"][0]["state"], "disabled")
        with self.assertRaisesRegex(ValueError, "claim is invalid"):
            self.worker_queue.get_task("dot", task, claim["claim_token"])
        with self.assertRaisesRegex(ValueError, "Unknown batch"):
            self.b.batch_status("owned")
        self.assertEqual(self.a.batch_status("owned")["tasks"][0]["worker"], "other")
        replacement, = self.worker_queue.claim("other", 1, task.rsplit(":", 1)[0])
        self.assertEqual((replacement["task_id"], replacement["revision"]), (task, 2))
        await self.a.add_instruction(task, "after-move", "Continue under A.")
        self.assertEqual(self.a.batch_status("owned")["tasks"][0]["revision"], 3)
        with self.assertRaisesRegex(ValueError, "revision changed"):
            self.worker_queue.submit("other", task, replacement["claim_token"], 2, COMPLETED_A)
        self.assertEqual(self.a.batch_status("owned")["tasks"][0]["state"], "claimed")
        self.assertEqual(self.a.batch_status("owned")["tasks"][0]["revision"], 3)

    async def test_destination_blocked_on_retry_leaves_the_task_on_its_queue(self):
        async def back_off(_seconds):
            pass

        # Only DNS and the TLS stream are simulated.
        events = EventSubscriptions(self.store, clock=self.clock, sleeper=back_off)
        dispatcher = self.open_dispatcher(self.a_queue, events=events)
        unavailable = b"HTTP/1.1 503 Service Unavailable\r\nContent-Length: 0\r\n\r\n"
        with self.assertLogs("babojubus") as logs, simulated_receiver(
            (["8.8.8.8"], echo_challenge), (["1.1.1.1"], unavailable), (["1.1.1.1", "168.63.129.16"], None),
        ) as receiver:
            await events.subscribe("dot", url=URL, secret=signing_secret())
            sent = await dispatcher.batch_send("blocked", "dot", [TASK], channel="events")
        self.assertEqual([address for address, _ in receiver.destinations], ["8.8.8.8", "1.1.1.1"])
        self.assertEqual(receiver.lookup.call_count, 3)

        status = self.a_queue.status("blocked")
        notice, = status["notifications"]
        self.assertEqual((sent["notification"]["state"], notice["state"]), ("failed", "failed"))
        self.assertEqual([(a["state"], a["detail"]) for a in notice["attempts"]], [
            ("failed", "MCP event rejected (HTTP 503)."), ("failed", "MCP event destination failed validation."),
        ])
        for private in ("receiver.example.com", "168.63.129.16", signing_secret()):
            self.assertNotIn(private, f"{sent} {status} {logs.output}")
        task, = status["tasks"]
        self.assertEqual((task["worker"], task["state"]), ("dot", "queued"))
        with self.assertRaisesRegex(ValueError, "Unknown batch"):
            self.b.batch_status("blocked")
        claim, = self.worker_queue.claim("dot", 2)
        self.assertEqual(claim["task_id"], task["task_id"])

    async def test_scoped_status_expiry_capacity_and_stale_revision(self):
        for owner_dispatcher, name in ((self.a, "a-one"), (self.a, "a-two"), (self.b, "b-one")):
            await owner_dispatcher.batch_send(name, "dot", [changed_task(name)], channel="none")
        refs = {
            "a-one": self.a.batch_status("a-one")["tasks"][0]["task_id"].rsplit(":", 1)[0],
            "a-two": self.a.batch_status("a-two")["tasks"][0]["task_id"].rsplit(":", 1)[0],
            "b-one": self.b.batch_status("b-one")["tasks"][0]["task_id"].rsplit(":", 1)[0],
        }
        # Fill the six-claim cap across owners while leaving eligible pending tasks for both.
        await self.a.batch_send("a-more", "dot", [changed_task("a-more")], channel="none")
        await self.b.batch_send("b-more", "dot", [changed_task("b-more"), changed_task("b-extra")], channel="none")
        await self.a.batch_send("a-pending", "dot", [changed_task("a-pending")], channel="none")
        await self.b.batch_send("b-pending", "dot", [changed_task("b-pending")], channel="none")
        claims = self.worker_queue.claim("dot", 6)
        self.assertEqual(len(claims), 6)
        self.assertEqual(self.a.batch_status("a-pending")["tasks"][0]["state"], "queued")
        self.assertEqual(self.b.batch_status("b-pending")["tasks"][0]["state"], "queued")
        self.assertEqual(self.worker_queue.claim("dot", 1), [])
        a_one_task = next(claim["task_id"] for claim in claims if claim["task_id"].rsplit(":", 1)[0] == refs["a-one"])
        b_claim = next(claim for claim in claims if claim["task_id"].rsplit(":", 1)[0] == refs["b-one"])
        self.now = claims[0]["lease_until"]
        # Hub Dispatcher status expires only the resolved node's batch.
        status_a = self.a.batch_status("a-one")
        self.assertEqual(status_a["tasks"][0]["state"], "queued")
        with closing(sqlite3.connect(self.database)) as db:
            b_state = db.execute(
                "SELECT state FROM tasks WHERE id = ?", (b_claim["task_id"],),
            ).fetchone()[0]
            self.assertEqual(b_state, "claimed")
        # B's own status expires only its resolved batch as well.
        self.assertEqual(self.b.batch_status("b-one")["tasks"][0]["state"], "queued")
        # Expired leases free capacity even though pending work remains for both owners.
        capacity_claim, = self.worker_queue.claim("dot", 1)
        self.assertIn(capacity_claim["task_id"].rsplit(":", 1)[0], {
            refs["a-one"], refs["b-one"],
            self.a.batch_status("a-pending")["tasks"][0]["task_id"].rsplit(":", 1)[0],
            self.b.batch_status("b-pending")["tasks"][0]["task_id"].rsplit(":", 1)[0],
        })
        # Stale revision and invalidated claim checks stay active.
        replacement, = self.worker_queue.claim("dot", 1, refs["b-one"])
        await self.b.add_instruction(replacement["task_id"], "after-expiry", "B updated.")
        with self.assertRaisesRegex(ValueError, "revision changed"):
            self.worker_queue.submit(
                "dot", replacement["task_id"], replacement["claim_token"], 1,
                Result(outcome="blocked", body="Stale revision."),
            )
        with self.assertRaisesRegex(ValueError, "claim is invalid"):
            self.worker_queue.submit("dot", a_one_task, "stale-token", 1, COMPLETED_A)

    async def test_concurrent_same_owner_replays_are_atomic(self):
        admitted = admit_batch("same", [changed_task("Concurrent A")])
        start = threading.Barrier(3)

        def send(queue):
            start.wait(timeout=2)
            return queue.enqueue_admitted(admitted, "dot", "none")

        first = HubQueue(self.database, "node-a", clock=self.clock, key_source=self.key)
        second = HubQueue(self.database, "node-a", clock=self.clock, key_source=self.key)
        ids = await asyncio.gather(
            asyncio.to_thread(send, first),
            asyncio.to_thread(send, second),
            asyncio.to_thread(send, self.a_queue),
        )
        self.assertEqual(len(set(ids)), 1)
        with closing(sqlite3.connect(self.database)) as db:
            self.assertEqual(db.execute("SELECT COUNT(*) FROM batches").fetchone()[0], 1)
            self.assertEqual(db.execute("SELECT COUNT(*) FROM tasks").fetchone()[0], 1)
            self.assertEqual(db.execute("SELECT COUNT(*) FROM notifications").fetchone()[0], 1)
            self.assertEqual(db.execute("SELECT COUNT(*) FROM dispatcher_batches").fetchone()[0], 1)

        conflicting = changed_task("Conflicting A")
        with self.assertRaisesRegex(ValueError, "different submission"):
            await self.a.batch_send("same", "dot", [conflicting], channel="none")
        with closing(sqlite3.connect(self.database)) as db:
            self.assertEqual(db.execute("SELECT COUNT(*) FROM batches").fetchone()[0], 1)

    def test_hub_schema_mode_and_standalone_compatibility(self):
        with closing(sqlite3.connect(self.database)) as db:
            self.assertEqual(db.execute("PRAGMA user_version").fetchone()[0], HUB_STORAGE_VERSION)
            self.assertEqual(
                db.execute("PRAGMA application_id").fetchone()[0], HUB_STORAGE_APPLICATION_ID,
            )
            self.assertNotEqual(HUB_STORAGE_APPLICATION_ID, STORAGE_APPLICATION_ID)
        _Store(self.database, mode="hub", key_source=self.key, clock=self.clock)

        # Populated standalone v2 remains readable with its original shape and identifiers.
        standalone_path = str(self.root / "standalone.sqlite")
        standalone = _Store(standalone_path)
        standalone_queue = Queue(standalone, 60, clock=self.clock)
        standalone_queue.enqueue("batch", "dot", [TASK], "none")
        standalone_queue.claim("dot", 1, "batch")
        reopened = Queue(standalone_path, 60, clock=self.clock)
        self.assertEqual(reopened.status("batch")["batch_id"], "batch")
        self.assertEqual(reopened.status("batch")["tasks"][0]["task_id"], "batch:1")
        with closing(sqlite3.connect(standalone_path)) as db:
            self.assertEqual(db.execute("PRAGMA application_id").fetchone()[0], STORAGE_APPLICATION_ID)

        standalone_bytes = Path(standalone_path).read_bytes()
        with self.assertRaises(ValueError):
            _Store(standalone_path, mode="hub", key_source=self.key, clock=self.clock)
        self.assertEqual(Path(standalone_path).read_bytes(), standalone_bytes)
        hub_bytes = Path(self.database).read_bytes()
        with self.assertRaises(ValueError):
            _Store(self.database)
        self.assertEqual(Path(self.database).read_bytes(), hub_bytes)

        # Hub schema validation is exact and rejects missing ownership table without repair.
        broken_path = str(self.root / "broken-hub.sqlite")
        _Store(broken_path, mode="hub", key_source=self.key, clock=self.clock)
        with closing(sqlite3.connect(broken_path)) as db, db:
            db.execute("DROP TABLE dispatcher_batches")
        broken_before = Path(broken_path).read_bytes()
        with self.assertRaisesRegex(ValueError, "Unrecognized Hub queue database schema"):
            _Store(broken_path, mode="hub", key_source=self.key, clock=self.clock)
        self.assertEqual(Path(broken_path).read_bytes(), broken_before)

    def test_hub_v2_schema_evolves_to_current_version_and_preserves_hub_id(self):
        store_id = self.store.store_id
        self.a_queue.enqueue("kept", "dot", [TASK], "none")
        rewrite_as(self.database, "hub", 2)
        migrated = _Store(self.database, mode="hub", key_source=self.key, clock=self.clock)
        self.assertEqual(migrated.store_id, store_id)
        self.assertEqual(
            HubQueue(migrated, "node-a", clock=self.clock).status("kept")["tasks"][0]["state"],
            "queued",
        )
        with closing(sqlite3.connect(self.database)) as db:
            self.assertEqual(db.execute("PRAGMA user_version").fetchone()[0], HUB_STORAGE_VERSION)
            self.assertEqual(db.execute("SELECT store_id FROM hub_format").fetchone()[0], store_id)
            self.assertEqual(db.execute("SELECT COUNT(*) FROM hub_nodes").fetchone()[0], 0)
            self.assertEqual(db.execute("SELECT COUNT(*) FROM hub_worker_suspensions").fetchone()[0], 0)

    def make_old_database(self, name: str, version: int = 3) -> str:
        """Copy the fixture Hub as an earlier release would have written it."""
        path = self.root / name
        shutil.copy2(self.database, path)
        return str(rewrite_as(path, "hub", version))

    def test_hub_v3_upgrade_preserves_sealed_work_and_node_credentials(self):
        origin = "https://hub.example.test"
        nodes = HubNodes(self.store, origin=origin, clock=self.clock)
        enrolled = nodes.redeem(nodes.issue_invite(ttl=3600).invitation)
        queue = HubQueue(self.store, enrolled.node_id, clock=self.clock)
        notice = queue.enqueue("kept", "dot", [TASK], "none")
        claim, = self.worker_queue.claim("dot", 1)
        self.worker_queue.submit("dot", claim["task_id"], claim["claim_token"], 1, COMPLETED_A)
        expected = legacy_status(queue.status("kept"))

        migrated = _Store(
            self.make_old_database("v3.sqlite"), mode="hub", key_source=self.key, clock=self.clock,
        )
        self.assertEqual(migrated.store_id, self.store.store_id)
        principal = HubNodes(migrated, origin=origin, clock=self.clock).authenticate(enrolled.credential)
        self.assertEqual(principal.node_id, enrolled.node_id)
        reopened = HubQueue(migrated, enrolled.node_id, clock=self.clock)
        self.assertEqual(legacy_status(reopened.status("kept")), expected)
        self.assertEqual(reopened.enqueue("kept", "dot", [TASK], "none"), notice)
        with closing(sqlite3.connect(migrated.database)) as db:
            self.assertEqual(db.execute("PRAGMA user_version").fetchone()[0], HUB_STORAGE_VERSION)

    def test_every_older_hub_upgrade_treats_existing_answers_as_unobserved(self):
        claims = {batch: self.claimed(self.a_queue, batch) for batch in ("done", "open")}
        self.worker_queue.submit("dot", claims["done"]["task_id"], claims["done"]["claim_token"], 1, COMPLETED_A)
        expected = [legacy_status(self.a_queue.status(batch)) for batch in claims]
        schema = "SELECT type, name, tbl_name, sql FROM sqlite_schema ORDER BY name"
        with closing(sqlite3.connect(self.database)) as db:
            fresh_schema = db.execute(schema).fetchall()
            sealed = db.execute("SELECT id, payload, result, claim_token FROM tasks ORDER BY id").fetchall()
        for version in (2, 3, 4):
            with self.subTest(version=version):
                path = self.make_old_database(f"v{version}.sqlite", version)
                store = _Store(path, mode="hub", key_source=self.key, clock=lambda: 10_500)
                first = Path(path).read_bytes()
                _Store(path, mode="hub", key_source=self.key, clock=lambda: 10_900)
                self.assertEqual(Path(path).read_bytes(), first)
                with closing(sqlite3.connect(path)) as db:
                    self.assertEqual(db.execute(schema).fetchall(), fresh_schema)
                    self.assertEqual(
                        db.execute("SELECT id, payload, result, claim_token FROM tasks ORDER BY id").fetchall(),
                        sealed,
                    )
                    # Retention keeps the old time, which a past import may have supplied.
                    self.assertEqual(
                        db.execute(
                            "SELECT state, terminal_at, unknown_by, review_generation FROM tasks ORDER BY state",
                        ).fetchall(),
                        [("claimed", None, None, 0), ("completed", 10_000, 10_500, 0)],
                    )
                    self.assertEqual(
                        db.execute("SELECT started_at, restored_from FROM review_epoch").fetchall(), [(10_500, None)],
                    )
                    self.assertEqual(db.execute("SELECT lost_through FROM hub_incident_loss").fetchall(), [(None,)])
                queue = HubQueue(store, "node-a", clock=self.clock)
                self.assertEqual([legacy_status(queue.status(batch)) for batch in claims], expected)

    def test_current_hub_with_inconsistent_review_metadata_is_refused(self):
        claim = self.claimed(self.a_queue, "done")
        self.worker_queue.submit("dot", claim["task_id"], claim["claim_token"], 1, COMPLETED_A)
        self.a_queue.enqueue("open", "dot", [TASK], "none")
        event = "INSERT INTO hub_incident_events(at, kind, worker, subject, expires_at) VALUES "
        for damage in (
            "DELETE FROM review_epoch",
            "UPDATE review_epoch SET epoch = 'Z' || substr(epoch, 2)",
            "DELETE FROM hub_incident_loss",
            "UPDATE tasks SET review_generation = 1 WHERE state = 'queued'",
            "UPDATE tasks SET unknown_by = 5 WHERE state = 'queued'",
            "UPDATE tasks SET terminal_at = 'soon' WHERE state = 'completed'",
            "UPDATE tasks SET unknown_by = -1 WHERE state = 'completed'",
            event + "(1, 'claim_granted', 'dot', 'batch-missing:1', NULL)",
            event + "(1, 'subscription_removed', 'dot', 'sub-local', NULL)",
            "UPDATE sqlite_sequence SET seq = 0",
            "INSERT INTO hub_incident_events(seq, at, kind, worker) VALUES (0, 1, 'worker_resumed', 'dot')",
            "ALTER TABLE hub_incident_events ADD COLUMN note TEXT",
        ):
            with self.subTest(damage=damage):
                path = str(self.root / "damaged.sqlite")
                shutil.copy2(self.database, path)
                with closing(sqlite3.connect(path)) as db, db:
                    db.execute(event + "(1, 'worker_suspended', 'dot', NULL, NULL)")
                    db.execute(damage)
                before = Path(path).read_bytes()
                with self.assertRaises(ValueError):
                    _Store(path, mode="hub", key_source=self.key, clock=self.clock)
                self.assertEqual(Path(path).read_bytes(), before)

    def test_refused_hub_upgrade_leaves_the_older_database_unchanged(self):
        self.a_queue.enqueue("kept", "dot", [TASK], "none")

        def corrupt_payload(db):
            db.execute("UPDATE tasks SET payload = substr(payload, 1, length(payload) - 3) || 'AAA'")

        def relabel_current(db):
            db.execute("CREATE TABLE hub_worker_suspensions (worker TEXT NOT NULL PRIMARY KEY)")

        def drop_application_id(db):
            db.execute("PRAGMA application_id = 0")

        cases = {
            **{f"no-id-v{version}": (drop_application_id, self.key, None) for version in (2, 3, 4)},
            "corrupt": (corrupt_payload, self.key, None),
            "relabelled": (relabel_current, self.key, None),
            "future": (lambda db: db.execute(f"PRAGMA user_version = {HUB_STORAGE_VERSION + 1}"), self.key, None),
            "wrong-key": (lambda db: None, bytes(32), None),
            # New tables and columns exist before this check fails, so nothing may be committed.
            "wrong-ddl": (
                lambda db: None, self.key,
                "CREATE TABLE IF NOT EXISTS hub_worker_suspensions (worker TEXT PRIMARY KEY)",
            ),
        }
        for label, (damage, key, statement) in cases.items():
            with self.subTest(label=label):
                version = int(label[-1]) if label.startswith("no-id-v") else 3
                path = self.make_old_database(f"{label}.sqlite", version)
                with closing(sqlite3.connect(path)) as db, db:
                    damage(db)
                before = Path(path).read_bytes()
                replaced = (
                    patch("babojubus.storage._storage.HUB_WORKER_SUSPENSIONS_STATEMENT", statement)
                    if statement else nullcontext()
                )
                with replaced, self.assertRaises(ValueError):
                    _Store(path, mode="hub", key_source=key, clock=self.clock)
                self.assertEqual(Path(path).read_bytes(), before)

    def set_suspended(self, worker: str, suspended: bool) -> bool:
        """Change the hold as the operator does, from a store the service does not share."""
        operator = _Store(self.database, mode="hub", key_source=self.key, clock=self.clock)
        with operator.transaction() as db:
            return set_suspended_in(db, worker, suspended, self.now)

    def store_notice(self, notice_id: str, notice: tuple, attempts: list[tuple]) -> None:
        """Write a notice and its attempts as an earlier process left them."""
        with closing(sqlite3.connect(self.database)) as db, db:
            db.execute("UPDATE notifications SET state = ?, detail = ? WHERE id = ?", (*notice, notice_id))
            # Earlier attempts carry later update times, so only the sequence can break a tie.
            db.executemany(
                "INSERT INTO deliveries VALUES (?, ?, 'mcp-events', ?, ?, ?)",
                [(notice_id, number, *attempt, 9 - number) for number, attempt in enumerate(attempts, 1)],
            )

    def stored_notices(self) -> dict[str, tuple[tuple, list[tuple]]]:
        with closing(sqlite3.connect(self.database)) as db:
            return {
                notice_id: (notice, db.execute(
                    "SELECT state, detail, updated_at FROM deliveries WHERE notification = ? ORDER BY sequence",
                    (notice_id,),
                ).fetchall())
                for notice_id, *notice in db.execute("SELECT id, state, detail, updated_at FROM notifications")
            }

    def start_hub(self, *, until) -> None:
        """Start the Hub on this database and run its senders, without a listener, until the condition holds.

        The Hub runs its own event loop, so an asynchronous test calls this in a thread.
        """
        key = self.root / "hub.key"
        key.write_bytes(self.key)
        key.chmod(0o600)
        config = Config(
            mode="hub", database=self.database, workers=self.config.workers,
            hub={
                "origin": "https://hub.example.test", "key_file": str(key),
                "listen": {"mode": "ingress", "trusted_upstream": True, "host": "127.0.0.1", "port": 8743},
            },
        )
        case = self

        class SendersOnly:
            def __init__(self, config, *, on_listening):
                self.app = config.app.app

            def run(self):
                asyncio.run(self.serve())

            async def serve(self):
                async with self.app.router.lifespan_context(self.app):
                    async with asyncio.timeout(30):
                        while not until(case.stored_notices()):
                            await asyncio.sleep(0.01)

        with (
            patch.object(runtime, "_HubUvicornServer", SendersOnly),
            patch.object(runtime, "EventSubscriptions", partial(EventSubscriptions, callback=self.callback)),
            patch.dict(os.environ, {"DOT_TEST_TOKEN": TOKEN, "OTHER_TEST_TOKEN": OTHER}),
        ):
            runtime.start_hub(config, clock=self.clock)

    def claimed(self, queue, batch: str, worker: str = "dot") -> dict:
        queue.enqueue(batch, worker, [INDEXED], "none")
        ref = queue.status(batch)["tasks"][0]["task_id"].rsplit(":", 1)[0]
        claim, = self.worker_queue.claim(worker, 1, ref)
        return claim

    def worker_calls(self, worker: str, claim: dict, result: Result) -> dict:
        task, token = claim["task_id"], claim["claim_token"]
        queue = self.worker_queue
        return {
            "claim": lambda: queue.claim(worker, 1),
            "get": lambda: queue.get_task(worker, task, token),
            "read": lambda: queue.read_artifact(worker, task, token, 1, "main.py", 0, 100),
            "progress": lambda: queue.progress(worker, task, token, "Late report."),
            "submit": lambda: queue.submit(worker, task, token, 1, result),
        }

    def finished(self, queue, batch, *, at, worker="dot", result=COMPLETED_A) -> str:
        self.now = at
        claim = self.claimed(queue, batch, worker)
        self.worker_queue.submit(worker, claim["task_id"], claim["claim_token"], 1, result)
        return claim["task_id"]

    def find(self, queue, start, until, *, worker="dot", **page):
        return queue.find_results(worker, format_utc(start), format_utc(until), **page)

    def assert_code(self, code, call, *args, **options):
        with self.assertRaises(PublicBridgeError) as caught:
            call(*args, **options)
        self.assertEqual(caught.exception.code, code)
        return str(caught.exception)

    def test_owner_finds_answers_by_submitting_worker_inside_the_window(self):
        unverified = Result(outcome="unverified", body="Partly checked.")
        blocked = Result(outcome="blocked", body="No answer.")
        self.finished(self.a_queue, "early", at=10_099)
        first = self.finished(self.a_queue, "shared", at=10_100, result=unverified)
        second = self.finished(self.a_queue, "next", at=10_101, result=blocked)
        third = self.finished(self.a_queue, "same", at=10_101)
        self.finished(self.a_queue, "late", at=10_200)
        self.finished(self.a_queue, "elsewhere", at=10_150, worker="other")
        foreign = self.finished(self.b_queue, "shared", at=10_150, result=COMPLETED_B)
        # Only the Worker whose answer was accepted submitted it, whoever held the task before.
        moved = self.claimed(self.a_queue, "moved")
        self.a_queue.change(moved["task_id"], "move", "reassign", "other")
        self.now = 10_160
        taken, = self.worker_queue.claim("other", 1)
        self.worker_queue.submit("other", taken["task_id"], taken["claim_token"], 2, COMPLETED_A)
        self.claimed(self.a_queue, "open")
        self.now = 10_300

        page = self.find(self.a_queue, 10_100, 10_200)
        found = [(row["batch_id"], row["task_id"], row["state"], row["submitted_at"]) for row in page["results"]]
        self.assertEqual(found, sorted([
            ("shared", first, "unverified", format_utc(10_100)), ("next", second, "blocked", format_utc(10_101)),
            ("same", third, "completed", format_utc(10_101)),
        ], key=lambda row: (row[3], row[1])))
        self.assertEqual(page["coverage"], {
            "complete": True, "reasons": [], "completed_retention_seconds": self.store.completed_retention,
        })
        self.assertNotIn("Partly checked.", repr(page))
        self.assertEqual(
            [row["task_id"] for row in self.find(self.a_queue, 10_100, 10_200, worker="other")["results"]],
            [self.a_queue.status("elsewhere")["tasks"][0]["task_id"], taken["task_id"]],
        )
        self.assertEqual([row["task_id"] for row in self.find(self.b_queue, 10_100, 10_200)["results"]], [foreign])
        self.assertEqual(self.find(self.b_queue, 10_100, 10_200, worker="never-seen")["results"], [])

        pages, cursor = [], None
        while True:
            single = self.find(self.a_queue, 10_100, 10_200, limit=1, cursor=cursor)
            pages += single["results"]
            cursor = single["next_cursor"]
            if cursor is None:
                break
        self.assertEqual(pages, page["results"])
        anchor = self.find(self.a_queue, 10_100, 10_200, limit=1)["next_cursor"]
        epoch = page["results"][0]["review"]["epoch"]
        for queue, start, options in (
            (self.b_queue, 10_100, {"cursor": anchor}), (self.a_queue, 10_099, {"cursor": anchor}),
            (self.a_queue, 10_100, {"cursor": anchor, "worker": "other"}),
            (self.a_queue, 10_100, {"cursor": encode_cursor(1, epoch, "dot", 10_100, 10_200, 10_150, "invented:1")}),
            (self.a_queue, 10_100, {"cursor": encode_cursor(1, epoch, "dot", 10_100, 10_200, 10_150, foreign)}),
            (self.a_queue, 10_100, {"cursor": encode_cursor(1, "0" * 32, "dot", 10_100, 10_200, 10_100, first)}),
            (self.a_queue, 10_100, {"limit": True}), (self.a_queue, 10_100, {"limit": 101}),
        ):
            with self.subTest(options=options, start=start):
                self.assert_code("INVALID_INCIDENT_PAGE", self.find, queue, start, 10_200, **options)
        self.assert_code("INVALID_INCIDENT_WINDOW", self.find, self.a_queue, 10_100, self.now + 1)
        self.assertEqual(self.find(self.a_queue, 10_100, self.now)["coverage"]["complete"], True)
        with self.assertRaises(BridgeRejection):
            self.find(self.a_queue, 10_100, 10_200, worker="not a worker")
        with self.assertRaises(BridgeRejection):
            self.find(self.worker_queue, 10_100, 10_200)

    def test_coverage_reports_only_gaps_in_this_owners_window(self):
        def reasons(queue, start, until, **options):
            return self.find(queue, start, until, **options)["coverage"]["reasons"]

        self.store = _Store(
            self.database, mode="hub", key_source=self.key, clock=self.clock, completed_retention=1000,
        )
        self.a_queue, self.b_queue = (
            HubQueue(self.store, owner, clock=self.clock) for owner in ("node-a", "node-b")
        )
        self.worker_queue = Queue(self.store, 1800, clock=self.clock)
        kept = self.finished(self.a_queue, "kept", at=10_100)
        self.now = 11_099
        self.assertEqual(reasons(self.a_queue, 10_100, 10_101), [])
        self.assertEqual(reasons(self.a_queue, 9_999, 10_050), ["before_tracking"])
        review = self.find(self.a_queue, 10_100, 10_101)["results"][0]["review"]

        # An answer is gone from every new interface at its deadline, before anything erases it.
        self.now = 11_100
        due = self.find(self.a_queue, 10_100, 10_101)
        self.assertEqual((due["results"], due["coverage"]["reasons"]), ([], ["result_expired"]))
        self.assert_code(
            "RESULT_EXPIRED", self.a_queue.set_result_review, kept, flagged=True,
            expected_generation=0, expected_epoch=review["epoch"],
        )
        self.assertEqual(reasons(self.b_queue, 10_100, 10_101), [])
        self.assertEqual(reasons(self.a_queue, 10_100, 10_101, worker="other"), [])
        self.assertEqual(reasons(self.a_queue, 10_101, 10_200), [])
        self.store.prune_completed()
        self.assertEqual(reasons(self.a_queue, 10_100, 10_101), ["result_expired"])
        # Disabling retention later does not bring the erased answer back.
        unlimited = _Store(
            self.database, mode="hub", key_source=self.key, clock=self.clock,
            completed_retention=DISABLED_COMPLETED_RETENTION,
        )
        reader = HubQueue(unlimited, "node-a", clock=self.clock)
        self.assertEqual(self.find(reader, 10_100, 10_101)["coverage"], {
            "complete": False, "reasons": ["result_expired"], "completed_retention_seconds": None,
        })

        old = self.finished(self.a_queue, "old", at=11_200)
        with closing(sqlite3.connect(self.database)) as db, db:
            db.execute("UPDATE tasks SET unknown_by = 11300 WHERE id = ?", (old,))
        self.now = 11_400
        for start, expected in ((11_150, True), (11_300, True), (11_301, False)):
            page = self.find(self.a_queue, start, 11_400)
            self.assertEqual(page["results"], [])
            self.assertEqual(page["coverage"]["reasons"], ["unknown_submission_time"] if expected else [])
        self.assertEqual(reasons(self.b_queue, 11_150, 11_400), [])
        self.assertTrue(self.a_queue.set_result_review(
            old, flagged=True, expected_generation=0, expected_epoch=review["epoch"],
        )["review"]["flagged"])

        recent = [self.finished(self.a_queue, f"recent-{at}", at=at) for at in (11_400, 11_401)]
        self.now = 11_402
        stale = self.find(self.a_queue, 9_999, 11_402, limit=1)["next_cursor"]

        with self.store.transaction() as db:
            mark_restored_in(db)
        self.assertEqual(reasons(self.b_queue, 11_350, 11_400), ["restored_history"])
        everything = ["before_tracking", "restored_history", "unknown_submission_time", "result_expired"]
        self.assertEqual(reasons(self.a_queue, 9_999, 11_400), everything)
        # Every page describes the whole window, and nothing read before the restore still applies.
        first = self.find(self.a_queue, 9_999, 11_402, limit=1)
        second = self.find(self.a_queue, 9_999, 11_402, limit=1, cursor=first["next_cursor"])
        self.assertEqual([row["task_id"] for page in (first, second) for row in page["results"]], recent)
        self.assertEqual([page["coverage"]["reasons"] for page in (first, second)], [everything] * 2)
        self.assert_code("INVALID_INCIDENT_PAGE", self.find, self.a_queue, 9_999, 11_402, limit=1, cursor=stale)
        self.assert_code(
            "REVIEW_CONFLICT", self.a_queue.set_result_review, recent[0], flagged=True,
            expected_generation=0, expected_epoch=review["epoch"],
        )
        with self.store.transaction() as db:
            resume_review_lineage_in(db, 11_360)
        self.assertEqual(reasons(self.b_queue, 11_360, 11_400), ["restored_history"])
        self.assertEqual(reasons(self.b_queue, 11_361, 11_400), [])

    def test_paging_survives_expiry_of_its_anchor_without_leaking_overdue_answers(self):
        for index in range(25):
            self.finished(self.a_queue, f"batch-{index}", at=10_000 + index)
        self.now = 10_100
        anchor = self.find(self.a_queue, 10_000, 10_100, limit=5)["next_cursor"]
        limited = _Store(
            self.database, mode="hub", key_source=self.key, clock=lambda: 10_100,
            completed_retention=DISABLED_COMPLETED_RETENTION,
        )
        self.store = _Store(self.database, mode="hub", key_source=self.key, clock=self.clock, completed_retention=80)
        queue = HubQueue(self.store, "node-a", clock=self.clock)
        rest = self.find(queue, 10_000, 10_100, cursor=anchor)
        # Everything through the cutoff second is due, whether or not a bounded sweep reached it.
        self.assertEqual([row["submitted_at"] for row in rest["results"]], [format_utc(at) for at in range(10_021, 10_025)])
        self.assertEqual(rest["coverage"]["reasons"], ["result_expired"])
        self.assertEqual(len(self.find(HubQueue(limited, "node-a", clock=self.clock), 10_000, 10_100)["results"]), 4)

    def test_set_aside_changes_one_owned_counter_and_nothing_else(self):
        results = {
            "completed": COMPLETED_A, "unverified": Result(outcome="unverified", body="Partly checked."),
            "blocked": Result(outcome="blocked", body="No answer."),
        }
        tasks = {name: self.finished(self.a_queue, name, at=10_100, result=result) for name, result in results.items()}
        foreign = self.finished(self.b_queue, "completed", at=10_100)
        queued = self.a_queue.enqueue("queued", "other", [TASK], "none") and self.a_queue.status("queued")
        active = self.claimed(self.a_queue, "active")
        self.now = 10_200
        epoch = self.find(self.a_queue, 10_100, 10_101)["results"][0]["review"]["epoch"]
        set_review = partial(self.a_queue.set_result_review, expected_epoch=epoch)
        columns = "id, batch, worker, payload, state, revision, claim_token, claimed_at, lease_until, progress, " \
                  "result, terminal_at, expired_at, unknown_by"

        def snapshot():
            with closing(sqlite3.connect(self.database)) as db:
                return db.execute(f"SELECT {columns} FROM tasks ORDER BY rowid").fetchall(), [
                    db.execute(f"SELECT * FROM {table} ORDER BY rowid").fetchall()
                    for table in ("batches", "changes", "notifications", "deliveries", "hub_incident_events")
                ]

        before = snapshot()
        for task in tasks.values():
            for flagged, expected, generation in (
                (False, 0, 0), (True, 0, 1), (True, 0, 1), (True, 1, 1), (False, 1, 2), (False, 1, 2),
            ):
                self.assertEqual(
                    set_review(task, flagged=flagged, expected_generation=expected),
                    {"task_id": task, "review": {"flagged": flagged, "generation": generation, "epoch": epoch}},
                )
            set_review(task, flagged=True, expected_generation=2)
            # A delayed request cannot undo or confirm a decision made since.
            for flagged, expected in ((True, 0), (False, 0), (False, 1), (False, 2), (True, 4), (False, 4)):
                self.assert_code(
                    "REVIEW_CONFLICT", set_review, task, flagged=flagged, expected_generation=expected,
                )
            self.assert_code(
                "REVIEW_CONFLICT", self.a_queue.set_result_review, task, flagged=True,
                expected_generation=3, expected_epoch="0" * 32,
            )
        self.assertEqual(snapshot(), before)
        self.assertEqual([row["review"]["flagged"] for row in self.find(self.a_queue, 10_100, 10_101)["results"]], [True] * 3)
        self.assertEqual(self.find(self.b_queue, 10_100, 10_101)["results"][0]["review"]["generation"], 0)

        refusal = {self.assert_code("UNKNOWN_RESULT", set_review, task, flagged=flagged, expected_generation=0)
                   for task in (foreign, "invented:1") for flagged in (True, False)}
        self.assertEqual(refusal, {"Unknown task."})
        for task in (queued["tasks"][0]["task_id"], active["task_id"]):
            self.assert_code("RESULT_NOT_READY", set_review, task, flagged=False, expected_generation=0)
        good = {"flagged": True, "expected_generation": 0, "expected_epoch": epoch}
        for change in (
            {"flagged": 1}, {"flagged": "false"}, {"expected_generation": True}, {"expected_generation": -1},
            {"expected_generation": "0"}, {"expected_generation": 2**53}, {"expected_epoch": epoch.upper() + "g"},
            {"expected_epoch": None},
        ):
            self.assert_code("INVALID_REVIEW_REQUEST", self.a_queue.set_result_review, foreign, **{**good, **change})
        with closing(sqlite3.connect(self.database)) as db, db:
            db.execute("UPDATE tasks SET review_generation = ? WHERE id = ?", (2**53 - 1, tasks["completed"]))
        self.assert_code(
            "REVIEW_LIMIT", set_review, tasks["completed"], flagged=False, expected_generation=2**53 - 1,
        )

        # Expiry erases the mark with the answer it belonged to.
        due = _Store(self.database, mode="hub", key_source=self.key, clock=self.clock, completed_retention=100)
        with closing(sqlite3.connect(self.database)) as db:
            self.assertEqual(
                db.execute("SELECT DISTINCT state, review_generation FROM tasks WHERE terminal_at IS NOT NULL").fetchall(),
                [("expired", 0)],
            )
        self.assert_code(
            "RESULT_EXPIRED", HubQueue(due, "node-a", clock=self.clock).set_result_review,
            tasks["blocked"], flagged=False, expected_generation=3, expected_epoch=epoch,
        )

    def test_competing_and_revoked_reviews_leave_one_decision(self):
        task = self.finished(self.a_queue, "done", at=10_100)
        self.now = 10_200
        epoch = self.find(self.a_queue, 10_100, 10_101)["results"][0]["review"]["epoch"]
        self.a_queue.set_result_review(task, flagged=True, expected_generation=0, expected_epoch=epoch)
        barrier, outcomes = threading.Barrier(2), {}

        def write(flagged):
            queue = HubQueue(
                _Store(self.database, mode="hub", key_source=self.key, clock=self.clock), "node-a", clock=self.clock,
            )
            barrier.wait(timeout=5)
            try:
                outcomes[flagged] = queue.set_result_review(
                    task, flagged=flagged, expected_generation=1, expected_epoch=epoch,
                )["review"]["generation"]
            except PublicBridgeError as error:
                outcomes[flagged] = error.code

        threads = [threading.Thread(target=write, args=(flagged,)) for flagged in (True, False)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(timeout=30)
        self.assertEqual(outcomes[False], 2)
        self.assertIn(outcomes[True], (1, "REVIEW_CONFLICT"))

        revoked = False

        def authorize(_db):
            if revoked:
                raise PublicBridgeError("NODE_REVOKED", "Node access was revoked.")

        queue = HubQueue(self.store, "node-a", clock=self.clock, authorize=authorize)
        self.find(queue, 10_100, 10_101)
        revoked = True
        self.assert_code("NODE_REVOKED", self.find, queue, 10_100, 10_101)
        # A search learns nothing before it is admitted. A malformed mark never opens a write.
        self.assert_code("NODE_REVOKED", self.find, queue, 10_101, 10_100, worker="not a worker", limit=0)
        self.assert_code(
            "INVALID_REVIEW_REQUEST", queue.set_result_review, task, flagged=1, expected_generation=2,
            expected_epoch=epoch,
        )
        self.assert_code(
            "NODE_REVOKED", queue.set_result_review, task, flagged=True, expected_generation=2, expected_epoch=epoch,
        )
        self.assertEqual(self.a_queue.status("done")["tasks"][0]["review"], {
            "flagged": False, "generation": 2, "epoch": epoch,
        })

    def access_history(self, *, since: int = 0) -> list[tuple]:
        """Read committed rows from a separate connection."""
        with closing(sqlite3.connect(self.database)) as db:
            return db.execute(
                "SELECT at, kind, worker, subject, expires_at FROM hub_incident_events WHERE seq > ? ORDER BY seq",
                (since,),
            ).fetchall()

    def test_access_history_records_grants_and_nothing_a_worker_does_with_them(self):
        first = self.claimed(self.a_queue, "shared")
        task, token = first["task_id"], first["claim_token"]
        for _ in range(3):
            self.worker_queue.get_task("dot", task, token)
            self.worker_queue.read_artifact("dot", task, token, 1, "main.py", 0, 1)
            self.worker_queue.progress("dot", task, token, "Reading.")
            self.worker_queue.claim("dot", 1)
            self.a_queue.status("shared")
        with self.assertRaises(ValueError):
            self.worker_queue.get_task("other", task, token)
        granted = (10_000, "claim_granted", "dot", task, None)
        self.assertEqual(self.access_history(), [granted])

        # A lapsed lease is granted again, and a reassigned task belongs to its new Worker.
        self.now += 1801
        regained, = self.worker_queue.claim("dot", 1)
        self.a_queue.change(task, "move", "reassign", "other")
        moved, = self.worker_queue.claim("other", 1)
        with self.assertRaises(ValueError):
            self.worker_queue.submit("dot", task, regained["claim_token"], 1, COMPLETED_A)
        self.worker_queue.submit("other", task, moved["claim_token"], 2, COMPLETED_A)
        for batch in ("one", "two"):
            self.b_queue.enqueue(batch, "dot", [TASK], "none")
        pair = self.worker_queue.claim("dot", 2)
        self.assertEqual(self.access_history(), [
            granted, (11_801, "claim_granted", "dot", task, None), (11_801, "claim_granted", "other", task, None),
            *((11_801, "claim_granted", "dot", claim["task_id"], None) for claim in pair),
        ])

    async def test_access_history_records_each_committed_subscription_change(self):
        async def subscribe(key=b"k" * 32, ttl_ms=None):
            return await self.events.subscribe("dot", url=URL, secret=signing_secret(key), ttl_ms=ttl_ms)

        seen = 0

        def new_events():
            nonlocal seen
            rows = self.access_history(since=seen)
            seen += len(rows)
            return [(at, kind, expires) for at, kind, worker, subject, expires in rows
                    if (worker, subject) == ("dot", subscription.id)]

        subscription = await subscribe()
        self.assertEqual(new_events(), [(10_000, "subscription_added", 96_400)])
        await subscribe()
        self.assertEqual(new_events(), [])
        await subscribe(ttl_ms=60_000)
        self.assertEqual(new_events(), [(10_000, "subscription_renewed", 10_060)])
        self.now += 5
        await subscribe(b"n" * 32)
        self.assertEqual(new_events(), [(10_005, "subscription_rotated", 96_405)])
        self.now += 3601
        await subscribe(b"n" * 32)
        self.assertEqual(new_events(), [(13_606, "subscription_renewed", 100_006)])

        # A refused check keeps the earlier grant and records no new one.
        self.now += 3601
        self.callback.verification = lambda *_: (500, b"")
        with self.assertRaises(CallbackError):
            await subscribe(b"n" * 32)
        self.callback.verification = None
        self.assertEqual(new_events(), [])
        for _ in range(2):
            self.events.unsubscribe("dot", url=URL)
        self.assertEqual(new_events(), [(17_207, "subscription_removed", None)])

        # Lapsing is visible in the last recorded expiry, so removing the leftover row adds nothing.
        await subscribe(ttl_ms=10_000)
        self.now += 10
        self.events.unsubscribe("dot", url=URL)
        self.assertEqual(new_events(), [(17_207, "subscription_added", 17_217)])
        await subscribe()
        self.set_suspended("dot", True)
        self.set_suspended("dot", True)
        with self.assertRaises(PublicBridgeError):
            await subscribe()
        self.set_suspended("dot", False)
        self.set_suspended("dot", False)
        await subscribe()
        self.assertEqual([(row[1], row[3]) for row in self.access_history(since=seen)], [
            ("subscription_added", subscription.id), ("worker_suspended", None),
            ("worker_resumed", None), ("subscription_added", subscription.id),
        ])

    async def test_grant_and_its_history_commit_together_or_not_at_all(self):
        self.a_queue.enqueue("open", "dot", [TASK], "none")
        await self.subscribe()

        def committed():
            with closing(sqlite3.connect(self.database)) as db:
                access = [
                    db.execute(f"SELECT * FROM {table}").fetchall()
                    for table in ("event_subscriptions", "hub_worker_suspensions")
                ]
            return self.state_snapshot(), self.access_history(), access

        before = committed()

        def record_then_fail(db, now, rows):
            append_events_in(db, now, rows)
            raise sqlite3.OperationalError("simulated")

        async def rotate():
            await self.events.subscribe("dot", url=URL, secret=signing_secret(b"n" * 32))

        operations = {
            "babojubus.queue.queue": lambda: self.worker_queue.claim("dot", 1),
            "babojubus.storage._worker_access": lambda: self.set_suspended("dot", True),
            "babojubus.notify._subscriptions": lambda: self.events.unsubscribe("dot", url=URL),
        }
        for module, operation in operations.items():
            with self.subTest(module=module), patch(f"{module}.append_events_in", record_then_fail):
                with self.assertRaises(sqlite3.OperationalError):
                    operation()
                self.assertEqual(committed(), before)
        with patch("babojubus.notify._subscriptions.append_events_in", record_then_fail):
            with self.assertRaises(sqlite3.OperationalError):
                await rotate()
        self.assertEqual(committed(), before)

    def read_audit(self, start, until, *, worker="dot", limit=100, cursor=None, now=None):
        with self.store.transaction(read_only=True) as db:
            return read_audit_in(db, worker, (start, until), limit, cursor, self.now if now is None else now)

    def test_access_history_keeps_a_hard_row_bound_and_admits_what_it_dropped(self):
        def append(count, at, worker="dot"):
            with self.store.transaction() as db:
                append_events_in(db, at, [AuditInput("worker_resumed", worker)] * count)

        self.now = 20_000
        append(9_999, 10_005)
        append(1, 10_001)
        self.assertTrue(self.read_audit(10_001, 10_002)["coverage"]["complete"])
        # The oldest rows go by position. A clock that ran backwards cannot protect them.
        append(3, 10_000, "other")
        self.assertEqual(len(self.access_history()), 10_000)
        report = self.read_audit(10_001, 10_006)
        self.assertEqual(report["coverage"]["reasons"], ["row_loss"])
        self.assertTrue(self.read_audit(10_006, 10_007)["coverage"]["complete"])

        writers = [_Store(self.database, mode="hub", key_source=self.key, clock=self.clock) for _ in range(2)]
        barrier = threading.Barrier(2)

        def write(store):
            barrier.wait(timeout=5)
            for _ in range(20):
                with store.transaction() as db:
                    append_events_in(db, 10_010, [AuditInput("worker_resumed", "dot")] * 3)

        threads = [threading.Thread(target=write, args=(store,)) for store in writers]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(timeout=30)
        rows = self.access_history()
        self.assertEqual((len(rows), sum(row[0] == 10_010 for row in rows)), (10_000, 120))

    def test_access_history_age_limit_hides_at_once_and_erases_on_the_next_sweep(self):
        for at in range(10_000, 10_600):
            with self.store.transaction() as db:
                append_events_in(db, at, [AuditInput("worker_resumed", "dot"), AuditInput("worker_resumed", "other")])
        # Rows sharing one second page in the order they were written, without repeats.
        self.now = 10_600
        collected, cursor = [], None
        while True:
            page = self.read_audit(10_100, 10_110, limit=3, cursor=cursor)
            collected += page["events"]
            cursor = page["next_cursor"]
            if cursor is None:
                break
        self.assertEqual([event["at"] for event in collected], [format_utc(at) for at in range(10_100, 10_110)])
        self.assertEqual({event["worker"] for event in collected}, {"dot"})
        before = self.access_history()
        second = self.read_audit(10_100, 10_110, limit=3)["next_cursor"]

        self.now = 10_104 + AUDIT_AGE_SECONDS
        late = self.read_audit(10_100, 10_110)
        self.assertEqual([event["at"] for event in late["events"]], [format_utc(at) for at in range(10_105, 10_110)])
        self.assertEqual(late["coverage"]["reasons"], ["age_limit"])
        self.assertEqual(self.access_history(), before)
        self.assertEqual(self.read_audit(10_105, 10_110)["coverage"]["reasons"], [])
        with self.store.transaction() as db:
            self.assertEqual([prune_audit_age_in(db, self.now) for _ in range(2)], [210, 0])
        self.assertEqual([row[0] for row in self.access_history()[:2]], [10_105, 10_105])
        # The rows a cursor names can disappear. It then only skips what the reader already saw.
        self.assertEqual(self.read_audit(10_100, 10_110, cursor=second)["events"], late["events"])
        # A clock set back does not turn erased history into complete history.
        self.assertEqual(self.read_audit(10_104, 10_110, now=11_000)["coverage"]["reasons"], ["row_loss"])

        for start, until, now, expected in (
            (9_999, 10_001, 11_000, ["before_tracking", "row_loss"]),
            (10_200, 11_001, 11_000, None),
        ):
            with self.subTest(start=start):
                if expected is None:
                    with self.assertRaises(PublicBridgeError) as caught:
                        self.read_audit(start, until, now=now)
                    self.assertEqual(caught.exception.code, "INVALID_INCIDENT_WINDOW")
                else:
                    self.assertEqual(self.read_audit(start, until, now=now)["coverage"]["reasons"], expected)
        with self.store.transaction() as db:
            mark_restored_in(db)
        self.assertEqual(self.read_audit(10_300, 10_301)["coverage"]["reasons"], ["restored_history"])
        with self.assertRaises(PublicBridgeError):
            self.read_audit(10_100, 10_110, cursor=second)

    async def test_running_hub_erases_aged_history_and_waits_for_its_last_write(self):
        with self.store.transaction() as db:
            append_events_in(db, 10_000, [AuditInput("worker_resumed", "dot")] * 600)
        self.now = 10_000 + AUDIT_AGE_SECONDS
        started, release = threading.Event(), threading.Event()
        real_prune = runtime._prune_aged_audit

        def slow_prune(store, now):
            started.set()
            release.wait(timeout=10)
            return real_prune(store, now)

        with patch.object(runtime, "_AUDIT_SWEEP_INTERVAL", 0.01):
            async with runtime._audit_retention(self.store, self.clock):
                self.assertEqual(self.access_history(), [])
                with self.store.transaction() as db:
                    append_events_in(db, 10_000, [AuditInput("worker_resumed", "dot")] * 2)
                with patch.object(runtime, "_prune_aged_audit", slow_prune):
                    self.assertTrue(await asyncio.to_thread(started.wait, 10))
                    asyncio.get_running_loop().call_later(0.05, release.set)
            # Leaving the block had to wait for the write already under way.
        self.assertEqual(self.access_history(), [])

        # A failure is logged without its details and the service still starts.
        with patch.object(runtime, "_prune_aged_audit", side_effect=sqlite3.OperationalError("private path")), \
                self.assertLogs("babojubus.runtime", "WARNING") as logs:
            async with runtime._audit_retention(self.store, self.clock):
                pass
        self.assertEqual(logs.output, [
            "WARNING:babojubus.runtime:Access history cleanup failed; it will be retried.",
        ])

    async def test_cleanup_that_fails_during_shutdown_logs_only_the_fixed_warning(self):
        started, release, reported = threading.Event(), threading.Event(), []
        asyncio.get_running_loop().set_exception_handler(lambda _loop, context: reported.append(context))

        def failing_prune(_store, _now):
            started.set()
            release.wait(timeout=10)
            raise sqlite3.OperationalError("private path")

        with patch.object(runtime, "_prune_aged_audit", failing_prune), \
                self.assertLogs("babojubus.runtime", "WARNING") as logs:
            sweep = asyncio.create_task(runtime._sweep_aged_audit(self.store, self.clock))
            self.assertTrue(await asyncio.to_thread(started.wait, 10))
            sweep.cancel()
            asyncio.get_running_loop().call_later(0.05, release.set)
            with self.assertRaises(asyncio.CancelledError):
                await sweep
            del sweep
            gc.collect()
            self.assertEqual(reported, [])
        self.assertEqual(logs.output, [
            "WARNING:babojubus.runtime:Access history cleanup failed; it will be retried.",
        ])

    def test_live_cleanup_looks_for_aged_history_without_counting_it(self):
        with self.store.transaction() as db:
            append_events_in(db, 10_000, [AuditInput("worker_resumed", "dot")] * 300)
        connect, statements = self.store._connect, []

        def traced():
            db = connect()
            db.set_trace_callback(statements.append)
            return db

        with patch.object(self.store, "_connect", traced):
            removed = [runtime._prune_aged_audit(self.store, 10_000 + AUDIT_AGE_SECONDS) for _ in range(3)]
        self.assertEqual(removed, [256, 44, 0])
        self.assertEqual([sql for sql in statements if "COUNT(" in sql], [])

    def test_suspension_revokes_claims_and_keeps_the_owners_record(self):
        results = {
            "completed": COMPLETED_A,
            "unverified": Result(outcome="unverified", body="Partly checked."),
            "blocked": Result(outcome="blocked", body="No answer."),
        }
        finished = {}
        for name, result in results.items():
            finished[name] = self.claimed(self.a_queue, name)
            self.worker_queue.submit(
                "dot", finished[name]["task_id"], finished[name]["claim_token"], 1, result,
            )
        lapsed = self.claimed(self.a_queue, "lapsed")
        self.worker_queue.progress("dot", lapsed["task_id"], lapsed["claim_token"], "Just started.")
        self.now += 1000
        active = self.claimed(self.a_queue, "active")
        self.worker_queue.progress("dot", active["task_id"], active["claim_token"], "Half done.")
        other = self.claimed(self.b_queue, "other", "other")
        other_done = self.claimed(self.b_queue, "other-done", "other")
        other_receipt = self.worker_queue.submit(
            "other", other_done["task_id"], other_done["claim_token"], 1, COMPLETED_B,
        )
        self.now += 1000  # The first lease has now lapsed without anyone reaping it.
        answers = {name: self.a_queue.status(name)["tasks"] for name in results}

        self.assertTrue(self.set_suspended("dot", True))
        self.assertFalse(self.set_suspended("dot", True))
        before = self.state_snapshot()
        for label, claim, result in (
            ("active", active, COMPLETED_A), ("lapsed", lapsed, COMPLETED_A),
            *((name, finished[name], result) for name, result in results.items()),
        ):
            for operation, call in self.worker_calls("dot", claim, result).items():
                with self.subTest(claim=label, operation=operation):
                    with self.assertRaises(PublicBridgeError) as denied:
                        call()
                    self.assertEqual(denied.exception.code, "WORKER_SUSPENDED")
                    self.assertEqual(str(denied.exception), "Worker access is suspended.")
        self.assertEqual(self.state_snapshot(), before)
        inventory = inspect_hub_database(self.database, key_source=self.key, clock=self.clock)
        self.assertEqual(inventory["suspended_workers"], ["dot"])

        for name, claimed_at, progress in (("active", 11_000, "Half done."), ("lapsed", 10_000, "Just started.")):
            held = self.a_queue.status(name)["tasks"][0]
            self.assertEqual(
                (held["worker"], held["state"], held["revision"], held["claimed_at"], held["progress"],
                 held["lease_until"]),
                ("dot", "queued", 1, claimed_at, progress, None),
            )
        self.assertEqual({name: self.a_queue.status(name)["tasks"] for name in results}, answers)
        # The other Worker keeps its live claim and may still repeat its accepted result.
        self.assertEqual(self.worker_calls("other", other, COMPLETED_B)["get"]()["revision"], 1)
        self.assertEqual(
            self.worker_calls("other", other_done, COMPLETED_B)["submit"](), other_receipt,
        )

        before = self.state_snapshot()
        self.assertTrue(self.set_suspended("dot", False))
        self.assertFalse(self.set_suspended("dot", False))
        self.assertEqual(self.state_snapshot(), before)
        for label, claim, result in (
            ("active", active, COMPLETED_A), ("lapsed", lapsed, COMPLETED_A),
            *((name, finished[name], result) for name, result in results.items()),
        ):
            for operation in ("get", "read", "progress", "submit"):
                with self.subTest(stale=label, operation=operation):
                    with self.assertRaisesRegex(BridgeRejection, "claim is invalid"):
                        self.worker_calls("dot", claim, result)[operation]()
        self.assertEqual(self.state_snapshot(), before)

        fresh, = self.worker_queue.claim("dot", 1, active["batch_id"])
        self.assertEqual(fresh["task_id"], active["task_id"])
        self.assertNotEqual(fresh["claim_token"], active["claim_token"])
        # The earlier report belongs to the revoked claim, not to this one.
        self.assertIsNone(self.a_queue.status("active")["tasks"][0]["progress"])
        self.worker_queue.submit("dot", fresh["task_id"], fresh["claim_token"], 1, COMPLETED_A)
        self.assertEqual(self.a_queue.status("active")["tasks"][0]["result"]["body"], COMPLETED_A.body)

    def test_admitted_read_may_finish_but_the_next_one_is_denied(self):
        claim = self.claimed(self.a_queue, "reading")
        with closing(sqlite3.connect(self.database)) as db:
            db.execute("PRAGMA journal_mode = WAL")  # Lets the suspension commit during the read.
        suspended = []

        def suspend_after_admission():
            if not suspended:
                suspended.append(self.set_suspended("dot", True))
            return self.now

        reader = Queue(self.store, 1800, clock=suspend_after_admission)
        call = ("dot", claim["task_id"], claim["claim_token"], 1, "main.py", 0, 100)
        self.assertEqual(reader.read_artifact(*call)["content"], INDEXED.artifacts["main.py"])
        self.assertEqual(suspended, [True])
        with self.assertRaisesRegex(PublicBridgeError, "suspended"):
            reader.read_artifact(*call)

    def test_suspension_settles_every_open_notice_by_its_strongest_attempt(self):
        accepted, failed = "MCP event acknowledged (HTTP 202).", "MCP event rejected (HTTP 503)."
        created, empty = "MCP event acknowledged (HTTP 201).", "MCP event acknowledged (HTTP 204)."
        silent = "Notification suppressed by channel=none."
        off, unsure = HELD_NOTICE, HELD_ATTEMPT
        # Each case is the stored notice, its attempts, and both as they must read afterwards.
        cases = {
            "pending": (("pending", None), [], ("disabled", off), []),
            "claimed": (("sending", None), [], ("disabled", off), []),
            "in-flight": (("sending", None), [("sending", None)], ("uncertain", unsure), [("uncertain", unsure)]),
            "fan-out": (
                ("sending", None), [("accepted", accepted), ("sending", None)],
                ("accepted", accepted), [("accepted", accepted), ("uncertain", unsure)],
            ),
            # A settled notice stays as it is, but its open attempt may still have been sent.
            "settled-with-open-attempt": (
                ("accepted", accepted), [("accepted", accepted), ("sending", None)],
                ("accepted", accepted), [("accepted", accepted), ("uncertain", unsure)],
            ),
            "retrying": (("sending", None), [("failed", failed)], ("failed", failed), [("failed", failed)]),
            "unacknowledged": (
                ("sending", None), [("uncertain", "OSError"), ("failed", failed)],
                ("uncertain", unsure), [("uncertain", "OSError"), ("failed", failed)],
            ),
            "settled": (("failed", failed), [("failed", failed)], ("failed", failed), [("failed", failed)]),
            "equal-accepted-latest-sequence": (
                ("sending", None), [("accepted", created), ("accepted", empty), ("failed", failed)],
                ("accepted", empty), [("accepted", created), ("accepted", empty), ("failed", failed)],
            ),
            # Stored evidence may hold a disabled attempt, which never settles a notice.
            "disabled-only": (("sending", None), [("disabled", silent)], ("disabled", off), [("disabled", silent)]),
            "failed-beats-unranked": (
                ("sending", None), [("failed", failed), ("disabled", silent)],
                ("failed", failed), [("failed", failed), ("disabled", silent)],
            ),
        }
        ids = {}
        for name, (notice, attempts, _, _) in cases.items():
            for worker in ("dot", "other"):
                ids[name, worker] = notice_id = self.a_queue.enqueue(f"{name}-{worker}", worker, [TASK], "events")
                self.store_notice(notice_id, notice, attempts)
        self.set_suspended("dot", True)
        with closing(sqlite3.connect(self.database)) as db:
            for (name, worker), notice_id in ids.items():
                with self.subTest(name=name, worker=worker):
                    notice, attempts, held_notice, held_attempts = cases[name]
                    if worker == "dot":
                        notice, attempts = held_notice, held_attempts
                    self.assertEqual(
                        db.execute("SELECT state, detail FROM notifications WHERE id = ?", (notice_id,)).fetchone(),
                        notice,
                    )
                    self.assertEqual(db.execute(
                        "SELECT state, detail FROM deliveries WHERE notification = ? ORDER BY sequence", (notice_id,),
                    ).fetchall(), attempts)
        inspect_hub_database(self.database, key_source=self.key, clock=self.clock)

    @unittest.skipUnless(os.name == "posix", "Hub start requires POSIX flock")
    async def test_hub_start_settles_interrupted_notices_once_and_sends_only_the_pending_one(self):
        await self.subscribe("dot")
        await self.subscribe("other")
        accepted, failed = "MCP event acknowledged (HTTP 202).", "MCP event rejected (HTTP 503)."
        silent, unsure = "Notification suppressed by channel=none.", NOT_CONFIRMED
        old, new = self.now, self.now + 60
        # Each case is the stored notice, its attempts, and both with their times as they must read afterwards.
        cases = {
            "claimed": (("sending", None), [], ["failed", unsure, new], []),
            "in-flight": (
                ("sending", None), [("sending", None)], ["uncertain", unsure, new], [("uncertain", unsure, new)],
            ),
            "fan-out": (
                ("sending", None), [("accepted", accepted), ("sending", None)],
                ["accepted", accepted, new], [("accepted", accepted, 8), ("uncertain", unsure, new)],
            ),
            "unacknowledged": (
                ("sending", None), [("uncertain", "OSError"), ("failed", failed)],
                ["uncertain", unsure, new], [("uncertain", "OSError", 8), ("failed", failed, 7)],
            ),
            "retrying": (("sending", None), [("failed", failed)], ["failed", failed, new], [("failed", failed, 8)]),
            "settled-with-open-attempt": (
                ("accepted", accepted), [("accepted", accepted), ("sending", None)],
                ["accepted", accepted, old], [("accepted", accepted, 8), ("uncertain", unsure, new)],
            ),
            "settled": (("failed", failed), [("failed", failed)], ["failed", failed, old], [("failed", failed, 8)]),
            "suppressed": (("disabled", silent), [], ["disabled", silent, old], []),
            "unresolved": (
                ("uncertain", "OSError"), [("uncertain", "OSError")],
                ["uncertain", "OSError", old], [("uncertain", "OSError", 8)],
            ),
        }
        expected = {}
        for name, (notice, attempts, settled, settled_attempts) in cases.items():
            for worker in ("dot", "other"):
                notice_id = self.a_queue.enqueue(f"{name}-{worker}", worker, [TASK], "events")
                self.store_notice(notice_id, notice, attempts)
                expected[notice_id] = (settled, settled_attempts)
        # The drain goes by age, so it has passed all the others when this one is sent.
        pending = self.a_queue.enqueue("pending", "dot", [TASK], "events")
        expected[pending] = (["accepted", accepted, new], [("accepted", accepted, new)])
        ref = self.a_queue.status("pending")["tasks"][0]["task_id"].rsplit(":", 1)[0]

        self.now = new
        await asyncio.to_thread(self.start_hub, until=lambda notices: notices[pending][0][0] == "accepted")
        self.assertEqual(self.stored_notices(), expected)
        self.assertEqual(self.notice_batches(), [ref])
        inspect_hub_database(self.database, key_source=self.key, clock=self.clock)

        self.now += 60
        await asyncio.to_thread(self.start_hub, until=lambda _: True)
        self.assertEqual(self.stored_notices(), expected)
        self.assertEqual(self.notice_batches(), [ref])

    @unittest.skipUnless(os.name == "posix", "Hub start requires POSIX flock")
    def test_settling_a_notice_of_expired_work_keeps_only_unresolved_evidence(self):
        accepted = "MCP event acknowledged (HTTP 202)."
        cases = {
            "claimed": [], "acknowledged": [("accepted", accepted)], "in-flight": [("sending", None)],
            "fan-out": [("accepted", accepted), ("sending", None)],
        }
        ids = {}
        for worker in ("dot", "other"):
            for name, attempts in cases.items():
                batch = f"{name}-{worker}"
                self.finished(self.a_queue, batch, at=10_000, worker=worker)
                ids[name, worker] = notice_id = self.a_queue.status(batch)["notifications"][0]["id"]
                self.store_notice(notice_id, ("sending", None), attempts)
            # Only one task of this batch expires. Its own notice goes, but not the one for the batch.
            batch = f"partial-{worker}"
            ids["batch", worker] = self.a_queue.enqueue(batch, worker, [INDEXED, TASK], "events")
            claim, = self.worker_queue.claim(worker, 1)
            ids["task", worker], = self.a_queue.change(claim["task_id"], "edit-" + worker, "instruction", "Look again.")
            for name in ("batch", "task"):
                self.store_notice(ids[name, worker], ("sending", None), [])
            self.worker_queue.submit(worker, claim["task_id"], claim["claim_token"], 2, COMPLETED_A)
        self.finished(self.a_queue, "left-behind", at=10_000, worker="other")
        left_behind = self.a_queue.status("left-behind")["notifications"][0]["id"]
        self.store_notice(left_behind, ("sending", None), [])
        self.now += self.store.completed_retention
        self.assertEqual(self.store.prune_completed(self.now, limit=100), 11)
        # Earlier releases settled such a notice and then kept it.
        self.store_notice(left_behind, ("disabled", HELD_NOTICE), [])
        before = self.stored_notices()
        self.assertEqual(set(before), {*ids.values(), left_behind})

        def kept(worker, detail, unsent):
            at = self.now
            return {
                ids["in-flight", worker]: (["uncertain", detail, at], [("uncertain", detail, at)]),
                ids["fan-out", worker]: (
                    ["accepted", accepted, at], [("accepted", accepted, 8), ("uncertain", detail, at)],
                ),
                ids["batch", worker]: ([*unsent, at], []),
            }

        self.set_suspended("dot", True)
        suspended = kept("dot", HELD_ATTEMPT, ("disabled", HELD_NOTICE))
        others = {left_behind, *(notice_id for (_, worker), notice_id in ids.items() if worker == "other")}
        self.assertEqual(self.stored_notices(), {**suspended, **{key: before[key] for key in others}})

        self.now += 60
        self.start_hub(until=lambda _: True)
        self.assertEqual(
            self.stored_notices(), {**suspended, **kept("other", NOT_CONFIRMED, ("failed", NOT_CONFIRMED))},
        )
        self.assertEqual(self.callback.calls, [])

    @unittest.skipUnless(os.name == "posix", "Hub start requires POSIX flock")
    async def test_interrupted_notice_blocks_the_reminder_only_while_its_outcome_is_unknown(self):
        await self.subscribe("dot")
        accepted = "MCP event acknowledged (HTTP 202)."
        refs = {}
        # The scan follows this order, so the first batch had its turn when the last one is reminded.
        for name, attempts in (
            ("unknown", [("accepted", accepted), ("sending", None)]), ("resolved", [("accepted", accepted)]),
        ):
            notice_id = self.a_queue.enqueue(name, "dot", [INDEXED, TASK], "events")
            refs[name] = self.a_queue.status(name)["tasks"][0]["task_id"].rsplit(":", 1)[0]
            claim, = self.worker_queue.claim("dot", 1, refs[name])
            self.worker_queue.submit("dot", claim["task_id"], claim["claim_token"], 1, COMPLETED_A)
            self.store_notice(notice_id, ("sending", None), attempts)
        await asyncio.to_thread(self.start_hub, until=lambda _: True)
        self.now += RESIDUAL_REMINDER_IDLE_SECONDS
        await asyncio.to_thread(
            self.start_hub, until=lambda notices: [state for (state, *_), _ in notices.values()] == ["accepted"] * 3,
        )
        self.assertEqual(self.notice_batches(), [refs["resolved"]])
        self.assertEqual(
            {name: [notice["kind"] for notice in self.a_queue.status(name)["notifications"]] for name in refs},
            {"unknown": ["new"], "resolved": ["new", "manual"]},
        )

    async def test_held_worker_gets_no_new_work_but_keeps_its_owners_existing_work(self):
        await self.subscribe("dot")
        await self.subscribe("other")
        for batch in ("active", "leaving"):
            await self.a.batch_send(batch, "dot", [TASK], channel="none")
        await self.a.batch_send("imported", "dot", [TASK], channel="events")
        with closing(sqlite3.connect(self.database)) as db, db:
            db.execute("DELETE FROM deliveries")
            db.execute("DELETE FROM notifications WHERE channel = 'events'")
        task = {name: self.a_queue.status(name)["tasks"][0]["task_id"] for name in ("active", "leaving")}
        arriving = self.claimed(self.a_queue, "arriving", "other")["task_id"]
        late = self.claimed(self.a_queue, "late", "other")
        self.worker_queue.progress("other", late["task_id"], late["claim_token"], "Half done.")
        foreign = self.claimed(self.b_queue, "foreign", "other")["task_id"]
        arrived = await self.a.reassign_task(arriving, "arrive", "dot")
        self.set_suspended("dot", True)
        self.callback.calls.clear()

        operations = {
            "imported": lambda: self.a.batch_send("imported", "dot", [TASK], channel="events"),
            "ring": lambda: self.a.ring_doorbell("active", "dot", "ring", channel="events"),
            "quiet-ring": lambda: self.a.ring_doorbell("active", "dot", "quiet-ring", channel="none"),
            "edit": lambda: self.a.add_instruction(task["active"], "edit", "Look again."),
            "leave": lambda: self.a.reassign_task(task["leaving"], "leave", "other"),
            "arrive": lambda: self.a.reassign_task(arriving, "arrive", "dot"),
        }
        before = self.state_snapshot()
        for name, refused_new, code in (
            ("submission", lambda: self.a.batch_send("new", "dot", [TASK], channel="events"), "WORKER_SUSPENDED"),
            ("reassignment", lambda: self.a.reassign_task(late["task_id"], "late", "dot"), "WORKER_SUSPENDED"),
            # A request that was refused before the hold keeps its reason.
            ("same-worker", lambda: self.a.reassign_task(task["active"], "stay", "dot"), "REQUEST_REJECTED"),
        ):
            with self.subTest(refused=name):
                with self.assertRaises(PublicBridgeError) as caught:
                    await refused_new()
                self.assertEqual(caught.exception.code, code)
                self.assertEqual(self.state_snapshot(), before)
        replies = {name: await operation() for name, operation in operations.items()}
        self.assertEqual(replies["arrive"], arrived)
        accepted = "MCP event acknowledged (HTTP 202)."
        receipts = {
            name: [reply["notification"]] if "notification" in reply else reply.get("notifications", [reply])
            for name, reply in replies.items()
        }
        self.assertEqual(
            {name: [(r["state"], r["detail"]) for r in items] for name, items in receipts.items()},
            {
                **dict.fromkeys(("imported", "ring", "quiet-ring", "edit"), [("disabled", HELD_NOTICE)]),
                "leave": [("accepted", accepted)],
                "arrive": [("accepted", accepted), ("accepted", accepted)],
            },
        )
        self.assertEqual([call[3]["data"]["kind"] for call in self.callback.calls], ["new_assignment"])
        # The Dispatcher adds the Worker to its receipt. Released clients accept the rest only in this shape.
        self.assertEqual(replies["imported"]["worker"], "dot")
        kinds = {"imported": "submit", "edit": "instruction", "leave": "reassign", "arrive": "reassign"}
        for name, reply in replies.items():
            wire = {key: value for key, value in reply.items() if (name, key) != ("imported", "worker")}
            self.assertEqual(
                call_work(lambda _operation, _body: wire, kinds.get(name, "ring"), {"batch_id": name}), wire,
            )

        status = self.a_queue.status("active")["tasks"][0]
        self.assertEqual((status["worker"], status["state"], status["revision"]), ("dot", "queued", 2))
        self.assertEqual(self.a_queue.status("arriving")["tasks"][0]["worker"], "dot")

        async def replay_everything():
            before, calls = self.state_snapshot(), len(self.callback.calls)
            for name, operation in operations.items():
                with self.subTest(replay=name):
                    self.assertEqual(await operation(), replies[name])
            for refused in (
                lambda: self.a.batch_send("imported", "dot", [changed_task("Different.")], channel="events"),
                lambda: self.a.ring_doorbell("active", "dot", "ring", channel="none"),
                lambda: self.a.add_instruction(task["active"], "edit", "Something else."),
                lambda: self.a.reassign_task(arriving, "arrive", "other"),
            ):
                with self.assertRaisesRegex(ValueError, "already used"):
                    await refused()
            for unknown in (
                lambda: self.a.batch_send("missing", "absent", [TASK], channel="none"),
                lambda: self.a.reassign_task(task["active"], "missing", "absent"),
            ):
                with self.assertRaisesRegex(ValueError, "Unknown worker"):
                    await unknown()
            for task_id in (foreign, "missing"):
                with self.assertRaisesRegex(ValueError, "Expected an active task"):
                    await self.a.reassign_task(task_id, "steal", "dot")
            self.assertEqual(self.state_snapshot(), before)
            self.assertEqual(len(self.callback.calls), calls)

        await replay_everything()
        self.set_suspended("dot", False)
        await replay_everything()
        # Only a new request made after recovery can notify the Worker.
        await self.subscribe("dot")
        ring = await self.a.ring_doorbell("active", "dot", "after-recovery", channel="events")
        self.assertEqual(ring["state"], "accepted")
        # The refused reassignment left its request ID unused.
        moved = await self.a.reassign_task(late["task_id"], "late", "dot")
        self.assertEqual([notice["state"] for notice in moved["notifications"]], ["accepted", "accepted"])
        self.assertEqual(self.a_queue.status("late")["tasks"][0]["worker"], "dot")

    async def test_suspension_stops_delivery_at_every_pause_point(self):
        """The first hook pauses one real delivery; the hold and any recovery happen inside it."""
        self.enterContext(patch.dict(os.environ, {PASSWORD_ENV: "fixture"}))
        self.config = Config(database=self.database, workers={
            "dot": {"dot_email": INBOX, "owner_email": SENDER}, "other": {},
        }, smtp={
            "host": "smtp.example.com", "port": 465, "implicit_tls": True,
            "password_env_by_sender": {"owner@example.com": PASSWORD_ENV},
        })
        never_sent = (("disabled", HELD_NOTICE), [], 0)
        in_flight = (("uncertain", HELD_ATTEMPT), [("uncertain", HELD_ATTEMPT)], 1)
        rejected = ("failed", "MCP event rejected (HTTP 503).")
        cases = (
            ("claimed", "events", never_sent), ("prepared", "events", never_sent),
            ("started", "events", in_flight), ("backoff", "events", (rejected, [rejected], 1)),
            ("prepared", "smtp", never_sent), ("started", "smtp", in_flight),
        )
        for point, channel, (final, attempts, sends) in cases:
            for recovered in (False, True):
                with self.subTest(point=point, channel=channel, recovered=recovered):
                    self.set_suspended("dot", False)
                    await self.subscribe("dot")
                    paused = []

                    def suspend(at):
                        if at != point or paused:
                            return
                        paused.append(at)
                        self.set_suspended("dot", True)
                        if recovered:
                            # A fresh subscription to the same URL must not revive the old notice.
                            self.set_suspended("dot", False)
                            fresh = EventSubscriptions(self.store, clock=self.clock, callback=ScriptedCallback())
                            asyncio.run(fresh.subscribe("dot", url=URL, secret=signing_secret()))

                    def respond(*_):
                        suspend("started")
                        return (503 if point == "backoff" else 202), b""

                    async def back_off(_seconds):
                        await asyncio.to_thread(suspend, "backoff")

                    class Factory(ScriptedSMTPFactory):
                        def send_message(self, *args, **kwargs):
                            super().send_message(*args, **kwargs)
                            suspend("started")

                    active_ids, begin = EventSubscriptions._active_ids, Delivery._begin_attempt

                    def before_first_attempt(*args):
                        suspend("claimed")
                        return active_ids(*args)

                    def before_admission(*args):
                        suspend("prepared")
                        return begin(*args)

                    callback, factory = ScriptedCallback(delivery=respond), Factory()
                    dispatcher = self.open_dispatcher(self.a_queue, events=EventSubscriptions(
                        self.store, clock=self.clock, callback=callback, sleeper=back_off,
                    ), smtp_factory=factory)
                    batch = f"{point}-{channel}-{recovered}"
                    with (
                        patch.object(EventSubscriptions, "_active_ids", before_first_attempt)
                        if point == "claimed" else nullcontext(),
                        patch.object(Delivery, "_begin_attempt", before_admission)
                        if point == "prepared" else nullcontext(),
                    ):
                        sent = await dispatcher.batch_send(batch, "dot", [TASK], channel=channel)
                    receipt = sent["notification"]
                    self.assertEqual(paused, [point])
                    self.assertEqual((receipt["state"], receipt["detail"]), final)
                    notice, = self.a_queue.status(batch)["notifications"]
                    self.assertEqual((notice["state"], notice["detail"]), final)
                    self.assertEqual([(a["state"], a["detail"]) for a in notice["attempts"]], attempts)

                    def sent_count():
                        return len(callback.calls) + sum(op == "send_message" for op, *_ in factory.calls)

                    self.assertEqual(sent_count(), sends)
                    self.assertEqual(await dispatcher.doorbell.deliver(receipt["id"]), receipt)
                    self.assertEqual(sent_count(), sends)
                    if recovered:
                        callback.delivery = None
                        ring = await dispatcher.ring_doorbell(batch, "dot", f"ring-{batch}", channel=channel)
                        self.assertEqual(ring["state"], "accepted")
                        self.assertEqual(sent_count(), sends + 1)
        # Another Worker's delivery is untouched by all of that.
        self.set_suspended("dot", True)
        await self.subscribe("other")
        other = await self.b.batch_send("other", "other", [TASK], channel="events")
        self.assertEqual(other["notification"]["state"], "accepted")

    async def test_suspension_keeps_an_accepted_sibling_and_marks_the_other_uncertain(self):
        slow = URL + "/slow"
        await self.subscribe()
        await self.events.subscribe("dot", url=slow, secret=signing_secret())
        self.callback.calls.clear()
        entered, release = threading.Event(), threading.Event()

        def respond(url, *_):
            if url == slow:
                entered.set()
                release.wait()
            return 202, b""

        def sibling_accepted():
            notice, = self.a_queue.status("fan-out")["notifications"]
            return "accepted" in [attempt["state"] for attempt in notice["attempts"]]

        self.callback.delivery = respond
        sending = asyncio.create_task(self.a.batch_send("fan-out", "dot", [TASK], channel="events"))
        try:
            await wait_until(entered.is_set, description="the slow callback")
            await wait_until(sibling_accepted, description="the sibling's committed accepted attempt")
            self.set_suspended("dot", True)
        finally:
            release.set()
            sent = await sending
        self.assertEqual(sent["notification"]["state"], "accepted")
        notice, = self.a_queue.status("fan-out")["notifications"]
        self.assertEqual(notice["state"], "accepted")
        self.assertCountEqual([a["state"] for a in notice["attempts"]], ["accepted", "uncertain"])
        self.assertEqual(len(self.callback.calls), 2)

    async def test_generated_ref_collision_allocates_fresh_ref_and_notice_formatting(self):
        with patch("babojubus.queue._hub_replay._new_hub_ref", side_effect=["batch-collision", "batch-collision", "batch-fresh"]):
            first = await self.a.batch_send("first", "dot", [changed_task("First")], channel="none")
            second = await self.a.batch_send("second", "dot", [changed_task("Second")], channel="none")
            with self.assertRaisesRegex(ValueError, "different submission"):
                await self.a.batch_send("first", "dot", [changed_task("Changed")], channel="none")
        self.assertEqual(first["batch_id"], "first")
        self.assertEqual(second["batch_id"], "second")
        self.assertEqual(self.a.batch_status("first")["tasks"][0]["task_id"], "batch-collision:1")
        self.assertEqual(self.a.batch_status("second")["tasks"][0]["task_id"], "batch-fresh:1")

        self.enterContext(patch.dict(os.environ, {PASSWORD_ENV: "fixture"}))
        config = Config(
            database=self.database,
            workers={"dot": {"dot_email": INBOX, "owner_email": SENDER}},
            smtp={"host": "smtp.example.com", "password_env_by_sender": {SENDER: PASSWORD_ENV}},
        )
        factory = ScriptedSMTPFactory()
        callback = ScriptedCallback()
        doorbell = Doorbell(
            self.store, config, clock=self.clock,
            events=EventSubscriptions(self.store, clock=self.clock, callback=callback),
            smtp_factory=factory,
        )
        dispatcher = Dispatcher(self.a_queue, config, doorbell=doorbell)
        sent = await dispatcher.batch_send("unmistakable-local", "dot", [TASK], channel="smtp")
        self.assertEqual(sent["notification"]["state"], "accepted")
        ref = dispatcher.batch_status("unmistakable-local")["tasks"][0]["task_id"].rsplit(":", 1)[0]
        message = factory.message.as_string()
        self.assertIn(f"({ref})", message)
        self.assertIn(f"Batch ID: {ref}", message)
        self.assertNotIn("unmistakable-local", message)

    def table_counts(self):
        with closing(sqlite3.connect(self.database)) as db:
            return {
                table: db.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0]
                for table in ("batches", "dispatcher_batches", "tasks", "changes", "notifications", "deliveries")
            }

    def state_snapshot(self):
        with closing(sqlite3.connect(self.database)) as db:
            return {
                table: db.execute(f"SELECT * FROM {table} ORDER BY rowid").fetchall()
                for table in ("batches", "dispatcher_batches", "tasks", "changes", "notifications", "deliveries")
            }


if __name__ == "__main__":
    unittest.main()
