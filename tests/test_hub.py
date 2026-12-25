import asyncio
import os
import shutil
import sqlite3
import tempfile
import threading
import unittest
from contextlib import closing, nullcontext
from pathlib import Path
from unittest.mock import patch

from babojubus.storage._storage import HUB_STORAGE_APPLICATION_ID, HUB_STORAGE_VERSION, STORAGE_APPLICATION_ID, _Store
from babojubus.core.config import Config
from babojubus.dispatch.dispatcher import Dispatcher
from babojubus.notify.doorbell import Doorbell
from babojubus.core.errors import BridgeRejection, PublicBridgeError
from babojubus.hub._hub_nodes import HubNodes
from babojubus.hub.mcp_events import EventSubscriptions
from babojubus.queue.queue import HubQueue, Queue
from babojubus.core._batch_admission import admit_batch
from babojubus.core._task_outcome import Result
from babojubus.core.task_snapshot import Task
from babojubus.hub.server import worker_server
from test_bridge import OTHER, TOKEN, sdk_http_client
from test_doorbell import INBOX, PASSWORD_ENV, SENDER, TASK, ScriptedSMTPFactory
from test_mcp_events import URL, ScriptedCallback, signing_secret


COMPLETED_A = Result(
    outcome="completed", body="Node A findings.", model=TASK.model, effort=TASK.effort, run_reference="run-a",
)
COMPLETED_B = Result(
    outcome="completed", body="Node B findings.", model=TASK.model, effort=TASK.effort, run_reference="run-b",
)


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
        self.a_queue = HubQueue(self.store, 1800, "node-a", clock=self.clock)
        self.b_queue = HubQueue(self.store, 1800, "node-b", clock=self.clock)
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
        reopened_a = HubQueue(reopened_store, 1800, "node-a", clock=self.clock)
        reopened_b = HubQueue(reopened_store, 1800, "node-b", clock=self.clock)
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
                with self.assertRaises(BridgeRejection) as caught:
                    await self.b.ring_doorbell(batch, "dot", request_id, channel="none")
                ring_errors.append((type(caught.exception), str(caught.exception)))
            self.assertEqual(self.state_snapshot(), before_state)
        self.assertEqual(len(set(ring_errors)), 1)
        # The owner's persisted reminder receipt still replays without side effects.
        self.assertEqual(
            await self.b.ring_doorbell("only-b", "dot", "used-ring", channel="none"), reminder_b,
        )
        self.assertEqual(self.state_snapshot(), before_state)

        change_errors = []
        for task_id in (task_a, "missing-task"):
            for operation in ("instruction", "reassign"):
                with self.assertRaises(BridgeRejection) as caught:
                    if operation == "instruction":
                        await self.b.add_instruction(task_id, "used", "B update.")
                    else:
                        await self.b.reassign_task(task_id, "used", "other")
                change_errors.append((type(caught.exception), str(caught.exception)))
        self.assertEqual(len(set(change_errors)), 1)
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

        first = HubQueue(self.database, 1800, "node-a", clock=self.clock, key_source=self.key)
        second = HubQueue(self.database, 1800, "node-a", clock=self.clock, key_source=self.key)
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
        with closing(sqlite3.connect(self.database)) as db, db:
            for table in (
                "hub_node_credentials", "hub_node_invites", "hub_nodes", "hub_worker_suspensions",
            ):
                db.execute(f"DROP TABLE {table}")
            db.execute("PRAGMA user_version = 2")
        migrated = _Store(self.database, mode="hub", key_source=self.key, clock=self.clock)
        self.assertEqual(migrated.store_id, store_id)
        self.assertEqual(
            HubQueue(migrated, 1800, "node-a", clock=self.clock).status("kept")["tasks"][0]["state"],
            "queued",
        )
        with closing(sqlite3.connect(self.database)) as db:
            self.assertEqual(db.execute("PRAGMA user_version").fetchone()[0], HUB_STORAGE_VERSION)
            self.assertEqual(db.execute("SELECT store_id FROM hub_format").fetchone()[0], store_id)
            self.assertEqual(db.execute("SELECT COUNT(*) FROM hub_nodes").fetchone()[0], 0)
            self.assertEqual(db.execute("SELECT COUNT(*) FROM hub_worker_suspensions").fetchone()[0], 0)

    def make_v3_database(self, name: str) -> str:
        """Copy the fixture Hub to the exact version 3 shape, which only lacks the newest table."""
        path = str(self.root / name)
        shutil.copy2(self.database, path)
        with closing(sqlite3.connect(path)) as db, db:
            db.execute("DROP TABLE hub_worker_suspensions")
            db.execute("PRAGMA user_version = 3")
        return path

    def test_hub_v3_upgrade_preserves_sealed_work_and_node_credentials(self):
        origin = "https://hub.example.test"
        nodes = HubNodes(self.store, origin=origin, clock=self.clock)
        enrolled = nodes.redeem(nodes.issue_invite(ttl=3600).invitation)
        queue = HubQueue(self.store, 1800, enrolled.node_id, clock=self.clock)
        notice = queue.enqueue("kept", "dot", [TASK], "none")
        claim, = self.worker_queue.claim("dot", 1)
        self.worker_queue.submit("dot", claim["task_id"], claim["claim_token"], 1, COMPLETED_A)
        expected = queue.status("kept")

        migrated = _Store(
            self.make_v3_database("v3.sqlite"), mode="hub", key_source=self.key, clock=self.clock,
        )
        self.assertEqual(migrated.store_id, self.store.store_id)
        principal = HubNodes(migrated, origin=origin, clock=self.clock).authenticate(enrolled.credential)
        self.assertEqual(principal.node_id, enrolled.node_id)
        reopened = HubQueue(migrated, 1800, enrolled.node_id, clock=self.clock)
        self.assertEqual(reopened.status("kept"), expected)
        self.assertEqual(reopened.enqueue("kept", "dot", [TASK], "none"), notice)
        with closing(sqlite3.connect(migrated.database)) as db:
            self.assertEqual(db.execute("PRAGMA user_version").fetchone()[0], HUB_STORAGE_VERSION)

    def test_refused_hub_upgrade_leaves_the_older_database_unchanged(self):
        self.a_queue.enqueue("kept", "dot", [TASK], "none")

        def corrupt_payload(db):
            db.execute("UPDATE tasks SET payload = substr(payload, 1, length(payload) - 3) || 'AAA'")

        def relabel_current(db):
            db.execute("CREATE TABLE hub_worker_suspensions (worker TEXT NOT NULL PRIMARY KEY)")

        cases = {
            "corrupt": (corrupt_payload, self.key, None),
            "relabelled": (relabel_current, self.key, None),
            "future": (lambda db: db.execute("PRAGMA user_version = 5"), self.key, None),
            "wrong-key": (lambda db: None, bytes(32), None),
            # The new table is created before this check fails, so nothing may be committed.
            "wrong-ddl": (
                lambda db: None, self.key,
                "CREATE TABLE IF NOT EXISTS hub_worker_suspensions (worker TEXT PRIMARY KEY)",
            ),
        }
        for label, (damage, key, statement) in cases.items():
            with self.subTest(label=label):
                path = self.make_v3_database(f"{label}.sqlite")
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
