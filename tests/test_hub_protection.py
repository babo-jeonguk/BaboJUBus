import asyncio
import logging
import shutil
import sqlite3
import tempfile
import unittest
from contextlib import closing
from pathlib import Path

from babojubus.core._delivery import Notice, Outcome
from babojubus.storage._hub_storage import HubStorageError, generate_hub_key
from babojubus.core._retention_policy import DEFAULT_COMPLETED_RETENTION, DISABLED_COMPLETED_RETENTION
from babojubus.storage._storage import HUB_STORAGE_APPLICATION_ID, STORAGE_APPLICATION_ID, _Store, open_hub
from babojubus.core.config import Config
from babojubus.dispatch.dispatcher import Dispatcher
from babojubus.notify.doorbell import Doorbell
from babojubus.core.errors import BridgeRejection, PublicBridgeError
from babojubus.hub.mcp_events import EventSubscriptions
from babojubus.queue.queue import HubQueue, Queue
from babojubus.core._task_outcome import Result
from test_doorbell import TASK
from test_mcp_events import URL, ScriptedCallback, signing_secret


INSTRUCTION_MARKER = "INSTRUCTION-MARKER-9f2a"
ARTIFACT_MARKER = "ARTIFACT-MARKER-71bc"
PROJECT_MARKER = "PROJECT-MARKER-55de"
UPDATE_MARKER = "UPDATE-MARKER-6c40"
PROGRESS_MARKER = "PROGRESS-MARKER-8e11"
RESULT_MARKER = "RESULT-MARKER-a307"
URL_MARKER = "https://receiver.example.com/hook?id=URL-MARKER-4d99"
SECRET_BYTES = b"SECRET-MARKER-0e7c-0123456789abcdef"
SECRET = signing_secret(SECRET_BYTES)
SECRET_MARKER = "SECRET-MARKER-0e7c"
OTHER_SECRET_BYTES = b"ROTATE-MARKER-5a5a-0123456789abcdef"
OTHER_SECRET = signing_secret(OTHER_SECRET_BYTES)


def marked_task(instruction=INSTRUCTION_MARKER):
    return TASK.model_copy(update={
        "project": PROJECT_MARKER,
        "instruction": instruction,
        "artifacts": {"main.py": ARTIFACT_MARKER + "\n"},
    })


def completed(body=RESULT_MARKER):
    return Result(
        outcome="completed", body=body, model=TASK.model, effort=TASK.effort,
        run_reference="run-1",
    )


class HubProtectionTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.database = str(self.root / "hub.sqlite")
        self.key_path = self.root / "separate" / "hub.key"
        generate_hub_key(self.key_path)
        self.now = 10_000
        self.clock = lambda: self.now
        self.callback = ScriptedCallback()
        self.store = open_hub(
            self.database, key_source=self.key_path,
            completed_retention=DISABLED_COMPLETED_RETENTION, clock=self.clock,
        )
        self.config = Config(database=self.database, workers={"dot": {}, "other": {}})

    def open_parts(self, store=None, *, key_source=None, retention=None):
        if store is None:
            store = open_hub(
                self.database,
                key_source=self.key_path if key_source is None else key_source,
                completed_retention=DISABLED_COMPLETED_RETENTION if retention is None else retention,
                clock=self.clock,
            )
        events = EventSubscriptions(store, clock=self.clock, callback=self.callback)
        doorbell = Doorbell(store, self.config, clock=self.clock, events=events)
        qa = HubQueue(store, 1800, "node-a", clock=self.clock)
        qb = HubQueue(store, 1800, "node-b", clock=self.clock)
        worker = Queue(store, 1800, clock=self.clock)
        return events, Dispatcher(qa, self.config, doorbell=doorbell), Dispatcher(qb, self.config, doorbell=doorbell), worker

    def file_blobs(self):
        return [
            (str(path), path.read_bytes())
            for path in self.root.rglob("*")
            if path.is_file() and path != self.key_path
        ]

    def assert_marker_absent(self, marker):
        needle = marker.encode() if isinstance(marker, str) else marker
        for name, data in self.file_blobs():
            self.assertNotIn(needle, data, f"marker leaked into {name}")

    async def send_prepared(self, prepared):
        return await asyncio.to_thread(prepared.post)

    async def test_live_sqlite_sidecars_and_repeated_progress(self):
        _, dispatcher, _, worker = self.open_parts(self.store)
        with closing(sqlite3.connect(self.database)) as observer:
            self.assertEqual(observer.execute("PRAGMA journal_mode=WAL").fetchone()[0], "wal")
            await dispatcher.batch_send("live", "dot", [marked_task()], channel="none")
            claim, = worker.claim("dot", 1)
            nonces = set()
            for _ in range(2):
                worker.progress("dot", claim["task_id"], claim["claim_token"], PROGRESS_MARKER)
                envelope, = observer.execute("SELECT progress FROM tasks").fetchone()
                nonces.add(envelope.rsplit(".", 1)[0])
            self.assertEqual(len(nonces), 2)
            self.assertGreater(Path(self.database + "-wal").stat().st_size, 0)
            for marker in (INSTRUCTION_MARKER, ARTIFACT_MARKER, claim["claim_token"], PROGRESS_MARKER):
                self.assert_marker_absent(marker)
            self.assertEqual(observer.execute("PRAGMA journal_mode=DELETE").fetchone()[0], "delete")
            observer.execute("UPDATE tasks SET revision = revision + 1")
            self.assertGreater(Path(self.database + "-journal").stat().st_size, 0)
            for marker in (INSTRUCTION_MARKER, ARTIFACT_MARKER, claim["claim_token"], PROGRESS_MARKER):
                self.assert_marker_absent(marker)
            observer.rollback()

    async def test_no_implicit_hub_key(self):
        fresh = self.root / "missing.sqlite"
        for path in (fresh, Path(self.database)):
            with self.assertRaisesRegex(ValueError, "key"):
                open_hub(str(path))
        self.assertFalse(fresh.exists())
        self.assertFalse(Path(str(fresh) + ".key").exists())

    async def test_two_node_review_round_trip_restart_backup_and_marker_absence(self):
        events, disp_a, disp_b, worker = self.open_parts()
        await events.subscribe("dot", url=URL_MARKER, secret=SECRET)
        self.callback.calls.clear()

        sent_a = await disp_a.batch_send("shared", "dot", [marked_task()], channel="events")
        sent_b = await disp_b.batch_send("shared", "dot", [marked_task()], channel="events")
        self.assertNotEqual(sent_a["notification"]["id"], sent_b["notification"]["id"])
        ref_a = disp_a.batch_status("shared")["tasks"][0]["task_id"].rsplit(":", 1)[0]
        ref_b = disp_b.batch_status("shared")["tasks"][0]["task_id"].rsplit(":", 1)[0]
        self.assertNotEqual(ref_a, ref_b)
        claim_a, = worker.claim("dot", 1, ref_a)
        claim_b, = worker.claim("dot", 1, ref_b)
        token_a = claim_a["claim_token"]

        await disp_a.add_instruction(claim_a["task_id"], "update-a", UPDATE_MARKER)
        worker.progress("dot", claim_a["task_id"], token_a, PROGRESS_MARKER)
        worker.progress("dot", claim_a["task_id"], token_a, PROGRESS_MARKER)
        read_a = worker.get_task("dot", claim_a["task_id"], token_a)
        self.assertEqual(read_a["updates"], [{"revision": 2, "instruction": UPDATE_MARKER}])
        receipt_a = worker.submit(
            "dot", claim_a["task_id"], token_a, read_a["revision"], completed(),
        )
        read_b = worker.get_task("dot", claim_b["task_id"], claim_b["claim_token"])
        receipt_b = worker.submit(
            "dot", claim_b["task_id"], claim_b["claim_token"], read_b["revision"],
            completed("Node B result " + RESULT_MARKER),
        )
        self.assertEqual((receipt_a["state"], receipt_b["state"]), ("completed", "completed"))

        self.assertEqual(worker.submit(
            "dot", claim_a["task_id"], token_a, read_a["revision"], completed(),
        ), receipt_a)
        with self.assertRaisesRegex(BridgeRejection, "different result"):
            worker.submit(
                "dot", claim_a["task_id"], token_a, read_a["revision"],
                completed("different " + RESULT_MARKER),
            )
        with self.assertRaisesRegex(BridgeRejection, "claim is invalid"):
            worker.get_task("dot", claim_a["task_id"], "wrong-token")

        with closing(sqlite3.connect(self.database)) as db:
            self.assertIsNone(db.execute(
                "SELECT 1 FROM tasks WHERE payload LIKE ? OR result LIKE ? OR progress LIKE ? LIMIT 1",
                (f"%{INSTRUCTION_MARKER}%", f"%{RESULT_MARKER}%", f"%{PROGRESS_MARKER}%"),
            ).fetchone())
            self.assertIsNone(db.execute(
                "SELECT 1 FROM changes WHERE value LIKE ?", (f"%{UPDATE_MARKER}%",),
            ).fetchone())
            self.assertIsNone(db.execute(
                "SELECT 1 FROM event_subscriptions WHERE url LIKE ? OR secret LIKE ? LIMIT 1",
                (f"%{URL_MARKER}%", f"%{SECRET_MARKER}%"),
            ).fetchone())
            self.assertIsNone(db.execute(
                "SELECT 1 FROM tasks WHERE claim_token = ?", (token_a,),
            ).fetchone())
            self.assertIsNone(db.execute(
                "SELECT 1 FROM notifications WHERE detail LIKE ? OR event LIKE ?",
                (f"%{RESULT_MARKER}%", f"%{UPDATE_MARKER}%"),
            ).fetchone())
        for marker in (
            INSTRUCTION_MARKER, ARTIFACT_MARKER, PROJECT_MARKER, UPDATE_MARKER,
            PROGRESS_MARKER, RESULT_MARKER, URL_MARKER, SECRET_MARKER, token_a,
        ):
            self.assert_marker_absent(marker)

        backup = str(self.root / "backup.sqlite")
        with closing(sqlite3.connect(self.database)) as source, closing(sqlite3.connect(backup)) as target:
            source.backup(target)
        reopened_store = open_hub(
            backup, key_source=self.key_path,
            completed_retention=DISABLED_COMPLETED_RETENTION, clock=self.clock,
        )
        events2, disp_a2, disp_b2, worker2 = self.open_parts(reopened_store)
        await events2.subscribe("dot", url=URL_MARKER, secret=SECRET)
        self.callback.calls.clear()
        self.assertEqual(worker2.submit(
            "dot", claim_a["task_id"], token_a, read_a["revision"], completed(),
        ), receipt_a)
        self.assertEqual(disp_a2.batch_status("shared")["tasks"][0]["result"]["body"], RESULT_MARKER)
        self.assertEqual(disp_b2.batch_status("shared")["tasks"][0]["result"]["body"],
                         "Node B result " + RESULT_MARKER)
        with self.assertRaisesRegex(PublicBridgeError, "Unknown batch"):
            disp_b2.batch_status(ref_a)
        calls = len(self.callback.calls)
        replay = await disp_a2.batch_send("shared", "dot", [marked_task()], channel="events")
        self.assertEqual(replay, sent_a)
        self.assertEqual(len(self.callback.calls), calls)
        self.assert_marker_absent(RESULT_MARKER)

        wrong_key = generate_hub_key()
        before = Path(backup).read_bytes()
        for source in (wrong_key, self.root / "missing.key"):
            with self.subTest(source=source):
                with self.assertRaises(HubStorageError) as caught:
                    open_hub(backup, key_source=source,
                             completed_retention=DISABLED_COMPLETED_RETENTION, clock=self.clock)
                self.assertNotIn(RESULT_MARKER, str(caught.exception))
                self.assertIsNone(caught.exception.__cause__)
                self.assertEqual(Path(backup).read_bytes(), before)

        corrupt = str(self.root / "corrupt.sqlite")
        shutil.copy2(backup, corrupt)
        with closing(sqlite3.connect(corrupt)) as db, db:
            row = db.execute("SELECT id, result FROM tasks WHERE result IS NOT NULL LIMIT 1").fetchone()
            replacement = row[1][:-3] + ("AAA" if not row[1].endswith("AAA") else "BBB")
            db.execute("UPDATE tasks SET result = ? WHERE id = ?", (replacement, row[0]))
        corrupt_before = Path(corrupt).read_bytes()
        with self.assertRaises(HubStorageError) as caught:
            open_hub(corrupt, key_source=self.key_path,
                     completed_retention=DISABLED_COMPLETED_RETENTION, clock=self.clock)
        self.assertNotIn(RESULT_MARKER, str(caught.exception))
        self.assertEqual(Path(corrupt).read_bytes(), corrupt_before)

    async def test_keyed_subscription_rotation_and_ticket_verifiers(self):
        events, _, _, _ = self.open_parts()
        sub = await events.subscribe("dot", url=URL_MARKER, secret=SECRET)
        self.assert_marker_absent(SECRET_MARKER)
        self.assert_marker_absent(URL_MARKER)
        self.assert_marker_absent(SECRET_BYTES)
        await events.subscribe("dot", url=URL_MARKER, secret=SECRET)
        with closing(sqlite3.connect(self.database)) as db:
            secret_after_renewal = db.execute(
                "SELECT secret, previous_secret FROM event_subscriptions WHERE id = ?", (sub.id,),
            ).fetchone()
            self.assertIsNotNone(secret_after_renewal[0])
            self.assertIsNone(secret_after_renewal[1])
        rotated = await events.subscribe("dot", url=URL_MARKER, secret=OTHER_SECRET)
        self.assertEqual(rotated.id, sub.id)
        self.callback.calls.clear()
        self.callback.delivery = lambda *_: (204, b"")
        await events.deliver(Notice("n1", "dot", "batch", "new", None, self.now), send=self.send_prepared)
        self.assertEqual(self.callback.calls[-1][4], (OTHER_SECRET_BYTES, SECRET_BYTES))
        self.assert_marker_absent(OTHER_SECRET_BYTES)
        self.assert_marker_absent(SECRET_BYTES)
        self.now += 300
        self.callback.calls.clear()
        await events.deliver(Notice("n2", "dot", "batch", "new", None, self.now), send=self.send_prepared)
        self.assertEqual(self.callback.calls[-1][4], (OTHER_SECRET_BYTES,))
        events.unsubscribe("dot", url=URL_MARKER)
        self.assertIsNone(await events.deliver(
            Notice("n3", "dot", "batch", "new", None, self.now), send=self.send_prepared,
        ))
        reopened = open_hub(
            self.database, key_source=self.key_path,
            completed_retention=DISABLED_COMPLETED_RETENTION, clock=self.clock,
        )
        events2 = EventSubscriptions(reopened, clock=self.clock, callback=self.callback)
        again = await events2.subscribe("dot", url=URL_MARKER, secret=SECRET)
        self.assertEqual(again.id, sub.id)

    async def test_incomplete_rotation_refuses_reopen_without_writes(self):
        events, *_ = self.open_parts()
        await events.subscribe("dot", url=URL_MARKER, secret=SECRET)
        await events.subscribe("dot", url=URL_MARKER, secret=OTHER_SECRET)
        for field in ("previous_secret", "rotate_until"):
            with self.subTest(missing=field):
                broken = self.root / f"{field}.sqlite"
                shutil.copy2(self.database, broken)
                with closing(sqlite3.connect(broken)) as db, db:
                    db.execute(f"UPDATE event_subscriptions SET {field} = NULL")
                before = broken.read_bytes()
                with self.assertRaises(HubStorageError) as caught:
                    open_hub(str(broken), key_source=self.key_path)
                self.assertEqual(str(caught.exception), "Protected Hub record could not be authenticated.")
                self.assertEqual(broken.read_bytes(), before)

    async def test_rotation_persists_encrypted_across_restart_and_field_binding(self):
        events, disp, _, worker = self.open_parts()
        sub = await events.subscribe("dot", url=URL_MARKER, secret=SECRET)
        rotated = await events.subscribe("dot", url=URL_MARKER, secret=OTHER_SECRET)
        self.assertEqual(rotated.id, sub.id)
        self.callback.calls.clear()
        self.callback.delivery = lambda *_: (204, b"")
        reopened = open_hub(
            self.database, key_source=self.key_path,
            completed_retention=DISABLED_COMPLETED_RETENTION, clock=self.clock,
        )
        events2 = EventSubscriptions(reopened, clock=self.clock, callback=self.callback)
        await events2.deliver(Notice("r1", "dot", "batch", "new", None, self.now),
                              send=self.send_prepared)
        self.assertEqual(self.callback.calls[-1][4], (OTHER_SECRET_BYTES, SECRET_BYTES))
        self.now += 300
        self.callback.calls.clear()
        await events2.deliver(Notice("r2", "dot", "batch", "new", None, self.now),
                              send=self.send_prepared)
        self.assertEqual(self.callback.calls[-1][4], (OTHER_SECRET_BYTES,))

        # Swapping sealed fields across records or slots fails authentication with no write.
        with closing(sqlite3.connect(self.database)) as db:
            row = db.execute(
                "SELECT url, secret, previous_secret FROM event_subscriptions WHERE id = ?",
                (sub.id,),
            ).fetchone()
        swapped = str(self.root / "swapped.sqlite")
        shutil.copy2(self.database, swapped)
        with closing(sqlite3.connect(swapped)) as db, db:
            db.execute(
                "UPDATE event_subscriptions SET secret = previous_secret, previous_secret = ? WHERE id = ?",
                (row[1], sub.id),
            )
        before_swapped = Path(swapped).read_bytes()
        with self.assertRaises(HubStorageError) as caught:
            open_hub(swapped, key_source=self.key_path,
                     completed_retention=DISABLED_COMPLETED_RETENTION, clock=self.clock)
        self.assertNotIn(SECRET_MARKER, str(caught.exception))
        self.assertIsNone(caught.exception.__cause__)
        self.assertEqual(Path(swapped).read_bytes(), before_swapped)

    async def test_predecessor_plaintext_hub_refused_unchanged_and_standalone_keyless(self):
        for label, application, version in (("plain", HUB_STORAGE_APPLICATION_ID, 2), ("zero", 0, 0)):
            with self.subTest(label=label):
                path = str(self.root / f"predecessor-{label}.sqlite")
                with closing(sqlite3.connect(path)) as db, db:
                    db.executescript("""
                        CREATE TABLE batches (id TEXT PRIMARY KEY, submission_hash TEXT NOT NULL, created_at INTEGER NOT NULL);
                        CREATE TABLE tasks (id TEXT PRIMARY KEY, batch TEXT NOT NULL REFERENCES batches(id), worker TEXT NOT NULL,
                            payload TEXT NOT NULL, state TEXT NOT NULL DEFAULT 'queued', revision INTEGER NOT NULL DEFAULT 1,
                            claim_token TEXT, claimed_at INTEGER, lease_until INTEGER, progress TEXT, result TEXT);
                        CREATE TABLE changes (request_id TEXT PRIMARY KEY, task TEXT NOT NULL REFERENCES tasks(id), operation TEXT NOT NULL,
                            value TEXT NOT NULL, revision INTEGER NOT NULL, created_at INTEGER NOT NULL);
                        CREATE TABLE notifications (id TEXT PRIMARY KEY, event TEXT NOT NULL, batch TEXT NOT NULL REFERENCES batches(id),
                            worker TEXT NOT NULL, kind TEXT NOT NULL, channel TEXT NOT NULL, task TEXT REFERENCES tasks(id),
                            state TEXT NOT NULL DEFAULT 'pending', detail TEXT, updated_at INTEGER NOT NULL, UNIQUE(event, worker));
                        CREATE TABLE deliveries (notification TEXT NOT NULL REFERENCES notifications(id), sequence INTEGER NOT NULL,
                            transport TEXT NOT NULL, state TEXT NOT NULL, detail TEXT, updated_at INTEGER NOT NULL, PRIMARY KEY(notification, sequence));
                        CREATE TABLE event_subscriptions (id TEXT PRIMARY KEY, worker TEXT NOT NULL, url TEXT NOT NULL, secret BLOB NOT NULL,
                            verified_at INTEGER NOT NULL, expires_at INTEGER NOT NULL, previous_secret BLOB, rotate_until INTEGER);
                        CREATE TABLE event_verifications (ticket TEXT PRIMARY KEY, worker TEXT NOT NULL, subscription_id TEXT NOT NULL, created_at INTEGER NOT NULL);
                        CREATE TABLE dispatcher_batches (owner TEXT NOT NULL, local_id TEXT NOT NULL,
                            ref TEXT NOT NULL UNIQUE REFERENCES batches(id), PRIMARY KEY(owner, local_id));
                        INSERT INTO batches VALUES ('b', 'plain', 1);
                    """)
                    db.execute(f"PRAGMA user_version = {version}")
                    db.execute(f"PRAGMA application_id = {application}")
                before = Path(path).read_bytes()
                with self.assertRaises(ValueError) as caught:
                    open_hub(path, key_source=self.key_path,
                             completed_retention=DISABLED_COMPLETED_RETENTION, clock=self.clock)
                self.assertIn("plaintext", str(caught.exception).lower())
                self.assertEqual(Path(path).read_bytes(), before)
        standalone = str(self.root / "standalone.sqlite")
        store = _Store(standalone)
        self.assertFalse(store.is_hub)
        queue = Queue(store, 1800, clock=self.clock)
        queue.enqueue("standalone-batch", "dot", [marked_task("Standalone content")], "none")
        self.assertEqual(queue.status("standalone-batch")["batch_id"], "standalone-batch")
        with closing(sqlite3.connect(standalone)) as db:
            self.assertEqual(db.execute("PRAGMA application_id").fetchone()[0], STORAGE_APPLICATION_ID)

    async def test_retention_boundary_and_mixed_cleanup(self):
        self.store = open_hub(
            self.database, key_source=self.key_path, completed_retention=100, clock=self.clock,
        )
        events, disp_a, disp_b, worker = self.open_parts()
        await events.subscribe("dot", url=URL_MARKER, secret=SECRET)
        self.callback.calls.clear()
        await disp_a.batch_send(
            "mixed", "dot", [marked_task(), marked_task("Active sibling"), marked_task("Third")],
            channel="events",
        )
        mixed_tasks = disp_a.batch_status("mixed")["tasks"]
        ref = mixed_tasks[0]["task_id"].rsplit(":", 1)[0]
        claim, = worker.claim("dot", 1, ref)
        done_id = claim["task_id"]
        await disp_a.add_instruction(done_id, "retention-update", UPDATE_MARKER)
        view = worker.get_task("dot", done_id, claim["claim_token"])
        self.assertEqual(worker.submit(
            "dot", done_id, claim["claim_token"], view["revision"], completed(),
        )["state"], "completed")
        with closing(sqlite3.connect(self.database)) as db:
            terminal_at = db.execute(
                "SELECT terminal_at FROM tasks WHERE id = ?", (done_id,),
            ).fetchone()[0]
            self.assertEqual(terminal_at, self.now)

        self.now += 50
        self.assertEqual(worker.submit(
            "dot", done_id, claim["claim_token"], view["revision"], completed(),
        ), {"task_id": done_id, "state": "completed"})
        with closing(sqlite3.connect(self.database)) as db:
            self.assertEqual(db.execute(
                "SELECT terminal_at FROM tasks WHERE id = ?", (done_id,),
            ).fetchone()[0], terminal_at)

        self.now = terminal_at + 99
        self.assertEqual(self.store.prune_completed(self.now, limit=100), 0)
        self.assertNotEqual(disp_a.batch_status("mixed")["tasks"][0]["state"], "expired")

        calls_before = len(self.callback.calls)
        self.now = terminal_at + 100
        self.assertGreaterEqual(self.store.prune_completed(self.now, limit=100), 1)
        status = disp_a.batch_status("mixed")
        expired = [task for task in status["tasks"] if task["state"] == "expired"]
        survivors = [task for task in status["tasks"] if task["state"] != "expired"]
        self.assertEqual([task["task_id"] for task in expired], [done_id])
        self.assertIsNone(expired[0]["result"])
        self.assertEqual(len(survivors), 2)
        sibling_claim, = worker.claim("dot", 1, ref)
        self.assertNotEqual(sibling_claim["task_id"], done_id)
        sibling_view = worker.get_task("dot", sibling_claim["task_id"], sibling_claim["claim_token"])
        self.assertEqual(worker.submit(
            "dot", sibling_claim["task_id"], sibling_claim["claim_token"],
            sibling_view["revision"], completed("sibling survives"),
        )["state"], "completed")
        with closing(sqlite3.connect(self.database)) as db:
            self.assertIsNone(db.execute("SELECT 1 FROM changes WHERE task = ?", (done_id,)).fetchone())
            self.assertIsNone(db.execute("SELECT 1 FROM notifications WHERE task = ?", (done_id,)).fetchone())
            self.assertEqual(db.execute(
                "SELECT payload, result, progress, claim_token FROM tasks WHERE id = ?", (done_id,),
            ).fetchone(), (None, None, None, None))
            self.assertIsNotNone(db.execute(
                "SELECT 1 FROM dispatcher_batches WHERE ref = ?", (ref,),
            ).fetchone())
            self.assertIsNotNone(db.execute(
                "SELECT 1 FROM notifications WHERE batch = ? AND task IS NULL", (ref,),
            ).fetchone())

        # Delayed change/result retries return stable expired; mixed batch replay does not re-notify.
        replay = await disp_a.batch_send(
            "mixed", "dot", [marked_task(), marked_task("Active sibling"), marked_task("Third")],
            channel="events",
        )
        self.assertEqual(replay["notification"]["id"], status["notifications"][0]["id"])
        self.assertEqual(len(self.callback.calls), calls_before)
        for request_id in ("retention-update", "after-expiry"):
            with self.subTest(request_id=request_id), self.assertRaises(PublicBridgeError) as refused:
                await disp_a.add_instruction(done_id, request_id, UPDATE_MARKER)
            self.assertEqual(refused.exception.code, "REQUEST_EXPIRED")
        with self.assertRaisesRegex(BridgeRejection, "[eE]xpired"):
            worker.submit("dot", done_id, claim["claim_token"], view["revision"], completed())
        with self.assertRaisesRegex(BridgeRejection, "[eE]xpired"):
            worker.get_task("dot", done_id, claim["claim_token"])

        await disp_a.batch_send("solo", "dot", [marked_task("Solo")], channel="none")
        solo = disp_a.batch_status("solo")["tasks"][0]["task_id"]
        solo_ref = solo.rsplit(":", 1)[0]
        await disp_a.ring_doorbell("solo", "dot", "solo-ring", channel="none")
        solo_claim, = worker.claim("dot", 1, solo_ref)
        solo_view = worker.get_task("dot", solo_claim["task_id"], solo_claim["claim_token"])
        worker.submit(
            "dot", solo_claim["task_id"], solo_claim["claim_token"], solo_view["revision"],
            completed("solo result"),
        )
        self.now += 100
        self.assertGreaterEqual(self.store.prune_completed(self.now, limit=100), 1)
        with closing(sqlite3.connect(self.database)) as db:
            self.assertIsNone(db.execute(
                "SELECT 1 FROM notifications WHERE batch = ?", (solo_ref,),
            ).fetchone())
            self.assertIsNotNone(db.execute(
                "SELECT 1 FROM hub_tombstones WHERE kind = 'batch'",
            ).fetchone())
        with self.assertRaisesRegex(PublicBridgeError, "[eE]xpired"):
            await disp_a.batch_send("solo", "dot", [marked_task("Solo")], channel="none")
        with self.assertRaisesRegex(PublicBridgeError, "[eE]xpired"):
            await disp_a.ring_doorbell("solo", "dot", "solo-ring", channel="none")
        foreign = await disp_b.batch_send("solo", "dot", [marked_task("Foreign")], channel="none")
        self.assertEqual(foreign["batch_id"], "solo")
        with self.assertRaisesRegex(PublicBridgeError, "Unknown batch"):
            disp_b.batch_status("solo-other")

    async def test_retention_validation_disabled_limit_and_inflight_delivery(self):
        for invalid in (0, -1, True, 1.5, "100", []):
            with self.subTest(invalid=invalid), self.assertRaises(ValueError):
                open_hub(
                    str(self.root / "invalid.sqlite"), key_source=self.key_path,
                    completed_retention=invalid, clock=self.clock,
                )
        self.assertIsNone(DISABLED_COMPLETED_RETENTION)
        self.assertIsInstance(DEFAULT_COMPLETED_RETENTION, int)
        disabled = open_hub(
            str(self.root / "disabled.sqlite"), key_source=self.key_path,
            completed_retention=None, clock=self.clock,
        )
        events = EventSubscriptions(disabled, clock=self.clock, callback=self.callback)
        doorbell = Doorbell(disabled, self.config, clock=self.clock, events=events)
        disp = Dispatcher(HubQueue(disabled, 1800, "node-a", clock=self.clock), self.config, doorbell=doorbell)
        worker = Queue(disabled, 1800, clock=self.clock)
        await disp.batch_send("disabled", "dot", [marked_task()], channel="none")
        task = disp.batch_status("disabled")["tasks"][0]["task_id"]
        claim, = worker.claim("dot", 1, task.rsplit(":", 1)[0])
        view = worker.get_task("dot", task, claim["claim_token"])
        worker.submit("dot", task, claim["claim_token"], view["revision"], completed())
        self.now += DEFAULT_COMPLETED_RETENTION * 10
        self.assertEqual(disabled.prune_completed(self.now), 0)
        self.assertEqual(disp.batch_status("disabled")["tasks"][0]["state"], "completed")
        self.assertEqual(disp.batch_status("disabled")["tasks"][0]["result"]["body"], RESULT_MARKER)

        bounded = open_hub(
            str(self.root / "bounded.sqlite"), key_source=self.key_path,
            completed_retention=10, clock=self.clock,
        )
        events = EventSubscriptions(bounded, clock=self.clock, callback=self.callback)
        doorbell = Doorbell(bounded, self.config, clock=self.clock, events=events)
        disp = Dispatcher(HubQueue(bounded, 1800, "node-a", clock=self.clock), self.config, doorbell=doorbell)
        worker = Queue(bounded, 1800, clock=self.clock)
        for index in range(3):
            batch = f"bounded-{index}"
            await disp.batch_send(batch, "dot", [marked_task()], channel="none")
            task = disp.batch_status(batch)["tasks"][0]["task_id"]
            claim, = worker.claim("dot", 1, task.rsplit(":", 1)[0])
            view = worker.get_task("dot", task, claim["claim_token"])
            worker.submit("dot", task, claim["claim_token"], view["revision"], completed())
        self.now += 10
        self.assertEqual(bounded.prune_completed(self.now, limit=2), 2)
        self.assertEqual(bounded.prune_completed(self.now, limit=2), 1)
        self.assertEqual(bounded.prune_completed(self.now, limit=2), 0)
        with self.assertRaisesRegex(ValueError, "limit"):
            bounded.prune_completed(self.now, limit=0)

        inflight = open_hub(
            str(self.root / "inflight.sqlite"), key_source=self.key_path,
            completed_retention=10, clock=self.clock,
        )
        with inflight.transaction() as db:
            db.execute("INSERT INTO batches VALUES ('bref', 'hash', 1)")
            db.execute("INSERT INTO dispatcher_batches VALUES ('node-a', 'local', 'bref')")
            accessor = inflight.accessor(db)
            db.execute(
                "INSERT INTO tasks(id, batch, worker, payload, state, revision, result, terminal_at) "
                "VALUES ('bref:1', 'bref', 'dot', ?, 'completed', 1, ?, 1)",
                (accessor.seal_task_payload("bref:1", "{}"), accessor.seal_task_result("bref:1", "{}")),
            )
            db.execute(
                "INSERT INTO notifications(id, event, batch, worker, kind, channel, task, state, updated_at) "
                "VALUES ('n', 'e', 'bref', 'dot', 'update', 'events', 'bref:1', 'sending', 1)",
            )
            db.execute(
                "INSERT INTO notifications(id, event, batch, worker, kind, channel, state, updated_at) "
                "VALUES ('b', 'be', 'bref', 'dot', 'new', 'events', 'sending', 1)"
            )
        self.now = 100
        reopened = open_hub(inflight.database, key_source=self.key_path, completed_retention=10, clock=self.clock)
        with reopened.transaction(read_only=True) as db:
            row = db.execute("SELECT state, payload, result FROM tasks").fetchone()
            self.assertEqual(tuple(row), ("expired", None, None))
            self.assertEqual(db.execute("SELECT count(*) FROM notifications WHERE state='sending'").fetchone()[0], 2)

    async def test_delivery_settled_after_expiry_returns_receipt_and_releases_metadata(self):
        store = open_hub(self.database, key_source=self.key_path, completed_retention=10, clock=self.clock)
        events, _, _, worker = self.open_parts(store)
        await events.subscribe("dot", url=URL_MARKER, secret=SECRET)
        doorbell = Doorbell(store, self.config, clock=self.clock, events=events)
        queue = HubQueue(store, 1800, "node-a", clock=self.clock)

        def expire_during_delivery(*_):
            self.now += 10
            self.assertEqual(store.prune_completed(), 1)
            return 202, b""

        self.callback.delivery = expire_during_delivery
        for batch, mixed in (("whole", False), ("mixed", True)):
            with self.subTest(batch=batch):
                tasks = [marked_task(), marked_task("Sibling")] if mixed else [marked_task()]
                initial = queue.enqueue(batch, "dot", tasks, "events")
                claim, = worker.claim("dot", 1)
                task_id = claim["task_id"]
                notice = initial
                if mixed:
                    notice, = queue.change(task_id, "update", "instruction", UPDATE_MARKER)
                view = worker.get_task("dot", task_id, claim["claim_token"])
                worker.submit("dot", task_id, claim["claim_token"], view["revision"], completed())
                receipt = await doorbell.deliver(notice)
                self.assertEqual((receipt["id"], receipt["state"]), (notice, "accepted"))
                with store.transaction(read_only=True) as db:
                    self.assertIsNone(db.execute("SELECT 1 FROM deliveries WHERE notification=?", (notice,)).fetchone())
                    self.assertIsNone(db.execute("SELECT 1 FROM notifications WHERE id=?", (notice,)).fetchone())
                if mixed:
                    self.assertEqual(queue.enqueue(batch, "dot", tasks, "events"), initial)
                    with self.assertRaisesRegex(BridgeRejection, "expired"):
                        queue.change(task_id, "update", "instruction", UPDATE_MARKER)
                else:
                    with self.assertRaisesRegex(PublicBridgeError, "expired"):
                        queue.enqueue(batch, "dot", tasks, "events")

    async def test_pending_notices_respect_expiry_under_backlog(self):
        store = open_hub(self.database, key_source=self.key_path, completed_retention=10, clock=self.clock)
        events, _, _, worker = self.open_parts(store)
        await events.subscribe("dot", url=URL_MARKER, secret=SECRET)
        self.callback.calls.clear()
        doorbell = Doorbell(store, self.config, clock=self.clock, events=events)
        queue = HubQueue(store, 1800, "node-a", clock=self.clock)
        for index in range(42):
            queue.enqueue(f"older-{index}", "dot", [marked_task()], "none")
            claim, = worker.claim("dot", 1)
            worker.submit("dot", claim["task_id"], claim["claim_token"], 1, completed())
        self.now += 1
        whole = queue.enqueue("whole", "dot", [marked_task()], "events")
        claim, = worker.claim("dot", 1)
        worker.submit("dot", claim["task_id"], claim["claim_token"], 1, completed())
        mixed = queue.enqueue("mixed", "dot", [marked_task(), marked_task("Sibling")], "events")
        claim, = worker.claim("dot", 1)
        update, = queue.change(claim["task_id"], "update", "instruction", UPDATE_MARKER)
        worker.submit("dot", claim["task_id"], claim["claim_token"], 2, completed())

        self.now += 10
        for notice in (whole, update):
            receipt = await doorbell.deliver(notice)
            self.assertEqual(receipt["state"], "disabled")
            self.assertEqual(self.callback.calls, [])
            with store.transaction(read_only=True) as db:
                self.assertIsNone(db.execute("SELECT 1 FROM notifications WHERE id=?", (notice,)).fetchone())
        self.assertEqual((await doorbell.deliver(mixed))["state"], "accepted")
        self.assertEqual(len(self.callback.calls), 1)

    async def test_requested_batch_expires_even_with_a_backlog(self):
        store = open_hub(self.database, key_source=self.key_path, completed_retention=10, clock=self.clock)
        queue = HubQueue(store, 1800, "node-a", clock=self.clock)
        worker = Queue(store, 1800, clock=self.clock)
        for index in range(42):
            batch = f"backlog-{index}"
            queue.enqueue(batch, "dot", [marked_task()], "none")
            claim, = worker.claim("dot", 1)
            args = ("dot", claim["task_id"], claim["claim_token"], 1, completed())
            worker.submit(*args)
        self.now += 10
        with self.assertRaisesRegex(BridgeRejection, "expired"):
            worker.submit(*args)
        task, = queue.status(batch)["tasks"]
        self.assertEqual(task["state"], "expired")
        self.assertIsNone(task["result"])

    async def test_required_ciphertext_cannot_be_removed(self):
        _, dispatcher, _, worker = self.open_parts()
        await dispatcher.batch_send("missing", "dot", [marked_task()], channel="none")
        claim, = worker.claim("dot", 1)
        worker.submit("dot", claim["task_id"], claim["claim_token"], 1, completed())
        for field in ("payload", "result"):
            broken = self.root / (field + ".sqlite")
            shutil.copy2(self.database, broken)
            with closing(sqlite3.connect(broken)) as db, db:
                db.execute(f"UPDATE tasks SET {field} = NULL")
            before = broken.read_bytes()
            with self.assertRaisesRegex(HubStorageError, "authenticated"):
                open_hub(str(broken), key_source=self.key_path)
            self.assertEqual(before, broken.read_bytes())

    async def test_reopen_prunes_and_diagnostics_redact_markers(self):
        self.store = open_hub(
            self.database, key_source=self.key_path, completed_retention=50, clock=self.clock,
        )
        events, disp, _, worker = self.open_parts()
        await disp.batch_send("reopen-prune", "dot", [marked_task()], channel="none")
        task = disp.batch_status("reopen-prune")["tasks"][0]["task_id"]
        claim, = worker.claim("dot", 1, task.rsplit(":", 1)[0])
        view = worker.get_task("dot", task, claim["claim_token"])
        worker.submit("dot", task, claim["claim_token"], view["revision"], completed())
        self.now += 50
        with self.assertLogs("babojubus", level=logging.DEBUG) as logs:
            reopened = open_hub(
                self.database, key_source=self.key_path, completed_retention=50, clock=self.clock,
            )
            events2 = EventSubscriptions(reopened, clock=self.clock, callback=self.callback)
            events2.unsubscribe("dot", url=URL_MARKER)
        self.assertTrue(all("MARKER" not in message for message in logs.output))
        with closing(sqlite3.connect(self.database)) as db:
            self.assertEqual(db.execute(
                "SELECT state, result FROM tasks WHERE id = ?", (task,),
            ).fetchone(), ("expired", None))
        for url, secret in (
            ("https://receiver.example.com/" + INSTRUCTION_MARKER + " bad", SECRET),
            (URL_MARKER, "whsec_invalid-" + SECRET_MARKER),
        ):
            with self.assertRaises(ValueError) as caught:
                await events.subscribe("dot", url=url, secret=secret)
            self.assertNotIn(INSTRUCTION_MARKER, str(caught.exception))
            self.assertNotIn(SECRET_MARKER, str(caught.exception))
            self.assertIsNone(caught.exception.__cause__)


if __name__ == "__main__":
    unittest.main()
