import json
import os
import shutil
import sqlite3
import tempfile
import unittest
from contextlib import closing
from pathlib import Path

from babojubus.maintenance import hub_maintenance
from babojubus.hub._hub_nodes import HubNodes
from babojubus.storage._hub_storage import generate_hub_key
from babojubus.core._retention_policy import DISABLED_COMPLETED_RETENTION
from babojubus.storage._storage import _Store, open_hub
from babojubus.maintenance._image_inspection import inspect_hub_database
from babojubus.notify._subscriptions import EventSubscriptions
from babojubus.core.config import Config
from babojubus.notify.doorbell import Doorbell
from babojubus.queue.queue import HubQueue, Queue
from old_formats import rewrite_as
from test_hub_maintenance import (
    MARK,
    NOW,
    ORIGIN,
    SECRET,
    ChallengeCallback,
    completed,
    hub_config,
    standalone_config,
    task,
    write_private,
)


class MaintenanceStateTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        os.chmod(self.root, 0o700)
        self.key = self.root / "hub.key"
        generate_hub_key(self.key)
        self.now = NOW
        self.clock = lambda: self.now
        self.callback = ChallengeCallback()

    def open_hub_store(self, database, *, retention=DISABLED_COMPLETED_RETENTION):
        return open_hub(
            str(database), key_source=str(self.key),
            completed_retention=retention, clock=self.clock,
        )

    async def test_retention_preserves_unsettled_notices_and_attempts(self):
        database = self.root / "retention-state.sqlite3"
        store = self.open_hub_store(database, retention=10)
        queue = HubQueue(store, 1800, "node-a", clock=self.clock)
        worker = Queue(store, 1800, clock=self.clock)
        notices = {}
        for batch in ("uncertain-notice", "uncertain-attempt", "open-attempt", "settled"):
            notice_id = queue.enqueue(batch, "dot", [task(batch)], "events")
            claim, = worker.claim("dot", 1)
            view = worker.get_task("dot", claim["task_id"], claim["claim_token"])
            worker.submit(
                "dot", claim["task_id"], claim["claim_token"], view["revision"],
                completed(batch),
            )
            notices[batch] = notice_id

        uncertain_detail = "MCP event delivery was not acknowledged."
        accepted_detail = "MCP event acknowledged (HTTP 202)."
        failed_detail = "MCP event rejected (HTTP 503)."
        with closing(sqlite3.connect(str(database))) as db, db:
            db.execute(
                "UPDATE notifications SET state = 'uncertain', detail = ? WHERE id = ?",
                (uncertain_detail, notices["uncertain-notice"]),
            )
            db.execute(
                "INSERT INTO deliveries(notification, sequence, transport, state, detail, updated_at) "
                "VALUES (?, 1, 'mcp-events', 'uncertain', ?, ?)",
                (notices["uncertain-notice"], uncertain_detail, self.now),
            )
            for batch, unresolved in (
                ("uncertain-attempt", ("uncertain", uncertain_detail)), ("open-attempt", ("sending", None)),
            ):
                db.execute(
                    "UPDATE notifications SET state = 'accepted', detail = ? WHERE id = ?",
                    (accepted_detail, notices[batch]),
                )
                db.executemany(
                    "INSERT INTO deliveries(notification, sequence, transport, state, detail, updated_at) "
                    "VALUES (?, ?, 'mcp-events', ?, ?, ?)",
                    [
                        (notices[batch], 1, "accepted", accepted_detail, self.now),
                        (notices[batch], 2, *unresolved, self.now),
                    ],
                )
            db.execute(
                "UPDATE notifications SET state = 'failed', detail = ? WHERE id = ?",
                (failed_detail, notices["settled"]),
            )
            db.execute(
                "INSERT INTO deliveries(notification, sequence, transport, state, detail, updated_at) "
                "VALUES (?, 1, 'mcp-events', 'failed', ?, ?)",
                (notices["settled"], failed_detail, self.now),
            )

        self.now += 10
        self.assertEqual(store.prune_completed(self.now, limit=100), 4)
        with closing(sqlite3.connect(str(database))) as db:
            self.assertEqual(
                {row[0]: row[1] for row in db.execute("SELECT id, state FROM notifications")},
                {
                    notices["uncertain-notice"]: "uncertain", notices["uncertain-attempt"]: "accepted",
                    notices["open-attempt"]: "accepted",
                },
            )
            self.assertEqual(
                db.execute(
                    "SELECT notification, sequence, state FROM deliveries "
                    "ORDER BY notification, sequence",
                ).fetchall(),
                sorted([
                    (notices["uncertain-notice"], 1, "uncertain"),
                    (notices["uncertain-attempt"], 1, "accepted"),
                    (notices["uncertain-attempt"], 2, "uncertain"),
                    (notices["open-attempt"], 1, "accepted"),
                    (notices["open-attempt"], 2, "sending"),
                ]),
            )
            self.assertEqual(
                db.execute("SELECT count(*) FROM tasks WHERE state = 'expired'").fetchone()[0], 4,
            )
        # Repeated pruning neither duplicates preserved history nor retains settled work.
        self.assertEqual(store.prune_completed(self.now, limit=100), 0)

        config = Config(database=str(database), workers={"dot": {}, "other": {}})
        events = EventSubscriptions(store, clock=self.clock, callback=self.callback)
        doorbell = Doorbell(store, config, clock=self.clock, events=events)
        for batch, expected in (
            ("uncertain-notice", "uncertain"), ("uncertain-attempt", "accepted"), ("open-attempt", "accepted"),
        ):
            receipt = await doorbell.deliver(notices[batch])
            self.assertEqual((receipt["id"], receipt["state"]), (notices[batch], expected))
        self.assertEqual(self.callback.delivered, [])

    def test_inventory_reports_due_answers_without_pruning(self):
        database = self.root / "due.sqlite3"
        store = self.open_hub_store(database)
        queue = HubQueue(store, 1800, "node-a", clock=self.clock)
        worker = Queue(store, 1800, clock=self.clock)
        answered = []
        for batch in ("first", "second"):
            queue.enqueue(batch, "dot", [task(batch)], "none")
            claim, = worker.claim("dot", 1)
            worker.submit("dot", claim["task_id"], claim["claim_token"], claim["revision"], completed(batch))
            answered.append(claim["task_id"])
            self.now += 1
        self.now = NOW + 100
        for retention, due in ((100, answered[:1]), (DISABLED_COMPLETED_RETENTION, [])):
            with self.subTest(retention=retention):
                inventory = inspect_hub_database(
                    str(database), key_source=self.key, completed_retention=retention, clock=self.clock,
                )
                self.assertEqual(
                    (inventory["retention_due_tasks"], inventory["retention_due_task_ids"]), (len(due), due),
                )
        with closing(sqlite3.connect(str(database))) as db:
            self.assertEqual(
                db.execute("SELECT state, result IS NULL FROM tasks").fetchall(), [("completed", 0)] * 2,
            )

    async def test_migration_preserves_uncertain_history_for_expired_work(self):
        hub_cfg, hub_db = hub_config(
            self.root, "state-target", "hub.key",
            workers={"dot": {}, "other": {}}, retention=DISABLED_COMPLETED_RETENTION,
        )
        hub_store = self.open_hub_store(hub_db)
        nodes = HubNodes(hub_store, origin=ORIGIN, clock=self.clock)
        enrollment = nodes.redeem(nodes.issue_invite(ttl=3600).invitation)
        source_cfg, source_db = standalone_config(
            self.root, "state-source", workers={"dot": {}, "other": {}},
        )
        source_store = _Store(str(source_db), clock=self.clock)
        queue = Queue(source_store, 1800, clock=self.clock)

        whole_notice = queue.enqueue("whole", "dot", [task("WHOLE")], "events")
        claim, = queue.claim("dot", 1, "whole")
        view = queue.get_task("dot", claim["task_id"], claim["claim_token"])
        queue.submit(
            "dot", claim["task_id"], claim["claim_token"], view["revision"],
            completed("WHOLE"),
        )

        mixed_notice = queue.enqueue(
            "mixed", "dot", [task("FIRST"), task("SECOND")], "events",
        )
        claim, = queue.claim("dot", 1, "mixed")
        first_id = claim["task_id"]
        uncertain_update, = queue.change(
            first_id, "uncertain-update", "instruction", "Updated instruction " + MARK + ".",
        )
        settled_update, = queue.change(
            first_id, "settled-update", "instruction", "Another instruction " + MARK + ".",
        )
        view = queue.get_task("dot", first_id, claim["claim_token"])
        queue.submit(
            "dot", first_id, claim["claim_token"], view["revision"], completed("FIRST"),
        )
        self.assertEqual(len({whole_notice, mixed_notice, uncertain_update, settled_update}), 4)

        uncertain_detail = "MCP event delivery was not acknowledged."
        accepted_detail = "MCP event acknowledged (HTTP 202)."
        failed_detail = "MCP event rejected (HTTP 503)."
        with closing(sqlite3.connect(str(source_db))) as db, db:
            # An accepted batch notice whose other subscription attempt is unresolved.
            db.execute(
                "UPDATE notifications SET state = 'accepted', detail = ? WHERE id = ?",
                (accepted_detail, whole_notice),
            )
            db.executemany(
                "INSERT INTO deliveries(notification, sequence, transport, state, detail, updated_at) "
                "VALUES (?, ?, 'mcp-events', ?, ?, ?)",
                [
                    (whole_notice, 1, "accepted", accepted_detail, self.now),
                    (whole_notice, 2, "uncertain", uncertain_detail, self.now + 1),
                ],
            )
            # A task notice that is itself uncertain on a task expired by migration.
            db.execute(
                "UPDATE notifications SET state = 'uncertain', detail = ? WHERE id = ?",
                (uncertain_detail, uncertain_update),
            )
            db.execute(
                "INSERT INTO deliveries(notification, sequence, transport, state, detail, updated_at) "
                "VALUES (?, 1, 'mcp-events', 'uncertain', ?, ?)",
                (uncertain_update, uncertain_detail, self.now),
            )
            # Fully settled history for the same expired task must still be dropped.
            db.execute(
                "UPDATE notifications SET state = 'failed', detail = ? WHERE id = ?",
                (failed_detail, settled_update),
            )
            db.execute(
                "INSERT INTO deliveries(notification, sequence, transport, state, detail, updated_at) "
                "VALUES (?, 1, 'mcp-events', 'failed', ?, ?)",
                (settled_update, failed_detail, self.now),
            )

        owners = self.root / "state-owners.json"
        write_private(owners, json.dumps({
            "whole": enrollment.node_id, "mixed": enrollment.node_id,
        }))
        # Only an older queue lacks submission times, so only it needs the timestamp policy.
        rewrite_as(source_db, "standalone", 2)
        source_bytes = source_db.read_bytes()
        hub_bytes = hub_db.read_bytes()
        stage = self.root / "state-migrated"
        report = hub_maintenance.stage_migration(
            hub_cfg, source_cfg, owners, stage, missing_timestamp_policy="expire",
            stopped=True, clock=self.clock,
        )
        self.assertEqual(report["status"], "staged")
        self.assertEqual(report["migration"]["expired_tasks"], 2)
        self.assertEqual(report["migration"]["expired_batches"], 1)
        self.assertEqual(report["migration"]["notifications"], 3)
        self.assertEqual(report["migration"]["deliveries"], 3)
        self.assertEqual(report["migration"]["dropped_notifications"], 1)
        self.assertEqual(source_db.read_bytes(), source_bytes)
        self.assertEqual(hub_db.read_bytes(), hub_bytes)

        migrated = self.open_hub_store(stage / "hub.sqlite3")
        with closing(sqlite3.connect(str(stage / "hub.sqlite3"))) as db:
            refs = dict(db.execute("SELECT local_id, ref FROM dispatcher_batches"))
            rows = db.execute(
                "SELECT id, batch, task, kind, state FROM notifications ORDER BY rowid",
            ).fetchall()
            by_batch = {}
            for row in rows:
                by_batch.setdefault(row[1], []).append(row)
            self.assertEqual(len(rows), 3)
            self.assertEqual(len(by_batch[refs["whole"]]), 1)
            self.assertEqual(
                (by_batch[refs["whole"]][0][0], by_batch[refs["whole"]][0][3],
                 by_batch[refs["whole"]][0][4]),
                (whole_notice, "new", "accepted"),
            )
            mixed_rows = {row[0]: row for row in by_batch[refs["mixed"]]}
            self.assertEqual(set(mixed_rows), {mixed_notice, uncertain_update})
            self.assertNotIn(settled_update, mixed_rows)
            self.assertEqual(
                (mixed_rows[mixed_notice][2], mixed_rows[mixed_notice][3],
                 mixed_rows[mixed_notice][4]),
                (None, "new", "pending"),
            )
            self.assertEqual(
                (mixed_rows[uncertain_update][2], mixed_rows[uncertain_update][3],
                 mixed_rows[uncertain_update][4]),
                (f"{refs['mixed']}:1", "update", "uncertain"),
            )
            self.assertEqual(
                db.execute(
                    "SELECT notification, sequence, state FROM deliveries "
                    "ORDER BY notification, sequence",
                ).fetchall(),
                sorted([
                    (whole_notice, 1, "accepted"),
                    (whole_notice, 2, "uncertain"),
                    (uncertain_update, 1, "uncertain"),
                ]),
            )
            self.assertEqual(
                db.execute(
                    "SELECT state FROM tasks WHERE id = ?", (f"{refs['mixed']}:1",),
                ).fetchone()[0],
                "expired",
            )

        retried = hub_maintenance.stage_migration(
            hub_cfg, source_cfg, owners, stage, missing_timestamp_policy="expire",
            stopped=True, clock=self.clock,
        )
        self.assertTrue(retried["replayed"])
        with closing(sqlite3.connect(str(stage / "hub.sqlite3"))) as db:
            self.assertEqual(db.execute("SELECT count(*) FROM notifications").fetchone()[0], 3)
            self.assertEqual(db.execute("SELECT count(*) FROM deliveries").fetchone()[0], 3)

        config = Config.model_validate(json.loads(hub_cfg.read_text()))
        events = EventSubscriptions(migrated, clock=self.clock, callback=self.callback)
        doorbell = Doorbell(migrated, config, clock=self.clock, events=events)
        for notice_id, expected in ((whole_notice, "accepted"), (uncertain_update, "uncertain")):
            receipt = await doorbell.deliver(notice_id)
            self.assertEqual((receipt["id"], receipt["state"]), (notice_id, expected))
        self.assertEqual(self.callback.delivered, [])

    def test_restore_validation_rejects_inconsistent_claimed_state(self):
        database = self.root / "claimed-state.sqlite3"
        store = self.open_hub_store(database)
        queue = HubQueue(store, 1800, "node-a", clock=self.clock)
        queue.enqueue("claimed", "dot", [task()], "none")
        worker = Queue(store, 1800, clock=self.clock)
        claim, = worker.claim("dot", 1)
        baseline = self.root / "claimed-valid.sqlite3"
        shutil.copy2(database, baseline)
        inspected = inspect_hub_database(
            str(baseline), key_source=self.key, clock=self.clock,
        )
        self.assertEqual(
            [item["task_id"] for item in inspected["active_claims"]],
            [claim["task_id"]],
        )
        for column in ("lease_until", "claimed_at", "claim_token"):
            with self.subTest(column=column):
                broken = self.root / f"claimed-missing-{column}.sqlite3"
                shutil.copy2(database, broken)
                with closing(sqlite3.connect(str(broken))) as db, db:
                    db.execute(
                        f"UPDATE tasks SET {column} = NULL WHERE id = ?", (claim["task_id"],),
                    )
                with self.assertRaises(ValueError) as caught:
                    inspect_hub_database(str(broken), key_source=self.key, clock=self.clock)
                self.assertEqual(str(caught.exception), "Hub task record is invalid.")

        released = self.root / "claimed-released-deadline.sqlite3"
        shutil.copy2(database, released)
        with closing(sqlite3.connect(str(released))) as db, db:
            db.execute(
                "UPDATE tasks SET state = 'queued' WHERE id = ?", (claim["task_id"],),
            )
        with self.assertRaisesRegex(ValueError, "Hub task record is invalid"):
            inspect_hub_database(str(released), key_source=self.key, clock=self.clock)

    async def test_image_rejects_authority_left_with_a_suspended_worker(self):
        database = self.root / "suspended.sqlite3"
        store = self.open_hub_store(database)
        queue = HubQueue(store, 1800, "node-a", clock=self.clock)
        worker = Queue(store, 1800, clock=self.clock)
        notice = queue.enqueue("held", "dot", [task()], "none")
        done, = worker.claim("dot", 1)
        worker.submit("dot", done["task_id"], done["claim_token"], done["revision"], completed())
        events = EventSubscriptions(store, clock=self.clock, callback=self.callback)
        await events.subscribe("other", url="https://receiver.example.test/other", secret=SECRET)
        with closing(sqlite3.connect(str(database))) as db, db:
            db.execute("INSERT INTO hub_worker_suspensions VALUES ('dot'), ('unregistered')")
            db.execute("UPDATE tasks SET claim_token = NULL")
            db.execute(
                "UPDATE notifications SET state = 'disabled', detail = 'Notification suppressed by channel=none.'",
            )

        inventory = inspect_hub_database(str(database), key_source=self.key, clock=self.clock)
        self.assertEqual(inventory["suspended_workers"], ["dot", "unregistered"])
        self.assertEqual(inventory["counts"]["hub_worker_suspensions"], 2)

        attempt = f"INSERT INTO deliveries VALUES ('{notice}', 1, 'smtp', 'sending', NULL, 1)"
        cases = {
            "terminal verifier": "UPDATE tasks SET claim_token = 'hmac1_old'",
            "subscription": "UPDATE event_subscriptions SET worker = 'dot'",
            "verification": "INSERT INTO event_verifications VALUES ('ticket', 'dot', 'sub', 1)",
            "pending notice": "UPDATE notifications SET state = 'pending', detail = NULL",
            "sending notice": "UPDATE notifications SET state = 'sending', detail = NULL",
            "sending attempt": attempt,
            "malformed ID": "INSERT INTO hub_worker_suspensions VALUES ('not an ID')",
        }
        for label, statement in cases.items():
            with self.subTest(label=label):
                broken = self.root / "suspended-broken.sqlite3"
                shutil.copy2(database, broken)
                with closing(sqlite3.connect(str(broken))) as db, db:
                    db.execute(statement)
                with self.assertRaisesRegex(ValueError, "Hub Worker suspension record"):
                    inspect_hub_database(str(broken), key_source=self.key, clock=self.clock)


if __name__ == "__main__":
    unittest.main()
