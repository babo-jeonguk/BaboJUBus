import json
import os
import sqlite3
import tempfile
import unittest
from contextlib import closing
from pathlib import Path
from unittest.mock import patch

from babojubus.hub import hub_instance
from babojubus.maintenance import hub_maintenance
from babojubus.hub._hub_nodes import HubNodes
from babojubus.maintenance._maintenance_errors import MaintenanceError as LeafMaintenanceError
from babojubus.storage._hub_storage import generate_hub_key
from babojubus.core._retention_policy import DEFAULT_COMPLETED_RETENTION, DISABLED_COMPLETED_RETENTION
from babojubus.maintenance._offline_migration import (
    AppliedMigration,
    PreparedMigration,
    VerifiedImport,
    prepare_migration,
)
from babojubus.storage._storage import _Store, open_hub
from babojubus.storage._worker_access import set_suspended_in
from babojubus.notify._subscriptions import EventSubscriptions, VERIFY_CACHE_SECONDS
from babojubus.core.config import Config
from babojubus.core.errors import BridgeError, PublicBridgeError
from babojubus.queue.queue import HubQueue, Queue
from old_formats import rewrite_as
from test_hub_maintenance import (
    MARK,
    NOW,
    ORIGIN,
    SECRET,
    SECRET_BYTES,
    URL,
    ChallengeCallback,
    completed,
    hub_config,
    standalone_config,
    task,
    write_private,
)


def database_counts(database: Path, tables: tuple[str, ...]) -> dict[str, int]:
    with closing(sqlite3.connect(str(database))) as db:
        return {
            table: db.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0]
            for table in tables
        }


def file_state(path: Path) -> tuple[bytes, bytes | None]:
    wal = Path(str(path) + "-wal")
    return path.read_bytes(), wal.read_bytes() if wal.exists() else None


class MigrationRegressionTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        os.chmod(self.root, 0o700)
        self.key = self.root / "hub.key"
        generate_hub_key(self.key)
        self.now = NOW
        self.clock = lambda: self.now
        self.callback = ChallengeCallback()

    def make_hub(self, name, *, retention=DEFAULT_COMPLETED_RETENTION, nodes=1):
        config_path, database = hub_config(
            self.root, name, "hub.key",
            workers={"dot": {}, "other": {}}, retention=retention,
        )
        store = open_hub(
            str(database), key_source=str(self.key),
            completed_retention=retention, clock=self.clock,
        )
        manager = HubNodes(store, origin=ORIGIN, clock=self.clock)
        enrollments = [
            manager.redeem(manager.issue_invite(ttl=3600).invitation)
            for _ in range(nodes)
        ]
        return config_path, database, store, manager, enrollments

    def make_source(self, name):
        config_path, database = standalone_config(
            self.root, name, workers={"dot": {}, "other": {}},
        )
        store = _Store(str(database), clock=self.clock)
        return config_path, database, store, Queue(store, 1800, clock=self.clock)

    def write_json(self, name, document):
        path = self.root / name
        write_private(path, json.dumps(document))
        return path

    async def test_migration_cutover_planned_receipt_retry_and_public_boundary(self):
        hub_cfg, hub_db, hub_store, hub_nodes, (node_a, node_b) = self.make_hub(
            "target", retention=100, nodes=2,
        )
        b_queue = HubQueue(hub_store, 1800, node_b.node_id, clock=self.clock)
        b_notice = b_queue.enqueue("shared", "dot", [task("TARGET-B")], "none")

        source_cfg, source_db, source_store, sq = self.make_source("legacy")
        events = EventSubscriptions(source_store, clock=self.clock, callback=self.callback)
        await events.subscribe("dot", url=URL, secret=SECRET)
        self.callback.delivered.clear()

        shared_notice = sq.enqueue("shared", "dot", [task("KEEP"), task("DONE")], "events")
        claims = sq.claim("dot", 2, "shared")
        claim1 = next(item for item in claims if item["task_id"] == "shared:1")
        claim2 = next(item for item in claims if item["task_id"] == "shared:2")
        keep_change_notices = set(sq.change(
            "shared:1", "instr-keep", "instruction", "Retained instruction " + MARK + ".",
        ))
        expired_change_notices = set(sq.change(
            "shared:2", "instr-expired", "instruction", "Expired instruction " + MARK + ".",
        ))
        view2 = sq.get_task("dot", "shared:2", claim2["claim_token"])
        sq.submit("dot", "shared:2", claim2["claim_token"], view2["revision"], completed("DONE"))
        shared_ring = sq.ring("shared", "dot", "ring-keep", "events")
        with closing(sqlite3.connect(str(source_db))) as db, db:
            db.execute(
                "UPDATE tasks SET lease_until = ? WHERE id = ?", (self.now, "shared:1"),
            )
            db.execute(
                "DELETE FROM deliveries WHERE notification = ?", (shared_notice,),
            )
            db.execute(
                "INSERT INTO deliveries(notification, sequence, transport, state, detail, updated_at) "
                "VALUES (?, 2, 'mcp-events', 'uncertain', ?, ?)",
                (shared_notice, "MCP event delivery was not acknowledged.", self.now),
            )
            db.execute(
                "INSERT INTO deliveries(notification, sequence, transport, state, detail, updated_at) "
                "VALUES (?, 1, 'mcp-events', 'failed', ?, ?)",
                (shared_notice, "MCP event delivery was not acknowledged.", self.now),
            )

        gone_notice = sq.enqueue("gone", "dot", [task("GONE")], "events")
        gone_ring = sq.ring("gone", "dot", "ring-gone", "events")
        gone_ring_unresolved = sq.ring("gone", "dot", "ring-gone-unresolved", "events")
        claim_gone, = sq.claim("dot", 1, "gone")
        view_gone = sq.get_task("dot", "gone:1", claim_gone["claim_token"])
        sq.submit("dot", "gone:1", claim_gone["claim_token"], view_gone["revision"], completed("GONE"))
        with closing(sqlite3.connect(str(source_db))) as db, db:
            db.execute(
                "UPDATE notifications SET state = 'failed', detail = ? WHERE id = ?",
                ("MCP event delivery was not acknowledged.", gone_ring),
            )
            db.execute(
                "INSERT INTO deliveries(notification, sequence, transport, state, detail, updated_at) "
                "VALUES (?, 1, 'mcp-events', 'failed', ?, ?)",
                (gone_ring, "MCP event delivery was not acknowledged.", self.now),
            )
            db.execute(
                "DELETE FROM deliveries WHERE notification = ?", (gone_ring_unresolved,),
            )
            db.execute(
                "INSERT INTO deliveries(notification, sequence, transport, state, detail, updated_at) "
                "VALUES (?, 2, 'mcp-events', 'uncertain', ?, ?)",
                (gone_ring_unresolved, "MCP event delivery was not acknowledged.", self.now + 1),
            )
            db.execute(
                "INSERT INTO deliveries(notification, sequence, transport, state, detail, updated_at) "
                "VALUES (?, 1, 'mcp-events', 'failed', ?, ?)",
                (gone_ring_unresolved, "MCP event delivery was not acknowledged.", self.now),
            )

        kept_notice = sq.enqueue("kept", "dot", [task("KEPT")], "events")
        claim_kept, = sq.claim("dot", 1, "kept")
        view_kept = sq.get_task("dot", "kept:1", claim_kept["claim_token"])
        sq.submit("dot", "kept:1", claim_kept["claim_token"], view_kept["revision"], completed("KEPT"))

        cutoff = self.now - VERIFY_CACHE_SECONDS
        with closing(sqlite3.connect(str(source_db))) as db, db:
            db.executemany(
                "INSERT INTO event_verifications(ticket, worker, subscription_id, created_at) "
                "VALUES (?, 'dot', ?, ?)",
                [("old-ticket-1", "sub-old", cutoff), ("old-ticket-2", "sub-old", cutoff - 5)],
            )
        completed_at = self.write_json("completed-at.json", {"kept:1": self.now})
        owners = self.write_json(
            "owners.json",
            {"shared": node_a.node_id, "gone": node_a.node_id, "kept": node_a.node_id},
        )
        # Only an older queue lacks submission times, so only it needs the timestamp policies.
        rewrite_as(source_db, "standalone", 2)
        source_before = file_state(source_db)
        hub_before = file_state(hub_db)
        stage = self.root / "migration-stage"

        checked = hub_maintenance.stage_migration(
            hub_cfg, source_cfg, owners, stage, check_only=True,
            completed_at=completed_at, missing_timestamp_policy="expire",
            stopped=True, clock=self.clock,
        )
        self.assertEqual(checked["status"], "checked")
        self.assertFalse(stage.exists())
        self.assertNotIn("mapping", checked)
        self.assertNotIn(MARK, json.dumps(checked))
        self.assertNotIn(SECRET, json.dumps(checked))
        planned = checked["planned"]
        self.assertEqual(
            planned,
            {
                "batches": 3, "tasks": 4, "changes": 1, "notifications": 5,
                "dropped_notifications": 3, "subscriptions": 1, "expired_tasks": 2,
                "expired_batches": 1, "dropped_verifications": 2,
            },
        )
        self.assertEqual(file_state(source_db), source_before)
        self.assertEqual(file_state(hub_db), hub_before)

        report = hub_maintenance.stage_migration(
            hub_cfg, source_cfg, owners, stage,
            completed_at=completed_at, missing_timestamp_policy="expire",
            stopped=True, clock=self.clock,
        )
        self.assertEqual(report["status"], "staged")
        self.assertEqual(file_state(source_db), source_before)
        self.assertEqual(file_state(hub_db), hub_before)
        summary = report["migration"]
        for planned_key in (
            "batches", "tasks", "changes", "notifications", "dropped_notifications",
            "subscriptions", "expired_tasks", "expired_batches",
        ):
            self.assertEqual(summary[planned_key], planned[planned_key], planned_key)
        self.assertEqual(summary["source_batches"], planned["batches"])
        self.assertEqual(summary["source_tasks"], planned["tasks"])
        self.assertEqual(summary["source_changes"], 2)
        self.assertEqual(summary["source_notifications"], 8)
        self.assertEqual(summary["deliveries"], 4)
        self.assertEqual(summary["tombstones"], 4)
        receipt = json.loads((stage / "maintenance.json").read_text())
        self.assertEqual(receipt["summary"], summary)
        self.assertEqual(set(receipt["mapping"]), {
            "batches", "tasks", "notifications", "changes", "subscriptions",
        })
        self.assertEqual(set(receipt["mapping"]["batches"]), {"shared", "gone", "kept"})
        self.assertEqual(set(receipt["mapping"]["changes"]), {"instr-keep", "instr-expired"})
        preserved_notices = {
            shared_notice, shared_ring, kept_notice, gone_ring_unresolved,
        } | keep_change_notices
        self.assertEqual(
            set(receipt["mapping"]["notifications"]),
            preserved_notices,
        )
        dropped_notices = {gone_notice, gone_ring} | expired_change_notices
        for dropped_notice in dropped_notices:
            self.assertNotIn(dropped_notice, receipt["mapping"]["notifications"])
        with source_store.transaction(read_only=True) as source_conn:
            for notice_id in (gone_ring, gone_ring_unresolved):
                source_row = source_conn.execute(
                    "SELECT kind, batch FROM notifications WHERE id = ?", (notice_id,),
                ).fetchone()
                self.assertEqual((source_row["kind"], source_row["batch"]), ("manual", "gone"))
        self.assertNotIn(MARK, (stage / "maintenance.json").read_text())
        self.assertNotIn(SECRET, (stage / "maintenance.json").read_text())
        self.assertNotIn(URL, (stage / "maintenance.json").read_text())

        stage_db = stage / "hub.sqlite3"
        with closing(sqlite3.connect(str(stage_db))) as db:
            db.row_factory = sqlite3.Row
            self.assertNotIn(
                receipt["mapping"]["changes"]["instr-expired"],
                {row["request_id"] for row in db.execute("SELECT request_id FROM changes")},
            )
            self.assertIn(
                receipt["mapping"]["changes"]["instr-keep"],
                {row["request_id"] for row in db.execute("SELECT request_id FROM changes")},
            )
            tombstone_counts = dict(db.execute(
                "SELECT kind, COUNT(*) FROM hub_tombstones GROUP BY kind",
            ))
            self.assertEqual(tombstone_counts, {"batch": 1, "change": 1, "ring": 2})
            staged_notice_ids = {row["id"] for row in db.execute("SELECT id FROM notifications")}
            for dropped_notice in dropped_notices:
                self.assertNotIn(dropped_notice, staged_notice_ids)
            for old_notice_id, new_notice_id in receipt["mapping"]["notifications"].items():
                with source_store.transaction(read_only=True) as source_db_conn:
                    source_notice = source_db_conn.execute(
                        "SELECT * FROM notifications WHERE id = ?", (old_notice_id,),
                    ).fetchone()
                    source_deliveries = [
                        (row["sequence"], row["transport"], row["state"], row["detail"], row["updated_at"])
                        for row in source_db_conn.execute(
                            "SELECT * FROM deliveries WHERE notification = ? ORDER BY sequence",
                            (old_notice_id,),
                        )
                    ]
                staged_notice = db.execute(
                    "SELECT * FROM notifications WHERE id = ?", (new_notice_id,),
                ).fetchone()
                self.assertIsNotNone(staged_notice)
                expected_state = (
                    "uncertain"
                    if old_notice_id in (shared_notice, gone_ring_unresolved)
                    else source_notice["state"]
                )
                self.assertEqual(staged_notice["state"], expected_state)
                self.assertEqual(staged_notice["worker"], source_notice["worker"])
                self.assertEqual(staged_notice["kind"], source_notice["kind"])
                self.assertEqual(staged_notice["channel"], source_notice["channel"])
                self.assertEqual(staged_notice["updated_at"], source_notice["updated_at"])
                self.assertEqual(staged_notice["detail"], source_notice["detail"])
                expected_batch = receipt["mapping"]["batches"][source_notice["batch"]]["ref"]
                self.assertEqual(staged_notice["batch"], expected_batch)
                if source_notice["task"] is not None:
                    self.assertEqual(
                        staged_notice["task"], receipt["mapping"]["tasks"][source_notice["task"]],
                    )
                staged_deliveries = [
                    (row["sequence"], row["transport"], row["state"], row["detail"], row["updated_at"])
                    for row in db.execute(
                        "SELECT * FROM deliveries WHERE notification = ? ORDER BY sequence",
                        (new_notice_id,),
                    )
                ]
                self.assertEqual(staged_deliveries, source_deliveries)
            unresolved_new_id = receipt["mapping"]["notifications"][gone_ring_unresolved]
            self.assertEqual(
                tuple(db.execute(
                    "SELECT state, task FROM notifications WHERE id = ?", (unresolved_new_id,),
                ).fetchone()),
                ("uncertain", None),
            )
            self.assertEqual(
                [
                    (row["sequence"], row["state"])
                    for row in db.execute(
                        "SELECT sequence, state FROM deliveries WHERE notification = ? "
                        "ORDER BY sequence",
                        (unresolved_new_id,),
                    )
                ],
                [(1, "failed"), (2, "uncertain")],
            )

        stage_counts = database_counts(stage_db, (
            "batches", "dispatcher_batches", "tasks", "changes", "notifications",
            "deliveries", "event_subscriptions", "event_verifications", "hub_tombstones",
        ))
        target_counts = database_counts(hub_db, (
            "batches", "dispatcher_batches", "tasks", "changes", "notifications",
            "deliveries", "event_subscriptions", "event_verifications", "hub_tombstones",
        ))
        source_counts = database_counts(source_db, ("event_verifications",))
        self.assertEqual(source_counts["event_verifications"], planned["dropped_verifications"])
        self.assertEqual(stage_counts["event_verifications"], target_counts["event_verifications"])
        self.assertEqual(stage_counts["batches"] - target_counts["batches"], summary["batches"])
        self.assertEqual(
            stage_counts["dispatcher_batches"] - target_counts["dispatcher_batches"], summary["batches"],
        )
        self.assertEqual(stage_counts["tasks"] - target_counts["tasks"], summary["tasks"])
        self.assertEqual(stage_counts["changes"] - target_counts["changes"], summary["changes"])
        self.assertEqual(
            stage_counts["notifications"] - target_counts["notifications"], summary["notifications"],
        )
        self.assertEqual(stage_counts["deliveries"] - target_counts["deliveries"], summary["deliveries"])
        self.assertEqual(
            stage_counts["event_subscriptions"] - target_counts["event_subscriptions"],
            summary["subscriptions"],
        )
        self.assertEqual(
            stage_counts["hub_tombstones"] - target_counts["hub_tombstones"], summary["tombstones"],
        )

        stage_files = [stage / "hub.sqlite3", stage / "maintenance.json"]
        stage_bytes = [path.read_bytes() for path in stage_files]
        rechecked = hub_maintenance.stage_migration(
            hub_cfg, source_cfg, owners, stage, check_only=True,
            completed_at=completed_at, missing_timestamp_policy="expire",
            stopped=True, clock=self.clock,
        )
        self.assertEqual(rechecked["status"], "checked")
        self.assertEqual(rechecked["planned"], planned)
        self.assertNotIn("mapping", rechecked)
        self.assertEqual([path.read_bytes() for path in stage_files], stage_bytes)
        retry = hub_maintenance.stage_migration(
            hub_cfg, source_cfg, owners, stage,
            completed_at=completed_at, missing_timestamp_policy="expire",
            stopped=True, clock=self.clock,
        )
        self.assertEqual(retry["status"], "replayed")
        self.assertTrue(retry["replayed"])
        self.assertEqual(retry["migration"], summary)
        self.assertEqual([path.read_bytes() for path in stage_files], stage_bytes)
        self.assertEqual(file_state(source_db), source_before)
        self.assertEqual(file_state(hub_db), hub_before)

        migrated_store = open_hub(
            str(stage_db), key_source=str(self.key),
            completed_retention=100, clock=self.clock,
        )
        migrated_nodes = HubNodes(migrated_store, origin=ORIGIN, clock=self.clock)
        principal_a = migrated_nodes.authenticate(node_a.credential)
        principal_b = migrated_nodes.authenticate(node_b.credential)
        queue_a = migrated_nodes.queue_for(principal_a, 1800, clock=self.clock)
        queue_b = migrated_nodes.queue_for(principal_b, 1800, clock=self.clock)
        status_a = queue_a.status("shared")
        self.assertEqual([row["state"] for row in status_a["tasks"]], ["queued", "expired"])
        self.assertEqual(status_a["tasks"][0]["revision"], 2)
        self.assertEqual(
            [notice["id"] for notice in status_a["notifications"] if notice["id"] == shared_notice],
            [shared_notice],
        )
        self.assertTrue(any(notice["state"] == "uncertain" for notice in status_a["notifications"]))
        self.assertEqual(queue_b.status("shared")["notifications"][0]["id"], b_notice)
        self.assertEqual(queue_a.status("kept")["tasks"][0]["state"], "completed")
        self.assertEqual(
            queue_a.status("kept")["tasks"][0]["result"]["body"], "Findings KEPT.",
        )
        self.assertEqual(queue_a.status("gone")["tasks"][0]["state"], "expired")
        with self.assertRaises(PublicBridgeError) as expired:
            queue_a.enqueue("gone", "dot", [task()], "none")
        self.assertEqual(expired.exception.code, "BATCH_EXPIRED")
        with self.assertRaises(PublicBridgeError) as denied:
            queue_b.status(status_a["tasks"][0]["task_id"].rsplit(":", 1)[0])
        self.assertEqual(denied.exception.code, "UNKNOWN_BATCH")

    def test_expired_source_task_is_inventoried_in_order_but_not_imported(self):
        hub_cfg, _hub_db, _hub_store, _nodes, (node,) = self.make_hub("hub-expired-source")
        source_cfg, source_db, _store, queue = self.make_source("src-expired-source")
        owners = self.write_json("owners-expired-source.json", {"b": node.node_id})
        queue.enqueue("b", "dot", [task()], "none")
        report = hub_maintenance.stage_migration(
            hub_cfg, source_cfg, owners, self.root / "checked", check_only=True, stopped=True, clock=self.clock,
        )
        self.assertEqual(
            list(report["source_inventory"]["counts"]["tasks_by_state"].items()),
            [("queued", 1), ("claimed", 0), ("completed", 0), ("unverified", 0), ("blocked", 0), ("expired", 0)],
        )
        with closing(sqlite3.connect(str(source_db))) as db, db:
            db.execute("UPDATE tasks SET state = 'expired'")
        stage = self.root / "refused"
        with self.assertRaises(BridgeError) as caught:
            hub_maintenance.stage_migration(
                hub_cfg, source_cfg, owners, stage, stopped=True, clock=self.clock,
            )
        self.assertEqual(caught.exception.code, "MAINTENANCE_SOURCE_INVALID")
        self.assertFalse(stage.exists())

    def test_migration_boundary_table(self):
        def ready(tag, *, retention=DEFAULT_COMPLETED_RETENTION):
            hub_cfg, hub_db, hub_store, _nodes, (node,) = self.make_hub(
                f"hub-{tag}", retention=retention,
            )
            source_cfg, source_db, _store, queue = self.make_source(f"src-{tag}")
            owners = self.write_json(f"owners-{tag}.json", {"b": node.node_id})
            return hub_cfg, hub_db, hub_store, source_cfg, source_db, queue, owners, node

        def finish_task(queue, batch="b"):
            queue.enqueue(batch, "dot", [task()], "none")
            claim, = queue.claim("dot", 1, batch)
            view = queue.get_task("dot", claim["task_id"], claim["claim_token"])
            queue.submit("dot", claim["task_id"], claim["claim_token"], view["revision"], completed())

        for lease_offset, queued in ((0, True), (1, False)):
            with self.subTest(lease_offset=lease_offset):
                hub_cfg, _hub_db, _hub_store, source_cfg, source_db, queue, owners, node = ready(
                    f"lease-{lease_offset}",
                )
                queue.enqueue("b", "dot", [task()], "none")
                queue.claim("dot", 1, "b")
                with closing(sqlite3.connect(str(source_db))) as db, db:
                    db.execute(
                        "UPDATE tasks SET lease_until = ? WHERE id = 'b:1'",
                        (self.now + lease_offset,),
                    )
                stage = self.root / f"lease-stage-{lease_offset}"
                if not queued:
                    with self.assertRaises(BridgeError) as caught:
                        hub_maintenance.stage_migration(
                            hub_cfg, source_cfg, owners, stage, stopped=True, clock=self.clock,
                        )
                    self.assertEqual(caught.exception.code, "MAINTENANCE_ACTIVE_LEASE")
                    self.assertFalse(stage.exists())
                    continue
                report = hub_maintenance.stage_migration(
                    hub_cfg, source_cfg, owners, stage, stopped=True, clock=self.clock,
                )
                self.assertEqual(report["status"], "staged")
                migrated = open_hub(str(stage / "hub.sqlite3"), key_source=str(self.key), clock=self.clock)
                queue_row = HubQueue(
                    migrated, 1800, node.node_id, clock=self.clock,
                ).status("b")["tasks"][0]
                self.assertEqual(queue_row["state"], "queued")
                self.assertIsNone(queue_row["lease_until"])
                self.assertIsNone(queue_row["progress"])

        for delta, expired in ((-100, True), (-99, False)):
            with self.subTest(completion_delta=delta):
                hub_cfg, _hub_db, _hub_store, source_cfg, source_db, queue, owners, node = ready(
                    f"completion-{abs(delta)}", retention=100,
                )
                finish_task(queue)
                rewrite_as(source_db, "standalone", 2)
                completed_at = self.write_json(
                    f"completed-{abs(delta)}.json", {"b:1": self.now + delta},
                )
                stage = self.root / f"completion-stage-{abs(delta)}"
                report = hub_maintenance.stage_migration(
                    hub_cfg, source_cfg, owners, stage, completed_at=completed_at,
                    stopped=True, clock=self.clock,
                )
                self.assertEqual(report["migration"]["expired_tasks"], 1 if expired else 0)
                migrated = open_hub(
                    str(stage / "hub.sqlite3"), key_source=str(self.key),
                    completed_retention=100, clock=self.clock,
                )
                task_row = HubQueue(
                    migrated, 1800, node.node_id, clock=self.clock,
                ).status("b")["tasks"][0]
                self.assertEqual(task_row["state"], "expired" if expired else "completed")
                if expired:
                    self.assertIsNone(task_row["result"])
                else:
                    self.assertEqual(task_row["result"]["body"], "Findings " + MARK + ".")

        # Disabled retention leaves provided timestamps alone but keeps missing-policy behavior.
        hub_cfg, _hub_db, _hub_store, source_cfg, source_db, queue, owners, node = ready(
            "retention-off", retention=DISABLED_COMPLETED_RETENTION,
        )
        finish_task(queue)
        rewrite_as(source_db, "standalone", 2)
        completed_at = self.write_json("completed-old.json", {"b:1": 1})
        stage = self.root / "retention-off-stage"
        report = hub_maintenance.stage_migration(
            hub_cfg, source_cfg, owners, stage, completed_at=completed_at,
            stopped=True, clock=self.clock,
        )
        self.assertEqual(report["migration"]["expired_tasks"], 0)
        migrated = open_hub(str(stage / "hub.sqlite3"), key_source=str(self.key), clock=self.clock)
        self.assertEqual(
            HubQueue(migrated, 1800, node.node_id, clock=self.clock).status("b")["tasks"][0]["state"],
            "completed",
        )

        hub_cfg, _hub_db, _hub_store, source_cfg, source_db, queue, owners, node = ready(
            "retention-off-missing", retention=DISABLED_COMPLETED_RETENTION,
        )
        finish_task(queue)
        rewrite_as(source_db, "standalone", 2)
        blocked_stage = self.root / "retention-off-blocked"
        with self.assertRaises(BridgeError) as caught:
            hub_maintenance.stage_migration(
                hub_cfg, source_cfg, owners, blocked_stage, stopped=True, clock=self.clock,
            )
        self.assertEqual(caught.exception.code, "MAINTENANCE_MISSING_TIMESTAMP")
        self.assertFalse(blocked_stage.exists())
        expired_stage = self.root / "retention-off-expired"
        expired_report = hub_maintenance.stage_migration(
            hub_cfg, source_cfg, owners, expired_stage, missing_timestamp_policy="expire",
            stopped=True, clock=self.clock,
        )
        self.assertEqual(expired_report["migration"]["expired_tasks"], 1)
        self.assertEqual(expired_report["migration"]["expired_batches"], 1)

        cutoff = self.now - VERIFY_CACHE_SECONDS
        for offset, allowed in ((0, True), (1, False)):
            with self.subTest(verification_offset=offset):
                hub_cfg, _hub_db, _hub_store, source_cfg, source_db, queue, owners, _node = ready(
                    f"verify-{offset}",
                )
                queue.enqueue("b", "dot", [task()], "none")
                with closing(sqlite3.connect(str(source_db))) as db, db:
                    db.execute(
                        "INSERT INTO event_verifications(ticket, worker, subscription_id, created_at) "
                        "VALUES ('ticket-1', 'dot', 'sub-old', ?)",
                        (cutoff + offset,),
                    )
                stage = self.root / f"verify-stage-{offset}"
                if not allowed:
                    with self.assertRaises(BridgeError) as caught:
                        hub_maintenance.stage_migration(
                            hub_cfg, source_cfg, owners, stage, stopped=True, clock=self.clock,
                        )
                    self.assertEqual(caught.exception.code, "MAINTENANCE_UNSUPPORTED")
                    self.assertFalse(stage.exists())
                    continue
                report = hub_maintenance.stage_migration(
                    hub_cfg, source_cfg, owners, stage, stopped=True, clock=self.clock,
                )
                self.assertEqual(report["status"], "staged")
                self.assertEqual(report["migration"]["dropped_notifications"], 0)
                self.assertEqual(
                    database_counts(stage / "hub.sqlite3", ("event_verifications",))
                    ["event_verifications"],
                    0,
                )

    def test_migration_keeps_recorded_submission_times_and_never_invents_them(self):
        def make(label, *, version=3, unknown_by=None, flagged=False, retention=DEFAULT_COMPLETED_RETENTION):
            hub_cfg, hub_db, _store, _nodes, (node,) = self.make_hub(f"hub-{label}", retention=retention)
            source_cfg, source_db, _source, queue = self.make_source(f"src-{label}")
            queue.enqueue("b", "dot", [task()], "none")
            claim, = queue.claim("dot", 1)
            queue.submit("dot", claim["task_id"], claim["claim_token"], 1, completed())
            with closing(sqlite3.connect(source_db)) as db, db:
                if unknown_by is not None:
                    db.execute("UPDATE tasks SET terminal_at = NULL, unknown_by = ?", (unknown_by,))
                db.execute(
                    "UPDATE tasks SET review_generation = ?, progress = 'Halfway.'", (3 if flagged else 0,),
                )
            if version == 2:
                rewrite_as(source_db, "standalone", 2)
            owners = self.write_json(f"owners-{label}.json", {"b": node.node_id})
            stage = self.root / f"stage-{label}"

            def migrate(*, completed_at=None, **options):
                before = source_db.read_bytes(), hub_db.read_bytes()
                if completed_at is not None:
                    completed_at = self.write_json(f"times-{label}.json", {"b:1": completed_at})
                try:
                    hub_maintenance.stage_migration(
                        hub_cfg, source_cfg, owners, stage, completed_at=completed_at, stopped=True,
                        clock=self.clock, **options,
                    )
                except BridgeError as error:
                    self.assertFalse(stage.exists())
                    return error.code
                finally:
                    self.assertEqual((source_db.read_bytes(), hub_db.read_bytes()), before)
                with closing(sqlite3.connect(stage / "hub.sqlite3")) as db:
                    self.assertEqual(db.execute("SELECT COUNT(*) FROM hub_incident_events").fetchone()[0], 0)
                    self.assertEqual(db.execute("SELECT lost_through FROM hub_incident_loss").fetchone()[0], self.now)
                    return db.execute(
                        """SELECT state, terminal_at, expired_at, unknown_by, review_generation, result IS NULL,
                                  progress IS NULL,
                                  COALESCE(payload, progress, claim_token, claimed_at, lease_until) IS NULL
                           FROM tasks""",
                    ).fetchone()
            return migrate

        conflict, missing = "MAINTENANCE_CONFLICT", "MAINTENANCE_MISSING_TIMESTAMP"
        observed = make("observed", flagged=True)
        disputed = make("disputed", retention=DISABLED_COMPLETED_RETENTION)
        overdue, just_due, kept = (
            make(f"retain-{limit}", flagged=True, retention=limit) for limit in (100, 200, 201)
        )
        ahead = make("ahead")
        unknown = make("unknown", unknown_by=NOW - 7, flagged=True)
        lapsed = make("lapsed", unknown_by=NOW - 7, flagged=True)
        older, dropped = make("older", version=2), make("dropped", version=2)
        self.now = NOW - 1
        self.assertEqual(ahead(), "MAINTENANCE_SOURCE_INVALID")
        self.now = NOW + 200
        self.assertEqual(disputed(completed_at=NOW - 1), conflict)
        self.assertEqual(observed(completed_at=NOW), ("completed", NOW, None, None, 3, 0, 0, 0))
        for expired in (overdue, just_due):
            self.assertEqual(expired(), ("expired", NOW, self.now, None, 0, 1, 1, 1))
        self.assertEqual(kept(), ("completed", NOW, None, None, 3, 0, 0, 0))
        self.assertEqual(unknown(), missing)
        self.assertEqual(unknown(completed_at=NOW), ("completed", NOW, None, NOW - 7, 3, 0, 0, 0))
        self.assertEqual(
            lapsed(missing_timestamp_policy="expire"), ("expired", self.now, self.now, NOW - 7, 0, 1, 1, 1),
        )
        self.assertEqual(older(completed_at=NOW), ("completed", NOW, None, self.now, 0, 0, 0, 0))
        self.assertEqual(
            dropped(missing_timestamp_policy="expire"), ("expired", self.now, self.now, self.now, 0, 1, 1, 1),
        )

    def test_migration_refuses_work_for_a_suspended_worker(self):
        def suspend(database, worker):
            with _Store(str(database), mode="hub", key_source=str(self.key), clock=self.clock).transaction() as db:
                set_suspended_in(db, worker, True, self.now)

        hub_cfg, hub_db, hub_store, _nodes, (node,) = self.make_hub("held-target")
        source_cfg, source_db, _store, queue = self.make_source("held-source")
        queue.enqueue("b", "dot", [task()], "none")
        owners = self.write_json("held-owners.json", {"b": node.node_id})
        stage = self.root / "held-stage"

        def migrate(**options):
            return hub_maintenance.stage_migration(
                hub_cfg, source_cfg, owners, stage, stopped=True, clock=self.clock, **options,
            )

        # A hold on a Worker that the source never names does not block the import and survives it.
        suspend(hub_db, "other")
        self.assertEqual(migrate(check_only=True)["inventory"]["suspended_workers"], ["other"])
        prepared_db = self.root / "held-copy.sqlite3"
        hub_maintenance._backup_sqlite(hub_db, prepared_db)
        prepared = prepare_migration(
            source_db=source_db, staged_db=prepared_db, config=Config.load(hub_cfg), key_path=self.key,
            hub_id=hub_store.store_id, owners={"b": node.node_id}, completed_at={},
            policy="block", now=self.now, clock=self.clock,
        )
        suspend(prepared_db, "dot")
        with self.assertRaises(BridgeError) as caught:
            prepared.apply()
        self.assertEqual(caught.exception.code, "MAINTENANCE_WORKER_SUSPENDED")
        self.assertEqual(database_counts(prepared_db, ("tasks", "batches")), {"tasks": 0, "batches": 0})

        # Any one kind of source record that names the held Worker is enough.
        named = {
            "tasks": (), "notifications": (),
            "event_subscriptions": (
                "INSERT INTO event_subscriptions(id, worker, url, secret, verified_at, expires_at) "
                "VALUES ('sub', 'other', ?, ?, ?, ?)", (URL, SECRET_BYTES, self.now, self.now + 1000),
            ),
            "event_verifications": (
                "INSERT INTO event_verifications(ticket, worker, subscription_id, created_at) "
                "VALUES ('ticket', 'other', 'sub', ?)", (self.now - VERIFY_CACHE_SECONDS,),
            ),
        }
        for table, insert in named.items():
            with closing(sqlite3.connect(str(source_db))) as db, db:
                if insert:
                    db.execute(*insert)
                else:
                    db.execute(f"UPDATE {table} SET worker = 'other'")
            before = file_state(source_db), file_state(hub_db)
            for check_only in (True, False):
                with self.subTest(table=table, check_only=check_only):
                    with self.assertRaises(BridgeError) as caught:
                        migrate(check_only=check_only)
                    self.assertEqual(caught.exception.code, "MAINTENANCE_WORKER_SUSPENDED")
                    self.assertFalse(stage.exists())
                    self.assertEqual((file_state(source_db), file_state(hub_db)), before)
            with closing(sqlite3.connect(str(source_db))) as db, db:
                if insert:
                    db.execute(f"DELETE FROM {table}")
                else:
                    db.execute(f"UPDATE {table} SET worker = 'dot'")

        report = migrate()
        self.assertEqual(report["inventory"]["suspended_workers"], ["other"])

    def test_prepared_migration_preview_copy_apply_and_verify_interface(self):
        hub_cfg, _hub_db, hub_store, _nodes, (node,) = self.make_hub("direct-target")
        source_cfg, source_db, _source_store, queue = self.make_source("direct-source")
        queue.enqueue("b", "dot", [task()], "none")
        claim, = queue.claim("dot", 1, "b")
        view = queue.get_task("dot", claim["task_id"], claim["claim_token"])
        queue.submit("dot", claim["task_id"], claim["claim_token"], view["revision"], completed())
        with closing(sqlite3.connect(str(source_db))) as db, db:
            db.execute(
                "INSERT INTO event_subscriptions(id, worker, url, secret, verified_at, expires_at, "
                "previous_secret, rotate_until) VALUES ('sub-old', 'dot', ?, ?, ?, ?, NULL, NULL)",
                (URL, SECRET_BYTES, self.now, self.now + 1000),
            )
        staged_db = self.root / "private-copy.sqlite3"
        hub_maintenance._backup_sqlite(Path(hub_store.database), staged_db)
        hub_maintenance._finalize_single_file(staged_db)
        config = Config.load(hub_cfg)
        completed_at = {"b:1": self.now}
        owners = {"b": node.node_id}
        prepared = prepare_migration(
            source_db=source_db, staged_db=staged_db, config=config, key_path=self.key,
            hub_id=hub_store.store_id, owners=owners, completed_at=completed_at,
            policy="block", now=self.now, clock=self.clock,
        )
        self.assertIsInstance(prepared, PreparedMigration)
        stage_before = staged_db.read_bytes()
        expected_preview = {
            "batches": 1, "tasks": 1, "changes": 0, "notifications": 1,
            "dropped_notifications": 0, "subscriptions": 1, "expired_tasks": 0,
            "expired_batches": 0, "dropped_verifications": 0,
        }
        preview = prepared.preview()
        self.assertEqual(preview, expected_preview)
        self.assertIsNot(preview, prepared.preview())
        preview["batches"] = 99
        self.assertEqual(prepared.preview(), expected_preview)
        self.assertEqual(staged_db.read_bytes(), stage_before)

        applied = prepared.apply()
        self.assertIsInstance(applied, AppliedMigration)
        with self.assertRaises(TypeError):
            vars(applied)
        exposed = repr({slot: getattr(applied, slot) for slot in AppliedMigration.__slots__})
        self.assertNotIn(MARK, exposed)
        self.assertNotIn(SECRET, exposed)
        self.assertNotIn("SECRET-MARKER", exposed)
        self.assertNotIn(URL, exposed)
        self.assertEqual(prepared.preview(), expected_preview)

        hub_maintenance._finalize_single_file(staged_db)
        hub_maintenance._validate_hub_snapshot_image(
            staged_db, config=config, key_path=self.key,
            expected_store_id=hub_store.store_id, clock=self.clock,
        )
        finalized = staged_db.read_bytes()
        verified = applied.verify()
        self.assertIsInstance(verified, VerifiedImport)
        self.assertEqual(set(verified.mapping), {
            "batches", "tasks", "notifications", "changes", "subscriptions",
        })
        self.assertEqual(verified.summary["batches"], 1)
        self.assertEqual(verified.summary["subscriptions"], 1)
        self.assertEqual(verified.summary["source_batches"], 1)
        self.assertEqual(verified.summary["source_tasks"], 1)
        self.assertEqual(verified.summary["source_changes"], 0)
        self.assertEqual(verified.summary["source_notifications"], 1)
        self.assertEqual(staged_db.read_bytes(), finalized)

    def test_migration_rejects_rotation_errors_with_stable_contract(self):
        hub_cfg, hub_db, _hub_store, _nodes, (node,) = self.make_hub("rotation-hub")
        source_cfg, source_db, _store, queue = self.make_source("rotation-source")
        queue.enqueue("b", "dot", [task()], "none")
        owners = self.write_json("rotation-owners.json", {"b": node.node_id})
        hub_before = file_state(hub_db)
        for label, previous, rotate_until in (
            ("previous-only", SECRET_BYTES, None),
            ("rotate-only", None, self.now + 50),
            ("short-previous", b"short", self.now + 50),
            ("non-int-rotate", SECRET_BYTES, "soon"),
        ):
            with self.subTest(label=label):
                with closing(sqlite3.connect(str(source_db))) as db, db:
                    db.execute("DELETE FROM event_subscriptions")
                    db.execute(
                        "INSERT INTO event_subscriptions(id, worker, url, secret, verified_at, "
                        "expires_at, previous_secret, rotate_until) VALUES ('sub-old', 'dot', ?, ?, ?, ?, ?, ?)",
                        (
                            URL, SECRET_BYTES, self.now, self.now + 1000,
                            previous, rotate_until,
                        ),
                    )
                subtest_source_before = file_state(source_db)
                stage = self.root / f"rotation-stage-{label}"
                with self.assertRaises(BridgeError) as caught:
                    hub_maintenance.stage_migration(
                        hub_cfg, source_cfg, owners, stage, stopped=True, clock=self.clock,
                    )
                self.assertEqual(caught.exception.code, "MAINTENANCE_UNSUPPORTED")
                self.assertEqual(
                    str(caught.exception), "A standalone subscription rotation record is unsupported.",
                )
                self.assertFalse(stage.exists())
                self.assertEqual(file_state(source_db), subtest_source_before)
                self.assertEqual(file_state(hub_db), hub_before)

        with closing(sqlite3.connect(str(source_db))) as db, db:
            db.execute("DELETE FROM event_subscriptions")
            db.execute(
                "INSERT INTO event_subscriptions(id, worker, url, secret, verified_at, "
                "expires_at, previous_secret, rotate_until) VALUES ('sub-old', 'dot', ?, ?, ?, ?, ?, ?)",
                (URL, SECRET_BYTES, self.now, self.now + 1000, SECRET_BYTES, self.now + 50),
            )
        source_before_valid = file_state(source_db)
        stage = self.root / "rotation-valid-stage"
        report = hub_maintenance.stage_migration(
            hub_cfg, source_cfg, owners, stage, stopped=True, clock=self.clock,
        )
        self.assertEqual(report["status"], "staged")
        self.assertEqual(file_state(source_db), source_before_valid)
        self.assertEqual(file_state(hub_db), hub_before)
        with closing(sqlite3.connect(str(stage / "hub.sqlite3"))) as db:
            self.assertEqual(
                db.execute(
                    "SELECT rotate_until, previous_secret IS NOT NULL, verified_at, expires_at "
                    "FROM event_subscriptions",
                ).fetchall(),
                [(self.now + 50, 1, self.now, self.now + 1000)],
            )

    def test_migration_import_rollback_mapping_verification_and_busy_boundaries(self):
        self.assertIs(hub_maintenance.MaintenanceError, LeafMaintenanceError)

        def fixture(tag):
            hub_cfg, hub_db, hub_store, _nodes, (node,) = self.make_hub(f"fail-hub-{tag}")
            source_cfg, source_db, _store, queue = self.make_source(f"fail-src-{tag}")
            queue.enqueue("b", "dot", [task()], "none")
            owners = self.write_json(f"fail-owners-{tag}.json", {"b": node.node_id})
            return hub_cfg, hub_db, hub_store, source_cfg, source_db, owners, node

        for label, failure, expected_code in (
            ("runtime", RuntimeError("simulated import failure"), "MAINTENANCE_IMPORT_FAILED"),
            (
                "maintenance",
                hub_maintenance.MaintenanceError("MAINTENANCE_IO", "simulated maintenance failure"),
                "MAINTENANCE_IO",
            ),
        ):
            with self.subTest(label=label):
                hub_cfg, hub_db, _hub_store, source_cfg, source_db, owners, _node = fixture(label)
                stage = self.root / f"fail-stage-{label}"
                source_before = file_state(source_db)
                hub_before = file_state(hub_db)
                with patch(
                    "babojubus.storage._hub_storage.RecordAccessor.seal_task_payload",
                    side_effect=failure,
                ):
                    with self.assertRaises(BridgeError) as caught:
                        hub_maintenance.stage_migration(
                            hub_cfg, source_cfg, owners, stage, stopped=True, clock=self.clock,
                        )
                self.assertEqual(caught.exception.code, expected_code)
                self.assertFalse(stage.exists())
                self.assertEqual([p.name for p in self.root.iterdir() if p.name.startswith(f".{stage.name}.tmp-")], [])
                self.assertEqual(file_state(source_db), source_before)
                self.assertEqual(file_state(hub_db), hub_before)

        hub_cfg, _hub_db, _hub_store, source_cfg, _source_db, owners, _node = fixture("verify")
        stage = self.root / "mapping-failure-stage"
        real_finalize = hub_maintenance._finalize_single_file
        calls = []

        def corrupt_after_apply(database):
            real_finalize(database)
            calls.append(Path(database))
            if len(calls) == 2:
                with closing(sqlite3.connect(str(database))) as db, db:
                    db.execute(
                        "UPDATE dispatcher_batches SET local_id = 'unexpected' WHERE local_id = 'b'",
                    )

        with patch.object(hub_maintenance, "_finalize_single_file", side_effect=corrupt_after_apply):
            with self.assertRaises(BridgeError) as caught:
                hub_maintenance.stage_migration(
                    hub_cfg, source_cfg, owners, stage, stopped=True, clock=self.clock,
                )
        self.assertEqual(caught.exception.code, "MAINTENANCE_IMPORT_FAILED")
        self.assertFalse(stage.exists())
        self.assertEqual([p.name for p in self.root.iterdir() if p.name.startswith(f".{stage.name}.tmp-")], [])

        for suspended in ("source", "target"):
            with self.subTest(busy=suspended):
                hub_cfg, hub_db, _hub_store, source_cfg, source_db, owners, _node = fixture(f"busy-{suspended}")
                writer = sqlite3.connect(str(source_db if suspended == "source" else hub_db))
                writer.execute("BEGIN IMMEDIATE")
                try:
                    stage = self.root / f"busy-stage-{suspended}"
                    with self.assertRaises(BridgeError) as caught:
                        hub_maintenance.stage_migration(
                            hub_cfg, source_cfg, owners, stage, stopped=True, clock=self.clock,
                        )
                    self.assertEqual(caught.exception.code, "MAINTENANCE_BUSY")
                    self.assertFalse(stage.exists())
                finally:
                    writer.rollback()
                    writer.close()

        hub_cfg, _hub_db, _hub_store, source_cfg, _source_db, owners, _node = fixture("hub-busy")
        config = Config.load(hub_cfg)
        with hub_instance.own(config):
            stage = self.root / "hub-busy-stage"
            with self.assertRaises(BridgeError) as caught:
                hub_maintenance.stage_migration(
                    hub_cfg, source_cfg, owners, stage, stopped=True, clock=self.clock,
                )
            self.assertEqual(caught.exception.code, "MAINTENANCE_BUSY")
            self.assertFalse(stage.exists())


if __name__ == "__main__":
    unittest.main()
