import json
import os
import sqlite3
import tempfile
import unittest
from contextlib import closing
from pathlib import Path
from unittest.mock import patch

from babojubus.maintenance import _maintenance_publication as publication
from babojubus.maintenance import hub_maintenance
from babojubus.hub._hub_nodes import HubNodes
from babojubus.storage._hub_storage import generate_hub_key
from babojubus.core._retention_policy import DEFAULT_COMPLETED_RETENTION
from babojubus.storage._storage import _Store, open_hub
from babojubus.maintenance._image_inspection import inspect_hub_database
from babojubus.core.errors import BridgeError
from babojubus.queue.queue import HubQueue, Queue
from test_hub_maintenance import (
    NOW,
    ORIGIN,
    hub_config,
    standalone_config,
    task,
    write_private,
)


class MaintenanceFollowupTests(unittest.TestCase):
    def setUp(self):
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        os.chmod(self.root, 0o700)
        self.key = self.root / "hub.key"
        generate_hub_key(self.key)
        self.now = NOW
        self.clock = lambda: self.now

    def make_hub(self, name, *, database_name=None):
        config_path, _default_db = hub_config(self.root, name, "hub.key")
        database = self.root / (database_name or f"{name}.sqlite3")
        if database_name is not None:
            document = json.loads(config_path.read_text())
            document["database"] = database_name
            write_private(config_path, json.dumps(document))
        database.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
        store = open_hub(
            str(database), key_source=str(self.key),
            completed_retention=DEFAULT_COMPLETED_RETENTION, clock=self.clock,
        )
        nodes = HubNodes(store, origin=ORIGIN, clock=self.clock)
        enrollment = nodes.redeem(nodes.issue_invite(ttl=3600).invitation)
        return config_path, database, store, nodes, enrollment

    def test_outputs_reject_symlinked_reserved_parent_even_for_missing_leaf(self):
        config_path, database, store, nodes, enrollment = self.make_hub(
            "alias-hub", database_name="real/hub.sqlite3",
        )
        backup_dir = self.root / "backup"
        hub_maintenance.backup(config_path, backup_dir, stopped=True, clock=self.clock)
        (self.root / "alias").symlink_to(database.parent, target_is_directory=True)
        document = json.loads(config_path.read_text())
        document["database"] = "alias/physical-stage/hub.sqlite3"
        write_private(config_path, json.dumps(document))
        stage = self.root / "real" / "physical-stage"
        configured_database = self.root / "alias" / "physical-stage" / "hub.sqlite3"
        self.assertFalse(configured_database.exists())
        with self.assertRaises(BridgeError) as caught:
            hub_maintenance.stage_restore(config_path, backup_dir, stage, clock=self.clock)
        self.assertEqual(caught.exception.code, "MAINTENANCE_UNSAFE_PATH")
        self.assertFalse(configured_database.exists())
        self.assertFalse(stage.exists())

    def test_hub_database_parent_traversal_is_rejected_before_normalization(self):
        config_path, _database, _store, _nodes, _enrollment = self.make_hub("traversal-hub")
        nested = self.root / "nested" / "deep"
        nested.mkdir(parents=True, mode=0o700)
        (self.root / "alias").symlink_to(nested, target_is_directory=True)
        document = json.loads(config_path.read_text())
        document["database"] = "alias/../traversal-hub.sqlite3"
        write_private(config_path, json.dumps(document))
        output = self.root / "traversal-hub-backup"
        with self.assertRaises(BridgeError) as caught:
            hub_maintenance.backup(config_path, output, stopped=True, clock=self.clock)
        self.assertEqual(caught.exception.code, "MAINTENANCE_UNSAFE_PATH")
        self.assertFalse(output.exists())

    def test_standalone_database_parent_traversal_is_rejected_before_normalization(self):
        hub_cfg, _hub_db, _hub_store, _hub_nodes, node = self.make_hub("traversal-target")
        source_cfg, source_db = standalone_config(self.root, "traversal-source")
        Queue(_Store(str(source_db), clock=self.clock), 1800, clock=self.clock).enqueue(
            "legacy", "dot", [task()], "none",
        )
        nested = self.root / "nested" / "deep"
        nested.mkdir(parents=True, mode=0o700)
        (self.root / "alias").symlink_to(nested, target_is_directory=True)
        document = json.loads(source_cfg.read_text())
        document["database"] = "alias/../traversal-source.sqlite3"
        write_private(source_cfg, json.dumps(document))
        owners = self.root / "traversal-owners.json"
        write_private(owners, json.dumps({"legacy": node.node_id}))
        stage = self.root / "traversal-stage"
        with self.assertRaises(BridgeError) as caught:
            hub_maintenance.stage_migration(
                hub_cfg, source_cfg, owners, stage, stopped=True, clock=self.clock,
            )
        self.assertEqual(caught.exception.code, "MAINTENANCE_UNSAFE_PATH")
        self.assertFalse(stage.exists())

    def test_migration_quarantines_pending_with_unresolved_attempt_as_uncertain(self):
        for attempt_state in ("sending", "uncertain"):
            with self.subTest(attempt_state=attempt_state):
                hub_cfg, _hub_db, _hub_store, _nodes, node = self.make_hub(
                    f"quarantine-hub-{attempt_state}",
                )
                source_cfg, source_db = standalone_config(
                    self.root, f"quarantine-source-{attempt_state}",
                )
                source_store = _Store(str(source_db), clock=self.clock)
                queue = Queue(source_store, 1800, clock=self.clock)
                notice_id = queue.enqueue("legacy", "dot", [task()], "events")
                with closing(sqlite3.connect(str(source_db))) as db, db:
                    db.execute(
                        "INSERT INTO deliveries(notification, sequence, transport, state, detail, updated_at) "
                        "VALUES (?, 1, 'mcp-events', ?, NULL, ?)",
                        (notice_id, attempt_state, self.now),
                    )
                owners = self.root / f"owners-{attempt_state}.json"
                write_private(owners, json.dumps({"legacy": node.node_id}))
                stage = self.root / f"quarantine-stage-{attempt_state}"
                report = hub_maintenance.stage_migration(
                    hub_cfg, source_cfg, owners, stage, stopped=True, clock=self.clock,
                )
                self.assertEqual(report["status"], "staged")
                with closing(sqlite3.connect(str(stage / "hub.sqlite3"))) as db:
                    self.assertEqual(
                        db.execute(
                            "SELECT state, detail FROM notifications WHERE id = ?", (notice_id,),
                        ).fetchone(),
                        ("uncertain", None),
                    )
                    self.assertEqual(
                        db.execute(
                            "SELECT sequence, state FROM deliveries WHERE notification = ?",
                            (notice_id,),
                        ).fetchall(),
                        [(1, attempt_state)],
                    )

    def test_malformed_hub_pending_with_unresolved_attempt_is_rejected_on_backup(self):
        for attempt_state in ("sending", "uncertain"):
            with self.subTest(attempt_state=attempt_state):
                config_path, database, store, nodes, enrollment = self.make_hub(
                    f"malformed-hub-{attempt_state}",
                )
                notice_id = HubQueue(
                    store, 1800, enrollment.node_id, clock=self.clock,
                ).enqueue("bad", "dot", [task()], "events")
                with closing(sqlite3.connect(str(database))) as db, db:
                    db.execute(
                        "INSERT INTO deliveries(notification, sequence, transport, state, detail, updated_at) "
                        "VALUES (?, 1, 'mcp-events', ?, NULL, ?)",
                        (notice_id, attempt_state, self.now),
                    )
                with self.assertRaisesRegex(ValueError, "Hub notification record is invalid"):
                    inspect_hub_database(str(database), key_source=self.key, clock=self.clock)
                output = self.root / f"malformed-backup-{attempt_state}"
                with self.assertRaises(BridgeError) as caught:
                    hub_maintenance.backup(config_path, output, stopped=True, clock=self.clock)
                self.assertEqual(caught.exception.code, "MAINTENANCE_SNAPSHOT_INVALID")
                self.assertFalse(output.exists())

    def test_backup_fsyncs_created_parent_chain_and_stages_config_in_its_parent(self):
        config_path, _database, store, nodes, enrollment = self.make_hub("durable-followup")
        HubQueue(store, 1800, enrollment.node_id, clock=self.clock).enqueue(
            "durable", "dot", [task()], "none",
        )
        config_out = self.root / "config-area" / "config.json"
        output = self.root / "fresh" / "nested" / "backup"
        real_fsync_path = publication.sync_path
        synced_dirs = []

        def record_fsync(path, *, directory=False):
            if directory:
                synced_dirs.append(Path(path))
            return real_fsync_path(path, directory=directory)

        real_publish = publication.publish_no_clobber
        published = []

        def record_publish(temp, final):
            if final == config_out:
                published.append((Path(temp), Path(final)))
            return real_publish(temp, final)

        with patch.object(publication, "sync_path", side_effect=record_fsync), \
                patch.object(publication, "publish_no_clobber", side_effect=record_publish):
            report = hub_maintenance.backup(
                config_path, output, config_out=config_out, stopped=True, clock=self.clock,
            )
        self.assertEqual(report["status"], "backed_up")
        self.assertIn(self.root, synced_dirs)
        self.assertIn(self.root / "fresh", synced_dirs)
        self.assertIn(self.root / "fresh" / "nested", synced_dirs)
        self.assertEqual(len(published), 1)
        staged_temp, staged_final = published[0]
        self.assertEqual(staged_temp.parent, config_out.parent)
        self.assertEqual(staged_final, config_out)
        self.assertEqual(sorted(path.name for path in output.iterdir()), ["hub.sqlite3", "manifest.json"])
        self.assertEqual(config_out.read_bytes(), config_path.read_bytes())

    def test_backup_rejects_config_output_overlap_in_both_directions_before_mkdir(self):
        config_path, _database, _store, _nodes, _enrollment = self.make_hub("overlap-hub")
        config_out = self.root / "overlap-config.json"
        bundle = config_out / "bundle"
        with self.assertRaises(BridgeError) as caught:
            hub_maintenance.backup(
                config_path, bundle, config_out=config_out, stopped=True, clock=self.clock,
            )
        self.assertEqual(caught.exception.code, "MAINTENANCE_CONFLICT")
        self.assertFalse(config_out.exists())
        self.assertFalse(bundle.exists())

        bundle = self.root / "overlap-bundle"
        with self.assertRaises(BridgeError) as caught:
            hub_maintenance.backup(
                config_path, bundle, config_out=bundle / "config.json",
                stopped=True, clock=self.clock,
            )
        self.assertEqual(caught.exception.code, "MAINTENANCE_CONFLICT")
        self.assertFalse(bundle.exists())

    def test_backup_reports_partial_output_when_bundle_publication_fails_after_config(self):
        config_path, _database, _store, _nodes, _enrollment = self.make_hub("partial-output-hub")
        output = self.root / "partial-backup"
        config_out = self.root / "partial-config.json"
        real_publish = publication.publish_no_clobber

        def fail_bundle(staged, final):
            if Path(final) == output:
                raise hub_maintenance.MaintenanceError("MAINTENANCE_IO", "simulated bundle failure")
            return real_publish(staged, final)

        with patch.object(publication, "publish_no_clobber", side_effect=fail_bundle):
            with self.assertRaises(BridgeError) as caught:
                hub_maintenance.backup(
                    config_path, output, config_out=config_out, stopped=True, clock=self.clock,
                )
        self.assertEqual(caught.exception.code, "MAINTENANCE_PARTIAL_OUTPUT")
        message = str(caught.exception)
        self.assertIn(str(config_out), message)
        self.assertIn(str(output), message)
        self.assertIn("retry", message.lower())
        self.assertFalse(output.exists())
        self.assertTrue(config_out.is_file())
        self.assertEqual(config_out.read_bytes(), config_path.read_bytes())
        self.assertEqual([path.name for path in self.root.iterdir() if path.name.startswith(".")], [])
        retry = self.root / "partial-backup-retry"
        report = hub_maintenance.backup(config_path, retry, stopped=True, clock=self.clock)
        self.assertEqual(report["status"], "backed_up")
        self.assertEqual(config_out.read_bytes(), config_path.read_bytes())


if __name__ == "__main__":
    unittest.main()
