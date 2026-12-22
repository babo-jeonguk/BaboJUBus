import errno
import json
import os
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from babojubus import hub_maintenance
from babojubus._hub_nodes import HubNodes
from babojubus._hub_storage import generate_hub_key
from babojubus._retention_policy import DEFAULT_COMPLETED_RETENTION
from babojubus._storage import _Store, open_hub
from babojubus.errors import BridgeError
from babojubus.queue import HubQueue, Queue
from test_hub_maintenance import (
    NOW,
    ORIGIN,
    hub_config,
    standalone_config,
    task,
    write_private,
)


class MaintenancePublicationTests(unittest.TestCase):
    def setUp(self):
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        os.chmod(self.root, 0o700)
        self.key = self.root / "hub.key"
        generate_hub_key(self.key)
        self.now = NOW
        self.clock = lambda: self.now

    def open_hub_store(self, database, *, retention=DEFAULT_COMPLETED_RETENTION):
        return open_hub(
            str(database), key_source=str(self.key),
            completed_retention=retention, clock=self.clock,
        )

    def make_hub(self, name):
        config_path, database = hub_config(self.root, name, "hub.key")
        store = self.open_hub_store(database)
        nodes = HubNodes(store, origin=ORIGIN, clock=self.clock)
        enrollment = nodes.redeem(nodes.issue_invite(ttl=3600).invitation)
        return config_path, database, store, enrollment

    def assert_no_hidden_publications(self):
        self.assertEqual([path.name for path in self.root.iterdir() if path.name.startswith(".")], [])

    def test_directory_only_outputs_and_atomic_no_clobber(self):
        config_path, database, store, enrollment = self.make_hub("pubhub")
        queue = HubQueue(store, 1800, enrollment.node_id, clock=self.clock)
        queue.enqueue("pubbatch", "dot", [task()], "none")

        # File-looking names are still directory generations, never split sidecar layouts.
        backup_dir = self.root / "backup.sqlite3"
        report = hub_maintenance.backup(
            config_path, backup_dir, stopped=True, clock=self.clock,
        )
        self.assertEqual(report["status"], "backed_up")
        self.assertEqual(report["database"], str(backup_dir / "hub.sqlite3"))
        self.assertEqual(report["manifest"], str(backup_dir / "manifest.json"))
        self.assertTrue(backup_dir.is_dir())
        self.assertEqual(
            sorted(path.name for path in backup_dir.iterdir()),
            ["hub.sqlite3", "manifest.json"],
        )
        self.assertFalse((self.root / "backup.sqlite3.manifest.json").exists())

        stage = self.root / "restored.sqlite3"
        restored = hub_maintenance.stage_restore(
            config_path, backup_dir, stage, expected_hub_id=store.store_id, clock=self.clock,
        )
        self.assertEqual(restored["status"], "staged")
        self.assertTrue(stage.is_dir())
        self.assertEqual(
            sorted(path.name for path in stage.iterdir()),
            ["hub.sqlite3", "maintenance.json"],
        )
        # Single-file snapshot layouts are no longer accepted.
        rejected = self.root / "rejected-from-file"
        with self.assertRaises(BridgeError):
            hub_maintenance.stage_restore(
                config_path, backup_dir / "hub.sqlite3", rejected, clock=self.clock,
            )
        self.assertFalse(rejected.exists())

        # No-replace publication must not replace an existing empty directory even when a
        # pre-publication existence check is raced or bypassed.
        temp_dir = self.root / "temp-generation"
        temp_dir.mkdir(mode=0o700)
        write_private(temp_dir / "hub.sqlite3", b"new")
        existing = self.root / "existing-empty"
        existing.mkdir(mode=0o700)
        with patch("babojubus.hub_maintenance.os.path.lexists", return_value=False):
            with self.assertRaises(BridgeError) as caught:
                hub_maintenance._publish_no_clobber(temp_dir, existing)
        self.assertEqual(caught.exception.code, "MAINTENANCE_CONFLICT")
        self.assertTrue(existing.is_dir())
        self.assertEqual(list(existing.iterdir()), [])
        self.assertTrue((temp_dir / "hub.sqlite3").exists())
        self.assert_no_hidden_publications()

    def test_durable_errors_propagate_and_rollback_publication_failure(self):
        config_path, _database, store, enrollment = self.make_hub("durablehub")
        HubQueue(store, 1800, enrollment.node_id, clock=self.clock).enqueue(
            "durablebatch", "dot", [task()], "none",
        )
        real_fsync_path = hub_maintenance._fsync_path

        def fail_parent_fsync(path, *, directory=False):
            if Path(path) == self.root and directory:
                raise hub_maintenance.MaintenanceError("MAINTENANCE_IO", "simulated fsync failure")
            return real_fsync_path(path, directory=directory)

        output = self.root / "durable-backup"
        with patch("babojubus.hub_maintenance._fsync_path", side_effect=fail_parent_fsync):
            with self.assertRaises(BridgeError) as caught:
                hub_maintenance.backup(config_path, output, stopped=True, clock=self.clock)
        self.assertEqual(caught.exception.code, "MAINTENANCE_IO")
        self.assertFalse(output.exists())
        self.assert_no_hidden_publications()

        # The lower-level durability helper must not swallow fsync errors.
        with patch("babojubus.hub_maintenance.os.fsync", side_effect=OSError("simulated")):
            with self.assertRaises(BridgeError) as caught:
                hub_maintenance._fsync_path(self.root, directory=True)
        self.assertEqual(caught.exception.code, "MAINTENANCE_IO")

    def test_oversized_migration_receipt_is_rejected_before_publication(self):
        hub_cfg, _hub_db, _hub_store, node = self.make_hub("receipthub")
        source_cfg, source_db = standalone_config(self.root, "receiptsource")
        source_store = _Store(str(source_db), clock=self.clock)
        Queue(source_store, 1800, clock=self.clock).enqueue("legacy", "dot", [task()], "none")
        owners = self.root / "owners.json"
        write_private(owners, json.dumps({"legacy": node.node_id}))
        stage = self.root / "oversized-stage"
        with patch.object(hub_maintenance, "MAX_MANIFEST_BYTES", 256):
            with self.assertRaises(BridgeError) as caught:
                hub_maintenance.stage_migration(
                    hub_cfg, source_cfg, owners, stage, stopped=True, clock=self.clock,
                )
        self.assertEqual(caught.exception.code, "MAINTENANCE_INVALID")
        self.assertFalse(stage.exists())
        self.assert_no_hidden_publications()

    def test_restore_and_migration_share_stage_publication_contract(self):
        config, hub_db, _store, node = self.make_hub("shared-hub")
        snapshot = self.root / "shared-backup"
        hub_maintenance.backup(config, snapshot, stopped=True, clock=self.clock)
        source_config, source_db = standalone_config(self.root, "shared-source")
        Queue(str(source_db), 1800, clock=self.clock).enqueue("legacy", "dot", [task()], "none")
        owners = json.dumps({"legacy": node.node_id})
        inputs = [hub_db, source_db, self.key, snapshot / "hub.sqlite3", snapshot / "manifest.json"]
        originals = [item.read_bytes() for item in inputs]

        def restore(stage):
            return hub_maintenance.stage_restore(config, snapshot, stage, clock=self.clock)

        def migrate(stage):
            return hub_maintenance.stage_migration(
                config, source_config, owners, stage, stopped=True, clock=self.clock,
            )

        real_rename = hub_maintenance._rename_no_replace
        real_fsync = hub_maintenance._fsync_path
        for publish in (restore, migrate):
            with self.subTest(operation=publish.__name__):
                stage = self.root / publish.__name__
                self.assertEqual(publish(stage)["status"], "staged")
                files = [stage / "hub.sqlite3", stage / "maintenance.json"]
                original = [item.read_bytes() for item in files]
                self.assertEqual(publish(stage)["status"], "replayed")
                self.assertEqual([item.read_bytes() for item in files], original)
                files[0].write_bytes(original[0] + b"changed")
                with self.assertRaises(BridgeError) as caught:
                    publish(stage)
                self.assertEqual(caught.exception.code, "MAINTENANCE_CONFLICT")
                self.assertEqual(files[0].read_bytes(), original[0] + b"changed")
                self.assertEqual(files[1].read_bytes(), original[1])

                race = self.root / f"{publish.__name__}-race"

                def competing_rename(source, target):
                    self.assertEqual(target, race)
                    target.mkdir()
                    (target / "other").write_text("competing stage")
                    return real_rename(source, target)

                with patch.object(hub_maintenance, "_rename_no_replace", side_effect=competing_rename):
                    with self.assertRaises(BridgeError) as caught:
                        publish(race)
                self.assertEqual(caught.exception.code, "MAINTENANCE_CONFLICT")
                self.assertEqual((race / "other").read_text(), "competing stage")
                self.assert_no_hidden_publications()

                failed = self.root / f"{publish.__name__}-failed"
                with patch.object(hub_maintenance, "_rename_no_replace", side_effect=OSError(errno.EIO, "rename")):
                    with self.assertRaises(BridgeError) as caught:
                        publish(failed)
                self.assertEqual(caught.exception.code, "MAINTENANCE_IO")
                self.assertFalse(failed.exists())
                self.assert_no_hidden_publications()

                def failed_parent_sync(path, *, directory=False):
                    if failed.exists() and path == self.root and directory:
                        raise hub_maintenance.MaintenanceError("MAINTENANCE_IO", "parent sync failed")
                    return real_fsync(path, directory=directory)

                with patch.object(hub_maintenance, "_fsync_path", side_effect=failed_parent_sync):
                    with self.assertRaises(BridgeError) as caught:
                        publish(failed)
                self.assertEqual(caught.exception.code, "MAINTENANCE_IO")
                self.assertFalse(failed.exists())
                self.assert_no_hidden_publications()
                self.assertEqual([item.read_bytes() for item in inputs], originals)

                # Cleanup errors preserve the publication error and leave the competitor alone.
                with patch.object(hub_maintenance, "_rename_no_replace", side_effect=FileExistsError), \
                        patch.object(hub_maintenance.shutil, "rmtree", side_effect=OSError("cleanup failed")):
                    with self.assertRaises(BridgeError) as caught:
                        publish(failed)
                self.assertEqual(caught.exception.code, "MAINTENANCE_CONFLICT")
                self.assertFalse(failed.exists())
                unfinished, = self.root.glob(f".{failed.name}.tmp-*")
                hub_maintenance.shutil.rmtree(unfinished)
                self.assert_no_hidden_publications()

    def test_cli_removed_aliases_and_restore_stopped_option(self):
        def run_cli(*args):
            return subprocess.run(
                [sys.executable, "-m", "babojubus", *args],
                cwd=str(Path(__file__).resolve().parents[1]),
                capture_output=True, text=True,
            )

        backup_help = run_cli("hub", "backup", "--help")
        self.assertEqual(backup_help.returncode, 0, backup_help.stderr)
        self.assertIn("--config-out", backup_help.stdout)
        self.assertIn("--stopped", backup_help.stdout)
        self.assertNotIn("--config-backup", backup_help.stdout)
        self.assertNotIn("--confirm-stopped", backup_help.stdout)
        self.assertNotIn("--confirmed-stopped", backup_help.stdout)
        self.assertNotIn("--stopped-confirmed", backup_help.stdout)

        restore_help = run_cli("hub", "restore", "--help")
        self.assertEqual(restore_help.returncode, 0, restore_help.stderr)
        self.assertIn("--expected-hub-id", restore_help.stdout)
        self.assertIn("--expected-origin", restore_help.stdout)
        self.assertNotIn("--stopped", restore_help.stdout)
        self.assertNotIn("--expect-hub-id", restore_help.stdout)
        self.assertNotIn("--hub-id", restore_help.stdout)
        self.assertNotIn("--expect-origin", restore_help.stdout)

        migrate_help = run_cli("hub", "migrate-standalone", "--help")
        self.assertEqual(migrate_help.returncode, 0, migrate_help.stderr)
        self.assertIn("--missing-timestamp-policy", migrate_help.stdout)
        self.assertIn("--stopped", migrate_help.stdout)
        self.assertNotIn("--missing-timestamps", migrate_help.stdout)

        removed = run_cli(
            "hub", "restore", "--from", str(self.root / "from"), "--stage", str(self.root / "to"),
            "--stopped",
        )
        self.assertNotEqual(removed.returncode, 0)
        self.assertIn("unrecognized arguments", removed.stderr)


if __name__ == "__main__":
    unittest.main()
