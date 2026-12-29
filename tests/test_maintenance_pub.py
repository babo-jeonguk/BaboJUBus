import errno
import json
import os
import shutil
import stat
import subprocess
import sys
import tempfile
import unittest
from contextlib import contextmanager
from pathlib import Path
from unittest.mock import patch

from babojubus.maintenance import _maintenance_publication as publication
from babojubus.maintenance import hub_maintenance
from babojubus.hub._hub_nodes import HubNodes
from babojubus.storage._hub_storage import generate_hub_key
from babojubus.core._retention_policy import DEFAULT_COMPLETED_RETENTION
from babojubus.storage._storage import _Store, open_hub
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


@contextmanager
def failing_sync(directory: Path, *, when=lambda: True):
    """Make the operating system refuse to sync one directory while a condition holds."""
    real_fsync = os.fsync

    def fsync(descriptor):
        if when() and os.path.samestat(os.fstat(descriptor), directory.stat()):
            raise OSError(errno.EIO, "simulated sync failure")
        return real_fsync(descriptor)

    with patch.object(os, "fsync", fsync):
        yield


class PublishNoClobberTests(unittest.TestCase):
    def setUp(self):
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.staged = self.root / "staged"
        self.staged.mkdir()
        (self.staged / "hub.sqlite3").write_bytes(b"new")
        self.final = self.root / "final"

    def assert_refused(self, code):
        with self.assertRaises(BridgeError) as caught:
            publication.publish_no_clobber(self.staged, self.final)
        self.assertEqual(caught.exception.code, code)
        self.assertEqual((self.staged / "hub.sqlite3").read_bytes(), b"new")

    def test_moves_a_finished_directory_or_file(self):
        publication.publish_no_clobber(self.staged, self.final)
        self.assertEqual((self.final / "hub.sqlite3").read_bytes(), b"new")
        self.assertFalse(self.staged.exists())
        publication.publish_no_clobber(self.final / "hub.sqlite3", self.root / "copy")
        self.assertEqual((self.root / "copy").read_bytes(), b"new")

    def test_keeps_an_existing_target_of_any_kind(self):
        self.final.mkdir()
        self.assert_refused("MAINTENANCE_CONFLICT")
        self.assertEqual(list(self.final.iterdir()), [])
        (self.final / "other").write_bytes(b"competitor")
        self.assert_refused("MAINTENANCE_CONFLICT")
        self.assertEqual((self.final / "other").read_bytes(), b"competitor")

        staged = self.staged / "hub.sqlite3"
        target = self.final / "other"
        with self.assertRaises(BridgeError) as caught:
            publication.publish_no_clobber(staged, target)
        self.assertEqual(caught.exception.code, "MAINTENANCE_CONFLICT")
        self.assertEqual((staged.read_bytes(), target.read_bytes()), (b"new", b"competitor"))

    def test_keeps_a_target_that_no_earlier_check_could_see(self):
        self.final.mkdir()
        created = self.final.stat()
        with patch("os.path.lexists", return_value=False), patch("os.path.exists", return_value=False), \
                patch.object(Path, "exists", return_value=False):
            self.assert_refused("MAINTENANCE_CONFLICT")
        self.assertTrue(os.path.samestat(self.final.stat(), created))
        self.assertEqual(list(self.final.iterdir()), [])

    def test_moves_the_output_back_when_its_parent_cannot_be_synced(self):
        with failing_sync(self.root):
            self.assert_refused("MAINTENANCE_IO")
        self.assertFalse(self.final.exists())

    def test_publishes_nothing_that_was_not_synced_first(self):
        with failing_sync(self.staged):
            self.assert_refused("MAINTENANCE_IO")
        self.assertFalse(self.final.exists())

    def test_reports_a_failed_move(self):
        with patch.object(publication, "_rename_no_replace", side_effect=OSError(errno.EIO, "rename")):
            self.assert_refused("MAINTENANCE_IO")
        self.assertFalse(self.final.exists())

    @unittest.skipUnless(os.name == "posix", "Windows rename already refuses an existing target")
    def test_refuses_a_platform_without_an_atomic_no_replace_move(self):
        with patch.object(publication.ctypes, "CDLL", side_effect=OSError):
            self.assert_refused("MAINTENANCE_IO")
        self.assertFalse(self.final.exists())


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

    def test_backup_and_restore_publish_directories_only(self):
        config_path, database, store, enrollment = self.make_hub("pubhub")
        queue = HubQueue(store, enrollment.node_id, clock=self.clock)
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

        self.assert_no_hidden_publications()

    def test_backup_leaves_nothing_when_its_parent_cannot_be_synced(self):
        config_path, _database, store, enrollment = self.make_hub("durablehub")
        HubQueue(store, enrollment.node_id, clock=self.clock).enqueue(
            "durablebatch", "dot", [task()], "none",
        )
        output = self.root / "durable-backup"
        with failing_sync(self.root):
            with self.assertRaises(BridgeError) as caught:
                hub_maintenance.backup(config_path, output, stopped=True, clock=self.clock)
        self.assertEqual(caught.exception.code, "MAINTENANCE_IO")
        self.assertFalse(output.exists())
        self.assert_no_hidden_publications()

    def test_failed_parent_creation_removes_only_what_it_created(self):
        config_path, *_ = self.make_hub("parents")
        area = self.root / "area"
        area.mkdir()
        fresh = area / "fresh"
        elsewhere = self.root / "elsewhere"
        elsewhere.mkdir()
        real_mkdir = os.mkdir

        def backup(competitor, *, before=fresh):
            def racing_mkdir(path, *args, **kwargs):
                if Path(path) == before:
                    competitor()
                return real_mkdir(path, *args, **kwargs)

            # Syncing the first new directory fails after the second one was created in it.
            with patch.object(os, "mkdir", racing_mkdir), failing_sync(fresh, when=fresh.exists):
                with self.assertRaises(BridgeError) as caught:
                    hub_maintenance.backup(
                        config_path, fresh / "nested" / "bundle", stopped=True, clock=self.clock,
                    )
            return caught.exception.code

        self.assertEqual(backup(lambda: None), "MAINTENANCE_IO")
        self.assertEqual(list(area.iterdir()), [])
        self.assertEqual(backup(lambda: real_mkdir(fresh)), "MAINTENANCE_IO")
        self.assertEqual(list(area.rglob("*")), [fresh])
        fresh.rmdir()

        moved = area / "moved"

        def replace_fresh():
            fresh.rename(moved)  # Keeps its inode in use, so the replacement cannot reuse it.
            real_mkdir(fresh)

        self.assertEqual(backup(replace_fresh, before=fresh / "nested"), "MAINTENANCE_IO")
        self.assertEqual(sorted(area.rglob("*")), [fresh, moved])
        fresh.rmdir()
        self.assertEqual(backup(lambda: fresh.symlink_to(elsewhere)), "MAINTENANCE_UNSAFE_PATH")
        self.assertTrue(fresh.is_symlink())
        self.assertEqual(list(elsewhere.iterdir()), [])

    @unittest.skipUnless(os.name == "posix", "POSIX modes")
    def test_everything_maintenance_creates_is_owner_only(self):
        config_path, _database, _store, node = self.make_hub("modes")
        source_config, source_db = standalone_config(self.root, "modes-source")
        Queue(str(source_db), 1800, clock=self.clock).enqueue("legacy", "dot", [task()], "none")
        made = self.root / "made"
        self.addCleanup(os.umask, os.umask(0))
        bundle = made / "backup" / "bundle"
        hub_maintenance.backup(
            config_path, bundle, config_out=made / "config" / "copy.json", stopped=True, clock=self.clock,
        )
        hub_maintenance.stage_restore(config_path, bundle, made / "restore" / "stage", clock=self.clock)
        hub_maintenance.stage_migration(
            config_path, source_config, json.dumps({"legacy": node.node_id}), made / "migration" / "stage",
            stopped=True, clock=self.clock,
        )
        created = [made, *made.rglob("*")]
        required = {
            bundle / "hub.sqlite3", bundle / "manifest.json", made / "config" / "copy.json",
            made / "restore" / "stage" / "hub.sqlite3", made / "restore" / "stage" / "maintenance.json",
            made / "migration" / "stage" / "hub.sqlite3", made / "migration" / "stage" / "maintenance.json",
        }
        self.assertEqual(required - {path for path in created if path.is_file()}, set())
        for path in created:
            with self.subTest(path=path.relative_to(self.root)):
                self.assertEqual(stat.S_IMODE(path.stat().st_mode), 0o700 if path.is_dir() else 0o600)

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

        real_rename = publication._rename_no_replace
        # A restore binds the Hub config's bytes; a migration binds those of the standalone config.
        for publish, bound_config in ((restore, config), (migrate, source_config)):
            with self.subTest(operation=publish.__name__):
                stage = self.root / publish.__name__
                self.assertEqual(publish(stage)["status"], "staged")
                files = [stage / "hub.sqlite3", stage / "maintenance.json"]
                original = [item.read_bytes() for item in files]
                self.assertEqual(publish(stage)["status"], "replayed")
                self.assertEqual([item.read_bytes() for item in files], original)
                receipt = json.loads(original[1])
                receipt["published_at"] += 1
                forged = json.dumps(receipt).encode("utf-8")
                for changed in ([original[0] + b"changed", original[1]], [original[0], forged]):
                    for item, data in zip(files, changed):
                        item.write_bytes(data)
                    with self.assertRaises(BridgeError) as caught:
                        publish(stage)
                    self.assertEqual(caught.exception.code, "MAINTENANCE_CONFLICT")
                    self.assertEqual([item.read_bytes() for item in files], changed)
                for item, data in zip(files, original):
                    item.write_bytes(data)
                for reformatted in (config, source_config):
                    raw = reformatted.read_bytes()
                    reformatted.write_bytes(raw + b"\n")
                    if reformatted == bound_config:
                        with self.assertRaises(BridgeError) as caught:
                            publish(stage)
                        self.assertEqual(caught.exception.code, "MAINTENANCE_CONFLICT")
                    else:
                        self.assertEqual(publish(stage)["status"], "replayed")
                    self.assertEqual([item.read_bytes() for item in files], original)
                    reformatted.write_bytes(raw)

                race = self.root / f"{publish.__name__}-race"

                def competing_rename(source, target):
                    self.assertEqual(target, race)
                    target.mkdir()
                    (target / "other").write_text("competing stage")
                    return real_rename(source, target)

                with patch.object(publication, "_rename_no_replace", side_effect=competing_rename):
                    with self.assertRaises(BridgeError) as caught:
                        publish(race)
                self.assertEqual(caught.exception.code, "MAINTENANCE_CONFLICT")
                self.assertEqual((race / "other").read_text(), "competing stage")
                self.assert_no_hidden_publications()

                failed = self.root / f"{publish.__name__}-failed"
                with patch.object(publication, "_rename_no_replace", side_effect=OSError(errno.EIO, "rename")):
                    with self.assertRaises(BridgeError) as caught:
                        publish(failed)
                self.assertEqual(caught.exception.code, "MAINTENANCE_IO")
                self.assertFalse(failed.exists())
                self.assert_no_hidden_publications()

                # Cleanup removes only the directory it made, not one that took its name.
                moved = self.root / f"{publish.__name__}-moved"

                def replace_work(source, _target):
                    source.rename(moved)
                    source.mkdir()
                    (source / "other").write_text("replacement")
                    raise OSError(errno.EIO, "rename")

                with patch.object(publication, "_rename_no_replace", side_effect=replace_work):
                    with self.assertRaises(BridgeError) as caught:
                        publish(failed)
                self.assertEqual(caught.exception.code, "MAINTENANCE_IO")
                replacement, = self.root.glob(f".{failed.name}.tmp-*")
                self.assertEqual((replacement / "other").read_text(), "replacement")
                shutil.rmtree(replacement)

                with failing_sync(self.root, when=failed.exists):
                    with self.assertRaises(BridgeError) as caught:
                        publish(failed)
                self.assertEqual(caught.exception.code, "MAINTENANCE_IO")
                self.assertFalse(failed.exists())
                self.assert_no_hidden_publications()
                self.assertEqual([item.read_bytes() for item in inputs], originals)

                # Cleanup errors preserve the publication error and leave the competitor alone.
                conflict = publication.MaintenanceError("MAINTENANCE_CONFLICT", "competitor")
                with patch.object(publication, "publish_no_clobber", side_effect=conflict), \
                        patch.object(shutil, "rmtree", side_effect=OSError("cleanup failed")):
                    with self.assertRaises(BridgeError) as caught:
                        publish(failed)
                self.assertEqual(caught.exception.code, "MAINTENANCE_CONFLICT")
                self.assertFalse(failed.exists())
                unfinished, = self.root.glob(f".{failed.name}.tmp-*")
                shutil.rmtree(unfinished)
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
