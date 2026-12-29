import hashlib
import json
import os
import shutil
import sqlite3
import tempfile
import unittest
from contextlib import closing, contextmanager, nullcontext
from pathlib import Path
from unittest.mock import patch

from test_hub_maintenance import ORIGIN, NOW, standalone_config, task, write_private

from babojubus.maintenance import hub_maintenance
from babojubus.hub import hub_instance
from babojubus.hub._hub_nodes import HubNodes
from babojubus.storage._hub_storage import generate_hub_key
from babojubus.core._retention_policy import DEFAULT_COMPLETED_RETENTION
from babojubus.storage._storage import _Store, open_hub
from babojubus.configuration.settings import Config
from babojubus.core.errors import BridgeError
from babojubus.queue.queue import HubQueue, Queue


@contextmanager
def replaced_once_opened(path: Path, data: bytes):
    """Replace a file as soon as it has been opened, as a concurrent editor could."""
    pending = path.with_name(path.name + ".pending")
    write_private(pending, data)
    real_open = os.open

    def open_then_replace(target, *args, **kwargs):
        descriptor = real_open(target, *args, **kwargs)
        if os.fspath(target) == str(path) and pending.exists():
            os.replace(pending, path)
        return descriptor

    with patch.object(os, "open", open_then_replace):
        yield


class MaintenanceInputTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        os.chmod(self.root, 0o700)
        self.key = self.root / "hub.key"
        generate_hub_key(self.key)
        self.clock = lambda: NOW

    def make_hub(self, name, *, database_name=None):
        database_name = database_name or (name + ".sqlite3")
        document = {
            "mode": "hub",
            "database": database_name,
            "workers": {"dot": {}, "other": {}},
            "completed_retention": DEFAULT_COMPLETED_RETENTION,
            "hub": {
                "origin": ORIGIN,
                "key_file": self.key.name,
                "listen": {
                    "mode": "ingress", "trusted_upstream": True,
                    "host": "127.0.0.1", "port": 8743,
                },
            },
        }
        config_path = self.root / (name + ".json")
        write_private(config_path, json.dumps(document))
        database = self.root / database_name
        database.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
        store = open_hub(
            str(database), key_source=str(self.key),
            completed_retention=DEFAULT_COMPLETED_RETENTION, clock=self.clock,
        )
        nodes = HubNodes(store, origin=ORIGIN, clock=self.clock)
        enrollment = nodes.redeem(nodes.issue_invite(ttl=3600).invitation)
        return config_path, database, store, nodes, enrollment

    def make_operations(self):
        """Return backup, restore and migration calls that succeed unless a case changes an argument."""
        config_path, database, *_ = self.make_hub("hub")
        config = Config.load(config_path)
        source_config, source_database = standalone_config(self.root, "source")
        Queue(_Store(str(source_database), clock=self.clock), 1800, clock=self.clock)
        owners = self.root / "owners.json"
        write_private(owners, "{}")
        snapshot = self.root / "snapshot"
        hub_maintenance.backup(config_path, snapshot, stopped=True, clock=self.clock)
        with hub_instance.own(config):
            pass  # Leave the lock file that a stopped Hub leaves.

        def bind(operation, **defaults):
            def call(*, running=False, **changes):
                with hub_instance.own(config) if running else nullcontext():
                    return operation(**{**defaults, **changes}, clock=self.clock)
            return call

        return (
            bind(hub_maintenance.backup, config_path=config_path, out=self.root / "bundle", stopped=True),
            bind(hub_maintenance.stage_restore, config_path=config_path, snapshot=snapshot, stage=self.root / "stage"),
            bind(
                hub_maintenance.stage_migration, config_path=config_path, source_config=source_config,
                owners=owners, stage=self.root / "stage", stopped=True,
            ),
        )

    def refusal(self, operation, *args, **changes):
        with self.assertRaises(BridgeError) as caught:
            operation(*args, **changes)
        return caught.exception.code

    def tree(self):
        """Return a digest per file, without the instance lock that every start rewrites."""
        return {
            str(path.relative_to(self.root)): hashlib.sha256(path.read_bytes()).hexdigest() if path.is_file() else None
            for path in self.root.rglob("*") if path.name != "hub.sqlite3.hub.lock"
        }

    def test_the_first_of_two_invalid_inputs_decides_the_refusal(self):
        backup, restore, migrate = self.make_operations()
        missing = self.root / "missing"
        occupied = self.root / "occupied"
        write_private(occupied, b"keep")
        dangling = self.root / "dangling"
        dangling.symlink_to(self.root / "gone")
        alias = self.root / "alias.json"
        os.link(self.root / "owners.json", alias)
        empty_config = self.root / "no-database.json"
        write_private(empty_config, json.dumps({
            **json.loads((self.root / "hub.json").read_bytes()), "database": "missing.sqlite3",
        }))
        before = self.tree()
        for operation, first, first_code, second, second_code in (
            (backup, {"stopped": False}, "STOPPED_REQUIRED", {"config_path": missing}, "MISSING"),
            (backup, {"config_path": dangling / "hub.json"}, "UNSAFE_PATH", {"out": occupied}, "CONFLICT"),
            (backup, {"config_path": self.root}, "UNSAFE_PATH", {"out": occupied}, "CONFLICT"),
            (backup, {"config_path": empty_config}, "MISSING", {"out": occupied}, "CONFLICT"),
            (backup, {"running": True}, "BUSY", {"out": occupied}, "CONFLICT"),
            (backup, {"out": dangling / "bundle"}, "UNSAFE_PATH", {"config_out": occupied}, "CONFLICT"),
            (restore, {"snapshot": missing}, "MISSING", {"stage": dangling / "stage"}, "UNSAFE_PATH"),
            (
                restore, {"expected_origin": "https://other.example.test"}, "ORIGIN_MISMATCH",
                {"stage": dangling / "stage"}, "UNSAFE_PATH",
            ),
            (migrate, {"missing_timestamp_policy": "guess"}, "UNSUPPORTED", {"source_config": missing}, "MISSING"),
            (migrate, {"completed_at": alias}, "CONFLICT", {"running": True}, "BUSY"),
            (migrate, {"running": True}, "BUSY", {"stage": dangling / "stage"}, "UNSAFE_PATH"),
        ):
            with self.subTest(first=first, second=second):
                self.assertEqual(self.refusal(operation, **first), f"MAINTENANCE_{first_code}")
                self.assertEqual(self.refusal(operation, **second), f"MAINTENANCE_{second_code}")
                self.assertEqual(self.refusal(operation, **first, **second), f"MAINTENANCE_{first_code}")
        self.assertEqual(self.tree(), before)

        # The same map in a file of its own is accepted, so only the shared inode was refused.
        alias.unlink()
        write_private(alias, "{}")
        self.assertEqual(migrate(completed_at=alias, check_only=True)["status"], "checked")

    def test_unsafe_sidecars_are_refused_before_sqlite_opens_the_database(self):
        backup, _restore, migrate = self.make_operations()
        other = self.root / "other-file"
        write_private(other, b"keep")
        shared = self.root / "hub.sqlite3-shm"
        dangling = self.root / "source.sqlite3-journal"
        gone = self.root / "gone"
        for operation, sidecar, plant, is_untouched in (
            (backup, shared, lambda: os.link(other, shared), lambda: os.path.samefile(shared, other)),
            (migrate, dangling, lambda: dangling.symlink_to(gone), lambda: os.readlink(dangling) == str(gone)),
        ):
            with self.subTest(sidecar=sidecar.name):
                plant()
                before = self.tree()
                self.assertEqual(self.refusal(operation), "MAINTENANCE_UNSAFE_PATH")
                self.assertEqual(self.tree(), before)
                self.assertTrue(is_untouched())
                sidecar.unlink()

    def test_check_only_leaves_the_stage_parent_as_it_found_it(self):
        _backup, restore, migrate = self.make_operations()
        scratch = self.root / "scratch"
        scratch.mkdir()
        parent = self.root / "absent"
        before = self.tree()
        with patch.object(tempfile, "tempdir", str(scratch)):
            self.assertEqual(restore(stage=parent / "stage", check_only=True)["status"], "checked")
            self.assertEqual(
                self.refusal(migrate, stage=parent / "stage", check_only=True), "MAINTENANCE_MISSING",
            )
            self.assertEqual(self.tree(), before)
            parent.mkdir()
            self.assertEqual(migrate(stage=parent / "stage", check_only=True)["status"], "checked")
        self.assertEqual(self.tree(), {**before, "absent": None})

    def test_config_reads_stay_bounded_and_on_the_checked_file(self):
        backup, *_ = self.make_operations()
        config_path = self.root / "hub.json"
        original = config_path.read_bytes()
        limit = 1024 * 1024
        write_private(config_path, original.ljust(limit))
        self.assertEqual(backup(out=self.root / "largest")["status"], "backed_up")
        write_private(config_path, original.ljust(limit + 1))
        self.assertEqual(self.refusal(backup), "MAINTENANCE_INVALID")

        real_fstat, real_open = os.fstat, os.open

        def grow_after_size_check(descriptor):
            info = real_fstat(descriptor)
            if os.path.samestat(info, config_path.stat()):
                with config_path.open("ab") as handle:
                    handle.write(b" " * limit)
            return info

        write_private(config_path, original)
        with patch.object(os, "fstat", grow_after_size_check):
            self.assertEqual(self.refusal(backup), "MAINTENANCE_INVALID")

        moved = self.root / "moved.json"

        def link_before_open(path, flags, *args, **kwargs):
            if os.fspath(path) == str(config_path) and not config_path.is_symlink():
                config_path.rename(moved)
                config_path.symlink_to(moved)
            return real_open(path, flags, *args, **kwargs)

        if getattr(os, "O_NOFOLLOW", 0):
            write_private(config_path, original)
            with patch.object(os, "open", link_before_open):
                self.assertEqual(self.refusal(backup), "MAINTENANCE_IO")
        self.assertFalse((self.root / "bundle").exists())

    def test_backup_binds_and_exports_the_config_bytes_it_captured(self):
        config_path, _database, store, _nodes, enrollment = self.make_hub("captured")
        HubQueue(store, enrollment.node_id, clock=self.clock).enqueue("batch", "dot", [task("ONE")], "none")
        other_path, *_ = self.make_hub("other")
        original = config_path.read_bytes()
        replacement = json.loads(other_path.read_bytes())
        replacement["workers"]["extra"] = {}
        replacement = json.dumps(replacement).encode("utf-8")
        digest = hashlib.sha256(original).hexdigest()
        binding = hub_maintenance._config_binding_sha256(Config.load_verified(config_path))

        config_copy = self.root / "captured-copy.json"
        bundle = self.root / "captured-backup"
        with replaced_once_opened(config_path, replacement):
            report = hub_maintenance.backup(
                config_path, bundle, config_out=config_copy, stopped=True, clock=self.clock,
            )
        self.assertEqual(config_path.read_bytes(), replacement)
        self.assertEqual(config_copy.read_bytes(), original)
        manifest = json.loads((bundle / "manifest.json").read_text())
        for record in (report, manifest):
            self.assertEqual((record["config_sha256"], record["config_binding_sha256"]), (digest, binding))
        self.assertEqual(manifest["config_backup"], {"name": config_copy.name, "sha256": digest})
        with closing(sqlite3.connect(bundle / "hub.sqlite3")) as image:
            self.assertEqual(image.execute("SELECT count(*) FROM tasks").fetchone(), (1,))

    def test_restore_checks_the_snapshot_against_the_config_bytes_it_captured(self):
        _backup, restore, _migrate = self.make_operations()
        config_path = self.root / "hub.json"
        original = config_path.read_bytes()
        changed = json.loads(original)
        changed["workers"]["extra"] = {}
        changed = json.dumps(changed).encode("utf-8")
        with replaced_once_opened(config_path, changed):
            self.assertEqual(restore()["status"], "staged")
        self.assertEqual(config_path.read_bytes(), changed)
        rejected = self.root / "rejected"
        with replaced_once_opened(config_path, original):
            self.assertEqual(self.refusal(restore, stage=rejected), "MAINTENANCE_CONFIG_MISMATCH")
        self.assertEqual(config_path.read_bytes(), original)
        self.assertFalse(rejected.exists())

    def test_labels_do_not_change_what_a_backup_is_bound_to(self):
        config = Config.model_validate({
            "mode": "hub",
            "workers": {
                "dot": {
                    "token_env": "DOT_TOKEN", "oauth_subject": "subject",
                    "dot_email": "dot@example.dotmail.com", "owner_email": "owner@example.com",
                },
                "other": {},
            },
            "hub": {
                "origin": ORIGIN, "key_file": "hub.key", "listen": {"mode": "ingress", "trusted_upstream": True},
            },
        })
        # Written by the release before labels existed. Backups from that release must stay restorable.
        self.assertEqual(
            hub_maintenance._config_binding_sha256(config),
            "4c845b2205d7946a7dbf67c34804d503752e445fcf66720f791b24595ebaac22",
        )

        config_path, *_ = self.make_hub("labels")
        document = json.loads(config_path.read_bytes())
        for step, (saved, current) in enumerate(((None, "Work"), ("Work", "Renamed"), ("Renamed", None))):
            with self.subTest(saved=saved, current=current):
                document["workers"]["dot"] = {} if saved is None else {"display_name": saved}
                write_private(config_path, json.dumps(document))
                snapshot = self.root / f"labels-{step}"
                hub_maintenance.backup(config_path, snapshot, stopped=True, clock=self.clock)
                document["workers"]["dot"] = {} if current is None else {"display_name": current}
                write_private(config_path, json.dumps(document))
                report = hub_maintenance.stage_restore(
                    config_path, snapshot, self.root / f"labels-stage-{step}", check_only=True, clock=self.clock,
                )
                self.assertEqual(report["config_binding_sha256"], json.loads(
                    (snapshot / "manifest.json").read_text(),
                )["config_binding_sha256"])

    def test_outputs_reserve_live_database_lock_and_sidecars(self):
        config_path, database, store, nodes, enrollment = self.make_hub(
            "live", database_name="live/hub.sqlite3",
        )
        backup_dir = self.root / "backup-live"
        hub_maintenance.backup(config_path, backup_dir, stopped=True, clock=self.clock)
        lock_path = Path(str(database) + ".hub.lock")
        sidecars = [Path(str(database) + suffix) for suffix in ("-wal", "-shm", "-journal")]

        # Backup outputs reserve an absent lock and SQLite sidecar names, and anything below them.
        for reserved in (lock_path, lock_path / "nested" / "bundle"):
            with self.subTest(out=reserved):
                self.assertEqual(self.refusal(
                    hub_maintenance.backup, config_path, reserved, stopped=True, clock=self.clock,
                ), "MAINTENANCE_CONFLICT")
                self.assertFalse(lock_path.exists())
        for index, sidecar in enumerate(sidecars):
            for reserved in (sidecar, sidecar / "config.json"):
                with self.subTest(config_out=reserved):
                    output = self.root / ("backup-config-sidecar-" + str(index))
                    self.assertEqual(self.refusal(
                        hub_maintenance.backup, config_path, output, config_out=reserved, stopped=True,
                        clock=self.clock,
                    ), "MAINTENANCE_CONFLICT")
                    self.assertFalse(output.exists())
                    self.assertFalse(sidecar.exists())

        # Recovery may start with the live database directory absent; stage members still
        # may not publish to the configured live database or lock path.
        shutil.rmtree(database.parent)
        self.assertFalse(database.parent.exists())
        for reserved in (database.parent, database, database / "stage", lock_path, sidecars[0] / "stage"):
            with self.subTest(stage=reserved):
                self.assertEqual(self.refusal(
                    hub_maintenance.stage_restore, config_path, backup_dir, reserved, clock=self.clock,
                ), "MAINTENANCE_CONFLICT")
                self.assertFalse(database.parent.exists())

        # Migration stages reserve the destination Hub's live database path names too.
        target_cfg, target_db, target_store, target_nodes, target_node = self.make_hub(
            "migration-target",
        )
        source_cfg, source_db = standalone_config(self.root, "migration-source")
        Queue(_Store(str(source_db), clock=self.clock), 1800, clock=self.clock).enqueue(
            "old", "dot", [task()], "none",
        )
        owners = self.root / "owners.json"
        write_private(owners, json.dumps({"old": target_node.node_id}))
        target_lock = Path(str(target_db) + ".hub.lock")
        source_wal = Path(str(source_db) + "-wal")
        for reserved in (target_lock, source_wal, source_wal / "absent" / "stage"):
            for check_only in (False, True):
                with self.subTest(stage=reserved, check_only=check_only):
                    self.assertEqual(self.refusal(
                        hub_maintenance.stage_migration, target_cfg, source_cfg, owners, reserved,
                        check_only=check_only, stopped=True, clock=self.clock,
                    ), "MAINTENANCE_CONFLICT")
        self.assertFalse(target_lock.exists())
        self.assertFalse(source_wal.exists())

    def test_restore_uses_private_verified_image_copy(self):
        config_path, database, store, nodes, enrollment = self.make_hub("image-race")
        queue = HubQueue(store, enrollment.node_id, clock=self.clock)
        queue.enqueue("first", "dot", [task("FIRST")], "none")
        backup_a = self.root / "backup-a"
        hub_maintenance.backup(config_path, backup_a, stopped=True, clock=self.clock)
        image_a = (backup_a / "hub.sqlite3").read_bytes()
        queue.enqueue("second", "dot", [task("SECOND")], "none")
        backup_b = self.root / "backup-b"
        hub_maintenance.backup(config_path, backup_b, stopped=True, clock=self.clock)
        image_b = (backup_b / "hub.sqlite3").read_bytes()
        self.assertNotEqual(image_a, image_b)

        snapshot_db = backup_a / "hub.sqlite3"
        original_validate = hub_maintenance._validate_hub_snapshot_image
        replaced = {"done": False}

        def racing_validate(database_arg, *args, **kwargs):
            result = original_validate(database_arg, *args, **kwargs)
            if not replaced["done"]:
                write_private(snapshot_db, image_b)
                replaced["done"] = True
            return result

        stage = self.root / "restored-image-race"
        with patch(
            "babojubus.maintenance.hub_maintenance._validate_hub_snapshot_image",
            side_effect=racing_validate,
        ):
            report = hub_maintenance.stage_restore(config_path, backup_a, stage, clock=self.clock)
        self.assertTrue(replaced["done"])
        self.assertEqual(report["counts"]["tasks"], 1)
        # A restore changes nothing but the lineage of the image it verified.
        verified = self.root / "verified.sqlite3"
        write_private(verified, image_a)

        def content(path):
            with closing(sqlite3.connect(path)) as db:
                return [line for line in db.iterdump() if not line.startswith('INSERT INTO "review_epoch"')]

        self.assertEqual(content(stage / "hub.sqlite3"), content(verified))


if __name__ == "__main__":
    unittest.main()
