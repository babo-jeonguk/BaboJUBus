import hashlib
import json
import os
import shutil
import sqlite3
import tempfile
import unittest
from contextlib import closing
from pathlib import Path
from unittest.mock import patch

from test_hub_maintenance import ORIGIN, NOW, standalone_config, task, write_private

from babojubus.maintenance import hub_maintenance
from babojubus.hub._hub_nodes import HubNodes
from babojubus.storage._hub_storage import generate_hub_key
from babojubus.core._retention_policy import DEFAULT_COMPLETED_RETENTION
from babojubus.storage._storage import _Store, open_hub
from babojubus.configuration.settings import Config
from babojubus.core.errors import BridgeError
from babojubus.queue.queue import HubQueue, Queue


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

    def test_backup_and_restore_parse_bind_and_export_one_config_buffer(self):
        config_path, database, store, nodes, enrollment = self.make_hub("config-race")
        original = config_path.read_bytes()
        changed_document = json.loads(original)
        changed_document["workers"]["extra"] = {}
        changed = json.dumps(changed_document).encode("utf-8")
        real_read = hub_maintenance._read_bounded
        calls = []

        def racing_read(path, label, limit):
            if label == "Hub config":
                calls.append(Path(path))
                write_private(config_path, changed)
                return changed
            return real_read(path, label, limit)

        backup_dir = self.root / "backup-config-race"
        config_copy = self.root / "config-copy-race.json"
        with patch("babojubus.maintenance.hub_maintenance._read_bounded", side_effect=racing_read):
            report = hub_maintenance.backup(
                config_path, backup_dir, config_out=config_copy, stopped=True, clock=self.clock,
            )
        self.assertEqual(calls, [config_path])
        expected_binding = hub_maintenance._config_binding_sha256(Config.load_verified(config_path))
        self.assertEqual(config_copy.read_bytes(), changed)
        self.assertEqual(report["config_sha256"], hashlib.sha256(changed).hexdigest())
        self.assertEqual(report["config_binding_sha256"], expected_binding)
        manifest = json.loads((backup_dir / "manifest.json").read_text())
        self.assertEqual(manifest["config_sha256"], hashlib.sha256(changed).hexdigest())
        self.assertEqual(manifest["config_binding_sha256"], expected_binding)
        self.assertEqual(manifest["config_backup"]["sha256"], hashlib.sha256(changed).hexdigest())

        # Restore validates the snapshot against the same single config buffer it parsed.
        write_private(config_path, original)
        clean_backup = self.root / "backup-config-clean"
        hub_maintenance.backup(config_path, clean_backup, stopped=True, clock=self.clock)

        def racing_restore_read(path, label, limit):
            if label == "Hub config":
                write_private(config_path, changed)
                return changed
            return real_read(path, label, limit)

        stage = self.root / "restore-config-race"
        with patch("babojubus.maintenance.hub_maintenance._read_bounded", side_effect=racing_restore_read):
            with self.assertRaises(BridgeError) as caught:
                hub_maintenance.stage_restore(config_path, clean_backup, stage, clock=self.clock)
        self.assertEqual(caught.exception.code, "MAINTENANCE_CONFIG_MISMATCH")
        self.assertFalse(stage.exists())

    def test_backup_keeps_the_database_named_by_the_bytes_it_captured(self):
        config_path, _database, store, _nodes, enrollment = self.make_hub("captured")
        HubQueue(store, enrollment.node_id, clock=self.clock).enqueue("batch", "dot", [task("ONE")], "none")
        other_path, *_ = self.make_hub("other")
        original = config_path.read_bytes()
        real_read = hub_maintenance._read_bounded

        def read_then_replace(path, label, limit):
            raw = real_read(path, label, limit)
            if Path(path) == config_path and raw == original:
                write_private(config_path, other_path.read_bytes())
            return raw

        config_copy = self.root / "captured-copy.json"
        with patch("babojubus.maintenance.hub_maintenance._read_bounded", side_effect=read_then_replace):
            hub_maintenance.backup(
                config_path, self.root / "captured-backup", config_out=config_copy, stopped=True, clock=self.clock,
            )
        self.assertNotEqual(config_path.read_bytes(), original)
        self.assertEqual(config_copy.read_bytes(), original)
        with closing(sqlite3.connect(self.root / "captured-backup" / "hub.sqlite3")) as image:
            self.assertEqual(image.execute("SELECT count(*) FROM tasks").fetchone(), (1,))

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

        # Backup outputs reserve an absent lock and SQLite sidecar names.
        with self.assertRaises(BridgeError):
            hub_maintenance.backup(config_path, lock_path, stopped=True, clock=self.clock)
        self.assertFalse(lock_path.exists())
        for index, sidecar in enumerate(sidecars):
            with self.subTest(config_out=sidecar.name):
                output = self.root / ("backup-config-sidecar-" + str(index))
                with self.assertRaises(BridgeError):
                    hub_maintenance.backup(
                        config_path, output, config_out=sidecar, stopped=True, clock=self.clock,
                    )
                self.assertFalse(output.exists())
                self.assertFalse(sidecar.exists())

        # Recovery may start with the live database directory absent; stage members still
        # may not publish to the configured live database or lock path.
        shutil.rmtree(database.parent)
        self.assertFalse(database.parent.exists())
        with self.assertRaises(BridgeError):
            hub_maintenance.stage_restore(
                config_path, backup_dir, database.parent, clock=self.clock,
            )
        self.assertFalse(database.parent.exists())
        with self.assertRaises(BridgeError):
            hub_maintenance.stage_restore(
                config_path, backup_dir, lock_path, clock=self.clock,
            )
        self.assertFalse(lock_path.exists())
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
        with self.assertRaises(BridgeError):
            hub_maintenance.stage_migration(
                target_cfg, source_cfg, owners, target_lock, stopped=True, clock=self.clock,
            )
        self.assertFalse(target_lock.exists())
        with self.assertRaises(BridgeError):
            hub_maintenance.stage_migration(
                target_cfg, source_cfg, owners, Path(str(source_db) + "-wal"),
                stopped=True, clock=self.clock,
            )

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
