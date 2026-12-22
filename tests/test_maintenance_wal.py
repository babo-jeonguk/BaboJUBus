import json
import os
import sqlite3
import subprocess
import sys
import tempfile
import unittest
from contextlib import closing
from pathlib import Path
from unittest.mock import patch

from babojubus.maintenance import hub_maintenance
from babojubus.hub._hub_nodes import HubNodes
from babojubus.storage._hub_storage import generate_hub_key
from babojubus.core._retention_policy import DEFAULT_COMPLETED_RETENTION
from babojubus.storage._storage import _Store, open_hub
from babojubus.core.errors import BridgeError
from babojubus.queue.queue import HubQueue, Queue
from test_hub_maintenance import ORIGIN, hub_config, standalone_config, task, write_private


class MaintenanceWalTests(unittest.TestCase):
    def setUp(self):
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        os.chmod(self.root, 0o700)
        self.key = self.root / "hub.key"
        generate_hub_key(self.key)
        self.now = 10_000
        self.clock = lambda: self.now

    def leave_committed_wal(self, database: Path, body: str, *args: str) -> None:
        script = (
            "import os, sqlite3, sys\n"
            "c = sqlite3.connect(sys.argv[1])\n"
            "c.execute('PRAGMA journal_mode=WAL')\n"
            "c.execute('PRAGMA wal_autocheckpoint=0')\n"
            "c.execute('BEGIN IMMEDIATE')\n"
            + body + "\n"
            "c.commit()\n"
            "os._exit(0)\n"
        )
        subprocess.run(
            [sys.executable, "-c", script, str(database), *args],
            check=True, cwd=str(Path(__file__).resolve().parents[1]),
        )
        self.assertGreater(Path(str(database) + "-wal").stat().st_size, 0)

    def snapshot_tree(self):
        return {
            path.name: path.read_bytes()
            for path in sorted(self.root.iterdir()) if path.is_file()
        }

    def make_hub(self, name: str):
        config_path, database = hub_config(self.root, name, "hub.key")
        store = open_hub(
            str(database), key_source=str(self.key),
            completed_retention=DEFAULT_COMPLETED_RETENTION, clock=self.clock,
        )
        nodes = HubNodes(store, origin=ORIGIN, clock=self.clock)
        enrollment = nodes.redeem(nodes.issue_invite(ttl=3600).invitation)
        return config_path, database, store, nodes, enrollment

    def test_hash_database_image_uses_committed_snapshot_in_memory(self):
        database = self.root / "wal-digest.sqlite3"
        with closing(sqlite3.connect(str(database))) as db, db:
            db.execute("CREATE TABLE items(value INTEGER)")
            db.execute("INSERT INTO items VALUES (1)")
        self.leave_committed_wal(database, "c.execute('INSERT INTO items VALUES (2)')")
        wal = Path(str(database) + "-wal")
        database_before = database.read_bytes()
        wal_before = wal.read_bytes()
        files_before = sorted(path.name for path in self.root.iterdir())
        digest = hub_maintenance._hash_database_image(database)
        self.assertRegex(digest, r"\A[0-9a-f]{64}\Z")
        self.assertEqual(database.read_bytes(), database_before)
        self.assertEqual(wal.read_bytes(), wal_before)
        self.assertEqual(sorted(path.name for path in self.root.iterdir()), files_before)
        # The committed WAL row is part of the image, and moving it into the
        # database file must not change the retry digest.
        with closing(sqlite3.connect(str(database))) as connection:
            connection.execute("PRAGMA wal_checkpoint(TRUNCATE)")
            connection.commit()
        for suffix in ("-wal", "-shm"):
            sidecar = Path(str(database) + suffix)
            if sidecar.exists():
                sidecar.unlink()
        self.assertEqual(hub_maintenance._hash_database_image(database), digest)

    @unittest.skipUnless(hub_maintenance._no_ckpt_on_close_option() is not None, 'SQLite WAL preservation unavailable')
    def test_writer_lock_preserves_wal_database_and_sidecars(self):
        database = self.root / "wal-lock.sqlite3"
        with closing(sqlite3.connect(str(database))) as db, db:
            db.execute("CREATE TABLE items(value INTEGER)")
            db.execute("INSERT INTO items VALUES (1)")
        self.leave_committed_wal(database, "c.execute('INSERT INTO items VALUES (2)')")
        wal = Path(str(database) + "-wal")
        database_before = database.read_bytes()
        wal_before = wal.read_bytes()
        files_before = sorted(path.name for path in self.root.iterdir())
        with hub_maintenance._writer_lock(database, "Test database"):
            pass
        self.assertEqual(database.read_bytes(), database_before)
        self.assertEqual(wal.read_bytes(), wal_before)
        self.assertEqual(sorted(path.name for path in self.root.iterdir()), files_before)

    def test_writer_lock_refuses_unpreservable_wal_without_mutation(self):
        database = self.root / "wal-unsupported.sqlite3"
        with closing(sqlite3.connect(str(database))) as db, db:
            db.execute("CREATE TABLE items(value INTEGER)")
            db.execute("INSERT INTO items VALUES (1)")
        self.leave_committed_wal(database, "c.execute('INSERT INTO items VALUES (2)')")
        before = self.snapshot_tree()
        patchers = (
            ("missing option", patch.object(
                hub_maintenance.sqlite3, "SQLITE_DBCONFIG_NO_CKPT_ON_CLOSE", None, create=True,
            )),
            ("unsupported runtime", patch.object(
                hub_maintenance, "_no_ckpt_on_close_option", return_value=None,
            )),
        )
        for label, patcher in patchers:
            with self.subTest(label=label), patcher:
                with self.assertRaises(BridgeError) as caught:
                    with hub_maintenance._writer_lock(database, "Test database"):
                        pass
                self.assertEqual(caught.exception.code, "MAINTENANCE_UNSUPPORTED")
                self.assertEqual(self.snapshot_tree(), before)
        plain = self.root / "rollback.sqlite3"
        with closing(sqlite3.connect(str(plain))) as db, db:
            db.execute("CREATE TABLE items(value INTEGER)")
            db.execute("INSERT INTO items VALUES (1)")
        plain_before = self.snapshot_tree()
        with patch.object(hub_maintenance, "_no_ckpt_on_close_option", return_value=None):
            with hub_maintenance._writer_lock(plain, "Test database"):
                pass
        self.assertEqual(self.snapshot_tree(), plain_before)

    @unittest.skipUnless(hub_maintenance._no_ckpt_on_close_option() is not None, 'SQLite WAL preservation unavailable')
    def test_repeated_migration_preserves_wal_and_replays_after_checkpoint(self):
        hub_cfg, target_db, hub_store, hub_nodes, node = self.make_hub("wal-target")
        target_queue = HubQueue(hub_store, 1800, node.node_id, clock=self.clock)
        target_queue.enqueue("targetbatch", "dot", [task("TARGET")], "none")
        target_batch_ref = target_queue.status("targetbatch")["tasks"][0]["task_id"].rsplit(":", 1)[0]
        self.leave_committed_wal(
            target_db,
            "c.execute(\"INSERT INTO notifications(id,event,batch,worker,kind,channel,task,state,detail,updated_at) "
            "VALUES ('wal-extra','batch:wal-extra',?,'dot','manual','none',NULL,'disabled',"
            "'Notification suppressed by channel=none.',10000)\", (sys.argv[2],))",
            target_batch_ref,
        )
        source_cfg, source_db = standalone_config(self.root, "wal-source")
        Queue(_Store(str(source_db), clock=self.clock), 1800, clock=self.clock).enqueue(
            "old", "dot", [task()], "none",
        )
        self.leave_committed_wal(
            source_db,
            "c.execute(\"INSERT INTO notifications(id,event,batch,worker,kind,channel,task,state,detail,updated_at) "
            "VALUES ('wal-source-extra','ring:wal-reminder','old','dot','manual','none',NULL,'disabled',"
            "'Notification suppressed by channel=none.',10000)\")",
        )
        owners = self.root / "owners.json"
        write_private(owners, json.dumps({"old": node.node_id}))
        source_wal = Path(str(source_db) + "-wal")
        target_wal = Path(str(target_db) + "-wal")
        originals = {
            "source_db": source_db.read_bytes(),
            "source_wal": source_wal.read_bytes(),
            "target_db": target_db.read_bytes(),
            "target_wal": target_wal.read_bytes(),
        }
        stage = self.root / "wal-stage"
        report = hub_maintenance.stage_migration(
            hub_cfg, source_cfg, owners, stage, stopped=True, clock=self.clock,
        )
        self.assertEqual(report["status"], "staged")
        self.assertEqual(source_db.read_bytes(), originals["source_db"])
        self.assertEqual(source_wal.read_bytes(), originals["source_wal"])
        self.assertEqual(target_db.read_bytes(), originals["target_db"])
        self.assertEqual(target_wal.read_bytes(), originals["target_wal"])
        self.assertGreater(source_wal.stat().st_size, 0)
        self.assertGreater(target_wal.stat().st_size, 0)
        retry = hub_maintenance.stage_migration(
            hub_cfg, source_cfg, owners, stage, stopped=True, clock=self.clock,
        )
        self.assertTrue(retry["replayed"])
        self.assertEqual(source_wal.read_bytes(), originals["source_wal"])
        self.assertEqual(target_wal.read_bytes(), originals["target_wal"])
        # A physical checkpoint changes only the WAL layout, not the committed
        # image bound by the receipt; an identical retry remains a verified replay.
        for database in (source_db, target_db):
            with closing(sqlite3.connect(str(database))) as connection:
                connection.execute("PRAGMA wal_checkpoint(TRUNCATE)")
                connection.commit()
            for suffix in ("-wal", "-shm"):
                sidecar = Path(str(database) + suffix)
                if sidecar.exists():
                    sidecar.unlink()
        after_checkpoint = hub_maintenance.stage_migration(
            hub_cfg, source_cfg, owners, stage, stopped=True, clock=self.clock,
        )
        self.assertTrue(after_checkpoint["replayed"])


if __name__ == "__main__":
    unittest.main()
