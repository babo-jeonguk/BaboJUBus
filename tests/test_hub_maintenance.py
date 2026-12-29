import asyncio
import base64
import json
import os
import sqlite3
import subprocess
import sys
import tempfile
import time
import unittest
from contextlib import closing
from functools import partial
from pathlib import Path
from unittest.mock import patch

from babojubus import runtime
from babojubus.hub import hub_instance
from babojubus.maintenance import hub_maintenance
from babojubus.hub._hub_nodes import HubNodes
from babojubus.storage._hub_storage import generate_hub_key
from babojubus.core._retention_policy import DEFAULT_COMPLETED_RETENTION, DISABLED_COMPLETED_RETENTION
from babojubus.core._incident_review import format_utc
from babojubus.storage._incident_audit import AUDIT_AGE_SECONDS
from babojubus.storage._storage import open_hub
from babojubus.storage._worker_access import set_suspended_in
from babojubus.hub._hub_workers import HubWorkers
from babojubus.notify._subscriptions import EventSubscriptions
from babojubus.notify._webhook import PreparedEvent
from babojubus.configuration.settings import Config
from babojubus.notify.doorbell import Doorbell
from babojubus.core.errors import BridgeError, PublicBridgeError
from babojubus.core._delivery import Notice
from babojubus.notify.hub_delivery import HubDelivery
from babojubus.queue.queue import HubQueue, Queue
from babojubus.core._task_outcome import Result
from babojubus.core.task_snapshot import Task
from hub_delivery_waits import wait_for_receipt
from old_formats import rewrite_as
from test_hub_nodes import _invoke_cli


ORIGIN = "https://hub.example.test"
NOW = 10_000
MARK = "MAINTENANCE-MARKER-2c4d"
TOKEN = "MAINTENANCE-TOKEN-MARKER-7b1e"
URL = "https://receiver.example.test/hook?marker=" + MARK
SECRET_BYTES = b"SECRET-MARKER-9a1f-0123456789abcdef"
SECRET = "whsec_" + base64.b64encode(SECRET_BYTES).decode("ascii")


def task(marker=MARK):
    return Task(
        task_version=2, project="Maintenance " + marker,
        instruction="Review " + marker + ".",
        model="gpt-6.3-astra", effort="high", allowed_paths=["main.py"],
        artifacts={"main.py": "value = '" + marker + "'\n"},
    )


def completed(marker=MARK):
    return Result(
        outcome="completed", body="Findings " + marker + ".",
        model="gpt-6.3-astra", effort="high", run_reference="run-" + marker,
    )


def write_private(path: Path, data: str | bytes):
    path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    os.chmod(path.parent, 0o700)
    if isinstance(data, str):
        data = data.encode("utf-8")
    descriptor = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    with os.fdopen(descriptor, "wb") as handle:
        handle.write(data)
    os.chmod(path, 0o600)


def hub_config(root: Path, name: str, key_name: str, *, workers=None, retention=DEFAULT_COMPLETED_RETENTION):
    document = {
        "mode": "hub",
        "database": name + ".sqlite3",
        "workers": workers or {"dot": {}, "other": {}},
        "completed_retention": retention,
        "hub": {
            "origin": ORIGIN,
            "key_file": key_name,
            "listen": {
                "mode": "ingress", "trusted_upstream": True,
                "host": "127.0.0.1", "port": 8743,
            },
        },
    }
    path = root / (name + ".json")
    write_private(path, json.dumps(document))
    return path, root / (name + ".sqlite3")


def standalone_config(root: Path, name: str, *, workers=None):
    document = {
        "database": name + ".sqlite3",
        "workers": workers or {"dot": {}, "other": {}},
    }
    path = root / (name + ".json")
    write_private(path, json.dumps(document))
    return path, root / (name + ".sqlite3")


class ChallengeCallback:
    def __init__(self):
        self.delivered = []
        self.delivery = None

    def __call__(self, url, subscription_id, event_id, payload, keys, *, read_challenge=False):
        if read_challenge:
            return 200, json.dumps({"challenge": payload["challenge"]}).encode("utf-8")
        self.delivered.append((url, subscription_id, event_id, dict(payload), tuple(keys)))
        if self.delivery is not None:
            return self.delivery(url, subscription_id, event_id, payload, keys)
        return 202, b""


class MaintenanceTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        os.chmod(self.root, 0o700)
        self.key = self.root / "hub.key"
        generate_hub_key(self.key)
        self.now = NOW
        self.clock = lambda: self.now
        self.callback = ChallengeCallback()

    def open_hub_store(self, database, *, retention=DEFAULT_COMPLETED_RETENTION):
        return open_hub(
            str(database), key_source=str(self.key),
            completed_retention=retention, clock=self.clock,
        )

    def make_hub(self, name, *, workers=None, retention=DEFAULT_COMPLETED_RETENTION):
        config_path, database = hub_config(
            self.root, name, "hub.key", workers=workers, retention=retention,
        )
        store = self.open_hub_store(database, retention=retention)
        nodes = HubNodes(store, origin=ORIGIN, clock=self.clock)
        enrollment = nodes.redeem(nodes.issue_invite(ttl=3600).invitation)
        return config_path, database, store, nodes, enrollment

    def standalone_store(self, database):
        from babojubus.storage._storage import _Store
        return _Store(str(database), clock=self.clock)

    def assert_no_marker(self, marker: str | bytes, paths):
        needle = marker.encode() if isinstance(marker, str) else marker
        for path in paths:
            if path.is_file():
                self.assertNotIn(needle, path.read_bytes(), f"marker leaked into {path}")

    def test_backup_wal_restore_key_binding_corruption_and_no_markers(self):
        config_path, database, store, nodes, enrollment = self.make_hub("source")
        queue = HubQueue(store, enrollment.node_id, clock=self.clock)
        queue.enqueue("walbatch", "dot", [task()], "none")
        batch_ref = queue.status("walbatch")["tasks"][0]["task_id"].rsplit(":", 1)[0]
        # Commit a row and exit without closing SQLite so committed data remains only in WAL.
        script = (
            "import os, sqlite3, sys\n"
            "c = sqlite3.connect(sys.argv[1])\n"
            "c.execute('PRAGMA journal_mode=WAL')\n"
            "c.execute('PRAGMA wal_autocheckpoint=0')\n"
            "c.execute('BEGIN IMMEDIATE')\n"
            "c.execute(\"INSERT INTO notifications(id,event,batch,worker,kind,channel,task,state,detail,updated_at) "
            "VALUES ('wal-extra','batch:wal-extra',?,'dot','manual','none',NULL,'disabled',"
            "'Notification suppressed by channel=none.',10000)\", (sys.argv[2],))\n"
            "c.commit()\n"
            "os._exit(0)\n"
        )
        subprocess.run([sys.executable, "-c", script, str(database), batch_ref], check=True, cwd=str(Path(__file__).resolve().parents[1]))
        self.assertGreater(Path(str(database) + "-wal").stat().st_size, 0)
        backup_dir = self.root / "backup"
        config_copy = self.root / "config-copy.json"
        if hub_maintenance._no_ckpt_on_close_option() is None:
            with self.assertRaises(BridgeError) as refused:
                hub_maintenance.backup(config_path, backup_dir, stopped=True, clock=self.clock)
            self.assertEqual(refused.exception.code, "MAINTENANCE_UNSUPPORTED")
            self.assertFalse(backup_dir.exists())
            # An operator can checkpoint the stopped fixture before retrying.
            with closing(sqlite3.connect(database)) as db:
                db.execute("PRAGMA wal_checkpoint(TRUNCATE)")
        report = hub_maintenance.backup(
            config_path, backup_dir, config_out=config_copy, stopped=True, clock=self.clock,
        )
        self.assertEqual(report["status"], "backed_up")
        self.assertEqual(report["hub_id"], store.store_id)
        self.assertEqual(report["counts"]["tasks"], 1)
        self.assertEqual(report["counts"]["notifications"], 2)
        self.assertTrue(report["key_outside_backup"])
        self.assertEqual(sorted(path.name for path in backup_dir.iterdir()), ["hub.sqlite3", "manifest.json"])
        self.assertEqual(stat_mode(config_copy), 0o600)
        self.assertEqual(stat_mode(backup_dir), 0o700)
        manifest = json.loads((backup_dir / "manifest.json").read_text())
        self.assertIn("mac", manifest)
        self.assertEqual(manifest["config_binding_sha256"], report["config_binding_sha256"])
        self.assertEqual(manifest["config_backup"]["name"], config_copy.name)
        self.assertNotIn(self.key.read_bytes(), (backup_dir / "hub.sqlite3").read_bytes())
        self.assert_no_marker(MARK, [backup_dir / "hub.sqlite3", backup_dir / "manifest.json"])
        self.assert_no_marker(SECRET, [backup_dir / "hub.sqlite3", backup_dir / "manifest.json"])
        snapshot_bytes = (backup_dir / "hub.sqlite3").read_bytes()
        manifest_bytes = (backup_dir / "manifest.json").read_bytes()
        config_bytes = config_path.read_bytes()

        checked = hub_maintenance.stage_restore(
            config_path, backup_dir, self.root / "checked", check_only=True, clock=self.clock,
        )
        self.assertEqual(checked["status"], "checked")
        self.assertEqual(checked["counts"]["tasks"], 1)
        self.assertFalse((self.root / "checked").exists())

        stage = self.root / "restored"
        restored = hub_maintenance.stage_restore(
            config_path, backup_dir, stage, expected_hub_id=store.store_id,
            expected_origin=ORIGIN, clock=self.clock,
        )
        self.assertEqual(restored["status"], "staged")
        self.assertEqual(restored["hub_id"], store.store_id)
        self.assertEqual((backup_dir / "hub.sqlite3").read_bytes(), snapshot_bytes)
        self.assertEqual((backup_dir / "manifest.json").read_bytes(), manifest_bytes)
        self.assertEqual(config_path.read_bytes(), config_bytes)
        self.assert_no_marker(MARK, [stage / "hub.sqlite3", stage / "maintenance.json"])
        # Idempotent identical retry validates the existing generation without overwriting.
        before = (stage / "hub.sqlite3").read_bytes()
        retried = hub_maintenance.stage_restore(
            config_path, backup_dir, stage, expected_hub_id=store.store_id,
            expected_origin=ORIGIN, clock=self.clock,
        )
        self.assertTrue(retried["replayed"])
        self.assertEqual((stage / "hub.sqlite3").read_bytes(), before)

        # Restored store preserves identity, nodes, queue and replay receipts.
        restored_store = self.open_hub_store(stage / "hub.sqlite3")
        self.assertEqual(restored_store.store_id, store.store_id)
        restored_nodes = HubNodes(restored_store, origin=ORIGIN, clock=self.clock)
        principal = restored_nodes.authenticate(enrollment.credential)
        self.assertEqual(principal.node_id, enrollment.node_id)
        restored_queue = HubQueue(restored_store, enrollment.node_id, clock=self.clock)
        self.assertEqual(restored_queue.status("walbatch")["tasks"][0]["state"], "queued")
        replayed = restored_queue.enqueue("walbatch", "dot", [task()], "none")
        self.assertEqual(replayed, restored_queue.status("walbatch")["notifications"][0]["id"])

        # Wrong key, changed config binding, corrupt image and incompatible targets fail without a stage.
        wrong_key = self.root / "wrong.key"
        generate_hub_key(wrong_key)
        wrong_config = self.root / "wrong-config.json"
        raw = json.loads(config_path.read_text())
        raw["hub"]["key_file"] = wrong_key.name
        write_private(wrong_config, json.dumps(raw))
        changed_config = self.root / "changed-config.json"
        raw2 = json.loads(config_path.read_text())
        raw2["workers"] = {"dot": {}, "other": {}, "extra": {}}
        write_private(changed_config, json.dumps(raw2))
        corrupt_dir = self.root / "corrupt-backup"
        corrupt_dir.mkdir(mode=0o700)
        corrupt_bytes = bytearray(snapshot_bytes)
        corrupt_bytes[-32:] = bytes(value ^ 0xFF for value in corrupt_bytes[-32:])
        write_private(corrupt_dir / "hub.sqlite3", bytes(corrupt_bytes))
        write_private(corrupt_dir / "manifest.json", manifest_bytes)
        for label, cfg, source in (
            ("wrong-key", wrong_config, backup_dir),
            ("changed-config", changed_config, backup_dir),
            ("corrupt", config_path, corrupt_dir),
        ):
            with self.subTest(label=label):
                target = self.root / ("bad-" + label)
                with self.assertRaises(BridgeError):
                    hub_maintenance.stage_restore(cfg, source, target, clock=self.clock)
                self.assertFalse(target.exists())
        # Incompatible standalone snapshot is refused as a Hub restore source.
        source_cfg, source_db = standalone_config(self.root, "standalone")
        standalone = self.standalone_store(source_db)
        Queue(standalone, 1800, clock=self.clock).enqueue("legacy", "dot", [task()], "none")
        incompatible = self.root / "incompatible"
        incompatible.mkdir(mode=0o700)
        write_private(incompatible / "hub.sqlite3", source_db.read_bytes())
        write_private(incompatible / "manifest.json", manifest_bytes)
        with self.assertRaises(BridgeError):
            hub_maintenance.stage_restore(config_path, incompatible, self.root / "never", clock=self.clock)
        self.assertFalse((self.root / "never").exists())
        # Existing unknown destination is never replaced.
        existing = self.root / "existing-dir"
        existing.mkdir(mode=0o700)
        write_private(existing / "sentinel", b"keep")
        with self.assertRaises(BridgeError):
            hub_maintenance.stage_restore(config_path, backup_dir, existing, clock=self.clock)
        self.assertEqual((existing / "sentinel").read_bytes(), b"keep")

    def test_restore_retention_reconciliation_and_revoke_without_backup_mutation(self):
        config_path, database, store, nodes, enrollment = self.make_hub("retention", retention=100)
        queue = HubQueue(store, enrollment.node_id, clock=self.clock)
        queue.enqueue("done", "dot", [task()], "none")
        worker = Queue(store, 1800, clock=self.clock)
        claim, = worker.claim("dot", 1)
        view = worker.get_task("dot", claim["task_id"], claim["claim_token"])
        worker.submit("dot", claim["task_id"], claim["claim_token"], view["revision"], completed())
        backup_dir = self.root / "backup-ret"
        hub_maintenance.backup(config_path, backup_dir, stopped=True, clock=self.clock)
        backup_bytes = (backup_dir / "hub.sqlite3").read_bytes()
        self.now = NOW + 100
        stage = self.root / "restored-late"
        report = hub_maintenance.stage_restore(config_path, backup_dir, stage, clock=self.clock)
        self.assertEqual(report["retention_due_tasks"], 1)
        self.assertEqual((backup_dir / "hub.sqlite3").read_bytes(), backup_bytes)
        staged_store = self.open_hub_store(stage / "hub.sqlite3", retention=100)
        # Opening the stage under the original retention clock applies expiry; backup is untouched.
        status = HubQueue(staged_store, enrollment.node_id, clock=self.clock).status("done")
        self.assertEqual(status["tasks"][0]["state"], "expired")
        self.assertEqual((backup_dir / "hub.sqlite3").read_bytes(), backup_bytes)

        # Explicit reconciliation flags only modify the staged generation.
        stage2 = self.root / "restored-revoked"
        report2 = hub_maintenance.stage_restore(
            config_path, backup_dir, stage2, revoke_nodes=[enrollment.node_id], clock=self.clock,
        )
        self.assertEqual(report2["counts"]["nodes_revoked"], 1)
        revoked_store = self.open_hub_store(stage2 / "hub.sqlite3")
        with self.assertRaises(ValueError):
            HubNodes(revoked_store, origin=ORIGIN, clock=self.clock).authenticate(enrollment.credential)
        self.assertEqual((backup_dir / "hub.sqlite3").read_bytes(), backup_bytes)

    def test_backup_and_restore_carry_review_metadata_and_break_its_lineage(self):
        start = self.now = 2 * AUDIT_AGE_SECONDS
        config_path, database, store, _nodes, enrollment = self.make_hub(
            "review", workers={"dot": {"token_env": "REVIEW_DOT_TOKEN"}}, retention=DISABLED_COMPLETED_RETENTION,
        )
        HubQueue(store, enrollment.node_id, clock=self.clock).enqueue("done", "dot", [task()], "none")
        worker = Queue(store, 1800, clock=self.clock)
        claim, = worker.claim("dot", 1)
        worker.submit("dot", claim["task_id"], claim["claim_token"], 1, completed())
        aged = [(self.now - AUDIT_AGE_SECONDS - offset,) for offset in range(600)]
        with closing(sqlite3.connect(database)) as db, db:
            db.execute("UPDATE tasks SET review_generation = 1")
            db.execute("DELETE FROM hub_incident_events")
            db.executemany("INSERT INTO hub_incident_events(at, kind, worker) VALUES (?, 'worker_suspended', 'dot')", aged)
            db.execute(
                "INSERT INTO hub_incident_events(at, kind, worker) VALUES (?, 'worker_resumed', 'dot')",
                (self.now - AUDIT_AGE_SECONDS + 1,),
            )

        def review(path):
            with closing(sqlite3.connect(path)) as db:
                return {
                    "epoch": db.execute("SELECT epoch, started_at, restored_from FROM review_epoch").fetchone(),
                    "lost": db.execute("SELECT lost_through FROM hub_incident_loss").fetchone()[0],
                    "events": db.execute("SELECT COUNT(*) FROM hub_incident_events").fetchone()[0],
                    "task": db.execute("SELECT terminal_at, unknown_by, review_generation, result FROM tasks").fetchone(),
                }

        source = review(database)
        source_bytes = database.read_bytes()
        backup_dir, stage = self.root / "review-backup", self.root / "review-stage"
        counts = hub_maintenance.backup(config_path, backup_dir, stopped=True, clock=self.clock)["counts"]
        self.assertEqual(database.read_bytes(), source_bytes)
        self.assertEqual(
            {key: counts[key] for key in (
                "review_flagged", "submission_time_unknown", "incident_events", "incident_age_due",
            )},
            {"review_flagged": 1, "submission_time_unknown": 0, "incident_events": 1, "incident_age_due": 0},
        )
        copied = review(backup_dir / "hub.sqlite3")
        self.assertEqual(copied, {**source, "events": 1, "lost": self.now - AUDIT_AGE_SECONDS})

        backup_bytes = (backup_dir / "hub.sqlite3").read_bytes()
        restore = partial(hub_maintenance.stage_restore, config_path, backup_dir, clock=self.clock)
        checked = restore(self.root / "review-check", check_only=True)
        self.assertIn("A missing marker does not clear an answer", checked["warning"])
        self.now += 5
        report = restore(stage)
        self.assertIn("A missing marker does not clear an answer", report["warning"])
        restored = review(stage / "hub.sqlite3")
        self.assertEqual(restored["task"], source["task"])
        self.assertEqual((restored["epoch"][1:], restored["events"]), ((start, -1), 0))
        self.assertNotEqual(restored["epoch"][0], source["epoch"][0])
        staged_bytes = (stage / "hub.sqlite3").read_bytes()
        self.assertTrue(restore(stage)["replayed"])
        self.assertEqual((stage / "hub.sqlite3").read_bytes(), staged_bytes)
        self.assertEqual((backup_dir / "hub.sqlite3").read_bytes(), backup_bytes)

        # Inspecting or opening the stage does not resume it. Only serving does, and only once.
        staged = self.open_hub_store(stage / "hub.sqlite3", retention=DISABLED_COMPLETED_RETENTION)
        self.assertEqual(review(stage / "hub.sqlite3")["epoch"], restored["epoch"])
        config = Config.load(config_path).model_copy(update={"database": str(stage / "hub.sqlite3")})
        served = []

        class StoppedServer:
            def __init__(self, _config, *, on_listening):
                pass

            def run(self):
                served.append(review(stage / "hub.sqlite3")["epoch"])

        for now in (start + 50, start + 90):
            self.now = now
            with patch.object(runtime, "_HubUvicornServer", StoppedServer), \
                    patch.dict(os.environ, {"REVIEW_DOT_TOKEN": "x" * 32}):
                runtime.start_hub(config, clock=self.clock)
        self.assertEqual(served, [(restored["epoch"][0], start, start + 51)] * 2)
        queue = HubQueue(staged, enrollment.node_id, clock=self.clock)
        for begin, reasons in ((start + 50, ["restored_history"]), (start + 51, [])):
            page = queue.find_results("dot", format_utc(begin), format_utc(start + 60))
            self.assertEqual(page["coverage"]["reasons"], reasons)

    async def test_restore_can_suspend_workers_that_an_older_snapshot_still_trusts(self):
        config_path, database, store, _nodes, enrollment = self.make_hub("stale")
        queue = HubQueue(store, enrollment.node_id, clock=self.clock)
        worker = Queue(store, 1800, clock=self.clock)
        claims = {}
        for batch in ("done", "open"):
            queue.enqueue(batch, "dot", [task(batch)], "none")
            claims[batch], = worker.claim("dot", 1)
        report = ("dot", claims["done"]["task_id"], claims["done"]["claim_token"], 1, completed("done"))
        worker.submit(*report)
        events = EventSubscriptions(store, clock=self.clock, callback=self.callback)
        await events.subscribe("dot", url=URL, secret=SECRET)
        backup_dir = self.root / "backup"
        hub_maintenance.backup(config_path, backup_dir, stopped=True, clock=self.clock)
        backup_bytes = (backup_dir / "hub.sqlite3").read_bytes()
        stage = self.root / "stage"
        stale = "Snapshot Worker grants may predate suspension or recovery."

        def restore(target=stage, **options):
            return hub_maintenance.stage_restore(config_path, backup_dir, target, clock=self.clock, **options)

        # The warning does not depend on whether the snapshot itself records a suspension.
        for options in ({}, {"suspend_workers": ["dot"]}):
            checked = restore(check_only=True, **options)
            self.assertIn(stale, checked["warning"])
            self.assertEqual(
                (checked["requested_suspend_workers"], checked["suspended_workers"]),
                (options.get("suspend_workers", []), []),
            )
            self.assertFalse(stage.exists())
        with self.assertRaises(BridgeError) as caught:
            restore(suspend_workers=["not a worker"])
        self.assertEqual(caught.exception.code, "MAINTENANCE_INVALID")

        # A Worker that this configuration no longer names can still be fenced.
        staged = restore(suspend_workers=["retired", "dot", "dot"])
        self.assertEqual(
            (staged["status"], staged["suspended_workers"], staged["snapshot_suspended_workers"]),
            ("staged", ["dot", "retired"], []),
        )
        self.assertIn(stale, staged["warning"])
        replayed = restore(suspend_workers=["dot", "retired"])
        self.assertEqual(replayed, {**staged, "status": "replayed", "replayed": True})
        with self.assertRaises(BridgeError):
            restore(suspend_workers=["dot"])
        self.assertEqual((backup_dir / "hub.sqlite3").read_bytes(), backup_bytes)

        # A receipt from the earlier format does not cover the new inputs, so it needs a fresh stage.
        older = self.root / "older"
        with patch.object(hub_maintenance, "_RESTORE_RECEIPT_VERSION", 1):
            restore(older)
        with self.assertRaises(BridgeError):
            restore(older)

        restored = self.open_hub_store(stage / "hub.sqlite3")
        restored_worker = Queue(restored, 1800, clock=self.clock)
        restored_events = EventSubscriptions(restored, clock=self.clock, callback=self.callback)
        with self.assertRaisesRegex(PublicBridgeError, "suspended"):
            restored_worker.claim("dot", 1)
        with restored.transaction() as db:
            self.assertTrue(set_suspended_in(db, "dot", False, self.now))
        for stale_call in (
            lambda: restored_worker.submit(*report),
            lambda: restored_worker.get_task("dot", claims["open"]["task_id"], claims["open"]["claim_token"]),
        ):
            with self.assertRaisesRegex(ValueError, "claim is invalid"):
                stale_call()
        notice = Notice("notice", "dot", "batch", "new", None, self.now)
        self.assertIsNone(await restored_events.deliver(notice, send=lambda prepared: self.fail("sent")))
        fresh, = restored_worker.claim("dot", 1)
        self.assertEqual(fresh["task_id"], claims["open"]["task_id"])
        answer = HubQueue(restored, enrollment.node_id, clock=self.clock).status("done")["tasks"][0]
        self.assertEqual(answer["result"]["body"], completed("done").body)

    def test_workers_command_changes_only_an_existing_current_hub(self):
        config_path, database, store, _nodes, enrollment = self.make_hub("operated", retention=100)
        queue = HubQueue(store, enrollment.node_id, clock=self.clock)
        queue.enqueue("done", "dot", [task()], "none")
        claim, = Queue(store, 1800, clock=self.clock).claim("dot", 1)
        Queue(store, 1800, clock=self.clock).submit(
            "dot", claim["task_id"], claim["claim_token"], 1, completed(),
        )
        self.now += 1000  # Opening the store normally would now expire the finished task.

        def run(*args, config=config_path):
            code, out, err = _invoke_cli(config, "--json-errors", "hub", "workers", *args)
            if code:
                self.assertEqual((code, out), (2, ""))
                error = json.loads(err)["error"]
                self.assertEqual(set(error), {"code", "retryable"})
                return error["code"]
            return json.loads(out)

        def configure(name="operated.json", **changes):
            document = json.loads(config_path.read_text())
            for key, value in changes.items():
                document["hub" if key == "key_file" else key] = (
                    {**document["hub"], "key_file": value} if key == "key_file" else value
                )
            write_private(self.root / name, json.dumps(document))
            return self.root / name

        def entry(state, configured=True, **extra):
            return {"worker_id": "dot", "configured": configured, "state": state, **extra}

        other = {"worker_id": "other", "configured": True, "state": "active"}
        before = database.read_bytes()
        self.assertEqual(run("list"), [entry("active"), other])
        for args, code in (
            (("suspend", "absent"), "UNKNOWN_WORKER"), (("resume", "absent"), "UNKNOWN_WORKER"),
            (("suspend", "DOT"), "UNKNOWN_WORKER"), (("suspend", "not valid"), "INVALID_INPUT"),
            (("suspend",), "INVALID_ARGUMENTS"), ((), "INVALID_ARGUMENTS"),
        ):
            with self.subTest(args=args):
                self.assertEqual(run(*args), code)
        self.assertEqual(database.read_bytes(), before)

        workers = HubWorkers(Config.load(config_path), clock=self.clock)
        self.assertEqual(run("suspend", "dot"), entry("suspended", changed=True))
        self.assertEqual(workers.suspend("dot"), entry("suspended", changed=False))
        # Removing the Worker from the configuration neither hides nor lifts the hold.
        removed = configure("removed.json", workers={"other": {}})
        self.assertEqual(run("list", config=removed), [entry("suspended", configured=False), other])
        self.assertEqual(run("suspend", "dot", config=removed), entry("suspended", configured=False, changed=False))
        self.assertEqual(run("resume", "dot", config=removed), "WORKER_NOT_CONFIGURED")
        self.assertEqual(run("resume", "dot"), entry("active", changed=True))
        self.assertEqual(workers.resume("dot"), entry("active", changed=False))
        with closing(sqlite3.connect(database)) as db:
            self.assertEqual(db.execute("SELECT state FROM tasks").fetchall(), [("completed",)])

        # Refusals never create, upgrade or change a database.
        def variant(name, *statements):
            path = self.root / name
            path.write_bytes(database.read_bytes())
            os.chmod(path, 0o600)
            with closing(sqlite3.connect(path)) as db, db:
                for statement in statements:
                    db.execute(statement)
            return path

        # SQLite names a WAL after the path it opened, so an alias would miss the service's changes.
        os.link(variant("linked.sqlite3"), self.root / "alias.sqlite3")
        drop = "DROP TABLE hub_worker_suspensions"
        old = {version: rewrite_as(variant(f"v{version}.sqlite3"), "hub", version).name for version in (3, 4)}
        wrong_key = self.root / "wrong.key"
        generate_hub_key(wrong_key)
        open_key = self.root / "open.key"
        open_key.write_bytes(self.key.read_bytes())
        os.chmod(open_key, 0o644)
        _standalone_config, standalone_database = standalone_config(self.root, "standalone")
        self.standalone_store(standalone_database)
        garbage = self.root / "garbage.sqlite3"
        write_private(garbage, b"not a database, but long enough to be read as one" * 100)
        for label, changes, code in (
            ("missing", {"database": "missing.sqlite3"}, "HUB_DATABASE_MISSING"),
            ("v3", {"database": old[3]}, "HUB_SCHEMA_UPGRADE_REQUIRED"),
            ("v4", {"database": old[4]}, "HUB_SCHEMA_UPGRADE_REQUIRED"),
            ("v3-shape", {"database": variant("shape.sqlite3", drop).name}, "HUB_DATABASE_INVALID"),
            ("future", {"database": variant("future.sqlite3", "PRAGMA user_version = 6").name},
             "HUB_DATABASE_INVALID"),
            ("standalone", {"database": standalone_database.name}, "HUB_DATABASE_INVALID"),
            ("garbage", {"database": garbage.name}, "HUB_DATABASE_INVALID"),
            ("alias", {"database": "alias.sqlite3"}, "HUB_DATABASE_INVALID"),
            ("wrong-key", {"key_file": wrong_key.name}, "HUB_DATABASE_INVALID"),
            ("open-key", {"key_file": open_key.name}, "HUB_KEY_PERMISSIONS"),
        ):
            config = configure(f"{label}.json", **changes)
            path = Path(Config.load(config).database)
            before = path.read_bytes() if path.exists() else None
            for args in (("list",), ("suspend", "dot"), ("resume", "dot")):
                with self.subTest(label=label, args=args):
                    self.assertEqual(run(*args, config=config), code)
                    self.assertEqual(path.read_bytes() if path.exists() else None, before)

    async def test_audit_command_reads_one_worker_without_changing_or_revealing_anything(self):
        # The command reads the real clock, so the recorded access has to be recent.
        began = self.now = int(time.time()) - 60
        config_path, database, store, _nodes, enrollment = self.make_hub(
            "audited", workers={"dot": {}, "other": {}},
        )
        queue = HubQueue(store, enrollment.node_id, clock=self.clock)
        worker = Queue(store, 1800, clock=self.clock)
        events = EventSubscriptions(store, clock=self.clock, callback=self.callback)
        claims = {}
        for name in ("dot", "other"):
            queue.enqueue(name, name, [task(MARK)], "none")
            claims[name], = worker.claim(name, 1)
            worker.progress(name, claims[name]["task_id"], claims[name]["claim_token"], MARK)
        subscription = await events.subscribe("dot", url=URL, secret=SECRET)
        with store.transaction() as db:
            set_suspended_in(db, "dot", True, self.now + 1)
        start, until = format_utc(began), format_utc(began + 2)

        def run(*args, config=config_path, json_errors=True):
            code, out, err = _invoke_cli(config, *(["--json-errors"] if json_errors else []), "hub", "audit", *args)
            return (code, json.loads(out)) if code == 0 else (code, err)

        before = database.read_bytes()
        window = ("--worker", "dot", "--from", start, "--until", until)
        code, page = run(*window, "--limit", "2")
        self.assertEqual(code, 0)
        rest = run(*window, "--limit", "2", "--cursor", page["next_cursor"])[1]
        self.assertEqual(page["events"] + rest["events"], [
            {"sequence": 1, "at": start, "kind": "claim_granted", "worker": "dot",
             "subject": claims["dot"]["task_id"], "expires_at": None},
            {"sequence": 3, "at": start, "kind": "subscription_added", "worker": "dot",
             "subject": subscription.id, "expires_at": format_utc(subscription.expires_at)},
            {"sequence": 4, "at": format_utc(began + 1), "kind": "worker_suspended", "worker": "dot",
             "subject": None, "expires_at": None},
        ])
        self.assertEqual(rest["next_cursor"], None)
        self.assertEqual(
            {key: rest[key] for key in ("worker", "from_utc", "until_utc", "coverage")},
            {"worker": "dot", "from_utc": start, "until_utc": until, "coverage": {
                "complete": True, "reasons": [], "age_seconds": 2_592_000, "max_rows": 10_000,
            }},
        )
        self.assertEqual(run(*window[:1], "never-seen", *window[2:])[1]["events"], [])
        with closing(sqlite3.connect(database)) as db:
            recorded = repr(db.execute("SELECT * FROM hub_incident_events").fetchall())
        for private in (
            MARK, SECRET, URL, enrollment.node_id, enrollment.credential, claims["dot"]["claim_token"], "progress",
        ):
            self.assertNotIn(private, recorded + json.dumps([page, rest]))

        # Bad values never come back in the message.
        for args, expected in (
            ((*window[:4], "--until", "9999-01-01T00:00:00Z"), "INVALID_INCIDENT_WINDOW"),
            ((*window[:3], "PRIVATE", *window[4:]), "INVALID_INCIDENT_WINDOW"),
            ((*window, "--limit", "0"), "INVALID_INCIDENT_PAGE"),
            ((*window, "--limit", "PRIVATE"), "INVALID_ARGUMENTS"),
            ((*window, "--cursor", "PRIVATE"), "INVALID_INCIDENT_PAGE"),
            (("--worker", "PRIVATE id", *window[2:]), "INVALID_INPUT"),
            ((*window, "PRIVATE"), "INVALID_ARGUMENTS"),
            (window[:4], "INVALID_ARGUMENTS"),
        ):
            with self.subTest(args=args):
                self.assertEqual(run(*args), (2, json.dumps({"error": {"code": expected, "retryable": False}}) + "\n"))
                code, message = run(*args, json_errors=False)
                self.assertEqual(code, 2)
                self.assertNotIn("PRIVATE", message)
        self.assertEqual(database.read_bytes(), before)

        old = self.root / "old.sqlite3"
        write_private(old, before)
        rewrite_as(old, "hub", 4)
        for name, code in (("missing.sqlite3", "HUB_DATABASE_MISSING"), (old.name, "HUB_SCHEMA_UPGRADE_REQUIRED")):
            document = {**json.loads(config_path.read_text()), "database": name}
            write_private(self.root / f"{name}.json", json.dumps(document))
            unchanged = old.read_bytes()
            self.assertIn(code, run(*window, config=self.root / f"{name}.json")[1])
            self.assertEqual((old.read_bytes(), (self.root / "missing.sqlite3").exists()), (unchanged, False))

    async def test_migration_mixed_queue_cutover_remote_replay_and_subscription(self):
        # Destination Hub with two active nodes and existing overlapping/local work.
        hub_cfg, hub_db, hub_store, hub_nodes, node_a = self.make_hub(
            "target", workers={"dot": {}, "other": {}}, retention=DISABLED_COMPLETED_RETENTION,
        )
        node_b = hub_nodes.redeem(hub_nodes.issue_invite(ttl=3600).invitation)
        b_queue = HubQueue(hub_store, node_b.node_id, clock=self.clock)
        b_queue.enqueue("shared", "dot", [task("NODE-B-ONLY")], "none")
        b_notice = b_queue.status("shared")["notifications"][0]["id"]

        source_cfg, source_db = standalone_config(self.root, "legacy")
        source_store = self.standalone_store(source_db)
        sq = Queue(source_store, 1800, clock=self.clock)
        events = EventSubscriptions(source_store, clock=self.clock, callback=self.callback)
        await events.subscribe("dot", url=URL, secret=SECRET)
        self.callback.delivered.clear()
        uncertain_notice = sq.enqueue("shared", "dot", [task(), task("SECOND")], "events")
        # Mixed queue: reassign first task with instruction, finish second task.
        first = "shared:1"
        second = "shared:2"
        initial_claims = sq.claim("dot", 2, "shared")
        claim1 = next(item for item in initial_claims if item["task_id"] == first)
        claim2 = next(item for item in initial_claims if item["task_id"] == second)
        token1 = claim1["claim_token"]
        # Claim/reassign first task: creates new_assignment + revoked notices, revision 2.
        sq.change(first, "move-1", "reassign", "other")
        sq.change(first, "instr-1", "instruction", "Updated instruction " + MARK + ".")
        # Finish second task under its original claim token (terminal claim retained).
        view2 = sq.get_task("dot", second, claim2["claim_token"])
        sq.submit("dot", second, claim2["claim_token"], view2["revision"], completed("SECOND"))
        sq.ring("shared", "other", "ring-1", "events")
        # Add an uncertain delivery on a batch-wide notice without resending it.
        sq_events = EventSubscriptions(source_store, clock=self.clock, callback=self.callback)
        # Mark one notice sending/uncertain directly in the source fixture with a safe detail.
        with closing(sqlite3.connect(str(source_db))) as db, db:
            db.execute(
                "UPDATE notifications SET state = 'uncertain', detail = ? WHERE id = ?",
                ("MCP event delivery was not acknowledged.", uncertain_notice),
            )
            db.execute(
                "INSERT INTO deliveries(notification, sequence, transport, state, detail, updated_at) "
                "VALUES (?, 1, 'mcp-events', 'uncertain', ?, ?)",
                (uncertain_notice, "MCP event delivery was not acknowledged.", self.now),
            )
        source_receipt, = [n for n in sq.status("shared")["notifications"] if n["id"] == uncertain_notice]
        self.assertEqual([attempt["state"] for attempt in source_receipt["attempts"]], ["uncertain"])
        # Terminal completion timestamp map for zero-retention Hub policy compatibility.
        completed_at = self.root / "completed-at.json"
        write_private(completed_at, json.dumps({second: self.now}))
        owners = self.root / "owners.json"
        write_private(owners, json.dumps({"shared": node_a.node_id}))
        source_bytes = source_db.read_bytes()
        hub_bytes = hub_db.read_bytes()

        checked = hub_maintenance.stage_migration(
            hub_cfg, source_cfg, owners, self.root / "preflight", check_only=True,
            completed_at=completed_at, stopped=True, clock=self.clock,
        )
        self.assertEqual(checked["status"], "checked")
        self.assertEqual(checked["planned"]["tasks"], 2)
        self.assertFalse((self.root / "preflight").exists())

        stage = self.root / "migrated"
        report = hub_maintenance.stage_migration(
            hub_cfg, source_cfg, owners, stage, completed_at=completed_at,
            stopped=True, clock=self.clock,
        )
        self.assertEqual(report["status"], "staged")
        self.assertEqual(report["hub_id"], hub_store.store_id)
        self.assertEqual(report["migration"]["expired_tasks"], 0)
        self.assertEqual(source_db.read_bytes(), source_bytes)
        self.assertEqual(hub_db.read_bytes(), hub_bytes)
        self.assert_no_marker(MARK, [stage / "hub.sqlite3", stage / "maintenance.json"])
        self.assertEqual(sorted(x.name for x in stage.iterdir()), ["hub.sqlite3", "maintenance.json"])
        self.assert_no_marker(token1, [stage / "hub.sqlite3", stage / "maintenance.json"])
        self.assert_no_marker(URL, [stage / "hub.sqlite3", stage / "maintenance.json"])
        self.assert_no_marker(SECRET_BYTES, [stage / "hub.sqlite3", stage / "maintenance.json"])

        # Reload the staged Hub with the separate key.
        migrated_store = self.open_hub_store(stage / "hub.sqlite3", retention=DISABLED_COMPLETED_RETENTION)
        self.assertEqual(migrated_store.store_id, hub_store.store_id)
        migrated_nodes = HubNodes(migrated_store, origin=ORIGIN, clock=self.clock)
        principal_a = migrated_nodes.authenticate(node_a.credential)
        principal_b = migrated_nodes.authenticate(node_b.credential)
        queue_a = migrated_nodes.queue_for(principal_a, clock=self.clock)
        queue_b = migrated_nodes.queue_for(principal_b, clock=self.clock)

        status_a = queue_a.status("shared")
        self.assertEqual(status_a["batch_id"], "shared")
        self.assertEqual([task_row["revision"] for task_row in status_a["tasks"]], [3, 1])
        self.assertEqual([task_row["worker"] for task_row in status_a["tasks"]], ["other", "dot"])
        self.assertEqual(status_a["tasks"][0]["state"], "queued")
        self.assertEqual(status_a["tasks"][1]["state"], "completed")
        self.assertEqual(status_a["tasks"][1]["result"]["body"], "Findings SECOND.")
        new_first, new_second = [task_row["task_id"] for task_row in status_a["tasks"]]
        self.assertNotEqual(new_first.split(":")[0], "shared")
        # Competing node keeps its own overlapping local ID and cannot access node A's batch by ID or ref.
        status_b = queue_b.status("shared")
        self.assertEqual(status_b["notifications"][0]["id"], b_notice)
        self.assertNotEqual(status_b["tasks"][0]["task_id"].split(":")[0], new_first.split(":")[0])
        with self.assertRaises(PublicBridgeError) as denied:
            queue_b.status(new_first.split(":")[0])
        self.assertEqual(denied.exception.code, "UNKNOWN_BATCH")

        # Replays return prior receipts without appending rows or attempts.
        migrated_events = EventSubscriptions(migrated_store, clock=self.clock, callback=self.callback)
        self.callback.delivered.clear()

        def counts():
            with migrated_store.transaction(read_only=True) as db:
                return {
                    table: db.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0]
                    for table in ("batches", "dispatcher_batches", "tasks", "changes", "notifications", "deliveries")
                }

        before = counts()
        replayed_batch = queue_a.enqueue("shared", "dot", [task(), task("SECOND")], "events")
        self.assertEqual(replayed_batch, status_a["notifications"][0]["id"])
        instr = queue_a.change(new_first, "instr-1", "instruction", "Updated instruction " + MARK + ".")
        self.assertEqual(instr, [n["id"] for n in status_a["notifications"] if n["kind"] == "update"])
        moved = queue_a.change(new_first, "move-1", "reassign", "other")
        self.assertEqual(len(moved), 2)
        ring = queue_a.ring("shared", "other", "ring-1", "events")
        self.assertEqual(ring, [n["id"] for n in status_a["notifications"] if n["kind"] == "manual"][0])
        self.assertEqual(counts(), before)
        self.assertEqual(self.callback.delivered, [])

        # Terminal replay uses the protected old claim token without storing the raw token.
        worker = Queue(migrated_store, 1800, clock=self.clock)
        self.assertEqual(
            worker.submit("dot", new_second, claim2["claim_token"], view2["revision"], completed("SECOND")),
            {"task_id": new_second, "state": "completed"},
        )
        # Worker finishes pending reassigned work and receives preserved instructions.
        replacement, = worker.claim("other", 1, new_first.split(":")[0])
        self.assertEqual(replacement["task_id"], new_first)
        fetched = worker.get_task("other", new_first, replacement["claim_token"])
        self.assertEqual(fetched["updates"][-1]["instruction"], "Updated instruction " + MARK + ".")
        self.assertEqual(fetched["revision"], 3)
        self.assertEqual(
            worker.submit("other", new_first, replacement["claim_token"], fetched["revision"], completed())
            ["state"], "completed",
        )

        # Preserved store-bound subscription still signs with the original URL/secret and expiry.
        async def send_prepared(prepared: PreparedEvent):
            return await asyncio.to_thread(prepared.post)

        self.callback.delivery = lambda *_: (202, b"")
        outcome = await migrated_events.deliver(
            Notice("notice-check", "dot", "batch-any", "new", None, self.now),
            send=send_prepared,
        )
        self.assertEqual(outcome.state, "accepted")
        self.assertEqual(len(self.callback.delivered), 1)
        self.assertEqual(self.callback.delivered[0][4], (SECRET_BYTES,))
        self.assertEqual(self.callback.delivered[0][0], URL)

        # The uncertain source receipt arrives once and unchanged, except for the ID the staged receipt maps it to.
        mapping = json.loads((stage / "maintenance.json").read_text())["mapping"]["notifications"]
        migrated_receipt = {**source_receipt, "id": mapping[uncertain_notice]}

        def uncertain_receipts():
            return [n for n in queue_a.status("shared")["notifications"] if n["state"] == "uncertain"]

        self.assertEqual(uncertain_receipts(), [migrated_receipt])

        # Only Dot has a subscription and nobody has SMTP, so the route alone decides each pending notice.
        expected = {
            ("other", "new_assignment"): "disabled",
            ("dot", "revoked"): "accepted",
            ("other", "update"): "disabled",
            ("other", "manual"): "disabled",
            ("dot", "new"): "disabled",  # Node B queued this one with channel "none".
        }
        pending = [
            notice for queue in (queue_a, queue_b) for notice in queue.status("shared")["notifications"]
            if notice["state"] == "pending"
        ]
        self.assertCountEqual([(notice["worker"], notice["kind"]) for notice in pending], expected)
        # Recovery scans in row order, so accepting this later ring shows that it passed every imported row.
        witness = queue_b.ring("shared", "dot", "witness", "events")
        self.callback.delivered.clear()
        self.now += 1  # Any rewrite of the uncertain history would carry a new time.
        hub_config = Config.model_validate(json.loads(hub_cfg.read_text()))
        doorbell = Doorbell(
            migrated_store, hub_config, clock=self.clock, events=migrated_events,
        )
        async with HubDelivery(migrated_store, doorbell, hub_config, clock=self.clock).running():
            await wait_for_receipt(doorbell, witness, "accepted")
            for notice in pending:
                await wait_for_receipt(doorbell, notice["id"], expected[notice["worker"], notice["kind"]])
        self.assertEqual(uncertain_receipts(), [migrated_receipt])
        # Each eligible notice was sent once. Node A's uncertain "new" notice was not sent again.
        self.assertCountEqual([call[3]["data"] for call in self.callback.delivered], [
            {"batch_id": new_first.split(":")[0], "kind": "revoked", "task_id": new_first},
            {"batch_id": status_b["tasks"][0]["task_id"].split(":")[0], "kind": "manual"},
        ])

    def test_migration_blocks_active_lease_and_requeues_expired_claim(self):
        hub_cfg, hub_db, hub_store, hub_nodes, node = self.make_hub("leasehub")
        source_cfg, source_db = standalone_config(self.root, "leasesource")
        source_store = self.standalone_store(source_db)
        sq = Queue(source_store, 1800, clock=self.clock)
        sq.enqueue("leased", "dot", [task()], "none")
        claim, = sq.claim("dot", 1, "leased")
        owners = self.root / "owners.json"
        write_private(owners, json.dumps({"leased": node.node_id}))
        source_bytes = source_db.read_bytes()
        stage = self.root / "lease-stage"
        with self.assertRaises(BridgeError) as caught:
            hub_maintenance.stage_migration(
                hub_cfg, source_cfg, owners, stage, stopped=True, clock=self.clock,
            )
        self.assertIn("ACTIVE_LEASE", caught.exception.code)
        self.assertFalse(stage.exists())
        self.assertEqual(source_db.read_bytes(), source_bytes)
        # Expired lease follows normal expiry to queued, not silent reassignment.
        with closing(sqlite3.connect(str(source_db))) as db, db:
            db.execute("UPDATE tasks SET lease_until = ? WHERE id = ?", (self.now - 1, "leased:1"))
        report = hub_maintenance.stage_migration(
            hub_cfg, source_cfg, owners, stage, stopped=True, clock=self.clock,
        )
        migrated_store = self.open_hub_store(stage / "hub.sqlite3")
        queue = HubQueue(migrated_store, node.node_id, clock=self.clock)
        row = queue.status("leased")["tasks"][0]
        self.assertEqual((row["state"], row["worker"], row["progress"], row["lease_until"]),
                         ("queued", "dot", None, None))

    def test_migration_missing_timestamp_policies_and_tombstones(self):
        hub_cfg, hub_db, hub_store, hub_nodes, node = self.make_hub(
            "timestamp-hub", retention=DEFAULT_COMPLETED_RETENTION,
        )
        source_cfg, source_db = standalone_config(self.root, "timestamp-source")
        source_store = self.standalone_store(source_db)
        sq = Queue(source_store, 1800, clock=self.clock)
        sq.enqueue("old", "dot", [task()], "none")
        claim, = sq.claim("dot", 1, "old")
        view = sq.get_task("dot", claim["task_id"], claim["claim_token"])
        sq.submit("dot", claim["task_id"], claim["claim_token"], view["revision"], completed())
        owners = self.root / "owners.json"
        write_private(owners, json.dumps({"old": node.node_id}))
        rewrite_as(source_db, "standalone", 2)
        source_bytes = source_db.read_bytes()
        block_stage = self.root / "blocked"
        with self.assertRaises(BridgeError) as caught:
            hub_maintenance.stage_migration(
                hub_cfg, source_cfg, owners, block_stage, stopped=True, clock=self.clock,
            )
        self.assertIn("MISSING_TIMESTAMP", caught.exception.code)
        self.assertFalse(block_stage.exists())
        self.assertEqual(source_db.read_bytes(), source_bytes)
        # Explicit expiry-with-tombstone policy discards unretained content but leaves source intact.
        expire_stage = self.root / "expired"
        report = hub_maintenance.stage_migration(
            hub_cfg, source_cfg, owners, expire_stage, stopped=True,
            missing_timestamp_policy="expire", clock=self.clock,
        )
        self.assertEqual(report["migration"]["expired_tasks"], 1)
        self.assertEqual(report["migration"]["expired_batches"], 1)
        self.assertEqual(source_db.read_bytes(), source_bytes)
        self.assert_no_marker(MARK, [expire_stage / "hub.sqlite3", expire_stage / "maintenance.json"])
        migrated_store = self.open_hub_store(expire_stage / "hub.sqlite3")
        queue = HubQueue(migrated_store, node.node_id, clock=self.clock)
        task_row = queue.status("old")["tasks"][0]
        self.assertEqual(task_row["state"], "expired")
        self.assertIsNone(task_row["result"])
        with self.assertRaises(PublicBridgeError) as expired:
            queue.enqueue("old", "dot", [task()], "none")
        self.assertEqual(expired.exception.code, "BATCH_EXPIRED")

        # Explicit trustworthy completion timestamp preserves the result.
        completed_at = self.root / "completed.json"
        write_private(completed_at, json.dumps({"old:1": self.now}))
        keep_stage = self.root / "kept"
        hub_maintenance.stage_migration(
            hub_cfg, source_cfg, owners, keep_stage, completed_at=completed_at,
            stopped=True, clock=self.clock,
        )
        kept_store = self.open_hub_store(keep_stage / "hub.sqlite3")
        kept = HubQueue(kept_store, node.node_id, clock=self.clock).status("old")["tasks"][0]
        self.assertEqual(kept["state"], "completed")
        self.assertEqual(kept["result"]["body"], "Findings " + MARK + ".")

    def test_migration_conflicts_owner_map_retry_rollback_and_failure(self):
        hub_cfg, hub_db, hub_store, hub_nodes, node = self.make_hub("conflict-hub")
        revoked = hub_nodes.redeem(hub_nodes.issue_invite(ttl=3600).invitation)
        hub_nodes.revoke(revoked.node_id)
        source_cfg, source_db = standalone_config(self.root, "conflict-source")
        source_store = self.standalone_store(source_db)
        sq = Queue(source_store, 1800, clock=self.clock)
        sq.enqueue("one", "dot", [task()], "none")
        sq.enqueue("two", "dot", [task("TWO")], "none")
        owners = self.root / "owners.json"
        write_private(owners, json.dumps({"one": node.node_id, "two": node.node_id}))
        stage = self.root / "conflict-stage"

        for label, map_value in (
            ("missing", {"one": node.node_id}),
            ("extra", {"one": node.node_id, "two": node.node_id, "ghost": node.node_id}),
            ("revoked", {"one": node.node_id, "two": revoked.node_id}),
        ):
            with self.subTest(label=label):
                bad = self.root / ("owners-" + label + ".json")
                write_private(bad, json.dumps(map_value))
                with self.assertRaises(BridgeError):
                    hub_maintenance.stage_migration(
                        hub_cfg, source_cfg, bad, stage, stopped=True, clock=self.clock,
                    )
                self.assertFalse(stage.exists())

        # Conflicting ownership mapping in existing destination Hub blocks whole migration.
        existing_owner = next(
            candidate for candidate in (node, revoked) if candidate.node_id == node.node_id
        )
        hub_queue = HubQueue(hub_store, existing_owner.node_id, clock=self.clock)
        hub_queue.enqueue("one", "dot", [task("EXISTING")], "none")
        with self.assertRaises(BridgeError):
            hub_maintenance.stage_migration(
                hub_cfg, source_cfg, owners, stage, stopped=True, clock=self.clock,
            )
        self.assertFalse(stage.exists())
        # Remove the conflicting target mapping and simulate an interrupted publication.
        with hub_store.transaction() as db:
            db.execute("DELETE FROM dispatcher_batches WHERE owner = ? AND local_id = ?", (node.node_id, "one"))
            db.execute("DELETE FROM tasks WHERE batch NOT IN (SELECT ref FROM dispatcher_batches)")
            db.execute("DELETE FROM notifications WHERE batch NOT IN (SELECT ref FROM dispatcher_batches)")
            db.execute("DELETE FROM batches WHERE id NOT IN (SELECT ref FROM dispatcher_batches)")

        def fail_publish(temp_dir, final):
            raise hub_maintenance.MaintenanceError("MAINTENANCE_IO", "simulated publication failure")

        with patch("babojubus.maintenance._maintenance_publication.publish_no_clobber", side_effect=fail_publish):
            with self.assertRaises(BridgeError):
                hub_maintenance.stage_migration(
                    hub_cfg, source_cfg, owners, stage, stopped=True, clock=self.clock,
                )
        self.assertFalse(stage.exists())
        source_bytes = source_db.read_bytes()
        hub_bytes = hub_db.read_bytes()
        report = hub_maintenance.stage_migration(
            hub_cfg, source_cfg, owners, stage, stopped=True, clock=self.clock,
        )
        self.assertEqual(report["status"], "staged")
        self.assertEqual(source_db.read_bytes(), source_bytes)
        self.assertEqual(hub_db.read_bytes(), hub_bytes)
        # Identical retry is a verified replay; changed inputs fail closed.
        retry = hub_maintenance.stage_migration(
            hub_cfg, source_cfg, owners, stage, stopped=True, clock=self.clock,
        )
        self.assertTrue(retry["replayed"])
        changed = self.root / "owners-changed.json"
        write_private(changed, json.dumps({"one": node.node_id, "two": revoked.node_id}))
        with self.assertRaises(BridgeError):
            hub_maintenance.stage_migration(
                hub_cfg, source_cfg, changed, stage, stopped=True, clock=self.clock,
            )

    def test_live_hub_without_usable_marker_and_stopped_busy_writer_are_distinct(self):
        config_path, database, store, nodes, node = self.make_hub("liveunmarked")
        config = Config.load(config_path)
        self.assertFalse(hub_instance.owner_present(config))
        writer = sqlite3.connect(str(database))
        writer.execute("BEGIN IMMEDIATE")
        try:
            with self.assertRaises(BridgeError) as busy:
                hub_maintenance.backup(
                    config_path, self.root / "stopped-busy", stopped=True, clock=self.clock,
                )
            self.assertEqual(busy.exception.code, "MAINTENANCE_BUSY")
            self.assertFalse((self.root / "stopped-busy").exists())
        finally:
            writer.rollback()
            writer.close()

        with hub_instance.own(config):
            hub_instance.hub_state_path(config).unlink()
            with self.assertRaises(BridgeError) as busy:
                hub_maintenance.backup(
                    config_path, self.root / "live-busy", stopped=True, clock=self.clock,
                )
            self.assertEqual(busy.exception.code, "MAINTENANCE_BUSY")
            self.assertFalse((self.root / "live-busy").exists())
            self.assertTrue(hub_instance.owner_present(config))
            status = hub_instance.status(config)
            self.assertFalse(status["reachable"])
            self.assertFalse(status["ready"])

    def test_stopped_confirmation_and_writer_locking(self):
        config_path, database, store, nodes, node = self.make_hub("lockhub")
        queue = HubQueue(store, node.node_id, clock=self.clock)
        queue.enqueue("lockbatch", "dot", [task()], "none")
        source_cfg, source_db = standalone_config(self.root, "locksource")
        source_store = self.standalone_store(source_db)
        Queue(source_store, 1800, clock=self.clock).enqueue("old", "dot", [task()], "none")
        owners = self.root / "owners.json"
        write_private(owners, json.dumps({"old": node.node_id}))
        for call in (
            lambda: hub_maintenance.backup(config_path, self.root / "b", stopped=False, clock=self.clock),
            lambda: hub_maintenance.stage_migration(
                config_path, source_cfg, owners, self.root / "m", stopped=False, clock=self.clock,
            ),
        ):
            with self.assertRaises(BridgeError) as caught:
                call()
            self.assertEqual(caught.exception.code, "MAINTENANCE_STOPPED_REQUIRED")
        # An active SQLite writer lock is refused even with stopped confirmation.
        writer = sqlite3.connect(str(database))
        writer.execute("BEGIN IMMEDIATE")
        try:
            with self.assertRaises(BridgeError) as busy:
                hub_maintenance.backup(config_path, self.root / "b2", stopped=True, clock=self.clock)
            self.assertEqual(busy.exception.code, "MAINTENANCE_BUSY")
            self.assertFalse((self.root / "b2").exists())
        finally:
            writer.rollback()
            writer.close()
        # Unknown existing output and orphan sidecars are refused.
        existing = self.root / "exists"
        existing.mkdir(mode=0o700)
        with self.assertRaises(BridgeError):
            hub_maintenance.backup(config_path, existing, stopped=True, clock=self.clock)
        orphan = self.root / "orphan"
        write_private(self.root / "orphan-wal", b"orphan")
        with self.assertRaises(BridgeError):
            hub_maintenance.backup(config_path, orphan, stopped=True, clock=self.clock)


def stat_mode(path: Path) -> int:
    import stat
    return stat.S_IMODE(path.stat().st_mode)


if __name__ == "__main__":
    unittest.main()
