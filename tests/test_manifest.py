import asyncio
import hashlib
import io
import json
import os
import stat
import subprocess
import sys
import tempfile
import unittest
from contextlib import redirect_stdout
from pathlib import Path
from unittest.mock import AsyncMock, Mock, patch

from babojubus import __main__ as cli
from babojubus import runtime
from babojubus.dispatcher import Dispatcher
from babojubus.manifest import (
    MANIFEST_NAME,
    MAX_MANIFEST_BYTES,
    MAX_TASK_BYTES,
    create_manifest,
    load_approved_manifest,
)
from babojubus.queue import Task
from babojubus.server import dispatcher_server


REPO_ROOT = Path(__file__).resolve().parent.parent


def _task(index: int) -> Task:
    return Task(
        task_version=2,
        project="Example",
        instruction=f"Review task {index}.",
        model="gpt-6.3-astra",
        effort="high",
        allowed_paths=["main.py"],
        artifacts={"main.py": "pass\n"},
    )


@unittest.skipUnless(os.name == "posix", "Requires POSIX private directory verification")
class ManifestTests(unittest.TestCase):
    def setUp(self):
        self.tmp = Path(self.enterContext(tempfile.TemporaryDirectory())).resolve()
        self.work = self.tmp / "work"
        self.work.mkdir(mode=0o700)
        os.chmod(self.work, 0o700)
        self.cli = self.tmp / "babojubus"
        self.cli.write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
        self.cli.chmod(0o700)
        self.config = self.tmp / "config.json"
        self.config.write_text(json.dumps({
            "database": str(self.tmp / "state.sqlite3"),
            "workers": {"personal-dot": {"token_env": "BABOJUBUS_TEST_TOKEN"}},
        }), encoding="utf-8")
        self.task_paths = []
        for index in (1, 2):
            path = self.work / f"task-{index}.json"
            path.write_text(_task(index).model_dump_json(indent=2), encoding="utf-8")
            self.task_paths.append(path)

    def create(self, *, tasks=None, worker="personal-dot", config=None, batch_id="batch-1"):
        return create_manifest(
            self.work,
            cli=str(self.cli),
            config=str(config or self.config),
            batch_id=batch_id,
            worker=worker,
            channel="none",
            tasks=self.task_paths if tasks is None else tasks,
        )

    def load(self, digest, **overrides):
        args = {
            "cli": str(self.cli),
            "config": str(self.config),
            "batch_id": "batch-1",
            "worker": "personal-dot",
            "channel": "none",
        }
        args.update(overrides)
        return load_approved_manifest(self.work, digest, **args)

    def rewrite_manifest(self, mutate):
        path = self.work / MANIFEST_NAME
        data = json.loads(path.read_text(encoding="utf-8"))
        mutate(data)
        raw = (json.dumps(data, ensure_ascii=False, indent=2, sort_keys=True) + "\n").encode("utf-8")
        path.write_bytes(raw)
        return hashlib.sha256(raw).hexdigest()

    def write_raw_manifest(self, raw: bytes) -> str:
        (self.work / MANIFEST_NAME).write_bytes(raw)
        return hashlib.sha256(raw).hexdigest()

    def test_roundtrip_and_binding_checks(self):
        created = self.create()
        self.assertEqual(created["manifest"], str(self.work / MANIFEST_NAME))
        self.assertEqual(stat.S_IMODE((self.work / MANIFEST_NAME).stat().st_mode), 0o600)
        manifest = json.loads((self.work / MANIFEST_NAME).read_text(encoding="utf-8"))
        self.assertEqual(manifest["work"], str(self.work.resolve()))
        self.assertEqual(len(manifest["tasks"]), 2)
        approved = self.load(created["sha256"])
        self.assertEqual(approved.tasks, (_task(1), _task(2)))
        self.assertEqual(approved.bindings.work, self.work)
        self.assertEqual(approved.bindings.cli, str(self.cli))
        self.assertEqual(approved.bindings.config, str(self.config))

        other_cli = self.tmp / "other-cli"
        other_cli.write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
        other_cli.chmod(0o700)
        other_config = self.tmp / "other.json"
        other_config.write_text("{}\n", encoding="utf-8")
        other_work = self.tmp / "other-work"
        other_work.mkdir(mode=0o700)
        os.chmod(other_work, 0o700)
        (other_work / MANIFEST_NAME).write_text((self.work / MANIFEST_NAME).read_text(encoding="utf-8"), encoding="utf-8")
        for overrides, message in (
            ({"cli": str(other_cli)}, "Approved cli does not match"),
            ({"config": str(other_config)}, "Approved config does not match"),
            ({"batch_id": "batch-2"}, "Approved batch_id does not match"),
            ({"worker": "other-dot"}, "Approved worker does not match"),
            ({"channel": "auto"}, "Approved channel does not match"),
        ):
            with self.subTest(overrides=overrides):
                with self.assertRaisesRegex(ValueError, message):
                    self.load(created["sha256"], **overrides)
        with self.assertRaisesRegex(ValueError, "Approved work directory does not match"):
            load_approved_manifest(
                other_work, created["sha256"], cli=str(self.cli), config=str(self.config),
                batch_id="batch-1", worker="personal-dot", channel="none",
            )

    def test_rejects_changed_payload_and_consistent_replacement_manifest(self):
        created = self.create()
        self.task_paths[0].write_text(self.task_paths[0].read_text(encoding="utf-8") + " ", encoding="utf-8")
        with self.assertRaisesRegex(ValueError, "does not match the approved SHA-256"):
            self.load(created["sha256"])

        def replace(data):
            data["tasks"][0]["sha256"] = hashlib.sha256(self.task_paths[0].read_bytes()).hexdigest()

        new_digest = self.rewrite_manifest(replace)
        self.assertNotEqual(new_digest, created["sha256"])
        with self.assertRaisesRegex(ValueError, "Approved manifest SHA-256 does not match"):
            self.load(created["sha256"])
        self.assertEqual(len(self.load(new_digest).tasks), 2)

    def test_task_read_rechecks_opened_owner_and_closes_descriptor(self):
        self.task_paths[0].chmod(0o644)
        real_fstat = os.fstat
        descriptors = []

        def different_opened_owner(descriptor):
            descriptors.append(descriptor)
            fields = list(real_fstat(descriptor))
            fields[stat.ST_UID] = os.geteuid() + 1
            return os.stat_result(fields)

        with patch("babojubus.private_workspace.os.fstat", side_effect=different_opened_owner), \
                patch("babojubus.private_workspace.os.read", side_effect=AssertionError("Read unowned task bytes")):
            with self.assertRaisesRegex(ValueError, "Task file must be owned by the current user"):
                self.create()
        descriptor, = descriptors
        with self.assertRaises(OSError):
            real_fstat(descriptor)
        self.assertFalse((self.work / MANIFEST_NAME).exists())
        created = self.create()
        self.assertEqual(self.load(created["sha256"]).tasks, (_task(1), _task(2)))

    def test_manifest_write_failure_does_not_roll_back_existing_workspace(self):
        unrelated = self.work / "unrelated.txt"
        unrelated.write_bytes(b"keep")
        original = [path.read_bytes() for path in self.task_paths]
        descriptors = []

        def fail_chmod(descriptor, mode):
            descriptors.append(descriptor)
            raise OSError("manifest chmod failed")

        with patch("babojubus.private_workspace.os.fchmod", side_effect=fail_chmod):
            with self.assertRaisesRegex(OSError, "manifest chmod failed"):
                self.create()
        descriptor, = descriptors
        with self.assertRaises(OSError):
            os.fstat(descriptor)
        self.assertEqual((self.work / MANIFEST_NAME).read_bytes(), b"")
        self.assertEqual([path.read_bytes() for path in self.task_paths], original)
        self.assertEqual(unrelated.read_bytes(), b"keep")

    def test_rejects_nonprivate_or_symlinked_work_directory(self):
        created = self.create()
        os.chmod(self.work, 0o755)
        with self.assertRaisesRegex(ValueError, "must not grant group or other permissions"):
            self.load(created["sha256"])
        self.assertTrue((self.work / MANIFEST_NAME).exists())

        os.chmod(self.work, 0o700)
        link = self.tmp / "link"
        link.symlink_to(self.work, target_is_directory=True)
        with self.assertRaisesRegex(ValueError, "must not be a symlink"):
            create_manifest(
                link, cli=str(self.cli), config=str(self.config), batch_id="batch-2",
                worker="personal-dot", channel="none", tasks=self.task_paths,
            )
        with patch("babojubus.manifest.POSIX", False):
            with self.assertRaisesRegex(ValueError, "only supported on POSIX"):
                self.load(created["sha256"])

    def test_rejects_byte_malformed_and_schema_invalid_manifests(self):
        self.create()
        original = (self.work / MANIFEST_NAME).read_text(encoding="utf-8")
        cases = {
            "missing-newline": original.rstrip("\n").encode("utf-8"),
            "nul-byte": original.encode("utf-8").replace(b"\n", b"\x00\n", 1),
            "carriage-return": original.replace("\n", "\r\n", 1).encode("utf-8"),
            "duplicate-key": original.replace('"version": 2,', '"version": 2,\n  "version": 2,', 1).encode("utf-8"),
            "invalid-utf8": original.encode("utf-8") + b"\xff\n",
            "not-json": b"{not json}\n",
            "extra-key": (json.dumps({
                **json.loads(original), "extra": True,
            }, indent=2, sort_keys=True) + "\n").encode("utf-8"),
        }
        invalid_object = json.loads(original)
        invalid_object["version"] = 1
        cases["old-version"] = (json.dumps(invalid_object, indent=2, sort_keys=True) + "\n").encode("utf-8")
        invalid_object["version"] = 3
        cases["wrong-version"] = (json.dumps(invalid_object, indent=2, sort_keys=True) + "\n").encode("utf-8")
        invalid_object = json.loads(original)
        invalid_object["tasks"] = []
        cases["empty-tasks"] = (json.dumps(invalid_object, indent=2, sort_keys=True) + "\n").encode("utf-8")
        for name, raw in cases.items():
            with self.subTest(case=name):
                digest = self.write_raw_manifest(raw)
                with self.assertRaises(ValueError):
                    self.load(digest)
                self.assertTrue((self.work / MANIFEST_NAME).exists())

    def test_rejects_path_escape_symlink_and_task_manifest_errors(self):
        external = self.tmp / "external.json"
        external.write_text(self.task_paths[0].read_text(encoding="utf-8"), encoding="utf-8")
        with self.assertRaisesRegex(ValueError, "directly inside"):
            self.create(tasks=[external])
        link = self.work / "link.json"
        link.symlink_to(self.task_paths[0])
        with self.assertRaisesRegex(ValueError, "must not be symlinks"):
            self.create(tasks=[link])

        with self.assertRaisesRegex(ValueError, "1–6 task files"):
            self.create(tasks=[])
        with self.assertRaisesRegex(ValueError, "1–6 task files"):
            self.create(tasks=[self.task_paths[0]] * 7)
        with self.assertRaisesRegex(ValueError, "unique"):
            self.create(tasks=[self.task_paths[0], self.task_paths[0]])

        created = self.create()
        with self.assertRaisesRegex(ValueError, "already exists"):
            self.create()

        digest = self.rewrite_manifest(lambda data: data["tasks"][0].update(path=str(external)))
        with self.assertRaisesRegex(ValueError, "outside the approved work directory"):
            self.load(digest)
        digest = self.rewrite_manifest(
            lambda data: data["tasks"][0].update(path=str(self.task_paths[0]), sha256="0" * 64),
        )
        with self.assertRaisesRegex(ValueError, "does not match the approved SHA-256"):
            self.load(digest)
        digest = self.rewrite_manifest(
            lambda data: data["tasks"][0].update(sha256=hashlib.sha256(self.task_paths[0].read_bytes()).hexdigest()),
        )
        self.assertEqual(len(self.load(digest).tasks), 2)

    def test_changed_manifest_order_requires_approval_and_new_order_is_preserved(self):
        original = self.create()
        reordered = self.rewrite_manifest(lambda data: data["tasks"].reverse())
        with self.assertRaisesRegex(ValueError, "Approved manifest SHA-256 does not match"):
            self.load(original["sha256"])
        self.assertEqual(self.load(reordered).tasks, (_task(2), _task(1)))

    def test_cli_and_mcp_use_verified_values_after_files_and_flags_change(self):
        digest = self.create()["sha256"]
        argv = [
            "babojubus", "--config", str(self.config), "submit", "batch-1",
            "--worker", "personal-dot", "--channel", "none", "--cli", str(self.cli),
            "--work", str(self.work), "--approved-sha256", digest,
        ]
        dry_stdout = io.StringIO()
        with patch.object(sys, "argv", [*argv, "--dry-run"]), redirect_stdout(dry_stdout), \
                patch.object(runtime, "select_dispatcher", side_effect=AssertionError("Dry run selected dispatcher")), \
                patch.object(cli.Config, "load", side_effect=AssertionError("Dry run loaded config")), \
                patch.object(runtime, "_Store", side_effect=AssertionError("Dry run opened a queue")):
            cli.main()
        projection = json.loads(dry_stdout.getvalue())["send_args"]

        send = AsyncMock(return_value={"batch_id": "batch-1"})
        adapter = Mock(spec=Dispatcher, batch_send=send)
        server = dispatcher_server(adapter)
        asyncio.run(server.call_tool("bridge_batch_send", projection))
        send.assert_awaited_once_with("batch-1", "personal-dot", [_task(1), _task(2)], channel="none")

        load_config = cli.Config.load
        parse_args = cli.Parser.parse_args
        args = None

        def keep_args(parser):
            nonlocal args
            args = parse_args(parser)
            return args

        def load_after_changes(path):
            self.task_paths[0].write_text("{}", encoding="utf-8")
            args.config = str(self.tmp / "wrong.json")
            args.batch_id, args.worker, args.channel = "changed", "other", "events"
            return load_config(path)

        with patch.object(sys, "argv", argv), redirect_stdout(io.StringIO()), \
                patch.object(cli.Parser, "parse_args", keep_args), \
                patch.object(cli.Config, "load", side_effect=load_after_changes) as load, \
                patch.object(runtime.Dispatcher, "batch_send", new_callable=AsyncMock) as dispatch:
            dispatch.return_value = {"batch_id": "batch-1"}
            cli.main()
        load.assert_called_once_with(self.config)
        dispatch.assert_awaited_once_with(
            batch_id="batch-1", worker="personal-dot", tasks=[_task(1), _task(2)], channel="none",
        )

    def test_failed_member_blocks_manifest_before_any_file_or_dispatch(self):
        self.task_paths[1].write_text(json.dumps({
            "role": "reviewer", "project": "Example", "instruction": "Legacy.",
            "allowed_paths": ["main.py"], "artifacts": {"main.py": "pass\n"},
        }), encoding="utf-8")
        with self.assertRaisesRegex(ValueError, "Legacy task format; prepare and approve a new v2 task."):
            self.create()
        self.assertFalse((self.work / MANIFEST_NAME).exists())

        self.task_paths[1].write_text(_task(2).model_dump_json(indent=2), encoding="utf-8")
        created = self.create()
        original = self.task_paths[1].read_bytes()
        self.task_paths[1].write_bytes(original.replace(b"Review task 2.", b"Tampered task 2."))
        with self.assertRaisesRegex(ValueError, "does not match the approved SHA-256"):
            self.load(created["sha256"])
        self.task_paths[1].write_bytes(original)
        self.assertEqual(len(self.load(created["sha256"]).tasks), 2)

    def test_manifest_rejects_legacy_task_bytes_and_old_manifest_version(self):
        legacy = json.dumps({
            "role": "reviewer", "project": "Example", "instruction": "Review.",
            "allowed_paths": ["main.py"], "artifacts": {"main.py": "pass\n"},
        })
        self.task_paths[0].write_text(legacy, encoding="utf-8")
        with self.assertRaisesRegex(ValueError, "Legacy task format; prepare and approve a new v2 task."):
            self.create()
        self.assertFalse((self.work / MANIFEST_NAME).exists())

        self.task_paths[0].write_text(_task(1).model_dump_json(indent=2), encoding="utf-8")
        created = self.create()
        path = self.work / MANIFEST_NAME
        manifest = json.loads(path.read_text(encoding="utf-8"))
        manifest["version"] = 1
        raw = (json.dumps(manifest, ensure_ascii=False, indent=2, sort_keys=True) + "\n").encode("utf-8")
        digest = self.write_raw_manifest(raw)
        with self.assertRaisesRegex(ValueError, "Manifest version must be 2"):
            self.load(digest)
        self.assertNotEqual(created["sha256"], digest)

    def test_profile_tasks_roundtrip_and_duplicate_task_keys_are_rejected(self):
        profiled = Task(
            task_version=2, project="Example", instruction="Analyze.", model="example-model-v2",
            effort="medium", profile_id="paper-compare", allowed_paths=["main.py"], artifacts={"main.py": "pass\n"},
        )
        self.task_paths[0].write_text(profiled.model_dump_json(indent=2), encoding="utf-8")
        created = self.create()
        approved = self.load(created["sha256"])
        self.assertEqual(approved.tasks[0], profiled)
        projected = approved.send_args()["tasks"][0].model_dump()
        self.assertEqual((projected["profile_id"], projected["model"], projected["effort"]), (
            "paper-compare", "example-model-v2", "medium",
        ))

        (self.work / MANIFEST_NAME).unlink()
        created = self.create()
        raw = self.task_paths[0].read_text(encoding="utf-8")
        duplicate = raw.replace('"project": "Example"', '"project": "Example",\n  "project": "Changed"', 1)
        self.assertNotEqual(duplicate, raw)
        self.task_paths[0].write_text(duplicate, encoding="utf-8")
        digest = self.rewrite_manifest(
            lambda data: data["tasks"][0].update(sha256=hashlib.sha256(duplicate.encode()).hexdigest()),
        )
        with self.assertRaisesRegex(ValueError, "duplicate JSON key: project"):
            self.load(digest)

    def test_approved_tasks_own_nested_values(self):
        approved = self.load(self.create()["sha256"])
        projected = approved.send_args()
        projected["tasks"][0].artifacts["main.py"] = "changed"
        projected["tasks"][0].allowed_paths.clear()
        self.task_paths[0].unlink()
        self.assertEqual(approved.send_args()["tasks"], [_task(1), _task(2)])

    def test_cli_manifest_dry_run_and_submit_preserve_files(self):
        base = [
            sys.executable, "-m", "babojubus", "--config", str(self.config),
        ]
        created = subprocess.run(
            [*base, "manifest", "--work", str(self.work), "--cli", str(self.cli),
             "--batch-id", "batch-1", "--worker", "personal-dot", "--channel", "none",
             "--task", str(self.task_paths[0])],
            cwd=REPO_ROOT, capture_output=True, text=True,
        )
        self.assertEqual(created.returncode, 0, created.stderr)
        manifest_output = json.loads(created.stdout)
        digest = manifest_output["sha256"]
        self.assertEqual(manifest_output["manifest"], str(self.work / MANIFEST_NAME))
        dry = subprocess.run(
            [*base, "submit", "batch-1", "--worker", "personal-dot", "--channel", "none",
             "--cli", str(self.cli), "--work", str(self.work), "--approved-sha256", digest, "--dry-run"],
            cwd=REPO_ROOT, capture_output=True, text=True,
        )
        self.assertEqual(dry.returncode, 0, dry.stderr)
        self.assertEqual(json.loads(dry.stdout), {
            "verified": True,
            "tasks": [_task(1).model_dump()],
            "send_args": {
                "batch_id": "batch-1", "worker": "personal-dot", "channel": "none",
                "tasks": [_task(1).model_dump()],
            },
        })
        self.assertFalse((self.tmp / "state.sqlite3").exists())

        failed = subprocess.run(
            [*base, "submit", "batch-1", "--worker", "personal-dot", "--channel", "none",
             "--cli", str(self.cli), "--work", str(self.work), "--approved-sha256", "0" * 64],
            cwd=REPO_ROOT, capture_output=True, text=True,
        )
        self.assertEqual(failed.returncode, 2)
        self.assertIn("Approved manifest SHA-256 does not match", failed.stderr)
        self.assertFalse((self.tmp / "state.sqlite3").exists())
        self.assertTrue((self.work / "task-1.json").exists())
        self.assertTrue((self.work / MANIFEST_NAME).exists())

        submitted = subprocess.run(
            [*base, "submit", "batch-1", "--worker", "personal-dot", "--channel", "none",
             "--cli", str(self.cli), "--work", str(self.work), "--approved-sha256", digest],
            cwd=REPO_ROOT, capture_output=True, text=True,
        )
        self.assertEqual(submitted.returncode, 0, submitted.stderr)
        output = json.loads(submitted.stdout)
        self.assertEqual(output["batch_id"], "batch-1")
        self.assertEqual(output["notification"]["state"], "disabled")
        self.assertTrue((self.work / "task-1.json").exists())
        self.assertTrue((self.work / MANIFEST_NAME).exists())
        self.assertTrue((self.tmp / "state.sqlite3").exists())

        replay = subprocess.run(
            submitted.args, cwd=REPO_ROOT, capture_output=True, text=True, check=True,
        )
        self.assertEqual(json.loads(replay.stdout), output)

        status = subprocess.run(
            [*base, "status", "batch-1"], cwd=REPO_ROOT, capture_output=True, text=True,
        )
        self.assertEqual(status.returncode, 0, status.stderr)
        self.assertEqual(json.loads(status.stdout)["tasks"][0]["state"], "queued")

    def test_oversize_manifest_and_task_rejected_before_db_or_removal(self):
        created = self.create(tasks=[self.task_paths[0]])
        digest = created["sha256"]
        manifest = self.work / MANIFEST_NAME
        original_manifest = manifest.read_bytes()
        base = [
            sys.executable, "-m", "babojubus", "--config", str(self.config),
        ]

        manifest.write_bytes(b"x" * (MAX_MANIFEST_BYTES + 1))
        manifest_digest = hashlib.sha256(manifest.read_bytes()).hexdigest()
        result = subprocess.run(
            [*base, "submit", "batch-1", "--worker", "personal-dot", "--channel", "none",
             "--cli", str(self.cli), "--work", str(self.work), "--approved-sha256", manifest_digest],
            cwd=REPO_ROOT, capture_output=True, text=True,
        )
        self.assertEqual(result.returncode, 2)
        self.assertIn("Manifest exceeds the allowed size", result.stderr)
        self.assertFalse((self.tmp / "state.sqlite3").exists())
        self.assertTrue(manifest.exists())

        manifest.write_bytes(original_manifest)
        with self.task_paths[0].open("r+b") as handle:
            handle.truncate(MAX_TASK_BYTES + 1)
        result = subprocess.run(
            [*base, "submit", "batch-1", "--worker", "personal-dot", "--channel", "none",
             "--cli", str(self.cli), "--work", str(self.work), "--approved-sha256", digest],
            cwd=REPO_ROOT, capture_output=True, text=True,
        )
        self.assertEqual(result.returncode, 2)
        self.assertIn("Task 1 exceeds the allowed size", result.stderr)
        self.assertFalse((self.tmp / "state.sqlite3").exists())
        self.assertTrue(manifest.exists())
        self.assertTrue(self.task_paths[0].exists())


class NonPosixManifestTests(unittest.TestCase):
    def test_non_posix_fails_closed(self):
        with tempfile.TemporaryDirectory() as tmp:
            work = Path(tmp) / "work"
            work.mkdir()
            with patch("babojubus.manifest.POSIX", False):
                with self.assertRaisesRegex(ValueError, "only supported on POSIX"):
                    create_manifest(
                        work, cli="/missing/cli", config="/missing/config.json",
                        batch_id="batch-1", worker="personal-dot", channel="none",
                        tasks=[Path("/missing/task.json")],
                    )
                with self.assertRaisesRegex(ValueError, "only supported on POSIX"):
                    load_approved_manifest(
                        work, "0" * 64, cli="/missing/cli", config="/missing/config.json",
                        batch_id="batch-1", worker="personal-dot", channel="none",
                    )


if __name__ == "__main__":
    unittest.main()
