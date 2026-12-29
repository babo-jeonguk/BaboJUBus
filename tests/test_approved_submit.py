import asyncio
import io
import json
import os
import sys
import tempfile
import unittest
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path
from unittest.mock import AsyncMock, Mock, patch

from babojubus import __main__ as cli
from babojubus import approved_submit, runtime
from babojubus.dispatch import _node_credential, remote
from babojubus.core._node_protocol import PROTOCOL_VERSION
from babojubus.configuration.settings import Config
from babojubus.core.errors import BridgeError
from babojubus.prepare.manifest import create_manifest
from babojubus.dispatch._destination import Remote
from babojubus.dispatch._dispatch_target import standalone_destination
from babojubus.core.task_snapshot import Task


REMOTE_DESTINATION = Remote("https://hub.example.test", "hub_one", "node_one")


def _task(index: int, **overrides) -> Task:
    fields = {
        "task_version": 2,
        "project": f"Example {index}",
        "instruction": f"Review task {index}.",
        "model": "gpt-6.3-astra",
        "effort": "high",
        "allowed_paths": ["main.py"],
        "artifacts": {"main.py": f"value = {index}\n"},
    }
    fields.update(overrides)
    return Task(**fields)


def _credential(marker: str) -> str:
    return "cred_" + marker * 43


def _write_private(path: Path, text: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    os.chmod(path.parent, 0o700)
    path.write_text(text, encoding="utf-8")
    os.chmod(path, 0o600)


@unittest.skipUnless(os.name == "posix", "POSIX private workspace verification")
class ApprovedSubmitTests(unittest.TestCase):
    def setUp(self):
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory())).resolve()
        os.chmod(self.root, 0o700)
        self.config = self.root / "config.json"
        self.database = self.root / "state.sqlite3"
        self.cli_path = self.root / "babojubus"
        self.cli_path.write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
        self.cli_path.chmod(0o700)
        self.work = self.root / "work"
        self.work.mkdir(mode=0o700)
        os.chmod(self.work, 0o700)
        self.write_config({
            "database": str(self.database),
            "workers": {"dot": {}},
        })
        self.tasks = [
            _task(1, profile_id="design-checker"),
            _task(2),
            _task(3, indexed=True),
        ]
        self.task_paths = []
        for index, task in enumerate(self.tasks, start=1):
            path = self.work / f"task-{index}.json"
            path.write_text(task.model_dump_json(indent=2), encoding="utf-8")
            self.task_paths.append(path)

    def write_config(self, fields: dict) -> None:
        self.config.write_text(json.dumps(fields), encoding="utf-8")

    def create(self, *, config=None, worker="dot", batch_id="batch", tasks=None):
        return create_manifest(
            self.work,
            cli=str(self.cli_path),
            config=str(config or self.config),
            batch_id=batch_id,
            worker=worker,
            channel="none",
            tasks=self.task_paths if tasks is None else tasks,
        )

    def verify(self, digest, *, config=None, work=None, batch_id="batch", worker="dot"):
        return approved_submit.verify(
            self.work if work is None else work,
            digest,
            cli=str(self.cli_path),
            config=str(self.config if config is None else config),
            batch_id=batch_id,
            worker=worker,
            channel="none",
        )

    def run_cli(self, *args):
        out, err = io.StringIO(), io.StringIO()
        argv = ["babojubus", "--config", str(self.config), *map(str, args)]
        code = 0
        with patch.object(sys, "argv", argv), redirect_stdout(out), redirect_stderr(err):
            try:
                cli.main()
            except SystemExit as error:
                code = error.code
        return code, out.getvalue(), err.getvalue()

    def test_cli_preview_standalone_golden_preserves_order_and_optional_fields(self):
        created = self.create()
        expected_payloads = [task.model_dump(mode="json") for task in self.tasks]
        self.assertEqual(expected_payloads[0]["profile_id"], "design-checker")
        self.assertNotIn("profile_id", expected_payloads[1])
        self.assertIs(expected_payloads[2]["indexed"], True)
        expected_destination = standalone_destination(str(self.config), Config.load(self.config))

        with patch.object(runtime, "select_dispatcher", side_effect=AssertionError("Selected dispatcher")), \
                patch.object(runtime, "_Store", side_effect=AssertionError("Opened queue")), \
                patch.object(runtime, "Doorbell", side_effect=AssertionError("Built doorbell")), \
                patch.object(cli.Config, "load", side_effect=AssertionError("Used unverified config read")), \
                patch.object(remote, "work_call", side_effect=AssertionError("Called Hub")):
            code, out, err = self.run_cli(
                "submit", "batch", "--worker", "dot", "--channel", "none",
                "--cli", self.cli_path, "--work", self.work,
                "--approved-sha256", created["sha256"], "--dry-run",
            )

        self.assertEqual((code, err), (0, ""))
        self.assertEqual(json.loads(out), {
            "verified": True,
            "tasks": expected_payloads,
            "send_args": {
                "batch_id": "batch",
                "worker": "dot",
                "tasks": expected_payloads,
                "channel": "none",
                "destination": expected_destination.public(),
            },
        })
        self.assertFalse(self.database.exists())

    def test_cli_preview_remote_golden_is_offline_and_includes_destination(self):
        self.config.unlink()
        _write_private(self.config, json.dumps({
            "mode": "remote",
            "remote": {
                "origin": "https://hub.example.test",
                "credential_file": "credential.json",
            },
        }))
        config = Config.load(self.config)
        _node_credential.persist_credential(
            config, self.config, origin="https://hub.example.test",
            hub_id="hub_one", node_id="node_one", credential=_credential("A"),
            replacing=False,
        )
        created = self.create()
        expected_payloads = [task.model_dump(mode="json") for task in self.tasks]

        with patch.object(runtime, "select_dispatcher", side_effect=AssertionError("Selected dispatcher")), \
                patch.object(runtime, "_Store", side_effect=AssertionError("Opened queue")), \
                patch.object(runtime, "Doorbell", side_effect=AssertionError("Built doorbell")), \
                patch.object(cli.Config, "load", side_effect=AssertionError("Used unverified config read")), \
                patch.object(remote, "work_call", side_effect=AssertionError("Called Hub")), \
                patch("babojubus.dispatch.remote.httpx.Client", side_effect=AssertionError("Opened HTTP client")):
            code, out, err = self.run_cli(
                "submit", "batch", "--worker", "dot", "--channel", "none",
                "--cli", self.cli_path, "--work", self.work,
                "--approved-sha256", created["sha256"], "--dry-run",
            )

        self.assertEqual((code, err), (0, ""))
        self.assertEqual(json.loads(out), {
            "verified": True,
            "tasks": expected_payloads,
            "send_args": {
                "batch_id": "batch",
                "worker": "dot",
                "tasks": expected_payloads,
                "channel": "none",
                "destination": {
                    "kind": "remote",
                    "origin": "https://hub.example.test",
                    "hub_id": "hub_one",
                    "node_id": "node_one",
                    "protocol_version": PROTOCOL_VERSION,
                },
            },
        })
        self.assertFalse(self.database.exists())

    def test_live_send_reloads_verified_config_and_sends_ordered_copied_tasks(self):
        created = self.create()
        verified = self.verify(created["sha256"])
        adapter = Mock(batch_send=AsyncMock(return_value={"batch_id": "batch"}))
        expected_destination = standalone_destination(str(self.config), Config.load(self.config))
        load_verified = Config.load_verified
        loaded_paths = []

        def record_load(path):
            loaded_paths.append(path)
            return load_verified(path)

        # Removing the source files after verification must not affect the approved copies.
        preview = verified.preview()
        preview["tasks"][0]["instruction"] = "changed"
        preview["send_args"]["tasks"][1]["artifacts"]["main.py"] = "changed"
        for path in self.task_paths:
            path.unlink()
        with patch.object(cli.Config, "load_verified", side_effect=record_load), \
                patch.object(runtime, "select_dispatcher", return_value=adapter) as select, \
                patch.object(runtime, "_Store", side_effect=AssertionError("Opened queue")), \
                patch.object(runtime, "Doorbell", side_effect=AssertionError("Built doorbell")):
            result = asyncio.run(verified.send())

        self.assertEqual(result, {"batch_id": "batch"})
        self.assertEqual(loaded_paths, [self.config])
        self.assertEqual(select.call_count, 1)
        args, kwargs = select.call_args
        self.assertEqual(args[0].database, str(self.database))
        self.assertEqual(kwargs["config_path"], self.config)
        self.assertEqual(kwargs["expected_destination"], expected_destination)
        adapter.batch_send.assert_awaited_once_with(
            batch_id="batch", worker="dot", tasks=self.tasks, channel="none",
            destination=expected_destination,
        )

    def test_live_submit_rejects_tampered_manifest_or_task_before_selection(self):
        created = self.create()
        task = self.task_paths[0]
        task.write_text(task.read_text(encoding="utf-8") + " ", encoding="utf-8")
        with patch.object(runtime, "select_dispatcher", side_effect=AssertionError("Selected dispatcher")), \
                patch.object(runtime, "_Store", side_effect=AssertionError("Opened queue")):
            code, out, err = self.run_cli(
                "submit", "batch", "--worker", "dot", "--channel", "none",
                "--cli", self.cli_path, "--work", self.work,
                "--approved-sha256", created["sha256"],
            )
        self.assertEqual((code, out), (2, ""))
        self.assertIn("does not match the approved SHA-256", err)
        self.assertFalse(self.database.exists())

        task.write_text(self.tasks[0].model_dump_json(indent=2), encoding="utf-8")
        manifest_path = self.work / "manifest.json"
        manifest_path.write_bytes(manifest_path.read_bytes() + b" ")
        with patch.object(runtime, "select_dispatcher", side_effect=AssertionError("Selected dispatcher")), \
                patch.object(runtime, "_Store", side_effect=AssertionError("Opened queue")):
            code, out, err = self.run_cli(
                "submit", "batch", "--worker", "dot", "--channel", "none",
                "--cli", self.cli_path, "--work", self.work,
                "--approved-sha256", created["sha256"],
            )
        self.assertEqual((code, out), (2, ""))
        self.assertIn("Approved manifest SHA-256 does not match", err)
        self.assertFalse(self.database.exists())

    def test_live_send_rejects_mode_change_after_verify_before_selection(self):
        created = self.create()
        verified = self.verify(created["sha256"])
        self.write_config({
            "mode": "hub",
            "database": str(self.root / "hub.sqlite3"),
            "workers": {"dot": {}},
            "hub": {
                "origin": "https://hub.example.test",
                "key_file": str(self.root / "hub.key"),
                "listen": {"mode": "ingress", "trusted_upstream": True},
            },
        })
        with patch.object(runtime, "select_dispatcher", side_effect=AssertionError("Selected dispatcher")), \
                patch.object(runtime, "_Store", side_effect=AssertionError("Opened queue")):
            with self.assertRaises(BridgeError) as error:
                asyncio.run(verified.send())
        self.assertEqual(error.exception.code, "HUB_LOCAL_UNAVAILABLE")
        self.assertFalse(self.database.exists())
        self.assertFalse((self.root / "hub.sqlite3").exists())

    def test_live_send_rejects_changed_standalone_database_before_store(self):
        created = self.create()
        verified = self.verify(created["sha256"])
        second_database = self.root / "second.sqlite3"
        self.write_config({
            "database": str(second_database),
            "workers": {"dot": {}},
        })
        with patch.object(runtime, "_Store", side_effect=AssertionError("Opened unapproved queue")), \
                patch.object(runtime, "Doorbell", side_effect=AssertionError("Built doorbell")):
            with self.assertRaises(BridgeError) as error:
                asyncio.run(verified.send())
        self.assertEqual(error.exception.code, "STANDALONE_DESTINATION_MISMATCH")
        self.assertFalse(self.database.exists())
        self.assertFalse(second_database.exists())

    def test_live_send_rejects_database_alias_retarget_before_store(self):
        first = self.root / "first.sqlite3"
        second = self.root / "second.sqlite3"
        alias = self.root / "queue.sqlite3"
        alias.symlink_to(first)
        self.write_config({
            "database": str(alias),
            "workers": {"dot": {}},
        })
        created = self.create()
        verified = self.verify(created["sha256"])
        alias.unlink()
        alias.symlink_to(second)
        with patch.object(runtime, "_Store", side_effect=AssertionError("Opened unapproved queue")), \
                patch.object(runtime, "Doorbell", side_effect=AssertionError("Built doorbell")):
            with self.assertRaises(BridgeError) as error:
                asyncio.run(verified.send())
        self.assertEqual(error.exception.code, "STANDALONE_DESTINATION_MISMATCH")
        self.assertFalse(first.exists())
        self.assertFalse(second.exists())

    def test_live_send_rejects_changed_config_bytes_before_selection(self):
        created = self.create()
        verified = self.verify(created["sha256"])
        self.config.write_text(
            '{"database": "' + str(self.database) + '", '
            '"workers": {"dot": {}, "dot": {}}}',
            encoding="utf-8",
        )
        with patch.object(runtime, "select_dispatcher", side_effect=AssertionError("Selected dispatcher")), \
                patch.object(runtime, "_Store", side_effect=AssertionError("Opened queue")):
            with self.assertRaises(BridgeError) as error:
                asyncio.run(verified.send())
        self.assertEqual(error.exception.code, "CONFIG_INVALID")
        self.assertFalse(self.database.exists())

    def test_live_send_rejects_changed_remote_node_before_transport(self):
        self.config.unlink()
        _write_private(self.config, json.dumps({
            "mode": "remote",
            "remote": {
                "origin": "https://hub.example.test",
                "credential_file": "credential.json",
            },
        }))
        config = Config.load(self.config)
        _node_credential.persist_credential(
            config, self.config, origin="https://hub.example.test",
            hub_id="hub_one", node_id="node_one", credential=_credential("A"),
            replacing=False,
        )
        created = self.create()
        verified = self.verify(created["sha256"])
        _node_credential.persist_credential(
            config, self.config, origin="https://hub.example.test",
            hub_id="hub_one", node_id="node_two", credential=_credential("B"),
            replacing=True,
        )
        with patch.object(remote, "work_call", side_effect=AssertionError("Contacted Hub")), \
                patch.object(runtime, "_Store", side_effect=AssertionError("Opened queue")), \
                patch("babojubus.dispatch.remote.httpx.Client", side_effect=AssertionError("Opened HTTP client")):
            with self.assertRaises(BridgeError) as error:
                asyncio.run(verified.send())
        self.assertEqual(error.exception.code, "REMOTE_DESTINATION_MISMATCH")
        self.assertFalse(self.database.exists())

    def write_remote(self, **settings) -> None:
        _write_private(self.config, json.dumps({
            "mode": "remote",
            "remote": {
                "origin": "https://hub.example.test", "credential_file": "credential.json", **settings,
            },
        }))

    def enroll(self) -> None:
        self.write_remote()
        _node_credential.persist_credential(
            Config.load(self.config), self.config, origin="https://hub.example.test",
            hub_id="hub_one", node_id="node_one", credential=_credential("A"), replacing=False,
        )

    def test_changed_default_worker_never_moves_an_approval(self):
        self.enroll()
        self.write_remote(default_worker="dot")
        code, out, err = self.run_cli(
            "manifest", "--work", self.work, "--cli", self.cli_path, "--batch-id", "batch",
            "--channel", "none", *(arg for path in self.task_paths for arg in ("--task", path)),
        )
        self.assertEqual((code, err), (0, ""))
        digest = json.loads(out)["sha256"]
        self.assertEqual(json.loads((self.work / "manifest.json").read_text(encoding="utf-8"))["worker"], "dot")

        mismatch = ("Approved worker does not match", "INVALID_SUBMISSION")
        for default, explicit, failure in (
            ("dot", None, None), ("other", None, None), (None, None, None),
            ("other", "dot", None), (None, "dot", None), ("other", "other", mismatch), ("dot", "other", mismatch),
        ):
            self.write_remote(default_worker=default)
            worker = () if explicit is None else ("--worker", explicit)
            for mode in (("--dry-run",), ()):
                with self.subTest(default=default, explicit=explicit, mode=mode):
                    batch_send = AsyncMock(return_value={"batch_id": "batch"})
                    submit = (
                        "submit", "batch", *worker, "--channel", "none", "--cli", self.cli_path,
                        "--work", self.work, "--approved-sha256", digest, *mode,
                    )
                    with patch("babojubus.dispatch._remote_dispatcher.RemoteDispatcher.batch_send", batch_send), \
                            patch.object(remote, "work_call", side_effect=AssertionError("Contacted Hub")):
                        code, out, err = self.run_cli(*submit)
                        if failure is not None:
                            structured = self.run_cli("--json-errors", *submit)
                    if failure is not None:
                        message, error_code = failure
                        self.assertEqual((code, out), (2, ""))
                        self.assertIn(message, err)
                        self.assertEqual(structured[:2], (2, ""))
                        self.assertEqual(
                            json.loads(structured[2]), {"error": {"code": error_code, "retryable": False}},
                        )
                        batch_send.assert_not_awaited()
                    elif mode:
                        self.assertEqual(code, 0, err)
                        self.assertEqual(json.loads(out)["send_args"]["worker"], "dot")
                        batch_send.assert_not_awaited()
                    else:
                        self.assertEqual(code, 0, err)
                        batch_send.assert_awaited_once_with(
                            batch_id="batch", worker="dot", tasks=self.tasks, channel="none",
                            destination=REMOTE_DESTINATION,
                        )

    def test_registry_change_never_moves_a_standalone_approval(self):
        digest = self.create(worker=None)["sha256"]
        submit = (
            "--json-errors", "submit", "batch", "--channel", "none", "--cli", self.cli_path,
            "--work", self.work, "--approved-sha256", digest,
        )
        renamed = {"dot": {"display_name": "Other"}, "other": {"display_name": "Dot"}}
        for workers, code in (({"other": {}}, "UNKNOWN_WORKER"), (renamed, None)):
            with self.subTest(workers=workers):
                self.write_config({"database": str(self.database), "workers": workers, "default_worker": "other"})
                preview = self.run_cli(*submit, "--dry-run")
                self.assertEqual(json.loads(preview[1])["send_args"]["worker"], "dot")
                exit_code, out, err = self.run_cli(*submit)
                if code is not None:
                    self.assertEqual((exit_code, json.loads(err)["error"]["code"]), (2, code))
                    self.assertEqual(
                        json.loads(self.run_cli("--json-errors", "status", "batch")[2])["error"]["code"], "UNKNOWN_BATCH",
                    )
                    continue
                self.assertEqual((exit_code, json.loads(out)["batch_id"]), (0, "batch"))
                tasks = json.loads(self.run_cli("status", "batch")[1])["tasks"]
                self.assertEqual([task["worker"] for task in tasks], ["dot"] * len(self.tasks))

    def test_default_worker_change_after_verification_keeps_the_approved_worker(self):
        self.enroll()
        for default in ("other", None):
            with self.subTest(default=default):
                self.write_remote(default_worker="dot")
                (self.work / "manifest.json").unlink(missing_ok=True)
                verified = self.verify(self.create(worker=None)["sha256"], worker=None)
                self.write_remote(default_worker=default)
                batch_send = AsyncMock(return_value={"batch_id": "batch"})
                with patch("babojubus.dispatch._remote_dispatcher.RemoteDispatcher.batch_send", batch_send):
                    asyncio.run(verified.send())
                batch_send.assert_awaited_once_with(
                    batch_id="batch", worker="dot", tasks=self.tasks, channel="none",
                    destination=REMOTE_DESTINATION,
                )

    def test_manifest_and_submit_ask_for_config_before_a_worker(self):
        for command, *args in (
            ("manifest", "--work", self.work, "--cli", self.cli_path, "--batch-id", "batch", "--task", self.task_paths[0]),
            ("submit", "batch", "--work", self.work, "--cli", self.cli_path, "--approved-sha256", "0" * 64),
        ):
            with self.subTest(command=command):
                err = io.StringIO()
                with patch.object(sys, "argv", ["babojubus", command, *map(str, args)]), \
                        redirect_stderr(err), self.assertRaises(SystemExit):
                    cli.main()
                self.assertEqual(err.getvalue(), f"Pass --config PATH before {command}.\n")

    def test_live_remote_success_dispatches_approved_copies(self):
        self.config.unlink()
        _write_private(self.config, json.dumps({
            "mode": "remote",
            "remote": {
                "origin": "https://hub.example.test",
                "credential_file": "credential.json",
            },
        }))
        config = Config.load(self.config)
        _node_credential.persist_credential(
            config, self.config, origin="https://hub.example.test",
            hub_id="hub_one", node_id="node_one", credential=_credential("A"),
            replacing=False,
        )
        created = self.create()
        verified = self.verify(created["sha256"])
        batch_send = AsyncMock(return_value={"batch_id": "batch"})
        with patch("babojubus.dispatch._remote_dispatcher.RemoteDispatcher.batch_send", batch_send), \
                patch.object(runtime, "_Store", side_effect=AssertionError("Opened queue")), \
                patch.object(remote, "work_call", side_effect=AssertionError("Contacted Hub")):
            result = asyncio.run(verified.send())
        self.assertEqual(result, {"batch_id": "batch"})
        batch_send.assert_awaited_once_with(
            batch_id="batch", worker="dot", tasks=self.tasks, channel="none",
            destination=REMOTE_DESTINATION,
        )
        self.assertFalse(self.database.exists())


if __name__ == "__main__":
    unittest.main()
