import io
import json
import os
import sqlite3
import sys
import tempfile
import unittest
from contextlib import closing, redirect_stderr, redirect_stdout
from pathlib import Path
from unittest.mock import AsyncMock, Mock, patch

from mcp.server.mcpserver import MCPServer

from babojubus import __main__ as cli
from babojubus import runtime
from babojubus.configuration.settings import Config
from babojubus.core.errors import BridgeError
from babojubus.core.task_snapshot import Task
from babojubus.hub.mcp_events import EventsMCPServer
from babojubus.queue.queue import Queue
from babojubus.storage._storage import _Store


OVERRIDE_HINT = "Pass --config PATH or set BABOJUBUS_CONFIG."
CONFIG_COMMANDS = [
    ("dispatcher",),
    ("worker",),
    ("dispatch", "batch", "--worker", "dot"),
    ("status", "batch"),
]


class CliConfigTests(unittest.TestCase):
    def _run_main(
        self, argv: list[str], *, stdin: bytes = b"", encoding: str = "utf-8",
    ) -> tuple[int | None, str, str]:
        stdout_bytes = io.BytesIO()
        stderr = io.StringIO()
        exit_code = None
        with (
            io.TextIOWrapper(io.BytesIO(stdin), encoding=encoding) as input_stream,
            io.TextIOWrapper(stdout_bytes, encoding=encoding) as output_stream,
            patch.object(sys, "argv", argv),
            patch.object(sys, "stdin", input_stream),
            redirect_stdout(output_stream),
            redirect_stderr(stderr),
        ):
            try:
                cli.main()
            except SystemExit as error:
                exit_code = error.code
            output_stream.flush()
            return exit_code, stdout_bytes.getvalue().decode("utf-8"), stderr.getvalue()

    def test_help_succeeds_without_config(self):
        previous_cwd = os.getcwd()
        with tempfile.TemporaryDirectory() as tmp:
            os.chdir(tmp)
            store = Mock(side_effect=AssertionError("opened storage before validating the config"))
            resolver = Mock(side_effect=AssertionError("resolved config for a config-free command"))
            try:
                with (
                    patch.dict(os.environ, {"BABOJUBUS_CONFIG": "relative/config.json"}),
                    patch.object(Path, "home", Mock(side_effect=RuntimeError("home directory is unavailable"))),
                    patch.object(cli, "resolve_config_path", resolver),
                    patch.object(runtime, "_Store", store),
                ):
                    code, out, err = self._run_main(["babojubus", "--help"])
            finally:
                os.chdir(previous_cwd)

        self.assertEqual(code, 0)
        self.assertIn("--config PATH", out)
        self.assertIn("BABOJUBUS_CONFIG", out)
        self.assertIn("per-user config path", " ".join(out.split()))
        self.assertEqual(err, "")
        resolver.assert_not_called()
        store.assert_not_called()

    def test_prepare_succeeds_without_config(self):
        task = Task(
            task_version=2, project="Example", instruction="Review the change.",
            model="gpt-6.3-astra", effort="high", allowed_paths=["main.py"], artifacts={"main.py": "pass\n"},
        )
        previous_cwd = os.getcwd()
        with tempfile.TemporaryDirectory() as tmp:
            os.chdir(tmp)
            store = Mock(side_effect=AssertionError("opened storage before validating the config"))
            resolver = Mock(side_effect=AssertionError("resolved config for a config-free command"))
            try:
                with (
                    patch.dict(os.environ, {"BABOJUBUS_CONFIG": "relative/config.json"}),
                    patch.object(Path, "home", Mock(side_effect=RuntimeError("home directory is unavailable"))),
                    patch.object(cli, "resolve_config_path", resolver),
                    patch.object(runtime, "_Store", store),
                    patch.object(runtime, "select_dispatcher", side_effect=AssertionError("selected dispatcher")),
                    patch.object(cli, "prepare_tasks", Mock(return_value=(task,))),
                ):
                    code, out, err = self._run_main([
                        "babojubus", "--config", "missing.json", "prepare", "--repo", ".",
                        "--project", "Example", "--model", "gpt-6.3-astra",
                        "--instruction-file", "instructions.md", "--base", "HEAD", "--include", "main.py",
                    ])
            finally:
                os.chdir(previous_cwd)

        self.assertIsNone(code)
        self.assertEqual(json.loads(out), task.model_dump(mode="json"))
        self.assertEqual(err, "")
        resolver.assert_not_called()
        store.assert_not_called()

    def test_cli_reports_invalid_config_override(self):
        for command in CONFIG_COMMANDS:
            with self.subTest(command=command[0]):
                store = Mock(side_effect=AssertionError("opened storage before validating the config"))
                with (
                    patch.dict(os.environ, {"BABOJUBUS_CONFIG": "relative/config.json"}),
                    patch.object(runtime, "_Store", store),
                ):
                    code, out, err = self._run_main(["babojubus", *command])

                self.assertEqual(code, 2)
                self.assertEqual(out, "")
                self.assertIn("BABOJUBUS_CONFIG", err)
                self.assertIn("absolute path", err)
                self.assertIn(OVERRIDE_HINT, err)
                self.assertNotIn("Traceback", err)
                store.assert_not_called()

    def test_cli_reports_selected_config_load_errors(self):
        for command in CONFIG_COMMANDS:
            for failure in ("missing", "invalid-schema", "invalid-database"):
                with self.subTest(command=command[0], failure=failure), tempfile.TemporaryDirectory() as tmp:
                    tmp_path = Path(tmp)
                    fallback = tmp_path / "other-config.json"
                    fallback.write_text('{"workers":{"dot":{}}}', encoding="utf-8")
                    selected = tmp_path / "selected.json"
                    if failure == "invalid-schema":
                        selected.write_text('{"workers":{"dot":{"token_env":"secret-input"}}}', encoding="utf-8")
                    elif failure == "invalid-database":
                        selected.write_text(json.dumps({
                            "workers": {"dot": {}}, "database": "secret-input\x00.sqlite3",
                        }), encoding="utf-8")
                    store = Mock(side_effect=AssertionError("opened storage before validating the config"))
                    with (
                        patch.dict(os.environ, {"BABOJUBUS_CONFIG": str(fallback)}),
                        patch.object(runtime, "_Store", store),
                    ):
                        code, out, err = self._run_main(["babojubus", "--config", str(selected), *command])

                    self.assertEqual(code, 2)
                    self.assertEqual(out, "")
                    self.assertIn(str(selected), err)
                    self.assertIn(OVERRIDE_HINT, err)
                    if failure == "invalid-database":
                        self.assertIn("database", err)
                    self.assertNotIn("secret-input", err)
                    self.assertNotIn("Traceback", err)
                    store.assert_not_called()

    def test_default_worker_follows_worker_id_rules_in_the_mode_that_owns_it(self):
        remote = {"origin": "https://hub.example.test", "credential_file": "credential.json"}
        hub = {
            "origin": "https://hub.example.test", "key_file": "hub.key",
            "listen": {"mode": "ingress", "trusted_upstream": True},
        }

        def remote_settings(**fields):
            return {"mode": "remote", "remote": {**remote, **fields}}

        def standalone_settings(**fields):
            return {"workers": {"dot": {}}, **fields}

        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp).resolve() / "config.json"

            def write(fields):
                path.write_text(json.dumps(fields), encoding="utf-8")
                path.chmod(0o600)

            loaders = (Config.load, Config.load_verified)
            owners = (
                (remote_settings, lambda config: config.remote.default_worker),
                (standalone_settings, lambda config: config.default_worker),
            )
            for settings, default in owners:
                # An unregistered ID stays readable, so a stale default can be found and repaired.
                for fields, expected in (({}, None), *(
                    ({"default_worker": value}, value) for value in (None, "a", "9", "Personal-Dot_1.b", "a" * 80)
                )):
                    write(settings(**fields))
                    for load in loaders:
                        with self.subTest(owner=settings.__name__, fields=fields, load=load.__name__):
                            self.assertEqual(default(load(path)), expected)

            invalid = [settings(default_worker=value) for settings, _ in owners for value in (
                "", " ", "secret worker", " secret", "secret\n", ".secret", "-secret", "_secret", "secret/a",
                "비밀", "a" * 81, "a" * 129, True, 7, ["secret"], {"id": "secret"},
            )]
            for value in ("secret", None):
                invalid += [
                    {**remote_settings(), "default_worker": value},
                    {"mode": "hub", "workers": {"dot": {}}, "hub": hub, "default_worker": value},
                ]
            invalid += [
                {**remote_settings(default_worker="secret"), "workers": {}},
                {"workers": {"dot": {}}, **remote_settings(default_worker="secret"), "mode": "standalone"},
            ]
            for fields in invalid:
                write(fields)
                for load in loaders:
                    with self.subTest(fields=fields, load=load.__name__):
                        with self.assertRaises(BridgeError) as error:
                            load(path)
                        self.assertEqual(error.exception.code, "CONFIG_INVALID")
                        for leaked in ("secret", "비밀", "a" * 81):
                            self.assertNotIn(leaked, str(error.exception))

    def test_an_invalid_worker_key_is_a_config_error(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp).resolve() / "config.json"
            path.write_text(json.dumps({"workers": {"secret worker": {}}}), encoding="utf-8")
            path.chmod(0o600)
            for load in (Config.load, Config.load_verified):
                with self.subTest(load=load.__name__), self.assertRaises(BridgeError) as error:
                    load(path)
                self.assertEqual(error.exception.code, "CONFIG_INVALID")
                self.assertNotIn("secret", str(error.exception))

    def test_display_names_are_optional_plain_labels(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp).resolve() / "config.json"

            def load(value):
                path.write_text(json.dumps({
                    "workers": {"dot": {"display_name": value}, "other": {"display_name": value}},
                }), encoding="utf-8")
                return Config.load_verified(path).workers

            # Labels may repeat. U+0378 is unassigned here, but a peer with newer tables may know it.
            for value in (None, "a", "업무  Dot", "שלום", "e\u0301", "🙂", "\u0378", "가" * 80):
                with self.subTest(value=value):
                    self.assertEqual({worker.display_name for worker in load(value).values()}, {value})
            for value in (
                "", " ", " secret", "secret ", "secret@example.com", "a" * 81, 7, True, ["secret"],
                *(f"secret{char}name" for char in (
                    "\n", "\t", "\x1b", "\x7f", "\x85", "\xa0", "\u200b", "\u200d", "\u202e", "\u2028", "\u2029",
                    "\u2066", "\u3000", "\ue000", "\ud800",
                )),
            ):
                with self.subTest(value=value), self.assertRaises(BridgeError) as error:
                    load(value)
                self.assertEqual(error.exception.code, "CONFIG_INVALID")
                self.assertIn("workers.<worker>.display_name", str(error.exception))
                self.assertNotIn("secret", str(error.exception))

    def _enter_two_configs(self) -> tuple[str, Path, Path]:
        """Enter a directory holding two valid configs and return the --config value and both databases."""
        root = Path(self.enterContext(tempfile.TemporaryDirectory())).resolve()
        self.addCleanup(os.chdir, os.getcwd())
        os.chdir(root)
        # Neither config sits in the working directory, so a database resolved from there is a third place.
        selected = " selected/settings.json " if sys.platform != "win32" else " selected/settings.json"
        for name in (selected, "relative/config.json"):
            path = root / name
            path.parent.mkdir()
            path.write_text(json.dumps({
                "workers": {"dot": {"token_env": "DOT_TEST_TOKEN"}}, "database": "queue.sqlite",
            }), encoding="utf-8")
        return selected, root / " selected" / "queue.sqlite", root / "relative" / "queue.sqlite"

    def test_explicit_config_selects_the_queue_that_dispatch_writes_and_status_reads(self):
        selected, database, other = self._enter_two_configs()
        task = {
            "task_version": 2, "project": "Example", "instruction": "Review.",
            "model": "gpt-6.3-astra", "effort": "high",
            "allowed_paths": ["main.py"], "artifacts": {"main.py": "pass\n"},
        }
        # The relative value is invalid as an override; the absolute one would silently select the other queue.
        for batch, override in (("first", "relative/config.json"), ("second", str(other.with_name("config.json")))):
            with self.subTest(override=override), patch.dict(os.environ, {"BABOJUBUS_CONFIG": override}):
                code, out, err = self._run_main(
                    ["babojubus", "--config", selected, "dispatch", batch, "--worker", "dot", "--channel", "none"],
                    stdin=json.dumps(task).encode("utf-8"),
                )
                self.assertEqual((code, err), (None, ""))
                sent = json.loads(out)

                # Reopen the expected database directly, so a queue that both commands got wrong is caught.
                stored = Queue(_Store(str(database)), 1800).status(batch)
                self.assertEqual([(task["task_id"], task["worker"], task["state"]) for task in stored["tasks"]],
                                 [(f"{batch}:1", "dot", "queued")])
                notice, = stored["notifications"]
                self.assertEqual(sent, {
                    "batch_id": batch, "worker": "dot",
                    "notification": {"id": notice["id"], "state": "disabled", "detail": notice["detail"]},
                })
                code, out, err = self._run_main(["babojubus", "--config", selected, "status", batch])
                self.assertEqual((code, err), (None, ""))
                self.assertEqual(json.loads(out), stored)
                self.assertFalse(other.exists())
                self.assertFalse(Path("queue.sqlite").exists())

    def test_server_commands_open_the_explicit_config_and_start_their_transport(self):
        for command, server, transport in (
            ("dispatcher", MCPServer, "stdio"), ("worker", EventsMCPServer, "streamable-http"),
        ):
            with self.subTest(command=command):
                selected, database, other = self._enter_two_configs()
                with (
                    patch.dict(os.environ, {
                        "BABOJUBUS_CONFIG": str(other.with_name("config.json")), "DOT_TEST_TOKEN": "a" * 40,
                    }),
                    patch.object(server, "run") as run,
                ):
                    code, out, err = self._run_main(["babojubus", "--config", selected, command])
                self.assertEqual((code, out, err), (None, "", ""))
                run.assert_called_once_with(transport=transport)
                self.assertTrue(database.exists())
                self.assertFalse(other.exists())
                self.assertFalse(Path("queue.sqlite").exists())

    def test_json_commands_use_utf8_with_legacy_stream_encodings(self):
        task = Task(
            task_version=2, project="한국어 프로젝트", instruction="변경 사항을 검토하세요.",
            model="gpt-6.3-astra", effort="high", allowed_paths=["main.py"],
            artifacts={"main.py": "# 검토 대상\n"},
        )
        for encoding in ("ascii", "cp949"):
            with self.subTest(encoding=encoding), tempfile.TemporaryDirectory() as tmp:
                config_path = Path(tmp) / "config.json"
                config_path.write_text('{"workers":{"dot":{}}}', encoding="utf-8")
                argv = ["babojubus", "--config", str(config_path)]
                with patch.object(cli, "prepare_tasks", return_value=(task,)):
                    code, prepared, err = self._run_main([
                        *argv, "prepare", "--repo", ".", "--project", task.project, "--model", task.model,
                        "--instruction-file", "instructions.md", "--base", "HEAD", "--include", "main.py",
                    ], encoding=encoding)
                self.assertIsNone(code)
                self.assertEqual(err, "")
                self.assertIn(task.project, prepared)
                self.assertEqual(json.loads(prepared), task.model_dump(mode="json"))

                detail = "알림을 보냈습니다."
                receipt = {"batch_id": "batch", "worker": "dot", "notification": {"detail": detail}}
                with patch.object(
                    runtime.Doorbell, "deliver", new_callable=AsyncMock, return_value=receipt["notification"],
                ) as deliver:
                    code, dispatched, err = self._run_main(
                        [*argv, "dispatch", "batch", "--worker", "dot"], stdin=prepared.encode("utf-8"), encoding=encoding,
                    )
                self.assertIsNone(code)
                self.assertEqual(err, "")
                with closing(sqlite3.connect(config_path.with_name("state.sqlite3"))) as db:
                    payload, worker = db.execute("SELECT payload, worker FROM tasks").fetchone()
                    self.assertEqual((Task.model_validate_json(payload), worker), (task, "dot"))
                    notification_id, channel = db.execute("SELECT id, channel FROM notifications").fetchone()
                    self.assertEqual(channel, "auto")
                deliver.assert_awaited_once_with(notification_id)
                self.assertIn(detail, dispatched)
                self.assertEqual(json.loads(dispatched), receipt)

                body = "검토 결과입니다."
                status = {"batch_id": "batch", "tasks": [{"result": {"body": body}}]}
                with patch.object(runtime.Dispatcher, "batch_status", return_value=status):
                    code, reported, err = self._run_main([*argv, "status", "batch"], encoding=encoding)
                self.assertIsNone(code)
                self.assertEqual(err, "")
                self.assertIn(body, reported)
                self.assertEqual(json.loads(reported), status)

    def test_dispatch_reports_invalid_utf8_on_stderr_only(self):
        with tempfile.TemporaryDirectory() as tmp:
            config_path = Path(tmp) / "config.json"
            config_path.write_text('{"workers":{"dot":{}}}', encoding="utf-8")
            code, out, err = self._run_main(
                ["babojubus", "--config", str(config_path), "dispatch", "batch", "--worker", "dot"],
                stdin=b'"\xff"', encoding="cp949",
            )

        self.assertEqual(code, 2)
        self.assertEqual(out, "")
        self.assertIn("utf-8", err)
        self.assertNotIn("Traceback", err)


if __name__ == "__main__":
    unittest.main()
