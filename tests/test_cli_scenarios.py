import io
import json
import os
import sqlite3
import stat
import subprocess
import sys
import tempfile
import unittest
from contextlib import contextmanager, nullcontext, redirect_stderr, redirect_stdout
from pathlib import Path
from unittest.mock import Mock, patch

from babojubus.__main__ import main
from babojubus.config import Config
from babojubus.manifest import MAX_TASK_BYTES
from babojubus.model_catalog import parse_model_catalog
from babojubus.prepare import DIFF_ARTIFACT, save_workspace
from babojubus.queue import Task
from babojubus.server import OAuthVerifier
from tests.test_skill_bundle import _init_tiny_repo, _isolated_git_env


TEST_CATALOG_PAYLOAD = {
    "schema_version": 1,
    "source": {
        "kind": "codex-bundled", "version": "0.178.0", "artifact_sha256": "0" * 64,
    },
    "models": [
        {
            "id": "gpt-6.3-astra", "visibility": "list", "default_effort": "low",
            "supported_efforts": ["low", "medium", "high", "xhigh", "max", "ultra", "persistent"],
            "priority": 1,
        },
        {
            "id": "gpt-6.2-astra", "visibility": "list", "default_effort": "low",
            "supported_efforts": ["low", "medium", "high", "xhigh", "max", "ultra"],
            "priority": 2,
        },
        {
            "id": "gpt-5.5", "visibility": "list", "default_effort": "medium",
            "supported_efforts": ["low", "medium", "high", "xhigh"], "priority": 14,
        },
        {
            "id": "codex-auto-review", "visibility": "hide", "default_effort": "medium",
            "supported_efforts": ["low", "medium", "high", "xhigh", "max"], "priority": 43,
        },
    ],
}
TEST_CATALOG = parse_model_catalog(json.dumps(TEST_CATALOG_PAYLOAD).encode("utf-8"))


class CliScenarios(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name).resolve()
        self.config = self.root / "config.json"
        self.database = self.root / "state.sqlite3"
        self.test_catalog = TEST_CATALOG
        for target in ("babojubus.prepare.load_bundled_catalog", "babojubus.__main__.load_bundled_catalog"):
            patcher = patch(target, return_value=self.test_catalog)
            patcher.start()
            self.addCleanup(patcher.stop)

    def cli(self, *args, exit_code=0, json_errors=True, global_options=()):
        argv = ["babojubus", *global_options, "--config", str(self.config), *map(str, args)]
        if json_errors:
            argv.insert(1, "--json-errors")
        out, err = io.StringIO(), io.StringIO()
        with patch.object(sys, "argv", argv), redirect_stdout(out), redirect_stderr(err):
            code = 0
            try:
                main()
            except SystemExit as exc:
                code = exc.code
        self.assertEqual(code, exit_code, err.getvalue() + out.getvalue())
        self.assertFalse(out.getvalue() if code == 2 else err.getvalue())
        if code == 2 and not json_errors:
            return err.getvalue()
        return json.loads(err.getvalue() if code == 2 else out.getvalue())

    def write_config(self, **fields):
        self.config.write_text(json.dumps(fields))
        self.config.chmod(0o600)

    def write_profiles(self, profiles):
        os.chmod(self.root, 0o700)
        path = self.root / "profiles.json"
        path.write_text(json.dumps({"version": 1, "profiles": profiles}), encoding="utf-8")
        path.chmod(0o600)
        return path

    def test_diagnostics_are_local_and_redacted(self):
        with patch("babojubus.__main__._Store", side_effect=AssertionError), patch("socket.socket.connect", side_effect=AssertionError):
            missing = self.cli("doctor", "--json", exit_code=1)
            self.assertEqual(missing["checks"][0]["code"], "CONFIG_MISSING")
            self.write_config(workers={"dot": {"secret": "hidden"}})
            invalid = self.cli("doctor", "--json", exit_code=1)
            self.assertNotIn("hidden", str(invalid))
            self.write_config(workers={"dot": {"dot_email": "a@dotmail.com", "owner_email": "b@example.com"}},
                              smtp={"host": "example.com", "password_env_by_sender": {"b@example.com": "TEST_PASSWORD"}})
            with patch.dict(os.environ, TEST_PASSWORD=""):
                report = self.cli("doctor", "--json", exit_code=1)
                self.assertIn({"code": "SMTP_PASSWORD_MISSING", "status": "failed"}, report["checks"])
            with patch.dict(os.environ, TEST_PASSWORD="hidden"):
                report = self.cli("doctor", "--json")
                self.assertEqual(report["workers"], ["dot"])
                self.assertTrue(report["ok"])
                self.assertNotIn("hidden", str(report))
                self.assertNotIn("example.com", str(report))
                self.assertIn({"code": "HTTPS_CONNECTIVITY", "status": "skipped"}, report["checks"])
        self.assertFalse(self.database.exists())

    @unittest.skipUnless(os.name == "posix", "POSIX permissions")
    def test_unsafe_config(self):
        self.write_config(workers={"dot": {}})
        for path, mode, code in [(self.config, 0o644, "CONFIG_PERMISSIONS"),
                                 (self.root, 0o755, "DIRECTORY_PERMISSIONS")]:
            path.chmod(mode)
            with patch("babojubus.doctor.Config.load", side_effect=AssertionError):
                report = self.cli("doctor", "--json", exit_code=1)
            self.assertIn({"code": code, "status": "failed"}, report["checks"])
            self.assertEqual(report["workers"], [])
            self.assertEqual(report["oauth_workers"], [])
            path.chmod(0o600 if path == self.config else 0o700)
        with patch("babojubus.doctor.os.geteuid", return_value=os.geteuid() + 1), \
                patch("babojubus.doctor.Config.load", side_effect=AssertionError):
            report = self.cli("doctor", "--json", exit_code=1)
            self.assertEqual(report["workers"], [])
            self.assertEqual([c["status"] for c in report["checks"]], ["failed", "failed"])
        link = self.root / "link"
        link.symlink_to(self.config)
        self.config = link
        self.assertEqual(self.cli("doctor", "--json", exit_code=1)["checks"][0]["code"], "CONFIG_UNSAFE_PATH")

    def test_oauth_worker_coverage(self):
        self.write_config(workers={"dot": {}})
        endpoints = dict(issuer="https://example.com", jwks_url="https://example.com/keys",
                         resource_url="https://example.com/mcp")
        for workers, ids, code in [
            ({"dot": {}}, [], "OAUTH_SUBJECT_MISSING"),
            ({"dot": {"oauth_subject": "hidden"}}, ["dot"], "OAUTH_CONFIGURED"),
            ({"dot": {"oauth_subject": "hidden"}, "local": {"token_env": "KEY"}}, ["dot"], "OAUTH_PARTIAL"),
        ]:
            fixture = json.dumps({"workers": workers, "oauth": endpoints})
            with patch.object(Path, "read_text", return_value=fixture), \
                    patch("socket.socket.connect", side_effect=AssertionError("Unexpected network operation")), \
                    patch("babojubus.__main__._Store", side_effect=AssertionError("Doctor opened the queue")):
                report = self.cli("doctor", "--json", exit_code=0 if ids else 1)
                text = io.StringIO()
                with patch.object(sys, "argv", ["babojubus", "--config", str(self.config), "doctor"]), \
                        redirect_stdout(text), self.assertRaises(SystemExit) if not ids else nullcontext():
                    main()
                self.assertIn("OAuth workers: " + (", ".join(ids) or "none confirmed"), text.getvalue())
                self.assertIn("Workers: " + ", ".join(report["workers"]), text.getvalue())
                self.assertEqual(text.getvalue().splitlines()[3:],
                                 [f"{check['status']} {check['code']}" for check in report["checks"]])
                self.assertNotIn("hidden", text.getvalue())
                config = Config.model_validate_json(fixture)
                if ids:
                    self.assertEqual(list(OAuthVerifier(config).workers.values()), ids)
                else:
                    with self.assertRaisesRegex(ValueError, "Register at least one worker"):
                        OAuthVerifier(config)
            self.assertEqual(report["oauth_workers"], ids)
            self.assertIn({"code": code, "status": "passed" if ids else "failed"}, report["checks"])
            self.assertNotIn("hidden", str(report))

    def test_smtp_sender_and_local_credential_cases(self):
        self.config.touch(mode=0o600)
        self.config.chmod(0o600)
        worker = {"dot_email": "a@dotmail.com", "owner_email": "Sender@Example.com"}
        smtp = {"host": "example.com", "password_env_by_sender": {"sender@example.com": "TEST_PASSWORD"}}
        for workers, senders, env, code, exit_code in (
            ({"dot": {}}, smtp["password_env_by_sender"], {}, "SMTP", 0),
            ({"dot": worker}, {}, {}, "SMTP_SENDER_MISSING", 1),
            ({"dot": worker}, smtp["password_env_by_sender"], {}, "SMTP_PASSWORD_MISSING", 1),
            ({"dot": worker}, smtp["password_env_by_sender"], {"TEST_PASSWORD": ""}, "SMTP_PASSWORD_MISSING", 1),
            ({"dot": worker}, smtp["password_env_by_sender"], {"TEST_PASSWORD": "secret-sentinel"}, "SMTP_PASSWORD_PRESENT", 0),
        ):
            with self.subTest(code=code, supplied=tuple(env)):
                fixture = json.dumps({"workers": workers, "smtp": {**smtp, "password_env_by_sender": senders}})
                with patch.object(Path, "read_text", return_value=fixture), patch.dict(os.environ, env, clear=True):
                    report = self.cli("doctor", "--json", exit_code=exit_code)
                self.assertIn(code, [check["code"] for check in report["checks"]])
                for secret in ("secret-sentinel", "Sender@Example.com", "example.com", "TEST_PASSWORD"):
                    self.assertNotIn(secret, str(report))
        self.assertFalse(self.database.exists())

    def test_dispatch_errors_and_legacy_text(self):
        self.write_config(workers={"dot": {}})
        task = self.root / "task.json"
        task.write_text(json.dumps(dict(role="reviewer", project="demo", instruction="Review",
                                        allowed_paths=["a"], artifacts={"a": "example"})))
        args = ("dispatch", "batch", "--task", task, "--channel", "none", "--worker")
        self.assertEqual(self.cli(*args, "unknown", exit_code=2)["error"]["code"], "UNKNOWN_WORKER")
        self.cli(*args, "dot")
        task.write_text(task.read_text().replace("example", "changed"))
        self.assertEqual(self.cli(*args, "dot", exit_code=2)["error"]["code"], "BATCH_CONFLICT")
        err = io.StringIO()
        with patch.object(sys, "argv", ["babojubus", "--config", str(self.config), "status", "missing"]), \
                redirect_stderr(err), self.assertRaises(SystemExit) as failure:
            main()
        self.assertEqual(failure.exception.code, 2)
        self.assertEqual(err.getvalue(), "Unknown batch.\n")

    def test_structured_errors(self):
        for args, code in [(("prepare",), "INVALID_ARGUMENTS"), (("status", "missing"), "CONFIG_INVALID")]:
            self.assertEqual(self.cli(*args, exit_code=2), {"error": {"code": code, "retryable": False}})
        self.write_config(workers={"dot": {}})
        self.assertEqual(self.cli("status", "missing", exit_code=2)["error"]["code"], "UNKNOWN_BATCH")

        with patch("babojubus.__main__._Store", side_effect=sqlite3.Error("hidden")):
            self.assertEqual(self.cli("status", "b", exit_code=2)["error"]["code"], "DATABASE_ERROR")
        args = ("prepare", "--repo", self.root, "--project", "demo", "--role", "reviewer",
                "--instruction-file", self.root / "missing", "--base", "HEAD", "--include=a")
        self.assertEqual(self.cli(*args, exit_code=2)["error"]["code"], "IO_ERROR")
        with patch("babojubus.prepare.subprocess.run", side_effect=subprocess.TimeoutExpired("git", 30)):
            self.assertEqual(self.cli(*args, "--instruction-file", self.config, exit_code=2)["error"]["code"], "GIT_TIMEOUT")

    @unittest.skipUnless(os.name == "posix", "POSIX permissions")
    def test_prepare_isolated_then_validate_and_reject_tampering(self):
        repo = _init_tiny_repo(self.root, commits=2)
        request = self.root / "request"
        request.write_text("변경사항 리뷰", encoding="utf-8")
        args = ("prepare", "--repo", repo, "--project", "example", "--role", "reviewer",
                "--instruction-file", request, "--base", "HEAD~1", "--include=app.py")
        expected = self.cli(*args)
        result = subprocess.run([sys.executable, "-m", "babojubus", *args],
                                env={**os.environ, "PYTHONIOENCODING": "ascii"}, capture_output=True, check=True)
        self.assertIn("변경사항 리뷰", result.stdout.decode("utf-8"))
        with patch.dict(os.environ, GIT_DIR="/missing", GIT_WORK_TREE="/missing", GIT_OBJECT_DIRECTORY="/missing",
                        GIT_CONFIG_COUNT="1", GIT_CONFIG_KEY_0="diff.algorithm", GIT_CONFIG_VALUE_0="invalid",
                        GIT_CONFIG_PARAMETERS="malformed"), \
                patch.object(tempfile, "tempdir", str(self.root)):
            old_mask = os.umask(0o777)
            try:
                paths = self.cli(*args, "--output-workspace")
            finally:
                os.umask(old_mask)
        task, work = Path(paths["task"]), Path(paths["work"])
        self.assertEqual(task.parent, work)
        self.assertEqual(stat.S_IMODE(work.stat().st_mode), 0o700)
        self.assertEqual(stat.S_IMODE(task.stat().st_mode), 0o600)
        self.assertEqual(json.loads(task.read_text()), expected)
        self.assertFalse(self.database.exists())
        self.assertFalse(self.config.exists())
        self.write_config(workers={"dot": {}})
        common = ("--work", work, "--cli", sys.executable, "--worker", "dot", "--channel", "none")
        receipt = self.cli("manifest", "--batch-id", "b", *common, "--task", task)
        submit = ("submit", "b", *common, "--approved-sha256", receipt["sha256"])
        self.assertEqual(self.cli(*submit, "--dry-run")["tasks"], [expected])
        self.assertFalse(self.database.exists())
        self.database.write_bytes(b"untouched")
        files = [self.database, task, Path(receipt["manifest"])]
        before = [f.read_bytes() for f in files]
        self.assertTrue(self.cli(*submit, "--dry-run")["verified"])
        self.assertEqual([f.read_bytes() for f in files], before)
        self.database.unlink()
        task.write_text("{}")
        self.assertEqual(self.cli(*submit, exit_code=2)["error"]["code"], "INVALID_SUBMISSION")
        self.assertFalse(self.database.exists())
        self.assertTrue(task.exists())
        self.assertTrue(Path(receipt["manifest"]).exists())

    @unittest.skipUnless(os.name == "posix", "POSIX permissions and literal Git filenames")
    def test_prepare_batch_pins_refs_and_keeps_exact_per_task_inputs(self):
        odd = "-literal[?]*.py"
        repo = _init_tiny_repo(self.root, filenames=(odd, "shared.py", "other.py"), commits=2)
        base, head = subprocess.check_output(
            ["git", "-C", str(repo), "rev-parse", "HEAD~1", "HEAD"], env=_isolated_git_env(), text=True,
        ).splitlines()
        inputs = self.root / "inputs"
        inputs.mkdir()
        spec_path = inputs / "tasks.json"
        (inputs / "first.md").write_text(" First review.\n", encoding="utf-8")
        (inputs / "second.md").write_text("Second review.\n", encoding="utf-8")
        (inputs / "note.txt").write_text("Local attachment", encoding="utf-8")
        first = {
            "project": "shared", "role": "reviewer", "instruction_file": "first.md",
            "include": [odd, "shared.py"], "artifacts": [{"path": "notes/local.txt", "file": "note.txt"}],
        }
        second = {
            "project": "other", "role": "design-checker", "effort": "medium", "instruction_file": "second.md",
            "include": ["shared.py", "other.py"],
        }
        spec_path.write_text(json.dumps([first, second, {**second, "include": ["other.py"]}] * 2), encoding="utf-8")
        run = subprocess.run
        ref_lookups = []

        def move_ref_after_pin(command, **kwargs):
            result = run(command, **kwargs)
            if "--verify" in command:
                ref_lookups.append(command[-1])
                if command[-1] == "HEAD^{commit}":
                    run(["git", "-C", str(repo), "update-ref", "HEAD", base], env=_isolated_git_env(), check=True)
            return result

        args = ("prepare", "--repo", repo, "--base", "HEAD~1", "--tasks-file", spec_path, "--output-workspace")
        with patch("babojubus.prepare.subprocess.run", side_effect=move_ref_after_pin), \
                patch.object(tempfile, "tempdir", str(self.root)):
            result = self.cli(*args)
        self.assertEqual(ref_lookups, ["HEAD~1^{commit}", "HEAD^{commit}"])
        work = Path(result["work"])
        files = [Path(path) for path in result["tasks"]]
        self.assertEqual(files, [work / f"task-{index}.json" for index in range(1, 7)])
        self.assertEqual(stat.S_IMODE(work.stat().st_mode), 0o700)
        self.assertEqual([stat.S_IMODE(file.stat().st_mode) for file in files], [0o600] * 6)
        tasks = [Task.model_validate_json(file.read_bytes()) for file in files]
        for task, paths, committed in zip(
            tasks,
            [[odd, "shared.py", "notes/local.txt"], ["shared.py", "other.py"], ["other.py"]] * 2,
            [[odd, "shared.py"], ["shared.py", "other.py"], ["other.py"]] * 2,
        ):
            self.assertCountEqual(task.allowed_paths, [DIFF_ARTIFACT, *paths])
            self.assertEqual(set(task.artifacts), set(task.allowed_paths))
            self.assertEqual(task.committed_paths, committed)
            self.assertTrue(task.artifacts[DIFF_ARTIFACT].startswith(f"Base commit {base}\nHead commit {head}\n"))
        self.assertEqual(tasks[0].artifacts["notes/local.txt"], "Local attachment")
        self.assertEqual([task.instruction for task in tasks], ["First review.", "Second review.", "Second review."] * 2)
        self.assertFalse(self.database.exists())
        self.assertFalse(self.config.exists())

    @unittest.skipUnless(os.name == "posix", "POSIX workspace writing")
    def test_prepare_batch_rejects_invalid_inputs_before_publication(self):
        repo = _init_tiny_repo(self.root)
        spec_path = self.root / "tasks.json"
        (self.root / "review.md").write_text("Review.", encoding="utf-8")
        spec = {"project": "example", "role": "reviewer", "instruction_file": "review.md", "include": ["app.py"]}
        args = ("prepare", "--repo", repo, "--base", "HEAD", "--tasks-file", spec_path)
        with patch.object(tempfile, "tempdir", str(self.root)):
            self.assertEqual(self.cli(*args, exit_code=2)["error"]["code"], "INVALID_ARGUMENTS")
            for extra in (("--effort", "high"), ("--include", "app.py"), ("--artifact", "note=review.md")):
                self.assertEqual(self.cli(*args, "--output-workspace", *extra, exit_code=2)["error"]["code"],
                                 "INVALID_ARGUMENTS")
            for specs in ([], [spec] * 7, [spec, {**spec, "head": "HEAD"}], [spec, {**spec, "include": ["absent"]}]):
                spec_path.write_text(json.dumps(specs), encoding="utf-8")
                self.assertEqual(self.cli(*args, "--output-workspace", exit_code=2)["error"]["code"], "INVALID_INPUT")
                self.assertEqual(list(self.root.glob("babojubus-*")), [])
            spec_path.write_text(json.dumps([spec]), encoding="utf-8")
            result = self.cli(*args, "--output-workspace")
        self.assertEqual(result["tasks"], [str(Path(result["work"]) / "task-1.json")])
        self.assertFalse(self.database.exists())

    @unittest.skipUnless(os.name == "posix", "POSIX workspace preparation")
    def test_prepare_batch_rejects_ambiguous_or_invalid_spec_json_before_reading_sources(self):
        spec_path = self.root / "tasks.json"
        prefix = '[{"project":"example","role":"reviewer","instruction_file":"review.md","include":["app.py"],'
        cases = (
            ('"incl\\u0075de":["different.py"]}]', "Task spec file contains duplicate JSON key: include"),
            ('"artifacts":[{"path":"notes.md","file":"original.md","file":"replacement.md"}]}]',
             "Task spec file contains duplicate JSON key: file"),
            ('"artifacts":[{"path":"notes.md","file":"\\ud800"}]}]', "Invalid JSON"),
            ('"artifacts":[}', "Invalid JSON"),
        )
        read_bytes = Path.read_bytes

        def read_spec_only(path):
            self.assertEqual(path, spec_path)
            return read_bytes(path)

        args = ("prepare", "--repo", self.root, "--base", "HEAD", "--tasks-file", spec_path, "--output-workspace")
        for suffix, message in cases:
            with self.subTest(message=message):
                spec_path.write_text(prefix + suffix, encoding="utf-8")
                with patch.object(Path, "read_bytes", read_spec_only), \
                        patch.object(Path, "read_text", side_effect=AssertionError("Read a source file")), \
                        patch("babojubus.prepare.subprocess.run", side_effect=AssertionError("Ran Git")), \
                        patch("babojubus.prepare.tempfile.mkdtemp", side_effect=AssertionError("Created workspace")):
                    self.assertEqual(self.cli(*args, exit_code=2)["error"]["code"], "INVALID_INPUT")
                    self.assertIn(message, self.cli(*args, exit_code=2, json_errors=False))

    @unittest.skipUnless(os.name == "posix", "POSIX workspace preparation")
    def test_prepare_duplicate_key_reports_one_line_and_preserves_structured_error(self):
        spec_path = self.root / "tasks.json"
        args = ("prepare", "--repo", self.root, "--base", "HEAD", "--tasks-file", spec_path, "--output-workspace")
        for key, displayed in (
            ("include", "include"),
            ("résumé", "résumé"),
            ("bad\n\r\t\x1b\x00\x7f\x85\u2028\u2029key", r"'bad\n\r\t\x1b\x00\x7f\x85\u2028\u2029key'"),
        ):
            with self.subTest(key=key):
                encoded = json.dumps(key)
                spec_path.write_text(f"[{{{encoded}: 1, {encoded}: 2}}]", encoding="utf-8")
                diagnostic = self.cli(*args, exit_code=2, json_errors=False)
                self.assertEqual(diagnostic, f"Task spec file contains duplicate JSON key: {displayed}\n")
                self.assertEqual(self.cli(*args, exit_code=2), {
                    "error": {"code": "INVALID_INPUT", "retryable": False},
                })

    def test_dispatch_rejects_duplicate_task_json_keys(self):
        self.write_config(workers={"dot": {}})
        task = self.root / "task.json"
        task.write_text(
            '{"role":"reviewer","project":"Example","project":"Other","instruction":"Review.",'
            '"allowed_paths":["a"],"artifacts":{"a":"text"}}',
            encoding="utf-8",
        )
        result = self.cli(
            "dispatch", "batch", "--worker", "dot", "--channel", "none", "--task", task,
            exit_code=2, json_errors=False,
        )
        self.assertIn("duplicate JSON key: project", result)

    def test_prepare_workspace_rejects_unsupported_platform_after_argument_checks(self):
        batch = ("--tasks-file", self.root / "tasks.json")
        single = ("--project", "example", "--role", "reviewer", "--instruction-file", self.root / "review.md",
                  "--include", "app.py")
        prepare = ("prepare", "--repo", self.root, "--base", "HEAD")
        with patch("babojubus.prepare.POSIX", False), \
                patch.object(Path, "read_bytes", side_effect=AssertionError("Read a spec or instruction")), \
                patch.object(Path, "read_text", side_effect=AssertionError("Read an attachment")), \
                patch("babojubus.prepare.subprocess.run", side_effect=AssertionError("Ran Git")), \
                patch("babojubus.prepare.tempfile.mkdtemp", side_effect=AssertionError("Created workspace")):
            self.assertEqual(self.cli(*prepare, *batch, exit_code=2)["error"]["code"], "INVALID_ARGUMENTS")
            self.assertEqual(self.cli(*prepare, *batch, "--include", "app.py", "--output-workspace",
                                      exit_code=2)["error"]["code"], "INVALID_ARGUMENTS")
            for options in (batch, single):
                with self.subTest(options=options):
                    args = (*prepare, *options, "--output-workspace")
                    self.assertEqual(self.cli(*args, exit_code=2)["error"]["code"], "INVALID_INPUT")
                    self.assertEqual(self.cli(*args, exit_code=2, json_errors=False),
                                     "Private workspaces require POSIX permissions. Use WSL or prepare to stdout.\n")

    @unittest.skipUnless(os.name == "posix", "POSIX workspace preparation")
    def test_prepare_checks_whole_batch_path_counts_before_reading_sources(self):
        repo = _init_tiny_repo(self.root)
        spec_path = self.root / "tasks.json"
        (self.root / "review.md").write_text("Review.", encoding="utf-8")
        (self.root / "note.txt").write_text("Note.", encoding="utf-8")
        spec = {"project": "example", "role": "reviewer", "instruction_file": "review.md", "include": ["app.py"]}
        attachments = [{"path": f"notes/{index}.txt", "file": "note.txt"} for index in range(99)]
        args = ("prepare", "--repo", repo, "--base", "HEAD", "--tasks-file", spec_path, "--output-workspace")
        spec_path.write_text(json.dumps([spec, {**spec, "artifacts": attachments}]), encoding="utf-8")
        read_bytes = Path.read_bytes

        def read_spec_only(path):
            self.assertEqual(path, spec_path)
            return read_bytes(path)

        with patch.object(Path, "read_bytes", read_spec_only), \
                patch.object(Path, "read_text", side_effect=AssertionError("Read an attachment")), \
                patch("babojubus.prepare.subprocess.run", side_effect=AssertionError("Ran Git")), \
                patch("babojubus.prepare.tempfile.mkdtemp", side_effect=AssertionError("Created workspace")):
            self.assertEqual(self.cli(*args, exit_code=2)["error"]["code"], "INVALID_INPUT")
            self.assertIn("at most 100 allowed paths", self.cli(*args, exit_code=2, json_errors=False))

        spec_path.write_text(json.dumps([spec, {**spec, "artifacts": attachments[:-1]}]), encoding="utf-8")
        with patch.object(tempfile, "tempdir", str(self.root)):
            _, second = self.cli(*args)["tasks"]
        self.assertEqual(len(Task.model_validate_json(Path(second).read_bytes()).allowed_paths), 100)

    @unittest.skipUnless(os.name == "posix", "POSIX workspace preparation and manifest verification")
    def test_prepare_batch_checks_exact_serialized_size_before_publication(self):
        repo = _init_tiny_repo(self.root)
        spec_path = self.root / "tasks.json"
        note = self.root / "note.txt"
        (self.root / "review.md").write_text("Review.", encoding="utf-8")
        note.write_bytes(b"")
        spec = {"project": "example", "role": "reviewer", "instruction_file": "review.md", "include": ["app.py"]}
        second = {**spec, "artifacts": [{"path": "note.txt", "file": note.name}]}
        spec_path.write_text(json.dumps([spec, second]), encoding="utf-8")
        prepare = ("prepare", "--repo", repo, "--base", "HEAD")
        batch = (*prepare, "--tasks-file", spec_path, "--output-workspace")
        with patch.object(tempfile, "tempdir", str(self.root)):
            _, initial = self.cli(*batch)["tasks"]
            escaped_bytes, padding = divmod(MAX_TASK_BYTES - Path(initial).stat().st_size, len(b"\\u0000"))
            note.write_bytes(b"\0" * escaped_bytes + b"a" * padding)
            workspace = self.cli(*batch)
        first_file, second_file = map(Path, workspace["tasks"])
        self.assertEqual(second_file.stat().st_size, MAX_TASK_BYTES)
        self.write_config(workers={"dot": {}})
        self.cli("manifest", "--work", workspace["work"], "--cli", sys.executable, "--batch-id", "batch",
                 "--worker", "dot", "--task", first_file, "--task", second_file)

        with note.open("ab") as file:
            file.write(b"a")
        with patch("babojubus.prepare.tempfile.mkdtemp", side_effect=AssertionError("Created workspace")):
            self.assertEqual(self.cli(*batch, exit_code=2)["error"]["code"], "INVALID_INPUT")
            self.assertIn("Task 2 exceeds the 2 MiB limit", self.cli(*batch, exit_code=2, json_errors=False))
        single = self.cli(*prepare, "--role", "reviewer", "--project", "example", "--include", "app.py",
                          "--instruction-file", self.root / "review.md", "--artifact", f"note.txt={note}")
        self.assertEqual(single["artifacts"]["note.txt"].encode("utf-8"), note.read_bytes())
        self.assertFalse(self.database.exists())

    @unittest.skipUnless(os.name == "posix", "POSIX workspace writing")
    def test_partial_workspace_write_cleans_created_files(self):
        task = Task(role="reviewer", project="example", instruction="Review.", allowed_paths=["a"], artifacts={"a": "text"})

        @contextmanager
        def open_with_failed_write(path, *args, **kwargs):
            with open(path, *args, **kwargs) as file:
                if path.name == "task-1.json":
                    yield file
                    return

                def write(_):
                    file.write(b"partial")
                    raise OSError("write unavailable")

                yield Mock(wraps=file, write=write)

        with patch("babojubus.prepare.open", create=True, new=open_with_failed_write):
            with self.assertRaisesRegex(OSError, "write unavailable"):
                save_workspace([task, task], parent=self.root)
        self.assertEqual(list(self.root.iterdir()), [])

    @unittest.skipUnless(os.name == "posix", "POSIX workspace writing")
    def test_workspace_collision_preserves_unowned_file_and_reports_cleanup(self):
        task = Task(role="reviewer", project="example", instruction="Review.", allowed_paths=["a"], artifacts={"a": "text"})

        def open_with_collision(path, *args, **kwargs):
            if path.name == "task-2.json":
                path.write_text("Unrelated content", encoding="utf-8")
            return open(path, *args, **kwargs)

        with patch("babojubus.prepare.open", create=True, new=open_with_collision):
            with self.assertRaisesRegex(OSError, "Could not clean up the incomplete prepared workspace") as error:
                save_workspace([task, task], parent=self.root)
        work, = self.root.iterdir()
        self.assertEqual(list(work.iterdir()), [work / "task-2.json"])
        self.assertEqual((work / "task-2.json").read_text(encoding="utf-8"), "Unrelated content")
        self.assertNotIn("Unrelated content", str(error.exception))

    @unittest.skipUnless(os.name == "posix", "POSIX profile permissions")
    def test_prepare_profile_selection_and_legacy_parity(self):
        repo = _init_tiny_repo(self.root)
        request = self.root / "review.md"
        request.write_text("Review.", encoding="utf-8")
        self.write_profiles({
            "fast-review": {"role": "reviewer", "model": "custom-model-v2", "effort": "medium"},
            "paper-compare": {"role": "analyst", "model": "example-model-v3"},
        })
        common = ("prepare", "--repo", repo, "--project", "example", "--instruction-file", request,
                  "--base", "HEAD", "--head", "HEAD", "--include", "app.py")
        for selector, expected in (
            (("--profile", "fast-review"),
             ("reviewer", "custom-model-v2", "medium", "fast-review")),
            (("--profile", "paper-compare"),
             ("analyst", "example-model-v3", "high", "paper-compare")),
            (("--profile", "reviewer"),
             ("reviewer", "gpt-6.3-astra", "high", "reviewer")),
            (("--role", "reviewer", "--effort", "medium"),
             ("reviewer", "gpt-6.3-astra", "medium", None)),
            (("--role", "analyst",),
             ("analyst", "gpt-6.3-astra", "high", None)),
        ):
            with self.subTest(selector=selector):
                task = self.cli(*common, *selector)
                self.assertEqual(
                    (task["role"], task["model"], task["effort"], task.get("profile_id")), expected,
                )
        self.assertFalse(self.database.exists())
        self.assertFalse(self.config.exists())

    @unittest.skipUnless(os.name == "posix", "POSIX profile permissions")
    def test_prepare_profile_selector_conflicts_and_unknowns(self):
        repo = _init_tiny_repo(self.root)
        request = self.root / "review.md"
        request.write_text("Review.", encoding="utf-8")
        self.write_profiles({"fast-review": {"role": "reviewer", "model": "custom-model-v2"}})
        common = ("prepare", "--repo", repo, "--project", "example", "--instruction-file", request,
                  "--base", "HEAD", "--include", "app.py")
        for selector in (
            ("--profile", "fast-review", "--role", "reviewer"),
            ("--profile", "fast-review", "--effort", "medium"),
            (),
        ):
            with self.subTest(selector=selector):
                self.assertEqual(self.cli(*common, *selector, exit_code=2)["error"]["code"], "INVALID_ARGUMENTS")
        spec = self.root / "tasks.json"
        spec.write_text(json.dumps([{"project": "example", "profile": "fast-review",
                                     "instruction_file": "review.md", "include": ["app.py"]}]), encoding="utf-8")
        self.assertEqual(
            self.cli("prepare", "--repo", repo, "--base", "HEAD", "--tasks-file", spec,
                     "--profile", "fast-review", "--output-workspace", exit_code=2)["error"]["code"],
            "INVALID_ARGUMENTS",
        )
        base_spec = {"project": "example", "instruction_file": "review.md", "include": ["app.py"]}
        for invalid in (
            {"profile": "fast-review", "role": "reviewer"},
            {"profile": "fast-review", "effort": "high"},
            {"profile": "fast-review", "model": "gpt-6.2-astra"},
            {"profile": None},
            {"model": None},
            {"effort": "high"},
            {},
        ):
            with self.subTest(invalid=invalid):
                spec.write_text(json.dumps([{**base_spec, **invalid}]), encoding="utf-8")
                self.assertEqual(
                    self.cli("prepare", "--repo", repo, "--base", "HEAD", "--tasks-file", spec,
                             "--output-workspace", exit_code=2)["error"]["code"],
                    "INVALID_INPUT",
                )
        unknown = self.cli(*common, "--profile", "missing", exit_code=2, json_errors=False)
        self.assertEqual(unknown, "Unknown profile: missing.\n")
        missing_catalog = self.root / "missing.json"
        for extra in (("--profiles-file", str(missing_catalog)), ("--profiles-file", "relative.json")):
            with self.subTest(extra=extra):
                self.assertEqual(
                    self.cli(
                        *common, "--profile", "fast-review", global_options=extra, exit_code=2,
                    )["error"]["code"],
                    "INVALID_INPUT",
                )
        os.chmod(self.root / "profiles.json", 0o644)
        self.assertEqual(
            self.cli(*common, "--profile", "fast-review", exit_code=2)["error"]["code"], "INVALID_INPUT",
        )
        os.chmod(self.root / "profiles.json", 0o600)
        self.assertFalse(self.database.exists())

    @unittest.skipUnless(os.name == "posix", "POSIX profile and workspace permissions")
    def test_prepare_batch_resolves_profiles_once_and_freezes_tuple(self):
        repo = _init_tiny_repo(self.root)
        request = self.root / "review.md"
        request.write_text("Review.", encoding="utf-8")
        profiles_path = self.write_profiles({
            "fast-review": {"role": "reviewer", "model": "custom-model-v2", "effort": "medium"},
            "other-review": {"role": "analyst", "model": "custom-model-v3", "effort": "high"},
        })
        spec = self.root / "tasks.json"
        spec.write_text(json.dumps([
            {"project": "example", "profile": "fast-review", "instruction_file": "review.md", "include": ["app.py"]},
            {"project": "example", "profile": "design-checker", "instruction_file": "review.md", "include": ["app.py"]},
            {"project": "example", "role": "reviewer", "effort": "medium",
             "instruction_file": "review.md", "include": ["app.py"]},
            {"project": "example", "profile": "other-review", "instruction_file": "review.md", "include": ["app.py"]},
        ]), encoding="utf-8")
        with patch("babojubus.profiles.load_catalog", wraps=__import__("babojubus.profiles", fromlist=["load_catalog"]).load_catalog) as load, \
                patch.object(tempfile, "tempdir", str(self.root)):
            workspace = self.cli("prepare", "--repo", repo, "--base", "HEAD", "--head", "HEAD",
                                 "--tasks-file", spec, "--output-workspace")
        self.assertEqual(load.call_count, 1)
        tasks = [json.loads(Path(path).read_text(encoding="utf-8")) for path in workspace["tasks"]]
        self.assertEqual(
            [(task["role"], task["model"], task["effort"], task.get("profile_id")) for task in tasks],
            [
                ("reviewer", "custom-model-v2", "medium", "fast-review"),
                ("design-checker", "gpt-6.3-astra", "high", "design-checker"),
                ("reviewer", "gpt-6.3-astra", "medium", None),
                ("analyst", "custom-model-v3", "high", "other-review"),
            ],
        )
        profiles_path.write_text(json.dumps({
            "version": 1,
            "profiles": {"fast-review": {"role": "reviewer", "model": "changed-model", "effort": "high"}},
        }), encoding="utf-8")
        profiles_path.chmod(0o600)
        self.assertEqual(json.loads(Path(workspace["tasks"][0]).read_text(encoding="utf-8"))["model"], "custom-model-v2")

    def test_prepare_batch_unknown_profile_fails_before_reading_sources(self):
        self.write_profiles({"known": {"role": "reviewer", "model": "custom-model-v2"}})
        spec = self.root / "tasks.json"
        spec.write_text(json.dumps([
            {"project": "example", "profile": "missing", "instruction_file": "review.md", "include": ["app.py"]},
        ]), encoding="utf-8")
        args = ("prepare", "--repo", self.root, "--base", "HEAD", "--tasks-file", spec, "--output-workspace")
        with patch("babojubus.prepare._PinnedSource", side_effect=AssertionError("Read Git source")), \
                patch.object(Path, "read_text", side_effect=AssertionError("Read instruction or attachment")), \
                patch("babojubus.prepare.subprocess.run", side_effect=AssertionError("Ran Git")):
            diagnostic = self.cli(*args, exit_code=2, json_errors=False)
        self.assertEqual(diagnostic, "Unknown profile: missing.\n")

    @unittest.skipUnless(os.name == "posix", "POSIX profile permissions")
    def test_doctor_profiles_is_local_validated_and_redacted(self):
        self.write_config(workers={"dot": {}})
        self.write_profiles({"secret-profile": {"role": "reviewer", "model": "secret-model"}})
        with patch("babojubus.doctor.os.path.lexists", wraps=os.path.lexists):
            report = self.cli("doctor", "--json", "--profiles")
        self.assertEqual(report["profiles"], 1)
        self.assertIn({"code": "PROFILES_VALID", "status": "passed"}, report["checks"])
        self.assertNotIn("secret-profile", str(report))
        self.assertNotIn("secret-model", str(report))

        (self.root / "profiles.json").write_text(json.dumps({
            "version": 1, "profiles": {"secret-profile": {"role": "writer", "model": "secret-model"}},
        }), encoding="utf-8")
        (self.root / "profiles.json").chmod(0o600)
        invalid = self.cli("doctor", "--json", "--profiles", exit_code=1)
        self.assertIn({"code": "PROFILES_INVALID", "status": "failed"}, invalid["checks"])
        self.assertNotIn("secret-profile", str(invalid))
        self.assertNotIn("secret-model", str(invalid))
        (self.root / "profiles.json").unlink()
        missing = self.cli("doctor", "--json", "--profiles")
        self.assertIn({"code": "PROFILES", "status": "skipped"}, missing["checks"])
        self.assertNotIn("profiles", missing)

    @unittest.skipUnless(os.name == "posix", "POSIX manifest verification")
    def test_prepare_profile_manifest_submit_ignores_later_catalog_changes(self):
        repo = _init_tiny_repo(self.root)
        request = self.root / "review.md"
        request.write_text("Review.", encoding="utf-8")
        profiles_path = self.write_profiles({
            "fast-review": {"role": "reviewer", "model": "custom-model-v2", "effort": "medium"},
        })
        with patch.object(tempfile, "tempdir", str(self.root)):
            prepared = self.cli(
                "prepare", "--repo", repo, "--project", "example", "--profile", "fast-review",
                "--instruction-file", request, "--base", "HEAD", "--include", "app.py", "--output-workspace",
            )
        work, task = prepared["work"], Path(prepared["task"])
        self.write_config(workers={"dot": {}})
        common = ("--work", work, "--cli", sys.executable, "--worker", "dot", "--channel", "none")
        receipt = self.cli("manifest", "--batch-id", "profile-batch", *common, "--task", task)
        profiles_path.write_text(json.dumps({
            "version": 1,
            "profiles": {"fast-review": {"role": "reviewer", "model": "changed-model", "effort": "high"}},
        }), encoding="utf-8")
        profiles_path.chmod(0o600)
        submit = ("submit", "profile-batch", *common, "--approved-sha256", receipt["sha256"])
        with patch("babojubus.profiles.load_catalog", side_effect=AssertionError("Read catalog during submit")), \
                patch("babojubus.model_catalog.load_bundled_catalog",
                      side_effect=AssertionError("Read model catalog during submit")):
            dry = self.cli(*submit, "--dry-run")
            self.assertEqual(dry["tasks"][0]["model"], "custom-model-v2")
            self.assertEqual(dry["tasks"][0]["profile_id"], "fast-review")
            self.cli(*submit)
        status = self.cli("status", "profile-batch")
        self.assertEqual(status["tasks"][0]["state"], "queued")

    def test_models_command_lists_catalog_without_config(self):
        with patch("babojubus.__main__._Store", side_effect=AssertionError("Opened queue")):
            report = self.cli("models", "--json")
        self.assertEqual(report["source"]["kind"], "codex-bundled")
        self.assertEqual(report["source"]["version"], "0.178.0")
        self.assertEqual(len(report["models"]), 3)
        self.assertTrue(all(model["visibility"] == "list" for model in report["models"]))
        self.assertIn("gpt-6.2-astra", [model["id"] for model in report["models"]])
        self.assertNotIn("codex-auto-review", [model["id"] for model in report["models"]])
        self.assertIn("supported_efforts", report["models"][0])
        hidden = self.cli("models", "--json", "--include-hidden")
        self.assertEqual(len(hidden["models"]), 4)
        self.assertIn("codex-auto-review", [model["id"] for model in hidden["models"]])
        self.assertFalse(self.config.exists())
        self.assertFalse(self.database.exists())

    @unittest.skipUnless(os.name == "posix", "POSIX profile permissions")
    def test_prepare_direct_model_matrix_legacy_efforts_and_errors(self):
        repo = _init_tiny_repo(self.root)
        request = self.root / "review.md"
        request.write_text("Review.", encoding="utf-8")
        common = ("prepare", "--repo", repo, "--project", "example", "--instruction-file", request,
                  "--base", "HEAD", "--head", "HEAD", "--include", "app.py")
        for selector, expected in (
            (("--model", "gpt-6.2-astra"), ("reviewer", "gpt-6.2-astra", "low", None)),
            (("--model", "gpt-6.2-astra", "--role", "design-checker", "--effort", "max"),
             ("design-checker", "gpt-6.2-astra", "max", None)),
            (("--model", "gpt-6.3-astra", "--effort", "persistent"),
             ("reviewer", "gpt-6.3-astra", "persistent", None)),
            (("--role", "reviewer", "--effort", "low"), ("reviewer", "gpt-6.3-astra", "low", None)),
            (("--role", "reviewer", "--effort", "high"), ("reviewer", "gpt-6.3-astra", "high", None)),
            (("--role", "analyst"), ("analyst", "gpt-6.3-astra", "high", None)),
        ):
            with self.subTest(selector=selector):
                task = self.cli(*common, *selector)
                self.assertEqual(
                    (task["role"], task["model"], task["effort"], task.get("profile_id")), expected,
                )
        for args, message in (
            (("--model", "gpt-5.5", "--effort", "persistent"), "valid efforts: low, medium, high, xhigh"),
            (("--model", "gpt-6.2-astra", "--effort", "HIGH"), "String should match pattern"),
            (("--model", "codex-auto-review"), "hidden in catalog codex-bundled 0.178.0"),
            (("--model", "missing-model"), "Unknown model 'missing-model' in catalog codex-bundled 0.178.0"),
            (("--role", "reviewer", "--effort", "bogus"), "valid efforts: low, medium, high, xhigh, max, ultra, persistent"),
        ):
            with self.subTest(args=args):
                diagnostic = self.cli(*common, *args, exit_code=2, json_errors=False)
                self.assertIn(message, diagnostic)
        for args in (
            ("--effort", "high"),
            ("--model", "gpt-6.2-astra", "--profile", "reviewer"),
            ("--profile", "reviewer", "--model", "gpt-6.2-astra"),
            ("--profile", "reviewer", "--role", "reviewer"),
            ("--profile", "reviewer", "--effort", "high"),
        ):
            with self.subTest(args=args):
                self.assertEqual(
                    self.cli(*common, *args, exit_code=2)["error"]["code"], "INVALID_ARGUMENTS",
                )
        spec = self.root / "tasks.json"
        spec.write_text(json.dumps([{
            "project": "example", "model": "gpt-6.2-astra", "role": "reviewer", "effort": "low",
            "instruction_file": "review.md", "include": ["app.py"],
        }]), encoding="utf-8")
        self.assertEqual(
            self.cli("prepare", "--repo", repo, "--base", "HEAD", "--tasks-file", spec, "--model", "gpt-6.2-astra",
                     "--output-workspace", exit_code=2)["error"]["code"],
            "INVALID_ARGUMENTS",
        )
        self.assertFalse(self.database.exists())
        self.assertFalse(self.config.exists())

    @unittest.skipUnless(os.name == "posix", "POSIX profile permissions")
    def test_prepare_profile_catalog_validation_and_escape_hatches(self):
        repo = _init_tiny_repo(self.root)
        request = self.root / "review.md"
        request.write_text("Review.", encoding="utf-8")
        self.write_profiles({
            "known-ok": {"role": "reviewer", "model": "gpt-6.2-astra", "effort": "max"},
            "known-bad": {"role": "reviewer", "model": "gpt-5.5", "effort": "persistent"},
            "known-legacy": {"role": "reviewer", "model": "gpt-5.5", "effort": "medium"},
            "unknown-custom": {"role": "analyst", "model": "unknown-custom-model", "effort": "future_effort"},
            "hidden-private": {"role": "design-checker", "model": "codex-auto-review", "effort": "max"},
        })
        common = ("prepare", "--repo", repo, "--project", "example", "--instruction-file", request,
                  "--base", "HEAD", "--include", "app.py")
        for profile, expected in (
            ("known-ok", ("reviewer", "gpt-6.2-astra", "max", "known-ok")),
            ("known-legacy", ("reviewer", "gpt-5.5", "medium", "known-legacy")),
            ("unknown-custom", ("analyst", "unknown-custom-model", "future_effort", "unknown-custom")),
            ("hidden-private", ("design-checker", "codex-auto-review", "max", "hidden-private")),
        ):
            with self.subTest(profile=profile):
                task = self.cli(*common, "--profile", profile)
                self.assertEqual(
                    (task["role"], task["model"], task["effort"], task["profile_id"]), expected,
                )
        diagnostic = self.cli(*common, "--profile", "known-bad", exit_code=2, json_errors=False)
        self.assertIn("valid efforts: low, medium, high, xhigh", diagnostic)

    @unittest.skipUnless(os.name == "posix", "POSIX profile and workspace permissions")
    def test_prepare_batch_mixed_model_selectors_and_fails_before_source_reads(self):
        repo = _init_tiny_repo(self.root)
        request = self.root / "review.md"
        request.write_text("Review.", encoding="utf-8")
        self.write_profiles({"custom": {"role": "design-checker", "model": "custom-model-v2", "effort": "medium"}})
        spec = self.root / "tasks.json"
        spec.write_text(json.dumps([
            {"project": "example", "model": "gpt-6.2-astra", "instruction_file": "review.md", "include": ["app.py"]},
            {"project": "example", "profile": "custom", "instruction_file": "review.md", "include": ["app.py"]},
            {"project": "example", "role": "reviewer", "effort": "low",
             "instruction_file": "review.md", "include": ["app.py"]},
        ]), encoding="utf-8")
        with patch.object(tempfile, "tempdir", str(self.root)):
            workspace = self.cli("prepare", "--repo", repo, "--base", "HEAD", "--tasks-file", spec, "--output-workspace")
        tasks = [json.loads(Path(path).read_text(encoding="utf-8")) for path in workspace["tasks"]]
        self.assertEqual(
            [(task["role"], task["model"], task["effort"], task.get("profile_id")) for task in tasks],
            [
                ("reviewer", "gpt-6.2-astra", "low", None),
                ("design-checker", "custom-model-v2", "medium", "custom"),
                ("reviewer", "gpt-6.3-astra", "low", None),
            ],
        )

        invalid_spec = self.root / "invalid-tasks.json"
        invalid_spec.write_text(json.dumps([
            {"project": "example", "model": "gpt-6.2-astra", "instruction_file": "review.md", "include": ["app.py"]},
            {"project": "example", "model": "gpt-5.5", "effort": "persistent",
             "instruction_file": "review.md", "include": ["app.py"]},
        ]), encoding="utf-8")
        catalog = self.test_catalog
        with patch("babojubus.prepare.load_bundled_catalog", return_value=catalog), \
                patch("babojubus.prepare._PinnedSource", side_effect=AssertionError("Read Git source")), \
                patch.object(Path, "read_text", side_effect=AssertionError("Read instruction or attachment")), \
                patch("babojubus.prepare.subprocess.run", side_effect=AssertionError("Ran Git")):
            diagnostic = self.cli(
                "prepare", "--repo", repo, "--base", "HEAD", "--tasks-file", invalid_spec,
                "--output-workspace", exit_code=2, json_errors=False,
            )
        self.assertIn("Unsupported effort 'persistent' for model 'gpt-5.5'", diagnostic)
        self.assertIn("codex-bundled 0.178.0", diagnostic)

    @unittest.skipUnless(os.name == "posix", "POSIX workspace preparation")
    def test_prepare_fails_explicitly_when_bundled_catalog_is_invalid(self):
        repo = _init_tiny_repo(self.root)
        request = self.root / "review.md"
        request.write_text("Review.", encoding="utf-8")
        with patch("babojubus.prepare.load_bundled_catalog",
                   side_effect=ValueError("The bundled Codex model catalog is invalid: Model catalog is empty.")):
            self.assertEqual(
                self.cli("prepare", "--repo", repo, "--project", "example", "--model", "gpt-6.2-astra",
                         "--instruction-file", request, "--base", "HEAD", "--include", "app.py", exit_code=2)[
                    "error"]["code"],
                "INVALID_INPUT",
            )
        with patch("babojubus.__main__.load_bundled_catalog", side_effect=ValueError("Invalid catalog")):
            self.assertEqual(self.cli("models", "--json", exit_code=2)["error"]["code"], "INVALID_INPUT")
