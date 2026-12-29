import asyncio
import hashlib
import io
import json
import os
import sqlite3
import stat
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from contextlib import chdir, closing, contextmanager, nullcontext, redirect_stderr, redirect_stdout
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, patch

from babojubus.__main__ import dispatch, main
from babojubus.storage._storage import _Store
from babojubus.notify._subscriptions import EventSubscriptions
from babojubus.configuration.settings import MAX_CONFIG_BYTES, Config
from babojubus.dispatch._dispatch_target import standalone_destination
from babojubus.dispatch.dispatcher import Dispatcher
from babojubus.dispatch import _node_credential
from babojubus.notify.doorbell import Doorbell
from babojubus.prepare.manifest import MAX_TASK_BYTES
from babojubus.core._incident_review import format_utc
from babojubus.core._task_outcome import Result
from babojubus.prepare.model_catalog import parse_model_catalog
from babojubus.prepare.prepare import DIFF_ARTIFACT, prepare_task, save_workspace
from babojubus.queue.queue import Queue
from babojubus.core.task_snapshot import Task
from babojubus.hub.worker_mcp import OAuthVerifier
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
        for target in ("babojubus.prepare._task_selection.load_bundled_catalog", "babojubus.__main__.load_bundled_catalog"):
            patcher = patch(target, return_value=self.test_catalog)
            patcher.start()
            self.addCleanup(patcher.stop)

    def cli(self, *args, exit_code=0, json_errors=True, global_options=(), implicit=False):
        config = [] if implicit else ["--config", str(self.config)]
        argv = ["babojubus", *global_options, *config, *map(str, args)]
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

    def write_profiles(self, profiles, *, version=2):
        os.chmod(self.root, 0o700)
        path = self.root / "profiles.json"
        path.write_text(json.dumps({"version": version, "profiles": profiles}), encoding="utf-8")
        path.chmod(0o600)
        return path

    def test_results_commands_find_flag_and_clear_without_echoing_bad_input(self):
        self.write_config(database=str(self.database), workers={"dot": {}})
        submitted = int(time.time()) - 60
        queue = Queue(_Store(str(self.database), clock=lambda: submitted), 1800, clock=lambda: submitted)
        queue.enqueue("suspect", "dot", [Task(
            task_version=2, project="Example", instruction="Review.", model="gpt-6.3-astra", effort="high",
            allowed_paths=["a.txt"], artifacts={"a.txt": "x"},
        )], "none")
        claim, = queue.claim("dot", 1, "suspect")
        answer = Result(outcome="unverified", body="Répondu: distinctive-answer-marker.")
        queue.submit("dot", claim["task_id"], claim["claim_token"], 1, answer)
        window = ("--worker", "dot", "--from", format_utc(submitted), "--until", format_utc(submitted + 1))

        page = self.cli("results", "find", *window)
        self.assertEqual([row["task_id"] for row in page["results"]], ["suspect:1"])
        self.assertNotIn("distinctive-answer-marker", json.dumps(page))
        original = self.cli("status", "suspect")
        review = original["tasks"][0]["review"]
        self.assertEqual((original["review_support"], review), ("available", page["results"][0]["review"]))

        flag = ("--expected-generation", review["generation"], "--expected-epoch", review["epoch"])
        flagged = {**review, "flagged": True, "generation": 1}
        for _attempt in range(2):
            self.assertEqual(
                self.cli("results", "flag", "suspect:1", *flag), {"task_id": "suspect:1", "review": flagged},
            )
        self.assertEqual(
            self.cli("status", "suspect"), {**original, "tasks": [{**original["tasks"][0], "review": flagged}]},
        )
        self.assertEqual(
            self.cli("results", "clear", "suspect:1", *flag, exit_code=2)["error"]["code"], "REVIEW_CONFLICT",
        )
        cleared = self.cli(
            "results", "clear", "suspect:1", "--expected-generation", 1, "--expected-epoch", review["epoch"],
        )
        self.assertEqual(cleared["review"], {**review, "generation": 2})

        marker = "hostile-argument-marker"
        for arguments in (
            ("find", *window, marker), ("find", *window[:-1], marker), ("find", *window, "--limit", marker),
            ("find", *window, "--cursor", marker), ("find", "--worker", marker + " ", *window[2:]),
            ("flag", "suspect:1", "--expected-generation", marker, "--expected-epoch", review["epoch"]),
            ("flag", "suspect:1", "--expected-generation", 2, "--expected-epoch", marker),
            ("clear", marker, "--expected-generation", 2, "--expected-epoch", review["epoch"]),
            ("clear", "suspect:1", *flag, "--" + marker), (marker,),
        ):
            with self.subTest(arguments=arguments):
                message = self.cli("results", *arguments, exit_code=2, json_errors=False)
                self.assertNotIn(marker, message)
        self.assertEqual(self.cli("status", "suspect")["tasks"][0]["review"], cleared["review"])

    def test_diagnostics_are_local_and_redacted(self):
        with patch("babojubus.runtime._Store", side_effect=AssertionError), patch("socket.socket.connect", side_effect=AssertionError):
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
            with patch("babojubus.doctor.Config.load_verified", side_effect=AssertionError):
                report = self.cli("doctor", "--json", exit_code=1)
            self.assertIn({"code": code, "status": "failed"}, report["checks"])
            self.assertEqual(report["workers"], [])
            self.assertEqual(report["oauth_workers"], [])
            path.chmod(0o600 if path == self.config else 0o700)
        with patch("babojubus.doctor.os.geteuid", return_value=os.geteuid() + 1), \
                patch("babojubus.doctor.Config.load_verified", side_effect=AssertionError):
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
            self.config.write_text(fixture, encoding="utf-8")
            with patch("socket.socket.connect", side_effect=AssertionError("Unexpected network operation")), \
                    patch("babojubus.runtime._Store", side_effect=AssertionError("Doctor opened the queue")):
                report = self.cli("doctor", "--json", exit_code=0 if ids else 1)
                text = io.StringIO()
                with patch.object(sys, "argv", ["babojubus", "--config", str(self.config), "doctor"]), \
                        redirect_stdout(text), self.assertRaises(SystemExit) if not ids else nullcontext():
                    main()
                self.assertIn("OAuth workers: " + (", ".join(ids) or "none confirmed"), text.getvalue())
                self.assertIn("Workers: " + ", ".join(report["workers"]), text.getvalue())
                self.assertEqual(text.getvalue().splitlines()[3:],
                                 ["Configured default: (none)"] + [f"{check['status']} {check['code']}" for check in report["checks"]])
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
        worker = {"dot_email": "a@dotmail.com", "owner_email": "Sender@Example.com"}
        mapped = {"sender@example.com": "TEST_PASSWORD"}
        for workers, senders, env, code, exit_code in (
            ({"dot": {}}, mapped, {}, "SMTP", 0),
            ({"dot": worker}, {}, {}, "SMTP_SENDER_MISSING", 1),
            ({"dot": worker}, mapped, {}, "SMTP_PASSWORD_MISSING", 1),
            ({"dot": worker}, mapped, {"TEST_PASSWORD": ""}, "SMTP_PASSWORD_MISSING", 1),
            ({"dot": worker}, mapped, {"TEST_PASSWORD": "secret-sentinel"}, "SMTP_PASSWORD_PRESENT", 0),
        ):
            with self.subTest(code=code, supplied=tuple(env)):
                self.write_config(workers=workers, smtp={"host": "example.com", "password_env_by_sender": senders})
                with patch.dict(os.environ, env, clear=True):
                    report = self.cli("doctor", "--json", exit_code=exit_code)
                self.assertIn(code, [check["code"] for check in report["checks"]])
                for secret in ("secret-sentinel", "Sender@Example.com", "example.com", "TEST_PASSWORD"):
                    self.assertNotIn(secret, str(report))
        self.assertFalse(self.database.exists())

    def test_dispatch_errors_and_legacy_task_rejection(self):
        self.write_config(workers={"dot": {}})
        task = self.root / "task.json"
        legacy = dict(role="reviewer", project="demo", instruction="Review",
                      allowed_paths=["a"], artifacts={"a": "example"})
        task.write_text(json.dumps(legacy))
        args = ("dispatch", "batch", "--task", task, "--channel", "none", "--worker")
        legacy_result = self.cli(*args, "dot", exit_code=2, json_errors=False)
        self.assertEqual(legacy_result, "Legacy task format; prepare and approve a new v2 task.\n")
        v2 = {
            "task_version": 2, "project": "demo", "instruction": "Review", "model": "m",
            "effort": "high", "allowed_paths": ["a"], "artifacts": {"a": "example"},
        }
        task.write_text(json.dumps(v2))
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

        with patch("babojubus.runtime._Store", side_effect=sqlite3.Error("hidden")):
            self.assertEqual(self.cli("status", "b", exit_code=2)["error"]["code"], "DATABASE_ERROR")
        args = ("prepare", "--repo", self.root, "--project", "demo", "--model", "gpt-6.2-astra",
                "--instruction-file", self.root / "missing", "--base", "HEAD", "--include=a")
        self.assertEqual(self.cli(*args, exit_code=2)["error"]["code"], "IO_ERROR")
        with patch("babojubus.prepare.bounded_capture.run", side_effect=subprocess.TimeoutExpired("git", 30)):
            self.assertEqual(self.cli(*args, "--instruction-file", self.config, exit_code=2)["error"]["code"], "GIT_TIMEOUT")

    def test_cli_rejects_legacy_and_unknown_storage_without_mutation(self):
        self.write_config(workers={"dot": {}})
        with sqlite3.connect(self.database) as db:
            db.execute("CREATE TABLE batches (id TEXT PRIMARY KEY, submission_hash TEXT, created_at INTEGER)")
        before = self.database.read_bytes()
        self.assertEqual(self.cli("status", "missing", exit_code=2)["error"]["code"], "INVALID_INPUT")
        self.assertEqual(self.database.read_bytes(), before)

    @unittest.skipUnless(os.name == "posix", "POSIX permissions")
    def test_prepare_isolated_then_validate_and_reject_tampering(self):
        repo = _init_tiny_repo(self.root, commits=2)
        request = self.root / "request"
        request.write_text("변경사항 리뷰", encoding="utf-8")
        args = ("prepare", "--repo", repo, "--project", "example", "--model", "gpt-6.2-astra",
                "--instruction-file", request, "--base", "HEAD~1", "--include=app.py")
        expected = self.cli(*args)
        self.assertEqual((expected["task_version"], expected["model"], expected["effort"]), (2, "gpt-6.2-astra", "low"))
        self.assertNotIn("role", expected)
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
        manifest = json.loads(Path(receipt["manifest"]).read_text())
        self.assertEqual(manifest["version"], 3)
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
            "project": "shared", "model": "gpt-6.2-astra", "instruction_file": "first.md",
            "include": [odd, "shared.py"], "artifacts": [{"path": "notes/local.txt", "file": "note.txt"}],
        }
        second = {
            "project": "other", "model": "gpt-6.3-astra", "effort": "medium",
            "instruction_file": "second.md", "include": ["shared.py", "other.py"],
        }
        spec_path.write_text(json.dumps([first, second, {**second, "include": ["other.py"]}] * 2), encoding="utf-8")
        from babojubus.prepare import bounded_capture

        original_run = bounded_capture.run
        ref_lookups = []

        def move_ref_after_pin(command, **kwargs):
            result = original_run(command, **kwargs)
            if "--verify" in command:
                ref_lookups.append(command[-1])
                if command[-1] == "HEAD^{commit}":
                    subprocess.run(
                        ["git", "-C", str(repo), "update-ref", "HEAD", base],
                        env=_isolated_git_env(), check=True,
                    )
            return result

        args = ("prepare", "--repo", repo, "--base", "HEAD~1", "--tasks-file", spec_path, "--output-workspace")
        with patch("babojubus.prepare.bounded_capture.run", side_effect=move_ref_after_pin), \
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
            self.assertEqual(task.task_version, 2)
            self.assertTrue(task.artifacts[DIFF_ARTIFACT].startswith(f"Base commit {base}\nHead commit {head}\n"))
        self.assertEqual(tasks[0].artifacts["notes/local.txt"], "Local attachment")
        self.assertEqual([task.instruction for task in tasks], ["First review.", "Second review.", "Second review."] * 2)
        self.assertEqual((tasks[0].model, tasks[0].effort), ("gpt-6.2-astra", "low"))
        self.assertEqual((tasks[1].model, tasks[1].effort), ("gpt-6.3-astra", "medium"))
        self.assertFalse(hasattr(tasks[0], "role"))
        self.assertFalse(self.database.exists())
        self.assertFalse(self.config.exists())

    @unittest.skipUnless(os.name == "posix", "POSIX permissions")
    def test_prepare_at_pins_one_commit_without_base_head_and_batch_support(self):
        self.write_config(workers={"dot": {}})
        repo = _init_tiny_repo(self.root, commits=2)
        head = subprocess.check_output(
            ["git", "-C", str(repo), "rev-parse", "HEAD"], env=_isolated_git_env(), text=True,
        ).strip()
        request = self.root / "review.md"
        request.write_text("Design check.", encoding="utf-8")
        from babojubus.prepare import bounded_capture

        lookups = []
        original_run = bounded_capture.run

        def count_refs(command, **kwargs):
            if "--verify" in command:
                lookups.append(command[-1])
            return original_run(command, **kwargs)

        with patch("babojubus.prepare.bounded_capture.run", side_effect=count_refs):
            task = self.cli(
                "prepare", "--repo", repo, "--project", "example", "--profile", "design-checker",
                "--instruction-file", request, "--at", "HEAD", "--include", "app.py",
            )
        self.assertEqual(lookups, ["HEAD^{commit}"])
        self.assertEqual(task["artifacts"][DIFF_ARTIFACT], f"Base commit {head}\nHead commit {head}\n")
        self.assertEqual((task["model"], task["effort"], task["profile_id"]), ("gpt-6.3-astra", "high", "design-checker"))
        self.assertEqual(task["task_version"], 2)

        spec = self.root / "tasks.json"
        spec.write_text(json.dumps([{
            "project": "example", "model": "gpt-6.2-astra", "instruction_file": "review.md", "include": ["app.py"],
        }]), encoding="utf-8")
        with patch.object(tempfile, "tempdir", str(self.root)):
            workspace = self.cli("prepare", "--repo", repo, "--at", head, "--tasks-file", spec, "--output-workspace")
        batch_task = json.loads(Path(workspace["tasks"][0]).read_text())
        self.assertEqual(batch_task["artifacts"][DIFF_ARTIFACT], f"Base commit {head}\nHead commit {head}\n")

        common = ("prepare", "--repo", repo, "--project", "example", "--model", "gpt-6.2-astra",
                  "--instruction-file", request, "--include", "app.py")
        for extra, expected in (
            (("--at", "HEAD", "--base", "HEAD"), "--at cannot be combined with --base or --head."),
            (("--at", "HEAD", "--head", "HEAD"), "--at cannot be combined with --base or --head."),
            (("--head", "HEAD"), "--head requires --base."),
            ((), "Choose --at REF or --base REF."),
        ):
            with self.subTest(extra=extra):
                self.assertTrue(
                    self.cli(*common, *extra, exit_code=2, json_errors=False).endswith(expected + "\n"),
                )
                self.assertEqual(self.cli(*common, *extra, exit_code=2)["error"]["code"], "INVALID_ARGUMENTS")
        missing = self.cli(*common, "--at", "missing-ref", exit_code=2)["error"]["code"]
        self.assertEqual(missing, "INVALID_INPUT")

        empty_repo = self.root / "unborn"
        empty_repo.mkdir()
        subprocess.run(["git", "init", "-q"], cwd=empty_repo, env=_isolated_git_env(), check=True)
        self.assertEqual(
            self.cli("prepare", "--repo", empty_repo, "--project", "example", "--model", "gpt-6.2-astra",
                     "--instruction-file", request, "--at", "HEAD", "--include", "app.py", exit_code=2)["error"]["code"],
            "INVALID_INPUT",
        )

    @unittest.skipUnless(os.name == "posix", "POSIX workspace writing")
    def test_prepare_entry_points_share_task_bytes_and_ref_selection(self):
        repo = _init_tiny_repo(self.root, commits=2)
        instruction = self.root / "request.md"
        instruction.write_text("변경 리뷰", encoding="utf-8")
        attachment = self.root / "review=notes.md"
        attachment.write_text("검토 메모", encoding="utf-8")
        spec_file = self.root / "spec.json"
        spec = {
            "project": "example", "model": "gpt-6.2-astra", "instruction_file": instruction.name,
            "include": ["app.py"], "artifacts": [{"path": "notes.md", "file": attachment.name}],
        }
        spec_file.write_text(json.dumps([spec]), encoding="utf-8")
        common = ("prepare", "--repo", repo)
        single = (
            "--project", "example", "--model", spec["model"], "--instruction-file", instruction,
            "--include", "app.py", "--artifact", f"notes.md={attachment}",
        )
        for refs, kwargs in (
            (("--base", "HEAD~1"), {"base": "HEAD~1"}),
            (("--at", "HEAD"), {"at": "HEAD"}),
        ):
            with self.subTest(refs=refs), patch.object(tempfile, "tempdir", str(self.root)):
                task = prepare_task(
                    repo, "example", instruction, ["app.py"], model=spec["model"],
                    attachments=[f"notes.md={attachment}"], **kwargs,
                )
                stdout_task = self.cli(*common, *refs, *single)
                single_work = self.cli(*common, *refs, *single, "--output-workspace")
                batch_work = self.cli(*common, *refs, "--tasks-file", spec_file, "--output-workspace")
                expected = (task.model_dump_json(indent=2) + "\n").encode("utf-8")
                self.assertEqual(stdout_task, json.loads(expected))
                self.assertEqual(Path(single_work["task"]).read_bytes(), expected)
                self.assertEqual(Path(batch_work["tasks"][0]).read_bytes(), expected)
                self.assertEqual(task.effort, "low")
                self.assertEqual(task.artifacts["notes.md"], "검토 메모")
                diff = task.artifacts[DIFF_ARTIFACT]
                if "at" in kwargs:
                    self.assertEqual(diff.splitlines()[0].split()[-1], diff.splitlines()[1].split()[-1])
                else:
                    self.assertIn("diff --git a/app.py b/app.py", diff)

    @unittest.skipUnless(os.name == "posix", "POSIX workspace writing")
    def test_prepare_adapter_errors_precede_reads_and_workspace_creation(self):
        repo = self.root / "missing-repo"
        spec_file = self.root / "spec.json"
        spec_file.write_text("[{", encoding="utf-8")
        common = ("prepare", "--repo", repo)
        batch = ("--tasks-file", spec_file, "--output-workspace")
        with patch.object(tempfile, "tempdir", str(self.root)):
            selector = self.cli(*common, "--effort", "high", "--at", "HEAD", "--head", "HEAD",
                                exit_code=2, json_errors=False)
            self.assertTrue(selector.endswith("--effort requires --model NAME.\n"))
            ref = self.cli(*common, *batch, "--at", "HEAD", "--head", "HEAD", exit_code=2, json_errors=False)
            self.assertTrue(ref.endswith("--at cannot be combined with --base or --head.\n"))
            self.assertEqual(self.cli(*common, *batch, "--at", "HEAD", exit_code=2)["error"]["code"], "INVALID_INPUT")
            spec = {
                "project": "example", "model": "gpt-6.2-astra", "instruction_file": "missing.md",
                "include": ["../outside"], "effort": None,
            }
            spec_file.write_text(json.dumps([spec]), encoding="utf-8")
            self.assertIn("effort must not be null", self.cli(
                *common, *batch, "--at", "HEAD", exit_code=2, json_errors=False,
            ))
            spec.pop("effort")
            spec_file.write_text(json.dumps([spec]), encoding="utf-8")
            self.assertIn("normalized project-relative file paths", self.cli(
                *common, *batch, "--at", "HEAD", exit_code=2, json_errors=False,
            ))
        self.assertEqual(list(self.root.glob("babojubus-*")), [])

    @unittest.skipUnless(os.name == "posix", "POSIX workspace writing")
    def test_prepare_batch_rejects_invalid_inputs_before_publication(self):
        repo = _init_tiny_repo(self.root)
        spec_path = self.root / "tasks.json"
        (self.root / "review.md").write_text("Review.", encoding="utf-8")
        spec = {"project": "example", "model": "gpt-6.2-astra", "instruction_file": "review.md", "include": ["app.py"]}
        args = ("prepare", "--repo", repo, "--base", "HEAD", "--tasks-file", spec_path)
        with patch.object(tempfile, "tempdir", str(self.root)):
            self.assertEqual(self.cli(*args, exit_code=2)["error"]["code"], "INVALID_ARGUMENTS")
            for extra in (("--effort", "high"), ("--include", "app.py"), ("--artifact", "note=review.md"),
                          ("--profile", "reviewer"), ("--model", "gpt-6.2-astra")):
                self.assertEqual(self.cli(*args, "--output-workspace", *extra, exit_code=2)["error"]["code"],
                                 "INVALID_ARGUMENTS")
            for specs in (
                [], [spec] * 7, [spec, {**spec, "head": "HEAD"}],
                [spec, {**spec, "include": ["absent"]}],
                [spec, {**spec, "role": "reviewer"}],
                [spec, {**spec, "profile_id": "reviewer"}],
                [spec, {**spec, "profile": "reviewer", "model": "gpt-6.2-astra"}],
            ):
                spec_path.write_text(json.dumps(specs), encoding="utf-8")
                self.assertEqual(self.cli(*args, "--output-workspace", exit_code=2)["error"]["code"], "INVALID_INPUT")
                self.assertEqual(list(self.root.glob("babojubus-*")), [])
            spec_path.write_text(json.dumps([spec]), encoding="utf-8")
            result = self.cli(*args, "--output-workspace")
            spec_path.write_text(json.dumps([spec] * 6), encoding="utf-8")
            six = self.cli(*args, "--output-workspace")
        self.assertEqual(result["tasks"], [str(Path(result["work"]) / "task-1.json")])
        self.assertEqual(six["tasks"], [str(Path(six["work"]) / f"task-{i}.json") for i in range(1, 7)])
        self.assertFalse(self.database.exists())

    @unittest.skipUnless(os.name == "posix", "POSIX workspace preparation")
    def test_prepare_batch_rejects_ambiguous_or_invalid_spec_json_before_reading_sources(self):
        spec_path = self.root / "tasks.json"
        prefix = '[{"project":"example","model":"gpt-6.2-astra","instruction_file":"review.md","include":["app.py"],'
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
                        patch("babojubus.prepare.bounded_capture.run", side_effect=AssertionError("Ran Git")), \
                        patch("babojubus.prepare.private_workspace.tempfile.mkdtemp", side_effect=AssertionError("Created workspace")):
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
            '{"task_version":2,"project":"Example","project":"Other","instruction":"Review.","model":"m",'
            '"effort":"high","allowed_paths":["a"],"artifacts":{"a":"text"}}',
            encoding="utf-8",
        )
        result = self.cli(
            "dispatch", "batch", "--worker", "dot", "--channel", "none", "--task", task,
            exit_code=2, json_errors=False,
        )
        self.assertEqual(result, "Task JSON contains duplicate JSON key: project\n")

    def test_prepare_workspace_rejects_unsupported_platform_after_argument_checks(self):
        batch = ("--tasks-file", self.root / "tasks.json")
        single = ("--project", "example", "--model", "gpt-6.2-astra", "--instruction-file", self.root / "review.md",
                  "--include", "app.py")
        prepare = ("prepare", "--repo", self.root, "--base", "HEAD")
        with patch("babojubus.prepare.prepare.POSIX", False), \
                patch.object(Path, "read_bytes", side_effect=AssertionError("Read a spec or instruction")), \
                patch.object(Path, "read_text", side_effect=AssertionError("Read an attachment")), \
                patch("babojubus.prepare.bounded_capture.run", side_effect=AssertionError("Ran Git")), \
                patch("babojubus.prepare.private_workspace.tempfile.mkdtemp", side_effect=AssertionError("Created workspace")):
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
        spec = {"project": "example", "model": "gpt-6.2-astra", "instruction_file": "review.md", "include": ["app.py"]}
        attachments = [{"path": f"notes/{index}.txt", "file": "note.txt"} for index in range(99)]
        args = ("prepare", "--repo", repo, "--base", "HEAD", "--tasks-file", spec_path, "--output-workspace")
        spec_path.write_text(json.dumps([spec, {**spec, "artifacts": attachments}]), encoding="utf-8")
        read_bytes = Path.read_bytes

        def read_spec_only(path):
            self.assertEqual(path, spec_path)
            return read_bytes(path)

        with patch.object(Path, "read_bytes", read_spec_only), \
                patch.object(Path, "read_text", side_effect=AssertionError("Read an attachment")), \
                patch("babojubus.prepare.bounded_capture.run", side_effect=AssertionError("Ran Git")), \
                patch("babojubus.prepare.private_workspace.tempfile.mkdtemp", side_effect=AssertionError("Created workspace")):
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
        spec = {"project": "example", "model": "gpt-6.2-astra", "instruction_file": "review.md", "include": ["app.py"]}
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
        with patch("babojubus.prepare.private_workspace.tempfile.mkdtemp", side_effect=AssertionError("Created workspace")):
            self.assertEqual(self.cli(*batch, exit_code=2)["error"]["code"], "INVALID_INPUT")
            self.assertIn("Task 2 exceeds the 2 MiB limit", self.cli(*batch, exit_code=2, json_errors=False))
        single = self.cli(*prepare, "--model", "gpt-6.2-astra", "--project", "example", "--include", "app.py",
                          "--instruction-file", self.root / "review.md", "--artifact", f"note.txt={note}")
        self.assertEqual(single["artifacts"]["note.txt"].encode("utf-8"), note.read_bytes())
        self.assertFalse(self.database.exists())

    @unittest.skipUnless(os.name == "posix", "POSIX workspace preparation and manifest verification")
    def test_prepare_indexed_workspace_exact_size_includes_indexed_flag(self):
        repo = _init_tiny_repo(self.root)
        spec_path = self.root / "tasks.json"
        note = self.root / "note.txt"
        (self.root / "review.md").write_text("Review.", encoding="utf-8")
        note.write_bytes(b"")
        spec = {
            "project": "example", "model": "gpt-6.2-astra",
            "instruction_file": "review.md", "include": ["app.py"],
        }
        second = {**spec, "indexed": True, "artifacts": [{"path": "note.txt", "file": note.name}]}
        spec_path.write_text(json.dumps([spec, second]), encoding="utf-8")
        prepare = ("prepare", "--repo", repo, "--base", "HEAD")
        batch = (*prepare, "--tasks-file", spec_path, "--output-workspace")
        with patch.object(tempfile, "tempdir", str(self.root)):
            _, initial = self.cli(*batch)["tasks"]
            needed = MAX_TASK_BYTES - Path(initial).stat().st_size
            note.write_bytes(b"a" * needed)
            workspace = self.cli(*batch)
        second_file = Path(workspace["tasks"][1])
        self.assertEqual(second_file.stat().st_size, MAX_TASK_BYTES)
        self.assertIs(json.loads(second_file.read_bytes())["indexed"], True)
        with note.open("ab") as file:
            file.write(b"a")
        with patch("babojubus.prepare.private_workspace.tempfile.mkdtemp", side_effect=AssertionError("Created workspace")):
            diagnostic = self.cli(*batch, exit_code=2, json_errors=False)
        self.assertIn("Task 2 exceeds the 2 MiB limit", diagnostic)

    @unittest.skipUnless(os.name == "posix", "POSIX workspace writing")
    def test_partial_workspace_write_cleans_created_files(self):
        task = Task(task_version=2, project="example", instruction="Review.", model="m", effort="high",
                    allowed_paths=["a"], artifacts={"a": "text"})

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

        with patch("babojubus.prepare.private_workspace.open", create=True, new=open_with_failed_write):
            with self.assertRaisesRegex(OSError, "write unavailable"):
                save_workspace([task, task], parent=self.root)
        self.assertEqual(list(self.root.iterdir()), [])

    @unittest.skipUnless(os.name == "posix", "POSIX workspace writing")
    def test_workspace_collision_preserves_unowned_file_and_reports_cleanup(self):
        task = Task(task_version=2, project="example", instruction="Review.", model="m", effort="high",
                    allowed_paths=["a"], artifacts={"a": "text"})

        def open_with_collision(path, *args, **kwargs):
            if path.name == "task-2.json":
                path.write_text("Unrelated content", encoding="utf-8")
            return open(path, *args, **kwargs)

        with patch("babojubus.prepare.private_workspace.open", create=True, new=open_with_collision):
            with self.assertRaisesRegex(OSError, "Could not clean up the incomplete prepared workspace") as error:
                save_workspace([task, task], parent=self.root)
        work, = self.root.iterdir()
        self.assertEqual(list(work.iterdir()), [work / "task-2.json"])
        self.assertEqual((work / "task-2.json").read_text(encoding="utf-8"), "Unrelated content")
        self.assertNotIn("Unrelated content", str(error.exception))

    def test_missing_explicit_profile_config_stops_only_when_needed(self):
        repo = _init_tiny_repo(self.root)
        request = self.root / "request.md"
        request.write_text("Review.")
        common = ("prepare", "--repo", repo, "--project", "example", "--instruction-file", request,
                  "--at", "HEAD", "--include", "app.py")
        with patch("babojubus.dispatch.remote.work_call", side_effect=AssertionError):
            self.assertEqual(self.cli(*common, "--profile", "reviewer", exit_code=2)["error"]["code"],
                             "CONFIG_INVALID")
            with patch.dict(os.environ, BABOJUBUS_CONFIG=str(self.config)):
                self.assertEqual(self.cli("profiles", "list", "--json", implicit=True, exit_code=2)
                                 ["error"]["code"], "CONFIG_INVALID")
            self.assertEqual(self.cli(*common, "--model", "gpt-6.2-astra")["model"], "gpt-6.2-astra")
            self.write_profiles({"reviewer": {"model": "local-custom"}})
            self.assertEqual(self.cli(*common, "--profile", "reviewer")["model"], "local-custom")

    @unittest.skipUnless(os.name == "posix", "POSIX profile permissions")
    def test_prepare_selector_matrix_and_profiles(self):
        self.write_config(workers={"dot": {}})
        repo = _init_tiny_repo(self.root)
        request = self.root / "review.md"
        request.write_text("Review.", encoding="utf-8")
        self.write_profiles({
            "fast-review": {"model": "custom-model-v2", "effort": "medium"},
            "paper-compare": {"model": "example-model-v3"},
        })
        common = ("prepare", "--repo", repo, "--project", "example", "--instruction-file", request,
                  "--base", "HEAD", "--head", "HEAD", "--include", "app.py")
        for selector, expected in (
            (("--profile", "fast-review"), ("custom-model-v2", "medium", "fast-review")),
            (("--profile", "paper-compare"), ("example-model-v3", "high", "paper-compare")),
            (("--profile", "reviewer"), ("gpt-6.3-astra", "high", "reviewer")),
            (("--profile", "analyst"), ("gpt-6.3-astra", "high", "analyst")),
            (("--model", "gpt-6.2-astra"), ("gpt-6.2-astra", "low", None)),
            (("--model", "gpt-6.2-astra", "--effort", "max"), ("gpt-6.2-astra", "max", None)),
            (("--model", "gpt-6.3-astra", "--effort", "persistent"), ("gpt-6.3-astra", "persistent", None)),
        ):
            with self.subTest(selector=selector):
                task = self.cli(*common, *selector)
                self.assertEqual(task["task_version"], 2)
                self.assertEqual((task["model"], task["effort"], task.get("profile_id")), expected)
                self.assertNotIn("role", task)
        self.assertFalse(self.database.exists())
        self.assertEqual(json.loads(self.config.read_text()), {"workers": {"dot": {}}})

    @unittest.skipUnless(os.name == "posix", "POSIX profile permissions")
    def test_prepare_selector_conflicts_missing_and_malformed(self):
        self.write_config(workers={"dot": {}})
        repo = _init_tiny_repo(self.root)
        request = self.root / "review.md"
        request.write_text("Review.", encoding="utf-8")
        self.write_profiles({"fast-review": {"model": "custom-model-v2"}})
        common = ("prepare", "--repo", repo, "--project", "example", "--instruction-file", request,
                  "--base", "HEAD", "--include", "app.py")
        for selector, message in (
            (("--profile", "fast-review", "--model", "gpt-6.2-astra"),
             "--profile cannot be combined with --model or --effort."),
            (("--profile", "fast-review", "--effort", "high"),
             "--profile cannot be combined with --model or --effort."),
            (("--effort", "high"), "--effort requires --model NAME."),
            ((), "Choose --profile NAME or --model NAME."),
        ):
            with self.subTest(selector=selector):
                self.assertTrue(
                    self.cli(*common, *selector, exit_code=2, json_errors=False).endswith(message + "\n"),
                )
                self.assertEqual(self.cli(*common, *selector, exit_code=2)["error"]["code"], "INVALID_ARGUMENTS")
        role_rejected = self.cli(*common, "--role", "reviewer", exit_code=2, json_errors=False)
        self.assertIn("unrecognized arguments", role_rejected)
        self.assertEqual(self.cli(*common, "--role", "reviewer", exit_code=2)["error"]["code"], "INVALID_ARGUMENTS")

        for selector in (
            ("--profile", ""), ("--model", ""), ("--model", "bad model"),
            ("--model", "gpt-6.2-astra", "--effort", "HIGH"),
        ):
            with self.subTest(malformed=selector):
                code = self.cli(*common, *selector, exit_code=2)["error"]["code"]
                self.assertEqual(code, "INVALID_INPUT")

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
            {"role": "reviewer", "model": "gpt-6.2-astra"},
            {"profile_id": "reviewer", "model": "gpt-6.2-astra"},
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
        spec.write_text(json.dumps([{**base_spec, "profile": "fast-review",
                                     "role": None}]), encoding="utf-8")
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
                    self.cli(*common, "--profile", "fast-review", global_options=extra, exit_code=2)["error"]["code"],
                    "INVALID_INPUT",
                )
        os.chmod(self.root / "profiles.json", 0o644)
        self.assertEqual(self.cli(*common, "--profile", "fast-review", exit_code=2)["error"]["code"], "INVALID_INPUT")
        os.chmod(self.root / "profiles.json", 0o600)
        self.assertFalse(self.database.exists())

    @unittest.skipUnless(os.name == "posix", "POSIX profile and workspace permissions")
    def test_prepare_batch_resolves_profiles_once_and_freezes_tuple(self):
        self.write_config(workers={"dot": {}})
        repo = _init_tiny_repo(self.root)
        request = self.root / "review.md"
        request.write_text("Review.", encoding="utf-8")
        profiles_path = self.write_profiles({
            "fast-review": {"model": "custom-model-v2", "effort": "medium"},
            "other-review": {"model": "custom-model-v3", "effort": "high"},
        })
        spec = self.root / "tasks.json"
        spec.write_text(json.dumps([
            {"project": "example", "profile": "fast-review", "instruction_file": "review.md", "include": ["app.py"]},
            {"project": "example", "profile": "design-checker", "instruction_file": "review.md", "include": ["app.py"]},
            {"project": "example", "model": "gpt-6.3-astra", "effort": "medium",
             "instruction_file": "review.md", "include": ["app.py"]},
            {"project": "example", "profile": "other-review", "instruction_file": "review.md", "include": ["app.py"]},
        ]), encoding="utf-8")
        with patch("babojubus.dispatch.profiles.load_catalog", wraps=__import__("babojubus.dispatch.profiles", fromlist=["load_catalog"]).load_catalog) as load, \
                patch.object(tempfile, "tempdir", str(self.root)):
            workspace = self.cli("prepare", "--repo", repo, "--base", "HEAD", "--head", "HEAD",
                                 "--tasks-file", spec, "--output-workspace")
        self.assertEqual(load.call_count, 1)
        tasks = [json.loads(Path(path).read_text(encoding="utf-8")) for path in workspace["tasks"]]
        self.assertEqual(
            [(task["task_version"], task["model"], task["effort"], task.get("profile_id")) for task in tasks],
            [
                (2, "custom-model-v2", "medium", "fast-review"),
                (2, "gpt-6.3-astra", "high", "design-checker"),
                (2, "gpt-6.3-astra", "medium", None),
                (2, "custom-model-v3", "high", "other-review"),
            ],
        )
        self.assertTrue(all("role" not in task for task in tasks))
        profiles_path.write_text(json.dumps({
            "version": 2,
            "profiles": {"fast-review": {"model": "changed-model", "effort": "high"}},
        }), encoding="utf-8")
        profiles_path.chmod(0o600)
        self.assertEqual(json.loads(Path(workspace["tasks"][0]).read_text(encoding="utf-8"))["model"], "custom-model-v2")

    @unittest.skipUnless(os.name == "posix", "POSIX private workspace")
    def test_remote_profile_batch_freezes_winners_and_fails_before_workspace(self):
        repo = _init_tiny_repo(self.root)
        self.write_config(mode="remote", remote={
            "origin": "https://hub.example.test", "credential_file": "node.json",
        })
        self.write_profiles({"reviewer": {"model": "local-custom"}})
        (self.root / "review.md").write_text("Review.")
        spec = self.root / "tasks.json"
        common = {"project": "example", "instruction_file": "review.md", "include": ["app.py"]}
        spec.write_text(json.dumps([
            {**common, "profile": name} for name in ("reviewer", "analyst", "design-checker", "analyst", "extra")
        ] + [{**common, "model": "gpt-6.2-astra"}]))
        args = ("prepare", "--repo", repo, "--at", "HEAD", "--tasks-file", spec, "--output-workspace")
        shared = {"model": "shared-custom", "effort": "medium"}
        with patch("babojubus.dispatch._node_credential.bound_destination"), \
                patch("babojubus.dispatch.remote.work_call") as call, \
                patch.object(tempfile, "tempdir", str(self.root)):
            call.return_value = {"version": 2, "profiles": {
                "reviewer": shared, "analyst": shared, "extra": shared,
            }}
            workspace = self.cli(*args)
            call.assert_called_once()
            call.side_effect = ValueError("Hub unavailable")
            with patch("babojubus.__main__.save_workspace", side_effect=AssertionError):
                self.assertEqual(self.cli(*args, exit_code=2)["error"]["code"], "INVALID_INPUT")
            tasks = [json.loads(Path(path).read_text()) for path in workspace["tasks"]]
            self.assertEqual([(t["model"], t["effort"], t.get("profile_id")) for t in tasks], [
                ("local-custom", "high", "reviewer"),
                ("shared-custom", "medium", "analyst"),
                ("gpt-6.3-astra", "high", "design-checker"),
                ("shared-custom", "medium", "analyst"),
                ("shared-custom", "medium", "extra"),
                ("gpt-6.2-astra", "low", None),
            ])
            self.assertTrue(all("source" not in t for t in tasks))

    def test_prepare_mixed_batch_preserves_preflight_error_order(self):
        self.write_config(workers={"dot": {}})
        spec = self.root / "tasks.json"
        common = {"project": "example", "instruction_file": "absent.md", "include": ["app.py"]}
        args = ("prepare", "--repo", self.root, "--at", "HEAD", "--tasks-file", spec, "--output-workspace")
        for profile, paths, error in (
            ("missing", [], "Unknown profile: missing."),
            ("reviewer", [], "Include at least one Git file."),
            ("reviewer", ["app.py"], "Unsupported effort 'unknown'"),
        ):
            with self.subTest(profile=profile, paths=paths):
                spec.write_text(json.dumps([
                    {**common, "profile": profile, "include": paths},
                    {**common, "model": "gpt-6.2-astra", "effort": "unknown"},
                ]))
                with patch("babojubus.prepare.bounded_capture.run", side_effect=AssertionError("Ran Git")):
                    self.assertIn(error, self.cli(*args, exit_code=2, json_errors=False))

    def test_prepare_batch_unknown_profile_fails_before_reading_sources(self):
        self.write_config(workers={"dot": {}})
        self.write_profiles({"known": {"model": "custom-model-v2"}})
        spec = self.root / "tasks.json"
        spec.write_text(json.dumps([
            {"project": "example", "profile": "missing", "instruction_file": "review.md", "include": ["app.py"]},
        ]), encoding="utf-8")
        args = ("prepare", "--repo", self.root, "--base", "HEAD", "--tasks-file", spec, "--output-workspace")
        with patch("babojubus.prepare.prepare._PinnedSource", side_effect=AssertionError("Read Git source")), \
                patch.object(Path, "read_text", side_effect=AssertionError("Read instruction or attachment")), \
                patch("babojubus.prepare.bounded_capture.run", side_effect=AssertionError("Ran Git")):
            diagnostic = self.cli(*args, exit_code=2, json_errors=False)
        self.assertEqual(diagnostic, "Unknown profile: missing.\n")

    @unittest.skipUnless(os.name == "posix", "POSIX profile permissions")
    def test_doctor_profiles_is_local_validated_and_redacted(self):
        self.write_config(workers={"dot": {}})
        self.write_profiles({"secret-profile": {"model": "secret-model"}})
        with patch("babojubus.doctor.os.path.lexists", wraps=os.path.lexists):
            report = self.cli("doctor", "--json", "--profiles")
        self.assertEqual(report["profiles"], 1)
        self.assertIn({"code": "PROFILES_VALID", "status": "passed"}, report["checks"])
        self.assertNotIn("secret-profile", str(report))
        self.assertNotIn("secret-model", str(report))

        (self.root / "profiles.json").write_text(json.dumps({
            "version": 2, "profiles": {"secret-profile": {"model": "secret-model", "role": "writer"}},
        }), encoding="utf-8")
        (self.root / "profiles.json").chmod(0o600)
        invalid = self.cli("doctor", "--json", "--profiles", exit_code=1)
        self.assertIn({"code": "PROFILES_INVALID", "status": "failed"}, invalid["checks"])
        self.assertNotIn("secret-profile", str(invalid))
        self.assertNotIn("secret-model", str(invalid))
        (self.root / "profiles.json").write_text(json.dumps({
            "version": 1, "profiles": {"secret-profile": {"role": "writer", "model": "secret-model"}},
        }), encoding="utf-8")
        (self.root / "profiles.json").chmod(0o600)
        legacy = self.cli("doctor", "--json", "--profiles", exit_code=1)
        self.assertIn({"code": "PROFILES_INVALID", "status": "failed"}, legacy["checks"])
        self.assertNotIn("secret-profile", str(legacy))
        self.assertNotIn("secret-model", str(legacy))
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
            "fast-review": {"model": "custom-model-v2", "effort": "medium"},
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
            "version": 2,
            "profiles": {"fast-review": {"model": "changed-model", "effort": "high"}},
        }), encoding="utf-8")
        profiles_path.chmod(0o600)
        submit = ("submit", "profile-batch", *common, "--approved-sha256", receipt["sha256"])
        with patch("babojubus.dispatch.profiles.load_catalog", side_effect=AssertionError("Read catalog during submit")), \
                patch("babojubus.prepare._task_selection.load_bundled_catalog",
                      side_effect=AssertionError("Read model catalog during submit")), \
                patch("babojubus.__main__.load_bundled_catalog",
                      side_effect=AssertionError("Read model catalog during submit")):
            dry = self.cli(*submit, "--dry-run")
            self.assertEqual(dry["tasks"][0]["model"], "custom-model-v2")
            self.assertEqual(dry["tasks"][0]["effort"], "medium")
            self.assertEqual(dry["tasks"][0]["profile_id"], "fast-review")
            self.assertEqual(dry["tasks"][0]["task_version"], 2)
            self.assertNotIn("role", dry["tasks"][0])
            self.cli(*submit)
        status = self.cli("status", "profile-batch")
        self.assertEqual(status["tasks"][0]["state"], "queued")

    def test_models_command_lists_catalog_without_config(self):
        with patch("babojubus.runtime._Store", side_effect=AssertionError("Opened queue")):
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
        for flags, listed in (((), report), (("--include-hidden",), hidden)):
            text = io.StringIO()
            with patch.object(sys, "argv", ["babojubus", "models", *flags]), redirect_stdout(text):
                main()
            shown = [line.partition("\t")[0] for line in text.getvalue().splitlines() if "\t" in line]
            self.assertEqual(shown, [model["id"] for model in listed["models"]])
        self.assertFalse(self.config.exists())
        self.assertFalse(self.database.exists())

    @unittest.skipUnless(os.name == "posix", "POSIX profile permissions")
    def test_prepare_direct_model_matrix_and_errors(self):
        repo = _init_tiny_repo(self.root)
        request = self.root / "review.md"
        request.write_text("Review.", encoding="utf-8")
        common = ("prepare", "--repo", repo, "--project", "example", "--instruction-file", request,
                  "--base", "HEAD", "--head", "HEAD", "--include", "app.py")
        for selector, expected in (
            (("--model", "gpt-6.2-astra"), ("gpt-6.2-astra", "low", None)),
            (("--model", "gpt-6.2-astra", "--effort", "max"), ("gpt-6.2-astra", "max", None)),
            (("--model", "gpt-6.3-astra", "--effort", "persistent"), ("gpt-6.3-astra", "persistent", None)),
            (("--model", "gpt-6.3-astra"), ("gpt-6.3-astra", "low", None)),
            (("--profile", "reviewer"), ("gpt-6.3-astra", "high", "reviewer")),
        ):
            with self.subTest(selector=selector):
                with patch.dict(os.environ, XDG_CONFIG_HOME=str(self.root)):
                    os.environ.pop("BABOJUBUS_CONFIG", None)
                    task = self.cli(*common, *selector, implicit=True)
                self.assertEqual(
                    (task["model"], task["effort"], task.get("profile_id")), expected,
                )
                self.assertNotIn("role", task)
        for args, message in (
            (("--model", "gpt-5.5", "--effort", "persistent"), "valid efforts: low, medium, high, xhigh"),
            (("--model", "gpt-6.2-astra", "--effort", "HIGH"), "String should match pattern"),
            (("--model", "codex-auto-review"), "hidden in catalog codex-bundled 0.178.0"),
            (("--model", "missing-model"), "Unknown model 'missing-model' in catalog codex-bundled 0.178.0"),
        ):
            with self.subTest(args=args):
                diagnostic = self.cli(*common, *args, exit_code=2, json_errors=False)
                self.assertIn(message, diagnostic)
        for args, message in (
            (("--effort", "high"), "--effort requires --model NAME."),
            (("--model", "gpt-6.2-astra", "--profile", "reviewer"),
             "--profile cannot be combined with --model or --effort."),
            (("--profile", "reviewer", "--model", "gpt-6.2-astra"),
             "--profile cannot be combined with --model or --effort."),
            (("--profile", "reviewer", "--effort", "high"),
             "--profile cannot be combined with --model or --effort."),
        ):
            with self.subTest(args=args):
                self.assertTrue(
                    self.cli(*common, *args, exit_code=2, json_errors=False).endswith(message + "\n"),
                )
        spec = self.root / "tasks.json"
        spec.write_text(json.dumps([{
            "project": "example", "model": "gpt-6.2-astra", "effort": "low",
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
            "known-ok": {"model": "gpt-6.2-astra", "effort": "max"},
            "known-bad": {"model": "gpt-5.5", "effort": "persistent"},
            "known-medium": {"model": "gpt-5.5", "effort": "medium"},
            "unknown-custom": {"model": "unknown-custom-model", "effort": "future_effort"},
            "hidden-private": {"model": "codex-auto-review", "effort": "max"},
        })
        common = ("prepare", "--repo", repo, "--project", "example", "--instruction-file", request,
                  "--base", "HEAD", "--include", "app.py")
        for profile, expected in (
            ("known-ok", ("gpt-6.2-astra", "max", "known-ok")),
            ("known-medium", ("gpt-5.5", "medium", "known-medium")),
            ("unknown-custom", ("unknown-custom-model", "future_effort", "unknown-custom")),
            ("hidden-private", ("codex-auto-review", "max", "hidden-private")),
        ):
            with self.subTest(profile=profile):
                task = self.cli(*common, "--profile", profile)
                self.assertEqual((task["model"], task["effort"], task["profile_id"]), expected)
                self.assertNotIn("role", task)
        diagnostic = self.cli(*common, "--profile", "known-bad", exit_code=2, json_errors=False)
        self.assertIn("valid efforts: low, medium, high, xhigh", diagnostic)

    @unittest.skipUnless(os.name == "posix", "POSIX profile permissions")
    def test_prepare_builtin_packaging_errors_and_no_medium_bypass(self):
        self.write_config(workers={"dot": {}})
        repo = _init_tiny_repo(self.root)
        request = self.root / "review.md"
        request.write_text("Review.", encoding="utf-8")
        common = ("prepare", "--repo", repo, "--project", "example", "--instruction-file", request,
                  "--base", "HEAD", "--include", "app.py")
        self.write_profiles({"legacy-medium": {"model": "gpt-5.5", "effort": "medium"}})
        limited_payload = {
            **TEST_CATALOG_PAYLOAD,
            "models": [
                {**TEST_CATALOG_PAYLOAD["models"][0], "supported_efforts": ["low"],
                 "default_effort": "low"},
                *TEST_CATALOG_PAYLOAD["models"][1:],
            ],
        }
        limited = parse_model_catalog(json.dumps(limited_payload).encode("utf-8"))
        with patch("babojubus.prepare._task_selection.load_bundled_catalog", return_value=limited), \
                patch("babojubus.prepare.prepare._PinnedSource", side_effect=AssertionError("Read Git source")), \
                patch.object(Path, "read_bytes", side_effect=AssertionError("Read instruction")):
            diagnostic = self.cli(*common, "--profile", "reviewer", exit_code=2, json_errors=False)
        self.assertIn("packaging error", diagnostic)
        self.assertIn("reviewer", diagnostic)
        missing_payload = {
            **TEST_CATALOG_PAYLOAD,
            "models": [model for model in TEST_CATALOG_PAYLOAD["models"] if model["id"] != "gpt-6.3-astra"],
        }
        missing = parse_model_catalog(json.dumps(missing_payload).encode("utf-8"))
        with patch("babojubus.prepare._task_selection.load_bundled_catalog", return_value=missing), \
                patch("babojubus.prepare.prepare._PinnedSource", side_effect=AssertionError("Read Git source")), \
                patch.object(Path, "read_bytes", side_effect=AssertionError("Read instruction")):
            diagnostic = self.cli(*common, "--profile", "design-checker", exit_code=2, json_errors=False)
        self.assertIn("packaging error", diagnostic)
        self.assertIn("design-checker", diagnostic)

    @unittest.skipUnless(os.name == "posix", "POSIX profile and workspace permissions")
    def test_prepare_batch_mixed_model_selectors_and_fails_before_source_reads(self):
        repo = _init_tiny_repo(self.root)
        request = self.root / "review.md"
        request.write_text("Review.", encoding="utf-8")
        self.write_profiles({"custom": {"model": "custom-model-v2", "effort": "medium"}})
        spec = self.root / "tasks.json"
        spec.write_text(json.dumps([
            {"project": "example", "model": "gpt-6.2-astra", "instruction_file": "review.md", "include": ["app.py"]},
            {"project": "example", "profile": "custom", "instruction_file": "review.md", "include": ["app.py"]},
            {"project": "example", "model": "gpt-6.3-astra", "effort": "low",
             "instruction_file": "review.md", "include": ["app.py"]},
        ]), encoding="utf-8")
        with patch.object(tempfile, "tempdir", str(self.root)):
            workspace = self.cli("prepare", "--repo", repo, "--base", "HEAD", "--tasks-file", spec, "--output-workspace")
        tasks = [json.loads(Path(path).read_text(encoding="utf-8")) for path in workspace["tasks"]]
        self.assertEqual(
            [(task["model"], task["effort"], task.get("profile_id")) for task in tasks],
            [
                ("gpt-6.2-astra", "low", None),
                ("custom-model-v2", "medium", "custom"),
                ("gpt-6.3-astra", "low", None),
            ],
        )

        invalid_spec = self.root / "invalid-tasks.json"
        invalid_spec.write_text(json.dumps([
            {"project": "example", "model": "gpt-6.2-astra", "instruction_file": "review.md", "include": ["app.py"]},
            {"project": "example", "model": "gpt-5.5", "effort": "persistent",
             "instruction_file": "review.md", "include": ["app.py"]},
        ]), encoding="utf-8")
        catalog = self.test_catalog
        with patch("babojubus.prepare._task_selection.load_bundled_catalog", return_value=catalog), \
                patch("babojubus.prepare.prepare._PinnedSource", side_effect=AssertionError("Read Git source")), \
                patch.object(Path, "read_text", side_effect=AssertionError("Read instruction or attachment")), \
                patch("babojubus.prepare.bounded_capture.run", side_effect=AssertionError("Ran Git")):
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
        with patch("babojubus.prepare._task_selection.load_bundled_catalog",
                   side_effect=ValueError("The bundled Codex model catalog is invalid: Model catalog is empty.")):
            self.assertEqual(
                self.cli("prepare", "--repo", repo, "--project", "example", "--model", "gpt-6.2-astra",
                         "--instruction-file", request, "--base", "HEAD", "--include", "app.py", exit_code=2)[
                    "error"]["code"],
                "INVALID_INPUT",
            )
        with patch("babojubus.__main__.load_bundled_catalog", side_effect=ValueError("Invalid catalog")):
            self.assertEqual(self.cli("models", "--json", exit_code=2)["error"]["code"], "INVALID_INPUT")

    def test_rejected_raw_dispatch_has_no_store_side_effects(self):
        self.write_config(workers={"dot": {}})
        legacy = self.root / "legacy.json"
        legacy.write_text(json.dumps({
            "role": "reviewer", "project": "demo", "instruction": "Review",
            "allowed_paths": ["a"], "artifacts": {"a": "example"},
        }), encoding="utf-8")
        args = ("dispatch", "batch", "--worker", "dot", "--channel", "none", "--task", legacy)
        self.assertEqual(
            self.cli(*args, exit_code=2, json_errors=False),
            "Legacy task format; prepare and approve a new v2 task.\n",
        )
        self.assertFalse(self.database.exists())

        self.database.write_bytes(b"existing-store-sentinel")
        self.assertEqual(
            self.cli(*args, exit_code=2, json_errors=False),
            "Legacy task format; prepare and approve a new v2 task.\n",
        )
        self.assertEqual(self.database.read_bytes(), b"existing-store-sentinel")
        self.database.unlink()

        valid = self.root / "valid.json"
        valid.write_text(json.dumps({
            "task_version": 2, "project": "demo", "instruction": "Review",
            "model": "m", "effort": "high", "allowed_paths": ["a"], "artifacts": {"a": "example"},
        }), encoding="utf-8")
        self.assertEqual(
            self.cli(
                "dispatch", "batch", "--worker", "dot", "--channel", "none",
                "--task", valid, "--task", legacy, exit_code=2, json_errors=False,
            ),
            "Legacy task format; prepare and approve a new v2 task.\n",
        )
        self.assertFalse(self.database.exists())

    def test_raw_dispatch_config_and_duplicate_stdin_precedence(self):
        common = ("dispatch", "batch", "--worker", "unknown", "--task", "-", "--task", "-")
        with patch("babojubus.__main__._read_wire_source", side_effect=AssertionError("Read a task")), \
                patch("babojubus.runtime._Store", side_effect=AssertionError("Opened the store")):
            self.assertEqual(self.cli(*common, exit_code=2)["error"]["code"], "CONFIG_INVALID")
            self.write_config(workers={"dot": {}})
            self.assertEqual(self.cli(*common, exit_code=2, json_errors=False), "Read at most one task from stdin.\n")
        self.assertFalse(self.database.exists())

    def write_remote(self, *, enrolled=True, **settings):
        os.chmod(self.root, 0o700)
        self.write_config(mode="remote", remote={
            "origin": "https://hub.example.test", "credential_file": "credential.json", **settings,
        })
        if enrolled:
            _node_credential.persist_credential(
                Config.load(self.config), self.config, origin="https://hub.example.test",
                hub_id="hub_one", node_id="node_one", credential="cred_" + "A" * 43,
                replacing=(self.root / "credential.json").exists(),
            )

    @unittest.skipUnless(os.name == "posix", "POSIX remote credentials")
    def test_worker_is_selected_offline_after_destination_and_before_input(self):
        raw = ("dispatch", "batch", "--task", "-", "--task", "-")
        with patch("babojubus.__main__._read_wire_source", side_effect=AssertionError("Read a task")), \
                patch("babojubus.runtime.select_dispatcher", side_effect=AssertionError("Selected a dispatcher")), \
                patch("babojubus.dispatch.remote.httpx.Client", side_effect=AssertionError("Opened HTTP client")):
            lookup = ("workers", "resolve")
            for command in (raw, lookup):
                self.assertEqual(self.cli(*command, exit_code=2)["error"]["code"], "CONFIG_INVALID")
                self.write_config(workers={})
                self.assertEqual(self.cli(*command, exit_code=2)["error"]["code"], "CONFIG_INVALID")
                self.write_config(workers={"dot": {}, "other": {}})
                self.assertEqual(
                    self.cli(*command, exit_code=2), {"error": {"code": "WORKER_REQUIRED", "retryable": False}},
                )
                self.config.unlink()
            listing = ("workers", "list", "--json")
            self.assertEqual(self.cli(*listing, exit_code=2)["error"]["code"], "CONFIG_INVALID")
            self.write_config(workers={"dot": {}})
            self.assertEqual(self.cli(*lookup), {"worker": "dot", "reason": "sole_registered"})
            # The only registration is a choice, not a configured default.
            self.assertEqual(self.cli(*listing), {
                "workers": [{"worker_id": "dot", "display_name": None, "suspended": False, "is_default": False}],
                "default_worker": None, "default_missing": False,
            })
            self.assertEqual(self.cli(*raw, exit_code=2, json_errors=False), "Read at most one task from stdin.\n")
            # A stale default is reported as it is. The only registered Worker never replaces it.
            for default, workers in (("other", ("dot", "other")), ("ghost", ("dot",))):
                self.write_config(workers={worker: {} for worker in workers}, default_worker=default)
                self.assertEqual(self.cli(*lookup), {"worker": default, "reason": "standalone_default"})
                self.assertEqual(self.cli(*raw, exit_code=2, json_errors=False), "Read at most one task from stdin.\n")

            self.write_config(mode="hub", workers={"dot": {}}, hub={
                "origin": "https://hub.example.test", "key_file": "hub.key",
                "listen": {"mode": "ingress", "trusted_upstream": True},
            })
            for command in (raw, lookup, listing):
                self.assertEqual(self.cli(*command, exit_code=2)["error"]["code"], "HUB_LOCAL_UNAVAILABLE")
            self.write_remote(enrolled=False)
            for command in (raw, lookup, listing):
                self.assertEqual(self.cli(*command, exit_code=2)["error"]["code"], "REMOTE_DISPATCH_UNAVAILABLE")

            # A configured default lets input checks proceed. An invalid explicit ID never falls back to it.
            self.write_remote(default_worker="dot")
            self.assertEqual(self.cli(*lookup), {"worker": "dot", "reason": "remote_default"})
            self.assertEqual(self.cli(*raw, exit_code=2, json_errors=False), "Read at most one task from stdin.\n")
            for invalid in ("", " dot", "a/b"):
                self.assertIn("for IDs", self.cli(*raw, "--worker", invalid, exit_code=2, json_errors=False))
        self.assertFalse(self.database.exists())

    @unittest.skipUnless(os.name == "posix", "POSIX remote credentials")
    def test_worker_list_text_keeps_ids_and_states_apart_from_labels(self):
        def text():
            out = io.StringIO()
            with patch.object(sys, "argv", ["babojubus", "--config", str(self.config), "workers", "list"]), \
                    redirect_stdout(out):
                main()
            return out.getvalue().splitlines()

        self.write_remote(default_worker="work")
        reply = {"workers": [
            {"worker_id": "personal", "display_name": 'שלום "work" [default]', "suspended": False},
            {"worker_id": "work", "display_name": None, "suspended": True},
        ]}
        with patch("babojubus.dispatch.remote.work_call", return_value=reply):
            self.assertEqual(text(), [
                "Configured default: work",
                "personal [registered, not suspended]",
                '  Display name: "שלום \\"work\\" [default]"',
                "work [suspended, unavailable] [default]",
                "  Display name: (none)",
            ])
        self.write_config(workers={"dot": {}}, default_worker="ghost")
        self.assertEqual(text()[:2], [
            "Configured default: ghost (not registered; fix the configuration or pass an explicit ID)",
            "dot [registered, not suspended]",
        ])
        self.write_config(workers={"dot": {}})
        self.assertEqual(text()[0], "Configured default: (none)")

    @unittest.skipUnless(os.name == "posix", "POSIX permissions")
    def test_doctor_reports_only_a_valid_configured_default_offline(self):
        os.chmod(self.root, 0o700)
        with patch("babojubus.runtime._Store", side_effect=AssertionError), \
                patch("socket.socket.connect", side_effect=AssertionError), \
                patch("babojubus.dispatch._node_credential.read_credential", side_effect=AssertionError):
            for settings, expected in (({}, None), ({"default_worker": None}, None), ({"default_worker": "dot"}, "dot")):
                with self.subTest(settings=settings):
                    self.write_remote(enrolled=False, **settings)
                    report = self.cli("doctor", "--json")
                    self.assertIn("remote_default_worker", report)
                    self.assertEqual(report["remote_default_worker"], expected)
                    self.assertEqual((report["workers"], report["oauth_workers"]), ([], []))
            self.config.chmod(0o644)
            self.assertNotIn("remote_default_worker", self.cli("doctor", "--json", exit_code=1))
            self.write_remote(enrolled=False, default_worker="hidden worker")
            invalid = self.cli("doctor", "--json", exit_code=1)
            self.assertNotIn("remote_default_worker", invalid)
            self.assertNotIn("hidden", str(invalid))

            # Doctor must not pass a config that submission commands would refuse to read.
            self.write_remote(enrolled=False, default_worker="dot")
            valid = self.config.read_text(encoding="utf-8")
            for name, text in (
                ("duplicate", valid.replace('"default_worker": "dot"', '"default_worker": "other", "default_worker": "dot"')),
                ("oversize", valid + " " * MAX_CONFIG_BYTES),
            ):
                with self.subTest(config=name):
                    self.assertNotEqual(text, valid)
                    self.config.write_text(text, encoding="utf-8")
                    report = self.cli("doctor", "--json", exit_code=1)
                    self.assertIn({"code": "CONFIG_INVALID", "status": "failed"}, report["checks"])
                    self.assertNotIn("remote_default_worker", report)

            # Standalone mode owns its registry, so doctor can also tell a stale default from a usable one.
            stale = {"code": "DEFAULT_WORKER_NOT_REGISTERED", "status": "failed"}
            for settings, expected in (({}, None), ({"default_worker": "dot"}, "dot"), ({"default_worker": "ghost"}, "ghost")):
                with self.subTest(standalone=settings):
                    self.write_config(workers={"dot": {}}, **settings)
                    report = self.cli("doctor", "--json", exit_code=1 if expected == "ghost" else 0)
                    self.assertNotIn("remote_default_worker", report)
                    self.assertEqual(report["standalone_default_worker"], expected)
                    self.assertEqual(stale in report["checks"], expected == "ghost")
            self.write_config(mode="hub", workers={"dot": {}}, hub={
                "origin": "https://hub.example.test", "key_file": "hub.key",
                "listen": {"mode": "ingress", "trusted_upstream": True},
            })
            self.assertFalse([field for field in self.cli("doctor", "--json") if "default" in field])

    def test_dispatch_accepts_explicit_tasks_after_file_removal(self):
        self.write_config(workers={"dot": {}})
        config = Config.load(self.config)
        store = _Store(config.database)
        queue = Queue(store, config.lease_seconds)
        events = EventSubscriptions(store, clock=time.time)
        dispatcher = Dispatcher(queue, config, doorbell=Doorbell(store, config, clock=time.time, events=events))
        task = Task(task_version=2, project="demo", instruction="Review", model="m", effort="high",
                    allowed_paths=["a"], artifacts={"a": "example"})
        path = self.root / "task.json"
        path.write_text(task.model_dump_json(), encoding="utf-8")
        args = SimpleNamespace(batch_id="batch", worker="dot", channel="none", task=[str(path)])
        stored = asyncio.run(dispatch(args, dispatcher))
        path.unlink()
        self.assertEqual(asyncio.run(dispatch(args, dispatcher, [task])), stored)

    @unittest.skipUnless(os.name == "posix", "POSIX workspace verification")
    def test_prepared_manifest_submission_and_raw_retry_share_stored_batch(self):
        repo = _init_tiny_repo(self.root, commits=2)
        (self.root / "review.md").write_text("검토 요청", encoding="utf-8")
        spec_file = self.root / "tasks.json"
        spec = {"project": "First", "model": "gpt-6.2-astra", "instruction_file": "review.md", "include": ["app.py"]}
        spec_file.write_text(json.dumps([spec, {**spec, "project": "Second"}]), encoding="utf-8")
        self.write_config(workers={"dot": {}, "other": {}})
        with patch.object(tempfile, "tempdir", str(self.root)):
            work = self.cli("prepare", "--repo", repo, "--base", "HEAD~1", "--tasks-file", spec_file, "--output-workspace")
        paths = [Path(path) for path in work["tasks"]]
        self.assertEqual([path.name for path in paths], ["task-1.json", "task-2.json"])
        self.assertEqual(stat.S_IMODE(Path(work["work"]).stat().st_mode), 0o700)
        self.assertEqual([stat.S_IMODE(path.stat().st_mode) for path in paths], [0o600, 0o600])
        paths[0] = paths[0].rename(paths[0].with_name("첫 번째.json"))
        originals = [path.read_bytes() for path in paths]
        self.assertTrue(all(data.endswith(b"\n") for data in originals))
        cli_path = self.root / "cli"
        cli_path.touch(mode=0o700)
        bindings = ("--cli", cli_path, "--work", work["work"], "--worker", "dot", "--channel", "none")
        expected_doc = {
            "version": 3, "cli": str(cli_path), "config": str(self.config), "batch_id": "batch",
            "destination": standalone_destination(str(self.config), Config.load(self.config)).public(),
            "worker": "dot", "channel": "none", "work": str(Path(work["work"]).resolve()),
            "tasks": [{"path": str(path.resolve()), "sha256": hashlib.sha256(data).hexdigest()}
                      for path, data in zip(paths, originals)],
        }
        expected_manifest = (
            json.dumps(expected_doc, ensure_ascii=False, sort_keys=True, indent=2) + "\n"
        ).encode("utf-8")
        approved_sha = hashlib.sha256(expected_manifest).hexdigest()
        manifest = self.cli("manifest", "--batch-id", "batch", *bindings, "--task", paths[0], "--task", paths[1])
        manifest_bytes = Path(manifest["manifest"]).read_bytes()
        self.assertEqual(manifest_bytes, expected_manifest)
        self.assertEqual(manifest["sha256"], approved_sha)
        submit = ("submit", "batch", *bindings, "--approved-sha256", approved_sha)
        payloads = [json.loads(data) for data in originals]
        with patch("babojubus.__main__.Config.load", side_effect=AssertionError("Read config")), \
                patch("babojubus.runtime._Store", side_effect=AssertionError("Opened the store")):
            self.assertEqual(self.cli(*submit, "--dry-run")["tasks"], payloads)

        def canonical(value):
            return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"))

        expected_rows = [(f"batch:{i}", canonical(payload)) for i, payload in enumerate(payloads, start=1)]
        expected_hash = hashlib.sha256(canonical(["dot", payloads, "none"]).encode("utf-8")).hexdigest()
        deliveries = []
        async def fake_deliver(_doorbell, notification_id):
            with closing(sqlite3.connect(self.database)) as db:
                self.assertEqual(db.execute("SELECT id, payload FROM tasks ORDER BY id").fetchall(), expected_rows)
                self.assertEqual(db.execute("SELECT submission_hash FROM batches").fetchall(), [(expected_hash,)])
                self.assertEqual(db.execute("SELECT id, event, channel FROM notifications").fetchall(),
                                 [(notification_id, "batch:batch", "none")])
            deliveries.append(notification_id)
            return {"id": notification_id, "state": "disabled"}

        raw = ("dispatch", "batch", "--worker", "dot", "--channel", "none")
        with patch("babojubus.runtime.Doorbell.deliver", new=fake_deliver):
            receipts = [self.cli(*submit), self.cli(*submit), self.cli(*raw, "--task", paths[0], "--task", paths[1])]
            self.assertEqual(self.cli(*raw, "--task", paths[1], "--task", paths[0], exit_code=2)["error"]["code"],
                             "BATCH_CONFLICT")
        first = receipts[0]
        self.assertEqual(receipts, [first] * 3)
        notification = first["notification"]["id"]
        queue = Queue(str(self.database), lease_seconds=1800)
        tasks = [Task.model_validate_json(data) for data in originals]
        self.assertEqual(queue.enqueue("batch", "dot", tasks, "none"), notification)
        self.assertEqual(deliveries, [notification] * 3)
        self.assertEqual([path.read_bytes() for path in paths], originals)
        self.assertEqual(Path(manifest["manifest"]).read_bytes(), manifest_bytes)

    @unittest.skipUnless(os.name == "posix", "POSIX workspace preparation")
    def test_prepare_bounds_spec_instruction_and_attachment_reads(self):
        repo = _init_tiny_repo(self.root)
        request = self.root / "review.md"
        request.write_text("Review.", encoding="utf-8")
        spec = self.root / "tasks.json"
        spec_bytes = json.dumps([{
            "project": "example", "model": "gpt-6.2-astra",
            "instruction_file": "review.md", "include": ["app.py"],
        }]).encode("utf-8").ljust(2 * 1024 * 1024, b" ")
        spec.write_bytes(spec_bytes)
        batch = ("prepare", "--repo", repo, "--base", "HEAD", "--tasks-file", spec, "--output-workspace")
        with patch.object(tempfile, "tempdir", str(self.root)):
            workspace = self.cli(*batch)
            saved = json.loads(Path(workspace["tasks"][0]).read_bytes())
            self.assertEqual(saved["instruction"], "Review.")
            spec.write_bytes(spec_bytes + b" ")
            self.assertIn("Task spec file exceeds the allowed size.",
                          self.cli(*batch, exit_code=2, json_errors=False))

        single = ("prepare", "--repo", repo, "--project", "example", "--model", "gpt-6.2-astra",
                  "--instruction-file", request, "--base", "HEAD", "--include", "app.py")
        instruction = "\U0001F50D" * 16_000
        instruction_bytes = instruction.encode("utf-8")
        request.write_bytes(instruction_bytes)
        self.assertEqual(self.cli(*single)["instruction"], instruction)
        for extra in (b"x", b"\xff"):
            with self.subTest(extra=extra):
                request.write_bytes(instruction_bytes + extra)
                self.assertIn("Instruction exceeds the allowed size.",
                              self.cli(*single, exit_code=2, json_errors=False))
        request.write_bytes(b"x" * 16_001)
        self.assertIn("at most 16000 characters", self.cli(*single, exit_code=2, json_errors=False))

        request.write_text("Review.", encoding="utf-8")
        attachment = self.root / "big-note.txt"
        attachment.write_bytes(b"x" * 1000)
        real_open = Path.open
        read_sizes = []

        class Tracking:
            def __init__(self, handle):
                self._handle = handle

            def __enter__(self):
                return self

            def __exit__(self, *exc):
                self._handle.close()

            def read(self, size=-1):
                read_sizes.append(size)
                return self._handle.read(size)

        def tracking_open(path, mode="r", *args, **kwargs):
            handle = real_open(path, mode, *args, **kwargs)
            if path == attachment:
                return Tracking(handle)
            return handle

        with patch.object(Path, "open", tracking_open), \
                patch("babojubus.prepare.prepare.MAX_TASK_BYTES", 200):
            diagnostic = self.cli(
                "prepare", "--repo", repo, "--project", "example", "--model", "gpt-6.2-astra",
                "--instruction-file", request, "--base", "HEAD", "--head", "HEAD",
                "--include", "app.py", "--artifact", f"notes.txt={attachment}",
                exit_code=2, json_errors=False,
            )
        self.assertIn("Task exceeds the 2 MiB serialized limit.", diagnostic)
        self.assertTrue(read_sizes)
        self.assertTrue(all(0 <= size <= 201 for size in read_sizes), read_sizes)

    @unittest.skipUnless(os.name == "posix", "POSIX Git and workspace preparation")
    def test_prepare_shares_git_and_relative_attachment_byte_budget_per_task(self):
        repo = _init_tiny_repo(self.root, commits=2)
        spec_root = self.root / "specs"
        spec_root.mkdir()
        (self.root / "review.md").write_text("From CWD.", encoding="utf-8")
        (spec_root / "review.md").write_text("From spec parent.", encoding="utf-8")
        (self.root / "note.txt").write_text("CWD note.", encoding="utf-8")
        prefix = "검토"
        (spec_root / "note.txt").write_text(prefix, encoding="utf-8")
        attachment = spec_root / "remaining.txt"
        common = ("prepare", "--repo", repo, "--base", "HEAD~1")
        single = (*common, "--project", "example", "--model", "gpt-6.2-astra",
                  "--instruction-file", "review.md", "--include", "app.py")

        with chdir(self.root), patch.object(tempfile, "tempdir", str(self.root)):
            artifacts = self.cli(*single)["artifacts"]
            self.assertEqual(set(artifacts), {"app.py", DIFF_ARTIFACT})
            self.assertIn("diff --git", artifacts[DIFF_ARTIFACT])
            git_bytes = sum(len(value.encode("utf-8")) for value in artifacts.values())
            from_cwd = self.cli(*single, "--artifact", "notes.txt=note.txt")
            self.assertEqual(from_cwd["instruction"], "From CWD.")
            self.assertEqual(from_cwd["artifacts"]["notes.txt"], "CWD note.")

            content = "x" * (512 * 1024)
            attachment.write_text(content, encoding="utf-8")
            spec = {
                "project": "example", "model": "gpt-6.2-astra", "instruction_file": "review.md",
                "include": ["app.py"], "artifacts": [
                    {"path": "notes.txt", "file": "note.txt"},
                    {"path": "extra.txt", "file": "remaining.txt"},
                ],
            }
            spec_file = spec_root / "tasks.json"
            spec_file.write_text(json.dumps([spec, spec]), encoding="utf-8")
            batch = (*common, "--tasks-file", spec_file.relative_to(self.root), "--output-workspace")
            workspace = self.cli(*batch)
            self.assertEqual(len(workspace["tasks"]), 2)
            for path in workspace["tasks"]:
                task = json.loads(Path(path).read_bytes())
                self.assertEqual(task["instruction"], "From spec parent.")
                self.assertIs(task["indexed"], True)
                self.assertEqual(task["artifacts"], {**artifacts, "notes.txt": prefix, "extra.txt": content})

            remaining = 2 * 1024 * 1024 - git_bytes - len(prefix.encode("utf-8"))
            attachment.write_text("x" * (remaining + 1), encoding="utf-8")
            with chdir(spec_root):
                self.assertIn("Task exceeds the 2 MiB serialized limit.", self.cli(
                    *single, "--artifact", "notes.txt=note.txt",
                    "--artifact", "extra.txt=remaining.txt", exit_code=2, json_errors=False,
                ))

    @unittest.skipUnless(os.name == "posix", "POSIX Git and workspace preparation")
    def test_prepare_bounds_git_blob_and_diff_outputs(self):
        from babojubus.prepare import bounded_capture

        repo = _init_tiny_repo(self.root, filenames=("large.py",), commits=1)
        git_env = _isolated_git_env()
        (repo / "large.py").write_text("x" * 4096, encoding="utf-8")
        subprocess.run(["git", "-C", str(repo), "add", "large.py"], env=git_env, check=True)
        subprocess.run(["git", "-C", str(repo), "commit", "-qm", "large"], env=git_env, check=True)
        request = self.root / "review.md"
        request.write_text("Review.", encoding="utf-8")
        calls = []
        original_run = bounded_capture.run

        def record_run(command, **kwargs):
            calls.append((list(command), kwargs.get("max_stdout")))
            return original_run(command, **kwargs)

        with patch("babojubus.prepare.prepare.MAX_TASK_BYTES", 256), \
                patch.object(bounded_capture, "run", side_effect=record_run):
            diagnostic = self.cli(
                "prepare", "--repo", repo, "--project", "example", "--model", "gpt-6.2-astra",
                "--instruction-file", request, "--base", "HEAD", "--head", "HEAD",
                "--include", "large.py", exit_code=2, json_errors=False,
            )
        self.assertIn("Task exceeds the 2 MiB serialized limit.", diagnostic)
        blob_limits = [limit for command, limit in calls if "cat-file" in command]
        self.assertTrue(blob_limits)
        self.assertTrue(all(limit is not None and limit <= 256 for limit in blob_limits), blob_limits)

        subprocess.run(["git", "-C", str(repo), "rm", "-q", "large.py"], env=git_env, check=True)
        subprocess.run(["git", "-C", str(repo), "commit", "-qm", "delete"], env=git_env, check=True)
        calls.clear()
        with patch("babojubus.prepare.prepare.MAX_TASK_BYTES", 256), \
                patch.object(bounded_capture, "run", side_effect=record_run):
            diagnostic = self.cli(
                "prepare", "--repo", repo, "--project", "example", "--model", "gpt-6.2-astra",
                "--instruction-file", request, "--base", "HEAD~1", "--head", "HEAD",
                "--include", "large.py", exit_code=2, json_errors=False,
            )
        self.assertIn("Task exceeds the 2 MiB serialized limit.", diagnostic)
        diff_limits = [limit for command, limit in calls if "--patch-with-raw" in command]
        self.assertTrue(diff_limits)
        self.assertTrue(all(limit is not None and limit < 4096 for limit in diff_limits), diff_limits)


    def test_dispatch_validates_batch_identity_and_source_count_before_store(self):
        self.write_config(workers={"dot": {}})
        missing = [self.root / f"missing-{index}.json" for index in range(7)]
        args = ["dispatch", "batch", "--worker", "dot", "--channel", "none"]
        for path in missing:
            args.extend(("--task", str(path)))
        with patch("babojubus.__main__._read_wire_source", side_effect=AssertionError("Read source")):
            diagnostic = self.cli(*args, exit_code=2, json_errors=False)
        self.assertIn("A batch must contain 1–6 tasks.", diagnostic)
        self.assertFalse(self.database.exists())

        bad_identity = [
            "dispatch", "bad id", "--worker", "dot", "--channel", "none",
            "--task", str(missing[0]),
        ]
        with patch("babojubus.__main__._read_wire_source", side_effect=AssertionError("Read source")):
            diagnostic = self.cli(*bad_identity, exit_code=2, json_errors=False)
        self.assertIn("1–80 letters", diagnostic)
        self.assertFalse(self.database.exists())

    def test_dispatch_caps_wire_bytes_per_source_before_store(self):
        self.write_config(workers={"dot": {}})
        task = self.root / "oversized-task.json"
        task.write_text(json.dumps({
            "task_version": 2, "project": "demo", "instruction": "Review " * 20,
            "model": "m", "effort": "high", "allowed_paths": ["a"], "artifacts": {"a": "example"},
        }), encoding="utf-8")
        with patch("babojubus.__main__.MAX_TASK_BYTES", 32):
            diagnostic = self.cli(
                "dispatch", "batch", "--worker", "dot", "--channel", "none",
                "--task", task, exit_code=2, json_errors=False,
            )
        self.assertIn("Task payload exceeds the allowed size.", diagnostic)
        self.assertFalse(self.database.exists())

    def test_dispatch_loads_sources_lazily_and_checks_raw_byte_boundary(self):
        from babojubus.__main__ import _load_dispatch_batch

        self.write_config(workers={"dot": {}})
        invalid = self.root / "first-invalid.json"
        invalid.write_text("{invalid", encoding="utf-8")
        missing = self.root / "second-missing.json"
        with self.assertRaisesRegex(ValueError, "not valid JSON"):
            _load_dispatch_batch(SimpleNamespace(
                batch_id="batch", task=[str(invalid), str(missing)],
            ))

        task = Task(
            task_version=2, project="Example", instruction="Review é.",
            model="m", effort="high", allowed_paths=["a"], artifacts={"a": "é"},
        )
        data = task.model_dump_json().encode("utf-8")
        exact = self.root / "exact.json"
        exact.write_bytes(data)
        with patch("babojubus.__main__.MAX_TASK_BYTES", len(data)):
            admitted = _load_dispatch_batch(SimpleNamespace(
                batch_id="batch", task=[str(exact)],
            ))
        self.assertEqual(len(admitted.payloads), 1)

        padded = self.root / "padded.json"
        padded.write_bytes(data + b" ")
        with patch("babojubus.__main__.MAX_TASK_BYTES", len(data)):
            with self.assertRaisesRegex(ValueError, "exceeds the allowed size"):
                _load_dispatch_batch(SimpleNamespace(
                    batch_id="batch", task=[str(padded)],
                ))

    def test_bounded_runner_propagates_read_error_and_reader_owns_close(self):
        from babojubus.prepare.bounded_capture import run

        class FakeProcess:
            def __init__(self, stdout, stderr, *, running=True):
                self.stdout = stdout
                self.stderr = stderr
                self._running = running
                self.returncode = None if running else 0
                self.killed = False

            def poll(self):
                return self.returncode

            def kill(self):
                self.killed = True
                self.returncode = -9

            def wait(self, timeout=None):
                if self.returncode is None:
                    raise subprocess.TimeoutExpired("fake", timeout or 0)
                return self.returncode

        class ErrorStream:
            def __init__(self, error):
                self.error = error
                self.close_calls = 0

            def read(self, size):
                raise self.error

            def close(self):
                self.close_calls += 1
                raise OSError("pipe close failed")

        class FiniteStream:
            def __init__(self, chunks):
                self.chunks = list(chunks)
                self.closed = False

            def read(self, size):
                return self.chunks.pop(0) if self.chunks else b""

            def close(self):
                self.closed = True

        stdout = ErrorStream(OSError("pipe read failed"))
        stderr = FiniteStream([b""])
        process = FakeProcess(stdout, stderr, running=True)
        with patch("babojubus.prepare.bounded_capture.subprocess.Popen", return_value=process):
            with self.assertRaisesRegex(OSError, "pipe read failed"):
                run(
                    ["fake"], env={}, timeout=1, max_stdout=100, stdout_message="too big",
                )
        self.assertTrue(process.killed)
        self.assertEqual(stdout.close_calls, 1)
        self.assertTrue(stderr.closed)

    @unittest.skipUnless(os.name == "posix" and hasattr(os, "fork"), "POSIX fork writer test")
    def test_bounded_runner_grandchild_writer_fails_closed_within_bound(self):
        from babojubus.prepare import bounded_capture

        script = (
            "import os, sys, time\n"
            "direct_pid = os.environ['DIRECT_PID_FILE']\n"
            "pid_file = os.environ['GRANDCHILD_PID_FILE']\n"
            "ready = os.environ['READY_FILE']\n"
            "release = os.environ['RELEASE_FILE']\n"
            "armed = os.environ['DIRECT_ARMED_FILE']\n"
            "writer_exit = os.environ['WRITER_EXIT_FILE']\n"
            "mode = os.environ['MODE']\n"
            "open(direct_pid, 'w').write(str(os.getpid()))\n"
            "pid = os.fork()\n"
            "if pid == 0:\n"
            "    tmp = pid_file + '.tmp'\n"
            "    open(tmp, 'w').write(str(os.getpid()))\n"
            "    os.replace(tmp, ready)\n"
            "    expiry = time.monotonic() + 15\n"
            "    while not os.path.exists(release):\n"
            "        if time.monotonic() > expiry:\n"
            "            os._exit(0)\n"
            "        time.sleep(0.005)\n"
            "    open(writer_exit, 'w').write('exited')\n"
            "    os._exit(0)\n"
            "deadline = time.monotonic() + 5\n"
            "while not os.path.exists(ready):\n"
            "    if time.monotonic() > deadline:\n"
            "        os._exit(3)\n"
            "    time.sleep(0.005)\n"
            "open(armed, 'w').write('armed')\n"
            "if mode == 'exit':\n"
            "    open(os.environ['DIRECT_EXIT_FILE'], 'w').write('exited')\n"
            "    sys.stdout.write('partial'); sys.stdout.flush()\n"
            "    os._exit(0)\n"
            "time.sleep(30)\n"
        )
        timeout = 1.0
        for mode in ("exit", "running"):
            with self.subTest(mode=mode):
                directory = Path(tempfile.mkdtemp(dir=self.root))
                direct_pid_file = directory / "direct.pid"
                grandchild_pid_file = directory / "grandchild.pid"
                ready_file = directory / "ready"
                release_file = directory / "release"
                direct_exit_file = directory / "direct-exit"
                direct_armed_file = directory / "direct-armed"
                writer_exit_file = directory / "writer-exit"
                env = {
                    **os.environ,
                    "DIRECT_PID_FILE": str(direct_pid_file),
                    "GRANDCHILD_PID_FILE": str(grandchild_pid_file),
                    "READY_FILE": str(ready_file),
                    "RELEASE_FILE": str(release_file),
                    "DIRECT_EXIT_FILE": str(direct_exit_file),
                    "DIRECT_ARMED_FILE": str(direct_armed_file),
                    "WRITER_EXIT_FILE": str(writer_exit_file),
                    "MODE": mode,
                }
                done = threading.Event()
                outcome = {}
                spawned = []
                real_popen = subprocess.Popen
                startup_watchdog = 5.0

                def wait_for(path, label):
                    while not path.exists():
                        if time.monotonic() > startup_deadline:
                            raise RuntimeError(f"startup watchdog expired waiting for {label}")
                        time.sleep(0.005)

                def recording_popen(command, **kwargs):
                    nonlocal startup_deadline
                    process = real_popen(command, **kwargs)
                    spawned.append(process)
                    startup_deadline = time.monotonic() + startup_watchdog
                    wait_for(ready_file, "grandchild writer readiness")
                    wait_for(direct_armed_file, "direct child readiness")
                    if mode == "exit":
                        wait_for(direct_exit_file, "direct child exit")
                        while process.poll() is None:
                            if time.monotonic() > startup_deadline:
                                raise RuntimeError("startup watchdog expired waiting for direct child exit")
                            time.sleep(0.005)
                    elif process.poll() is not None:
                        raise RuntimeError("direct child exited before the running-mode gate")
                    writer_pid = int(ready_file.read_text(encoding="utf-8"))
                    os.kill(writer_pid, 0)
                    outcome["gate_released_at"] = time.monotonic()
                    return process

                def run_runner():
                    started = time.monotonic()
                    try:
                        outcome["value"] = bounded_capture.run(
                            [sys.executable, "-c", script], env=env, timeout=timeout,
                            max_stdout=1000, stdout_message="stdout limit",
                        )
                    except BaseException as error:
                        outcome["error"] = error
                    outcome["finished_at"] = time.monotonic()
                    outcome["elapsed"] = outcome["finished_at"] - started
                    done.set()

                worker = threading.Thread(target=run_runner, daemon=True)
                direct_pid = grandchild_pid = None
                startup_deadline = 0.0
                try:
                    with patch("babojubus.prepare.bounded_capture.subprocess.Popen", side_effect=recording_popen):
                        worker.start()
                        # Independent watchdog around the gated runner thread.
                        self.assertTrue(done.wait(timeout=8.0), "runner did not return to watchdog")
                    direct_pid = int(direct_pid_file.read_text(encoding="utf-8"))
                    grandchild_pid = int(ready_file.read_text(encoding="utf-8"))
                    self.assertIsInstance(outcome.get("error"), subprocess.TimeoutExpired)
                    self.assertNotIn("value", outcome)
                    self.assertIn("gate_released_at", outcome)
                    cleanup_elapsed = outcome["finished_at"] - outcome["gate_released_at"]
                    self.assertGreaterEqual(cleanup_elapsed, timeout * 0.8)
                    self.assertLess(cleanup_elapsed, timeout + 0.8)
                    self.assertEqual(len(spawned), 1)
                    direct = spawned[0]
                    if mode == "exit":
                        self.assertEqual(direct.returncode, 0)
                        self.assertTrue(direct_exit_file.exists())
                    else:
                        self.assertIsNotNone(direct.returncode)
                        self.assertLess(direct.returncode, 0)
                    with self.assertRaises(ProcessLookupError):
                        os.kill(direct_pid, 0)
                    # The grandchild writer is still alive and has not been released yet.
                    os.kill(grandchild_pid, 0)
                finally:
                    teardown_errors = []
                    try:
                        release_file.write_text("release", encoding="utf-8")
                    except OSError as error:
                        teardown_errors.append(f"cannot release writer: {error}")
                    for process in spawned:
                        try:
                            if process.poll() is None:
                                process.kill()
                            process.wait(timeout=1.0)
                        except (subprocess.TimeoutExpired, OSError) as error:
                            teardown_errors.append(f"direct child cleanup failed: {error}")
                            try:
                                process.kill()
                            except OSError:
                                pass
                    if ready_file.exists():
                        deadline = time.monotonic() + 2.0
                        while not writer_exit_file.exists() and time.monotonic() < deadline:
                            time.sleep(0.01)
                        if not writer_exit_file.exists():
                            teardown_errors.append(
                                "writer did not exit cooperatively after release within 2s"
                            )
                    if teardown_errors:
                        self.fail("; ".join(teardown_errors))

    @unittest.skipUnless(os.name == "posix", "POSIX selector setup path test")
    def test_bounded_runner_selector_setup_failure_cleans_process_and_streams(self):
        from babojubus.prepare import bounded_capture

        real_popen = subprocess.Popen
        env = dict(os.environ)
        for failure in (
            patch.object(bounded_capture.selectors, "DefaultSelector",
                         side_effect=KeyboardInterrupt("selector setup interrupted")),
            patch.object(bounded_capture.os, "set_blocking",
                         side_effect=OSError("set_blocking failed")),
        ):
            with self.subTest(failure=failure):
                spawned = []

                def recording_popen(command, **kwargs):
                    process = real_popen(command, **kwargs)
                    spawned.append(process)
                    return process

                with failure, \
                        patch("babojubus.prepare.bounded_capture.subprocess.Popen", side_effect=recording_popen):
                    started = time.monotonic()
                    with self.assertRaises(BaseException) as caught:
                        bounded_capture.run(
                            [sys.executable, "-c", "import time; time.sleep(5)"], env=env,
                            timeout=2, max_stdout=100, stdout_message="too big",
                        )
                    self.assertLess(time.monotonic() - started, 1.0)
                self.assertIn(str(caught.exception), (
                    "selector setup interrupted", "set_blocking failed",
                ))
                self.assertEqual(len(spawned), 1)
                process = spawned[0]
                self.assertIsNotNone(process.poll())
                self.assertTrue(process.stdout.closed)
                self.assertTrue(process.stderr.closed)

    def test_bounded_runner_reader_start_failure_closes_only_supervisor_streams(self):
        from babojubus.prepare import bounded_capture

        release = threading.Event()

        read_started = threading.Event()

        class BlockingStream:
            def __init__(self):
                self.closed = False

            def read(self, size):
                read_started.set()
                release.wait(timeout=5)
                return b""

            def close(self):
                self.closed = True

        class FakeProcess:
            def __init__(self, stdout, stderr):
                self.stdout = stdout
                self.stderr = stderr
                self.returncode = None
                self.killed = False

            def poll(self):
                return self.returncode

            def kill(self):
                self.killed = True
                self.returncode = -9

            def wait(self, timeout=None):
                if self.returncode is None:
                    raise subprocess.TimeoutExpired("fake", timeout or 0)
                return self.returncode

        stdout = BlockingStream()
        stderr = BlockingStream()
        process = FakeProcess(stdout, stderr)
        real_start = threading.Thread.start
        starts = 0

        def fail_second_start(thread):
            nonlocal starts
            starts += 1
            if starts == 2:
                raise RuntimeError("later reader failed")
            result = real_start(thread)
            self.assertTrue(read_started.wait(timeout=2), "first reader did not claim and read")
            return result

        started = time.monotonic()
        try:
            with patch("babojubus.prepare.bounded_capture.os.name", "nt"), \
                    patch("babojubus.prepare.bounded_capture.subprocess.Popen", return_value=process), \
                    patch("babojubus.prepare.bounded_capture.threading.Thread.start", fail_second_start):
                with self.assertRaisesRegex(RuntimeError, "later reader failed"):
                    bounded_capture.run(
                        ["fake"], env={}, timeout=1, max_stdout=100, stdout_message="too big",
                    )
            self.assertLess(time.monotonic() - started, 1.0)
            self.assertTrue(process.killed)
            self.assertTrue(stderr.closed)
            self.assertFalse(stdout.closed)
            release.set()
            deadline = time.monotonic() + 2.0
            while not stdout.closed and time.monotonic() < deadline:
                time.sleep(0.01)
            self.assertTrue(stdout.closed)
        finally:
            release.set()

    def test_bounded_runner_exact_limits_and_oversize(self):
        from babojubus.prepare import bounded_capture

        env = dict(os.environ)
        backends = (("selector", nullcontext()),) if os.name == "posix" else ()
        backends += (("threads", patch.object(bounded_capture, "_run_bounded_posix", return_value=None)),)
        for name, backend in backends:
            with self.subTest(backend=name), backend:
                def capture(stdout, stderr, max_stdout=64, max_stderr=32):
                    script = f"import os; os.write(1, {stdout!r}); os.write(2, {stderr!r}); raise SystemExit(7)"
                    return bounded_capture.run(
                        [sys.executable, "-c", script], env=env, timeout=5, max_stdout=max_stdout,
                        stdout_message="stdout limit", max_stderr=max_stderr,
                    )

                self.assertEqual(capture(b"x" * 64, b"y" * 32), (7, b"x" * 64, b"y" * 32))
                self.assertEqual(capture(b"", b"", 0, -1), (7, b"", b""))
                with self.assertRaisesRegex(ValueError, "^stdout limit$"):
                    capture(b"x" * 65, b"y" * 32)
                with self.assertRaisesRegex(ValueError, "^stdout limit$"):
                    capture(b"x", b"", 0, 0)
                with self.assertRaisesRegex(ValueError, "^Git output exceeds the allowed size"):
                    capture(b"x" * 64, b"y" * 33)
                with self.assertRaisesRegex(ValueError, "^Git output exceeds the allowed size"):
                    capture(b"", b"y", 0, 0)

    def test_bounded_runner_prioritizes_stdout_when_both_streams_overflow(self):
        self.assertEqual(str(self._competing_capture_failures(ValueError, expire=False)), "stdout limit")

    def test_bounded_runner_prioritizes_timeout_with_both_readers_claimed(self):
        error = self._competing_capture_failures(subprocess.TimeoutExpired, expire=True)
        self.assertEqual((error.cmd, error.timeout), (["fake"], 1))

    def _competing_capture_failures(self, expected, *, expire):
        from babojubus.prepare import bounded_capture

        process = Mock(returncode=None)
        process.poll.side_effect = lambda: process.returncode
        streams = {"stdout": process.stdout, "stderr": process.stderr}
        entered = {key: threading.Event() for key in streams}
        release = threading.Event()
        read_by, closed_by, released_reads = {}, {}, {}
        readers = []
        joined_before_return = []
        clock = SimpleNamespace(now=0.0)

        def read(key, _size):
            read_by[key] = threading.get_ident()
            entered[key].set()
            released_reads[key] = release.wait(timeout=5)
            return b"x" if released_reads[key] else b""

        def close(key):
            closed_by[key] = threading.get_ident()
            if key == "stderr":
                raise OSError("Close failed after stderr overflow")

        def release_readers():
            release.set()
            for reader in readers:
                reader.join(timeout=2)
            joined_before_return.append(all(not reader.is_alive() for reader in readers))

        real_start = threading.Thread.start

        def start(reader):
            real_start(reader)
            readers.append(reader)
            if len(readers) == 2:
                for key, event in entered.items():
                    self.assertTrue(event.wait(timeout=2), f"{key} never entered read")
                if expire:
                    clock.now = 2.0
                else:
                    release_readers()

        def kill():
            process.returncode = -9
            if expire:
                release_readers()

        process.kill.side_effect = kill
        for key, stream in streams.items():
            stream.fileno.side_effect = OSError("No selector fd")
            stream.read.side_effect = lambda size, key=key: read(key, size)
            stream.close.side_effect = lambda key=key: close(key)

        try:
            with patch.object(bounded_capture.subprocess, "Popen", return_value=process), \
                    patch.object(bounded_capture, "time", SimpleNamespace(monotonic=lambda: clock.now)), \
                    patch.object(threading.Thread, "start", start), self.assertRaises(expected) as failure:
                bounded_capture.run(["fake"], env={}, timeout=1, max_stdout=0, max_stderr=0,
                                    stdout_message="stdout limit")
            process.kill.assert_called_once_with()
            self.assertEqual(joined_before_return, [True])
            self.assertEqual(released_reads, dict.fromkeys(streams, True))
            self.assertEqual(set(read_by.values()), {reader.ident for reader in readers})
            self.assertEqual(len(set(read_by.values())), 2)
            self.assertEqual(closed_by, read_by)
            for stream in streams.values():
                stream.read.assert_called_once_with(1)
                stream.close.assert_called_once_with()
        finally:
            release.set()
            for reader in readers:
                reader.join(timeout=2)
        return failure.exception

    def test_bounded_runner_claimed_post_native_reader_start_residual_ownership(self):
        from babojubus.prepare import bounded_capture

        release = threading.Event()
        read_started = threading.Event()

        class BlockingStream:
            def __init__(self):
                self.closed = False

            def read(self, size):
                read_started.set()
                release.wait(timeout=5)
                return b""

            def close(self):
                self.closed = True

        class FakeProcess:
            def __init__(self, stdout, stderr):
                self.stdout = stdout
                self.stderr = stderr
                self.returncode = None
                self.killed = False

            def poll(self):
                return self.returncode

            def kill(self):
                self.killed = True
                self.returncode = -9

            def wait(self, timeout=None):
                if self.returncode is None:
                    raise subprocess.TimeoutExpired("fake", timeout or 0)
                return self.returncode

        stdout = BlockingStream()
        stderr = BlockingStream()
        process = FakeProcess(stdout, stderr)
        real_start = threading.Thread.start

        def start_then_interrupt(thread):
            result = real_start(thread)
            self.assertTrue(read_started.wait(timeout=2), "reader did not claim and start reading")
            raise KeyboardInterrupt("post-native-start interruption")

        started = time.monotonic()
        try:
            with patch("babojubus.prepare.bounded_capture.os.name", "nt"), \
                    patch("babojubus.prepare.bounded_capture.subprocess.Popen", return_value=process), \
                    patch("babojubus.prepare.bounded_capture.threading.Thread.start", start_then_interrupt):
                with self.assertRaisesRegex(KeyboardInterrupt, "post-native-start interruption"):
                    bounded_capture.run(
                        ["fake"], env={}, timeout=1, max_stdout=100, stdout_message="too big",
                    )
            self.assertLess(time.monotonic() - started, 1.0)
            self.assertTrue(process.killed)
            self.assertTrue(stderr.closed)
            # Claimed reader owns stdout despite start() raising; supervisor never closes it.
            self.assertFalse(stdout.closed)
            release.set()
            deadline = time.monotonic() + 2.0
            while not stdout.closed and time.monotonic() < deadline:
                time.sleep(0.01)
            self.assertTrue(stdout.closed)
        finally:
            release.set()

    def test_bounded_runner_unclaimed_limbo_handoff_cancelled_before_late_reader(self):
        from babojubus.prepare import bounded_capture

        gate = threading.Event()

        class ObservableStream:
            def __init__(self):
                self.read_calls = 0
                self.closed_by = []

            def read(self, size):
                self.read_calls += 1
                return b""

            def close(self):
                self.closed_by.append(threading.get_ident())

        class FakeProcess:
            def __init__(self, stdout, stderr):
                self.stdout = stdout
                self.stderr = stderr
                self.returncode = None
                self.killed = False

            def poll(self):
                return self.returncode

            def kill(self):
                self.killed = True
                self.returncode = -9

            def wait(self, timeout=None):
                if self.returncode is None:
                    raise subprocess.TimeoutExpired("fake", timeout or 0)
                return self.returncode

        stdout = ObservableStream()
        stderr = ObservableStream()
        process = FakeProcess(stdout, stderr)
        real_start = threading.Thread.start
        late_thread = []

        def limbo_start(thread):
            if not late_thread:
                late_thread.append(thread)
                original_target = thread._target
                original_args = thread._args
                original_kwargs = getattr(thread, "_kwargs", {})

                def delayed_target():
                    gate.wait(timeout=5)
                    return original_target(*original_args, **original_kwargs)

                thread._target = delayed_target
                thread._args = ()
                thread._kwargs = {}
                real_start(thread)
                raise KeyboardInterrupt("limbo launch interrupted before target claim")
            return real_start(thread)

        started = time.monotonic()
        supervisor = threading.get_ident()
        try:
            with patch("babojubus.prepare.bounded_capture.os.name", "nt"), \
                    patch("babojubus.prepare.bounded_capture.subprocess.Popen", return_value=process), \
                    patch("babojubus.prepare.bounded_capture.threading.Thread.start", limbo_start):
                with self.assertRaisesRegex(KeyboardInterrupt, "limbo launch interrupted"):
                    bounded_capture.run(
                        ["fake"], env={}, timeout=1, max_stdout=100, stdout_message="too big",
                    )
            self.assertLess(time.monotonic() - started, 1.0)
            self.assertTrue(process.killed)
            for stream in (stdout, stderr):
                self.assertEqual((stream.read_calls, stream.closed_by), (0, [supervisor]))
            # The native thread was paused before target claim. Cleanup cancels the
            # pending handoffs; when the late reader resumes it must not touch streams.
            gate.set()
            late_thread[0].join(timeout=2)
            self.assertFalse(late_thread[0].is_alive())
            for stream in (stdout, stderr):
                self.assertEqual((stream.read_calls, stream.closed_by), (0, [supervisor]))
        finally:
            gate.set()
            for reader in late_thread:
                reader.join(timeout=2)

    def test_bounded_runner_non_posix_fallback_waits_bounded_without_supervisor_close(self):
        from babojubus.prepare.bounded_capture import run

        never = threading.Event()

        class StuckStream:
            def __init__(self):
                self.closed = False

            def read(self, size):
                never.wait(timeout=5)
                return b""

            def close(self):
                self.closed = True

        class FakeProcess:
            def __init__(self, stdout, stderr):
                self.stdout = stdout
                self.stderr = stderr
                self.returncode = 0

            def poll(self):
                return self.returncode

            def kill(self):
                self.returncode = -9

            def wait(self, timeout=None):
                return self.returncode

        stdout = StuckStream()
        stderr = StuckStream()
        process = FakeProcess(stdout, stderr)
        started = time.monotonic()
        try:
            with patch("babojubus.prepare.bounded_capture.os.name", "nt"), \
                    patch("babojubus.prepare.bounded_capture.subprocess.Popen", return_value=process):
                with self.assertRaises((subprocess.TimeoutExpired, ValueError)):
                    run(
                        ["fake"], env={}, timeout=0.05, max_stdout=100, stdout_message="too big",
                    )
            self.assertLess(time.monotonic() - started, 1.0)
            # Reader threads own stream closure; the supervisor never closes a blocking pipe.
            self.assertFalse(stdout.closed)
            self.assertFalse(stderr.closed)
        finally:
            never.set()


if __name__ == "__main__":
    unittest.main()
