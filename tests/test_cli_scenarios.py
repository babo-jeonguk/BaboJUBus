import io
import json
import os
import sqlite3
import stat
import subprocess
import sys
import tempfile
import unittest
from contextlib import nullcontext, redirect_stderr, redirect_stdout
from pathlib import Path
from unittest.mock import patch

from babojubus.__main__ import main
from tests.test_skill_bundle import _init_tiny_repo


class CliScenarios(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name).resolve()
        self.config = self.root / "config.json"
        self.database = self.root / "state.sqlite3"

    def cli(self, *args, exit_code=0):
        argv = ["babojubus", "--json-errors", "--config", str(self.config), *map(str, args)]
        out, err = io.StringIO(), io.StringIO()
        with patch.object(sys, "argv", argv), redirect_stdout(out), redirect_stderr(err):
            code = 0
            try:
                main()
            except SystemExit as exc:
                code = exc.code
        self.assertEqual(code, exit_code, err.getvalue() + out.getvalue())
        self.assertFalse(out.getvalue() if code == 2 else err.getvalue())
        return json.loads(err.getvalue() if code == 2 else out.getvalue())

    def write_config(self, **fields):
        self.config.write_text(json.dumps(fields))
        self.config.chmod(0o600)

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
            with patch.object(Path, "read_text", return_value=fixture):
                report = self.cli("doctor", "--json", exit_code=0 if ids else 1)
                text = io.StringIO()
                with patch.object(sys, "argv", ["babojubus", "--config", str(self.config), "doctor"]), \
                        redirect_stdout(text), self.assertRaises(SystemExit) if not ids else nullcontext():
                    main()
                self.assertIn("OAuth workers: " + (", ".join(ids) or "none confirmed"), text.getvalue())
                self.assertNotIn("hidden", text.getvalue())
            self.assertEqual(report["oauth_workers"], ids)
            self.assertIn({"code": code, "status": "passed" if ids else "failed"}, report["checks"])
            self.assertNotIn("hidden", str(report))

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
