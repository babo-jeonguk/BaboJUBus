"""Exercise the installed setup guides with private synthetic state."""

from contextlib import redirect_stderr, redirect_stdout
from io import StringIO
import json
import os
from pathlib import Path
import re
import shlex
import ssl
import sys
import tempfile
import time
import unittest
from unittest.mock import patch

import httpx

from babojubus.__main__ import main
from babojubus.core import _expiry
from babojubus.configuration.settings import Config
from babojubus.dispatch import _node_credential, _remote_identity, remote
from babojubus.runtime import open_hub_nodes

from tests.test_hub_nodes import _LocalTlsHub, _write_config
from tests.test_setup_skill_bundle import JSON_BLOCK_PATTERN, SH_BLOCK_PATTERN
from tests.test_skill_bundle import REPO_ROOT, _copy_skill


def _guide_command(guide: str, expected: list[str]) -> list[str]:
    for block in SH_BLOCK_PATTERN.findall(guide):
        for line in block.splitlines():
            stripped = line.strip()
            if not stripped.startswith('"$cli"'):
                continue
            tokens = shlex.split(stripped)
            if tokens == expected:
                return tokens[1:]
    raise AssertionError(f"Guide command not found: {expected}")


def _run_guide_command(tokens: list[str], values: dict[str, str], stdin: str = ""):
    args = [values.get(token, token) for token in tokens]
    out, err = StringIO(), StringIO()
    code = 0
    with (
        patch.object(sys, "argv", ["babojubus", *args]),
        patch.object(sys, "stdin", StringIO(stdin)),
        redirect_stdout(out),
        redirect_stderr(err),
    ):
        try:
            main()
        except SystemExit as error:
            code = error.code if isinstance(error.code, int) else (1 if error.code else 0)
    return code, out.getvalue(), err.getvalue()


def _credential_secret(config_path: Path) -> str:
    return _node_credential.read_credential(Config.load(config_path), config_path).credential


def _whoami_status(hub: _LocalTlsHub, secret: str) -> int:
    context = ssl.create_default_context(cafile=str(hub.ca_cert))
    with httpx.Client(verify=context, trust_env=False, follow_redirects=False, timeout=10) as client:
        return client.get(
            hub.origin + "/hub/v1/nodes/whoami",
            headers={"Authorization": f"Bearer {secret}"},
        ).status_code


class SetupModes(unittest.TestCase):
    def install(self, name):
        root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        command = f"npx skills add babo-jeonguk/BaboJUBus --skill {name}"
        self.assertIn(command, (REPO_ROOT / "README.md").read_text(encoding="utf-8").splitlines())
        return _copy_skill(root, name)

    def test_routing_and_approval(self):
        setup = self.install("setup-babojubus")
        hub = self.install("setup-babojubus-hub")
        connection = (setup / "references/connection.md").read_text(encoding="utf-8")
        self.assertIn("npx skills add babo-jeonguk/BaboJUBus --skill " + hub.name, connection)
        self.assertIn("explicit operator approval before activating restored or migrated state",
                      (hub / "SKILL.md").read_text(encoding="utf-8"))
        self.assertEqual((hub / "references/dot-instructions.md").read_bytes(),
                         (REPO_ROOT / "dot-instructions.md").read_bytes())
        for name, path in (("babojubus", "bindings"), ("ask-babo", "troubleshooting")):
            bundle = _copy_skill(Path(self.enterContext(tempfile.TemporaryDirectory())), name)
            guide = (bundle / f"references/{path}.md").read_text(encoding="utf-8")
            self.assertIn("remote status", guide)
            self.assertIn("server_confirmed", guide)

    def test_examples(self):
        remote = self.install("setup-babojubus") / "references/remote.md"
        deploy = self.install("setup-babojubus-hub") / "references/deploy.md"
        example = json.loads(JSON_BLOCK_PATTERN.findall(remote.read_text(encoding="utf-8"))[0])
        self.assertNotIn("default_worker", example["remote"])
        node = Config.model_validate(example)
        guide = deploy.read_text(encoding="utf-8")
        examples = [json.loads(block) for block in JSON_BLOCK_PATTERN.findall(guide)]
        hub, = [example for example in examples if "hub" in example]
        mail, = [example for example in examples if "smtp" in example]
        service = Config.model_validate(hub)
        self.assertEqual(node.remote.origin, service.hub.origin)
        self.assertEqual(service.oauth.resource_url, node.remote.origin + "/mcp")
        self.assertFalse(node.workers)
        example["remote"]["default_worker"] = "personal-dot"
        self.assertEqual(Config.model_validate(example).remote.default_worker, "personal-dot")
        inline = [json.loads(raw) for raw in re.findall(r"`(\{[^`\n]+\})`", guide)]
        ingress, = [value for value in inline if value.get("mode") == "ingress"]
        hub["hub"]["listen"] = ingress
        hub["workers"]["personal-dot"].update(owner_email="owner@example.com", dot_email="test@dotmail.com")
        self.assertTrue(Config.model_validate(hub | mail).smtp)

    def test_documented_cli_syntax(self):
        for name, guides in (("setup-babojubus", ["remote"]),
                             ("setup-babojubus-hub", ["deploy", "operations", "recovery"])):
            bundle = self.install(name)
            for guide in guides:
                text = (bundle / f"references/{guide}.md").read_text(encoding="utf-8")
                commands = [shlex.split(line) for block in SH_BLOCK_PATTERN.findall(text)
                            for line in block.splitlines() if line.startswith('"$cli" --config')]
                self.assertTrue(commands)
                for command in commands:
                    with self.subTest(command=command):
                        # A missing config exercises argument validation without starting services.
                        args = [str(bundle / "missing.json") if a == "$config" else a for a in command[1:]]
                        out, err = StringIO(), StringIO()
                        with (
                            patch.object(sys, "argv", ["babojubus", "--json-errors", *args]),
                            redirect_stdout(out), redirect_stderr(err),
                            self.assertRaises(SystemExit) as exit_info,
                        ):
                            main()
                        if "doctor" in args:
                            self.assertFalse(json.loads(out.getvalue())["ok"])
                        else:
                            self.assertEqual(exit_info.exception.code, 2, err.getvalue())
                            self.assertNotEqual(json.loads(err.getvalue())["error"]["code"], "INVALID_ARGUMENTS")

    @unittest.skipUnless(os.name == "posix", "Hub key protection uses POSIX permissions")
    def test_key_recipe_creates_private_key_once(self):
        bundle, deploy, _, values, run = self.hub_fixture()
        root = bundle.parent
        key = root / "hub.key"
        self.assertEqual(run(deploy, "hub init-key"), {"status": "created"})
        original = key.read_bytes()
        self.assertEqual(len(original), 32)
        self.assertEqual(key.stat().st_mode & 0o777, 0o600)
        self.assertFalse((root / "hub.sqlite3").exists())

        def rejected(code):
            error = StringIO()
            with redirect_stderr(error), self.assertRaises(SystemExit):
                run(deploy, "hub init-key")
            self.assertEqual(json.loads(error.getvalue())["error"]["code"], code)

        rejected("HUB_KEY_OUTPUT_FAILED")
        self.assertEqual(key.read_bytes(), original)
        config = Path(values["$config"])
        settings = json.loads(config.read_text(encoding="utf-8"))
        for conflict in ("hub.sqlite3", "hub.sqlite3-wal", "hub.sqlite3.hub.lock", "tls.key"):
            settings["hub"]["key_file"] = conflict
            config.write_text(json.dumps(settings), encoding="utf-8")
            rejected("HUB_KEY_PATH_CONFLICT")
            self.assertFalse((root / conflict).exists())
        unsafe = root / "shared"
        unsafe.mkdir()
        unsafe.chmod(0o755)
        settings["hub"]["key_file"] = "shared/hub.key"
        config.write_text(json.dumps(settings), encoding="utf-8")
        rejected("HUB_KEY_OUTPUT_FAILED")
        self.assertFalse((unsafe / "hub.key").exists())
        settings["hub"]["key_file"] = "new.key"
        config.write_text(json.dumps(settings), encoding="utf-8")
        (root / "hub.sqlite3").touch()
        rejected("HUB_DATABASE_EXISTS")
        self.assertFalse((root / "new.key").exists())

    def remote_cli(self, operation, result, *arguments):
        """Run a remote command whose Dispatcher operation has the given outcome."""
        config = Path(self.enterContext(tempfile.TemporaryDirectory())) / "config.json"
        _write_config(config, {"mode": "remote", "remote": {
            "origin": "https://hub.example.test", "credential_file": "credential.json",
        }})
        with patch.object(remote, operation, return_value=result):
            return _run_guide_command(["--config", str(config), "remote", *arguments], {})

    def test_health_exit_codes(self):
        ok = _expiry.make_check("node", "OK", "ok", 40)
        legacy = _expiry.make_check("node", "NODE_LEGACY", "warning")
        busy = _expiry.make_check("node", "HUB_BUSY", "unverified")
        unreachable = _expiry.make_check("node", "HUB_UNREACHABLE", "unverified")
        fresh = _expiry.make_check("peer_tls", "OK", "ok", 40)
        expiring = _expiry.make_check("peer_tls", "TLS_EXPIRING", "warning", 20)
        expired = _expiry.make_check("peer_tls", "TLS_EXPIRING", "failed", 0)
        undated = _expiry.make_check("peer_tls", "CERT_NOT_CHECKED", "unverified")
        for node, peer, outcome, expected in (
            (ok, fresh, "ok", 0), (ok, expiring, "warning", 3),
            (ok, undated, "unverified", 4), (legacy, undated, "unverified", 4),
            (unreachable, undated, "unverified", 5), (busy, expiring, "unverified", 5),
            (busy, expired, "failed", 1),
        ):
            with self.subTest(node=node["code"], peer=peer["code"], severity=peer["severity"]):
                report = _expiry.build_report("dispatcher", [node, peer])
                code, out, _ = self.remote_cli("credential_health", report, "credential-health")
                self.assertEqual((json.loads(out)["outcome"], code), (outcome, expected))

    def test_each_dispatcher_diagnostic_prints_its_own_action(self):
        actions = {
            ("node", "NODE_DUE", "warning", 20): "Bring the private path online",
            ("node", "NODE_LEGACY", "warning", None): "Upgrade both the Hub and this Dispatcher",
            ("node", "RENEWAL_PENDING", "unverified", None): "Keep the credential files",
            ("node", "NODE_AUTH_REQUIRED", "failed", None): "issue a same-node replacement with hub rotate",
            ("node", "NODE_EXPIRED", "failed", 0): "confirm with the operator",
            ("node", "GENERATION_CONFLICT", "failed", None): "Stop and verify it with the operator",
            ("node", "DESTINATION_CHANGED", "failed", None): "Restore the original binding",
            ("node", "NODE_CREDENTIAL_MISSING", "failed", None): "Restore the approved private binding",
            ("node", "NODE_STATE_UNVERIFIED", "unverified", None): "check owner, mode and directory",
            ("node", "HUB_UNREACHABLE", "unverified", None): "Check the private path, tunnel and Hub",
            ("node", "HUB_BUSY", "unverified", None): "Retry later",
            ("node", "HUB_RESPONSE_INVALID", "unverified", None): "Check the Hub and tunnel",
            ("peer_tls", "TLS_EXPIRING", "warning", 20): "expires in 20 days. Renew it at its terminator",
            ("peer_tls", "TLS_UNVERIFIED", "unverified", None): "Do not disable verification",
            ("peer_tls", "CERT_NOT_CHECKED", "unverified", None): "Check the configured terminator certificate",
        }
        # The Hub health workflow in test_hub_nodes covers the two that only a Hub reports.
        self.assertEqual(
            {code for _, code, _, _ in actions} | {"OK", "NODE_REVOKED", "HUB_STORAGE_UNVERIFIED"}, _expiry.CODES,
        )
        for (subject, diagnostic, severity, days), action in actions.items():
            with self.subTest(diagnostic):
                checks = {name: _expiry.make_check(name, "OK", "ok", 40) for name in ("node", "peer_tls")}
                checks[subject] = _expiry.make_check(subject, diagnostic, severity, days)
                report = _expiry.build_report("dispatcher", list(checks.values()))
                _, _, err = self.remote_cli("credential_health", report, "credential-health")
                self.assertEqual(len(err.splitlines()), 1, err)
                self.assertIn(action, err)

    def test_remote_status_warns_only_about_known_errors(self):
        for error, warning in (
            ("REMOTE_AUTH_REJECTED", "Node access was rejected."),
            ("REMOTE_TLS_CONFIG", "The certificate or hostname could not be verified."),
            ("REMOTE_DISCONNECTED", "No local node credential is available."),
            ("REMOTE_SOMETHING_ELSE", None),
        ):
            with self.subTest(error):
                report = {"origin": "https://hub.example.test", "server_confirmed": False, "error": error}
                code, out, err = self.remote_cli("status", report, "status")
                self.assertEqual((json.loads(out), code), (report, 1))
                if warning is None:
                    self.assertEqual(err, "")
                else:
                    self.assertEqual(len(err.splitlines()), 1, err)
                    self.assertIn(warning, err)
                    self.assertNotIn("hub.example.test", err)

    @unittest.skipUnless(os.name == "posix", "Credential guide examples use POSIX permissions")
    def test_copied_guide_credential_health_and_maintain(self):
        setup = self.install("setup-babojubus")
        hub_bundle = self.install("setup-babojubus-hub")
        remote_text = (setup / "references/remote.md").read_text(encoding="utf-8")
        operations_text = (hub_bundle / "references/operations.md").read_text(encoding="utf-8")

        connect_cmd = _guide_command(
            remote_text, ["$cli", "--config", "$config", "remote", "connect"],
        )
        health_cmd = _guide_command(
            remote_text, ["$cli", "--config", "$config", "remote", "credential-health"],
        )
        health_summary_cmd = _guide_command(
            remote_text,
            ["$cli", "--config", "$config", "remote", "credential-health", "--summary"],
        )
        maintain_summary_cmd = _guide_command(
            remote_text,
            ["$cli", "--config", "$config", "remote", "maintain", "--summary"],
        )
        status_cmd = _guide_command(
            remote_text, ["$cli", "--config", "$config", "remote", "status"],
        )
        hub_health_cmd = _guide_command(
            operations_text, ["$cli", "--config", "$config", "hub", "credential-health"],
        )
        hub_public_health_cmd = _guide_command(
            operations_text,
            ["$cli", "--config", "$config", "hub", "credential-health",
             "--public-cert", "$public_cert", "--summary"],
        )

        root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        root.chmod(0o700)
        hub = _LocalTlsHub(root / "hub", now=int(time.time()), leaf_seconds=60 * 86400).start()
        self.addCleanup(hub.stop)
        node_dir = root / "node"
        node_dir.mkdir(mode=0o700)
        config_path = node_dir / "config.json"
        example = json.loads(JSON_BLOCK_PATTERN.findall(remote_text)[0])
        example["remote"]["origin"] = hub.origin
        example["remote"]["ca_file"] = str(hub.ca_cert)
        example["remote"]["credential_file"] = "hub-node-credential.json"
        _write_config(config_path, example)
        values = {"$config": str(config_path)}

        code, out, err = _run_guide_command(connect_cmd, values, stdin=hub.invite())
        self.assertEqual(code, 0, err)
        connected = json.loads(out)
        self.assertTrue(connected["server_confirmed"])

        code, out, err = _run_guide_command(health_summary_cmd, values)
        self.assertEqual(code, 3, err)
        legacy_summary = json.loads(out)
        self.assertEqual(legacy_summary["role"], "dispatcher")
        self.assertIn(
            {"code": "NODE_LEGACY", "severity": "warning", "days_left": None, "count": 1},
            legacy_summary["checks"],
        )

        code, out, err = _run_guide_command(maintain_summary_cmd, values)
        self.assertEqual(code, 0, err)
        self.assertIn("RENEWED generation=2", err)
        maintained_summary = json.loads(out)
        self.assertEqual(maintained_summary["outcome"], "ok")
        self.assertEqual(
            set(maintained_summary), {"version", "role", "outcome", "checks"},
        )
        self.assertNotIn(connected["node_id"], out + err)

        code, out, err = _run_guide_command(health_cmd, values)
        self.assertEqual(code, 0, err)
        report = json.loads(out)
        self.assertEqual(
            set(report),
            {"version", "role", "outcome", "checks", "last_unused_invite_expires_at"},
        )
        node_check = [check for check in report["checks"] if check["subject"] == "node"][0]
        self.assertEqual(
            (node_check["code"], node_check["node_id"], node_check["generation"]),
            ("OK", connected["node_id"], 2),
        )

        old_secret = _credential_secret(config_path)
        hub.now += 61 * 86400
        before = {
            path.name: path.read_bytes()
            for path in sorted(node_dir.iterdir()) if path.is_file()
        }
        code, out, err = _run_guide_command(health_summary_cmd, values)
        self.assertEqual(code, 3, err)
        due_summary = json.loads(out)
        self.assertIn("NODE_DUE", {entry["code"] for entry in due_summary["checks"]})
        after = {
            path.name: path.read_bytes()
            for path in sorted(node_dir.iterdir()) if path.is_file()
        }
        self.assertEqual(after, before)
        self.assertEqual(hub.nodes().list_nodes()[0]["generation"], 2)

        code, out, err = _run_guide_command(maintain_summary_cmd, values)
        self.assertEqual(code, 0, err)
        self.assertIn("RENEWED generation=3", err)
        new_secret = _credential_secret(config_path)
        self.assertNotEqual(new_secret, old_secret)
        self.assertEqual(hub.nodes().list_nodes()[0]["generation"], 3)
        self.assertEqual(_whoami_status(hub, old_secret), 401)
        self.assertEqual(_whoami_status(hub, new_secret), 200)

        code, out, err = _run_guide_command(status_cmd, values)
        self.assertEqual(code, 0, err)
        status = json.loads(out)
        self.assertEqual(
            set(status),
            {"origin", "local_credential", "hub_id", "node_id", "protocol_version",
             "server_confirmed", "error"},
        )
        self.assertTrue(status["server_confirmed"])
        self.assertEqual(status["node_id"], connected["node_id"])

        unused = hub.nodes().issue_invite(ttl=120)
        hub.stop()
        code, out, err = _run_guide_command(hub_health_cmd, {"$config": str(hub.config_path)})
        self.assertEqual(code, 0, err)
        hub_report = json.loads(out)
        self.assertEqual(hub_report["role"], "hub")
        self.assertEqual(hub_report["last_unused_invite_expires_at"], unused.expires_at)
        public_cert = root / "public-cert.pem"
        public_cert.write_bytes((hub.root / "tls.crt").read_bytes())
        code, out, err = _run_guide_command(
            hub_public_health_cmd,
            {"$config": str(hub.config_path), "$public_cert": str(public_cert)},
        )
        self.assertEqual(code, 0, err)
        public_summary = json.loads(out)
        self.assertEqual(public_summary["role"], "hub")
        self.assertEqual(public_summary["outcome"], "ok")
        self.assertNotIn("last_unused_invite_expires_at", public_summary)
        for sentinel in (connected["node_id"], str(root), str(config_path), hub.origin):
            self.assertNotIn(sentinel, out + err)

    @unittest.skipUnless(os.name == "posix", "Restore-node guide example uses POSIX permissions")
    def test_copied_recovery_restore_node_command(self):
        setup = self.install("setup-babojubus")
        hub_bundle = self.install("setup-babojubus-hub")
        remote_text = (setup / "references/remote.md").read_text(encoding="utf-8")
        recovery_text = (hub_bundle / "references/recovery.md").read_text(encoding="utf-8")
        restore_cmd = _guide_command(
            recovery_text,
            ["$cli", "--config", "$config", "remote", "connect",
             "--restore-node", "NODE_ID", "--expect-hub-id", "HUB_ID"],
        )
        health_cmd = _guide_command(
            remote_text, ["$cli", "--config", "$config", "remote", "credential-health"],
        )

        root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        root.chmod(0o700)
        hub = _LocalTlsHub(root / "hub", leaf_seconds=60 * 86400).start()
        self.addCleanup(hub.stop)
        node_dir = root / "node"
        node_dir.mkdir(mode=0o700)
        config_path = node_dir / "config.json"
        example = json.loads(JSON_BLOCK_PATTERN.findall(remote_text)[0])
        example["remote"]["origin"] = hub.origin
        example["remote"]["ca_file"] = str(hub.ca_cert)
        example["remote"]["credential_file"] = "hub-node-credential.json"
        _write_config(config_path, example)
        connected = remote.connect(Config.load(config_path), config_path, hub.invite())
        destination = _node_credential.bound_destination(Config.load(config_path), config_path)
        upgraded = _remote_identity.ensure_remote_identity(config_path, destination, maintain=True)
        self.assertEqual(upgraded.generation, 2)
        old_secret = _credential_secret(config_path)

        invitation = hub.nodes().rotate(connected["node_id"], ttl=60).invitation
        code, out, err = _run_guide_command(
            restore_cmd,
            {
                "$config": str(config_path),
                "NODE_ID": connected["node_id"],
                "HUB_ID": connected["hub_id"],
            },
            stdin=invitation,
        )
        self.assertEqual(code, 0, err)
        restored = json.loads(out)
        self.assertTrue(restored["connected"])
        self.assertEqual(restored["node_id"], connected["node_id"])
        new_secret = _credential_secret(config_path)
        self.assertNotEqual(new_secret, old_secret)
        self.assertEqual(hub.nodes().list_nodes()[0]["generation"], 3)
        self.assertEqual(_whoami_status(hub, old_secret), 401)
        self.assertEqual(_whoami_status(hub, new_secret), 200)

        code, out, err = _run_guide_command(health_cmd, {"$config": str(config_path)})
        self.assertEqual(code, 0, err)
        report = json.loads(out)
        node_check = [check for check in report["checks"] if check["subject"] == "node"][0]
        self.assertEqual(
            (node_check["code"], node_check["generation"]),
            ("OK", 3),
        )

    def hub_fixture(self):
        bundle = self.install("setup-babojubus-hub")
        deploy = (bundle / "references/deploy.md").read_text(encoding="utf-8")
        recovery = (bundle / "references/recovery.md").read_text(encoding="utf-8")
        root = bundle.parent
        root.chmod(0o700)
        config = root / "hub.json"
        config.write_text(JSON_BLOCK_PATTERN.findall(deploy)[0], encoding="utf-8")
        config.chmod(0o600)
        values = {"$config": str(config), **{f"${name}": str(root / name)
                                            for name in ("snapshot", "stage", "saved_config")}}

        def run(guide, operation):
            line, = [
                line.strip() for line in guide.splitlines()
                if line.strip().startswith('"$cli" --config "$config"') and operation in line
            ]
            args = [values.get(arg, arg) for arg in shlex.split(line)]
            out = StringIO()
            with patch.object(sys, "argv", [args[0], "--json-errors", *args[1:]]), redirect_stdout(out):
                main()
            return json.loads(out.getvalue())

        return bundle, deploy, recovery, values, run

    @unittest.skipUnless(sys.platform == "linux", "Offline publication requires renameat2")
    def test_fresh_hub_identity_before_exposure(self):
        bundle, deploy, recovery, values, run = self.hub_fixture()
        self.assertLess(deploy.index("umask 077"), deploy.index("python3 -m venv"))
        self.assertLess(deploy.index("recovery.md#back-up"), deploy.index("hub start"))
        run(deploy, "hub init-key")
        self.assertEqual(run(deploy, "hub nodes"), [])
        backup = run(recovery, "hub backup")
        values.update({"$hub_id": backup["hub_id"], "$origin": backup["origin"]})
        self.assertEqual(run(recovery, "hub restore")["status"], "checked")
        self.assertFalse((bundle.parent / "stage").exists())

    @unittest.skipUnless(sys.platform == "linux", "Offline publication requires renameat2")
    def test_upgrade_preserves_enrolled_node(self):
        bundle, deploy, recovery, values, run = self.hub_fixture()
        operations = (bundle / "references/operations.md").read_text(encoding="utf-8")
        run(deploy, "hub init-key")
        production = Path(values["$config"])
        nodes = open_hub_nodes(Config.load(production))
        values["$invite"] = str(bundle.parent / "invite")
        run(operations, "hub invite")
        enrollment = nodes.redeem(Path(values["$invite"]).read_text(encoding="utf-8").strip())
        before = run(operations, "hub nodes")
        self.assertEqual([row["node_id"] for row in before], [enrollment.node_id])

        backup = run(recovery, "hub backup")
        values.update({"$hub_id": backup["hub_id"], "$origin": backup["origin"]})
        self.assertEqual(run(recovery, "hub restore")["status"], "checked")
        staged = run(recovery.replace(" --check-only", ""), "hub restore")
        self.assertEqual(staged["hub_id"], backup["hub_id"])
        test_config = bundle.parent / "test.json"
        settings = json.loads(production.read_text(encoding="utf-8"))
        settings["database"] = str(Path(values["$stage"]) / "hub.sqlite3")
        test_config.write_text(json.dumps(settings), encoding="utf-8")
        test_config.chmod(0o600)
        for path in (test_config, production):
            values["$config"] = str(path)
            self.assertEqual(run(operations, "hub nodes"), before)

    @unittest.skipUnless(sys.platform == "linux", "Offline publication requires renameat2")
    def test_worker_containment_and_restore_with_later_suspension(self):
        bundle, deploy, recovery, values, run = self.hub_fixture()
        operations = (bundle / "references/operations.md").read_text(encoding="utf-8")
        run(deploy, "hub init-key")
        run(deploy, "hub nodes")
        listed, = run(operations, "hub workers list")
        self.assertEqual(listed["state"], "active")
        worker = values["$worker"] = listed["worker_id"]
        held = {**listed, "state": "suspended"}
        backup = run(recovery, "hub backup")
        self.assertEqual(run(operations, "hub workers suspend"), {**held, "changed": True})
        self.assertEqual(run(operations, "hub workers list"), [held])

        # The backup is older than the suspension, so the restore has to apply it again.
        tokens = _guide_command(recovery, [
            "$cli", "--config", "$isolated_config", "hub", "restore",
            "--from", "$snapshot", "--stage", "$stage",
            "--expected-hub-id", "$hub_id", "--expected-origin", "$origin",
            "--revoke-node", "NODE_ID", "--suspend-worker", "WORKER_ID",
        ])
        at = tokens.index("--revoke-node")  # This Hub has no enrolled node to revoke.
        code, out, err = _run_guide_command(tokens[:at] + tokens[at + 2:], {
            **values, "$isolated_config": values["$config"],
            "$hub_id": backup["hub_id"], "$origin": backup["origin"], "WORKER_ID": worker,
        })
        self.assertEqual(code, 0, err)
        report = json.loads(out)
        self.assertEqual(
            (report["snapshot_suspended_workers"], report["suspended_workers"]), ([], [worker]),
        )
        self.assertEqual(run(operations, "hub workers resume"), {**listed, "changed": True})
