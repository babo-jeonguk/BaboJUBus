"""Exercise the installed setup guides with private synthetic state."""

from contextlib import redirect_stderr, redirect_stdout
from io import StringIO
import json
import os
from pathlib import Path
import re
import shlex
import sys
import tempfile
import unittest
from unittest.mock import patch

from babojubus.__main__ import main
from babojubus.core.config import Config
from babojubus.runtime import open_hub_nodes

from tests.test_setup_skill_bundle import JSON_BLOCK_PATTERN, SH_BLOCK_PATTERN
from tests.test_skill_bundle import REPO_ROOT, _copy_skill


class SetupModes(unittest.TestCase):
    def install(self, name):
        root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        command = f"npx skills add babo-jeonguk/BaboJUBus --skill {name}"
        self.assertIn(command, (REPO_ROOT / "README.md").read_text(encoding="utf-8").splitlines())
        bundle = _copy_skill(root, shlex.split(command)[-1])
        entry = (bundle / "SKILL.md").read_text(encoding="utf-8")
        for action in ("authentication or access changes", "public exposure", "saved Dot instructions",
                       "restarts", "live tests", "deletion", "unverified"):
            self.assertIn(action, entry)
        return bundle

    def test_routing_and_approval(self):
        setup = self.install("setup-babojubus")
        hub = self.install("setup-babojubus-hub")
        entry = (setup / "SKILL.md").read_text(encoding="utf-8")
        self.assertIn("npx skills add babo-jeonguk/BaboJUBus --skill " + hub.name + "`", entry)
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
        hub, mail = map(json.loads, JSON_BLOCK_PATTERN.findall(deploy.read_text(encoding="utf-8")))
        service = Config.model_validate(hub)
        self.assertEqual(node.remote.origin, service.hub.origin)
        self.assertEqual(service.oauth.resource_url, node.remote.origin + "/mcp")
        self.assertFalse(node.workers)
        example["remote"]["default_worker"] = "personal-dot"
        self.assertEqual(Config.model_validate(example).remote.default_worker, "personal-dot")
        hub["hub"]["listen"] = json.loads(re.search(r"replace `hub.listen` with `(.+?)`", deploy.read_text(encoding="utf-8"))[1])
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
            line, = [line for line in guide.splitlines() if line.startswith('"$cli"') and operation in line]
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
        upgrade = operations.split("## Upgrade an existing Hub", 1)[1].split("\n## ", 1)[0]
        anchor, = re.findall(r"deploy.md#([a-z-]+)", upgrade)
        checks = deploy.split("## " + anchor.replace("-", " ").capitalize() + "\n", 1)[1]
        self.assertIn("hub start", checks)
        self.assertIn("remote status", checks)
        self.assertNotIn("hub nodes", checks)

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
