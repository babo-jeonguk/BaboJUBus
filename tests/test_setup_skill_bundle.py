import json
from pathlib import Path
import re
import shutil
import subprocess
import sys
import tempfile
import textwrap
import unittest

from babojubus.configuration.settings import Config
from babojubus.storage._claim_leases import MAX_ACTIVE_CLAIMS
from tests.test_skill_bundle import (
    REPO_ROOT,
    _copy_skill,
    _init_tiny_repo,
    _isolated_git_env,
    _write_cli,
)


SETUP_SKILL_SOURCE = REPO_ROOT / "skills" / "setup-babojubus"
JSON_BLOCK_PATTERN = re.compile(r"```json\n(.*?)\n[ \t]*```", re.DOTALL)
SH_BLOCK_PATTERN = re.compile(r"```sh\n(.*?)\n[ \t]*```", re.DOTALL)


class SetupSkillBundleTests(unittest.TestCase):
    def test_dot_instructions_template_stays_in_sync_with_repo_root(self):
        root_template = (REPO_ROOT / "dot-instructions.md").read_text(encoding="utf-8")
        bundled_template = (SETUP_SKILL_SOURCE / "references" / "dot-instructions.md").read_text(encoding="utf-8")
        self.assertEqual(
            bundled_template,
            root_template,
            "skills/setup-babojubus/references/dot-instructions.md must stay synced with repo root dot-instructions.md.",
        )

    def test_dot_prompt_contains_worker_contract(self):
        template = (REPO_ROOT / "dot-instructions.md").read_text(encoding="utf-8")
        prompt = template[template.index("> "):].splitlines()
        self.assertTrue(all(line == ">" or line.startswith("> ") for line in prompt))
        quoted = "\n".join(prompt)
        identifiers = set(re.findall(r"`([^`\n]+)`", quoted))
        required = {
            "[dot-bridge]", "bridge.work_available", "dot-bridge",
            "bridge_claim_tasks", "bridge_get_task", "bridge_read_artifact", "bridge_report_progress", "bridge_submit_result",
            "batch_id", "claim_token", "revision", "instruction", "updates", "model", "effort",
            "allowed_paths", "committed_paths", "artifacts", ".dot-bridge/diff.patch",
            "body", "run_reference", "completed", "unverified", "blocked",
        }
        self.assertFalse(required - identifiers, f"Missing from Dot prompt: {required - identifiers}")
        self.assertIn(f"at most {MAX_ACTIVE_CLAIMS} active claims per worker", quoted)
        self.assertIn("direct batch request", quoted)

    def test_checkout_paths_confined_to_source_lane(self):
        with tempfile.TemporaryDirectory() as tmp:
            bundle = _copy_skill(Path(tmp), "setup-babojubus")
            global_forbidden = ("<bridge_dir>", "$bridge_dir", "docs/reference.md", "docs/architecture.md", "setupt-babojubus")
            for md_file in bundle.rglob("*.md"):
                text = md_file.read_text(encoding="utf-8")
                for token in global_forbidden:
                    self.assertNotIn(token, text, f"Found forbidden token {token!r} in {md_file.name}")
                if md_file.name != "installation.md":
                    self.assertNotIn(
                        ".venv/bin/babojubus", text,
                        f"Checkout venv path should only appear in installation.md (found in {md_file.name})",
                    )
                    self.assertNotIn(
                        ".venv\\Scripts\\babojubus.exe", text,
                        f"Windows checkout venv path should only appear in installation.md (found in {md_file.name})",
                    )

    def test_installed_guide_links_resolve_without_checkout(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp).resolve()
            hub = _copy_skill(root, "setup-babojubus-hub")
            dispatcher = _copy_skill(root, "setup-babojubus")
            link_pattern = re.compile(r"\[[^\]]+\]\(([^)]+)\)")

            def anchors(path: Path) -> set[str]:
                text = re.sub(r"^```.*?^```$", "", path.read_text(encoding="utf-8"),
                              flags=re.M | re.S)
                return {
                    re.sub(r"[^\w -]", "", heading.lower()).replace(" ", "-")
                    for heading in re.findall(r"^#+ (.+)$", text, re.M)
                }

            seen = 0
            for bundle in (hub, dispatcher):
                for md_file in bundle.rglob("*.md"):
                    content = md_file.read_text(encoding="utf-8")
                    for raw_target in link_pattern.findall(content):
                        name, _, fragment = raw_target.partition("#")
                        target = (md_file.parent / name).resolve() if name else md_file.resolve()
                        self.assertTrue(target.is_file(), f"Missing installed target {raw_target} in {md_file.name}")
                        self.assertTrue(target.is_relative_to(root), f"Link escapes installed tree: {raw_target}")
                        if fragment:
                            self.assertIn(fragment, anchors(target), f"Missing anchor {raw_target} in {md_file.name}")
                        seen += 1
            self.assertGreater(seen, 0)

    def test_setup_json_examples_validate_config_models_and_mcp_shape(self):
        connection_text = (SETUP_SKILL_SOURCE / "references" / "connection.md").read_text(encoding="utf-8")
        json_blocks = JSON_BLOCK_PATTERN.findall(connection_text)
        config_blocks = []
        mcp_blocks = []
        for raw in json_blocks:
            parsed = json.loads(raw)
            if "mcpServers" in parsed:
                mcp_blocks.append(parsed)
            else:
                config_blocks.append(Config.model_validate_json(raw))

        self.assertTrue(mcp_blocks)
        validated_oauth = any(
            cfg.oauth and cfg.smtp is None and cfg.workers["personal-dot"].oauth_subject
            for cfg in config_blocks
        )
        validated_bearer = any(
            cfg.oauth is None and cfg.workers["personal-dot"].token_env
            for cfg in config_blocks
        )
        validated_smtp = any(
            cfg.smtp and cfg.oauth and cfg.workers["personal-dot"].dot_email and cfg.workers["personal-dot"].owner_email
            for cfg in config_blocks
        )
        entry = mcp_blocks[0]["mcpServers"]["dot-bridge-dispatcher"]
        self.assertTrue(entry["command"].startswith("/"), "MCP command must be a literal absolute path")
        self.assertEqual(entry["args"][0], "--config")
        self.assertTrue(entry["args"][1].startswith("/"), "MCP --config must be a literal absolute path")
        self.assertEqual(entry["args"][2], "dispatcher")

        self.assertTrue(validated_oauth, "Expected schema-valid OAuth 2.1 config example in connection.md")
        self.assertTrue(validated_bearer, "Expected schema-valid local bearer config example in connection.md")
        self.assertTrue(validated_smtp, "Expected schema-valid OAuth + SMTP config example in connection.md")

    @unittest.skipIf(sys.platform == "win32" or shutil.which("sh") is None, "Shell command test requires POSIX sh")
    def test_verification_commands_use_local_queue(self):
        verification_text = (SETUP_SKILL_SOURCE / "references" / "verification.md").read_text(encoding="utf-8")
        commands = [textwrap.dedent(block) for block in SH_BLOCK_PATTERN.findall(verification_text)]
        prepare_cmd, = [cmd for cmd in commands if " prepare " in cmd]
        manifest_cmd, = [cmd for cmd in commands if " manifest " in cmd]
        submit_cmd, = [cmd for cmd in commands if " submit " in cmd]
        status_none_cmd, = [cmd for cmd in commands if " status " in cmd and "--wait" not in cmd]
        status_auto_cmd, = [cmd for cmd in commands if " status " in cmd and "--wait" in cmd]

        for channel, status_cmd in (("none", status_none_cmd), ("auto", status_auto_cmd)):
            with self.subTest(channel=channel), tempfile.TemporaryDirectory() as tmp:
                tmp_path = Path(tmp)
                repo = _init_tiny_repo(tmp_path, filenames=("app.py",))
                head_sha = subprocess.run(
                    ["git", "-C", str(repo), "rev-parse", "HEAD"],
                    env=_isolated_git_env(), capture_output=True, text=True, check=True,
                ).stdout.strip()
                cli = _write_cli(tmp_path)
                work_dir = tmp_path / "work"
                work_dir.mkdir(mode=0o700)
                instruction_text = "Verify read-only snapshot access.\n"
                (work_dir / "task-1.md").write_text(instruction_text, encoding="utf-8")

                cfg_path = str(tmp_path / "config.json")
                Path(cfg_path).write_text('{"workers":{"personal-dot":{}}}\n', encoding="utf-8")
                task_path = work_dir / "task-1.json"
                batch_id = f"verify-{channel}-1"
                env = _isolated_git_env({
                    "cli": str(cli),
                    "config": cfg_path,
                    "repo_root": str(repo),
                    "project": "BaboJUBus",
                    "GIT_CONFIG_COUNT": "invalid",
                    "GIT_DIR": str(tmp_path / "wrong-repo"),
                    "test_file": "app.py",
                    "work": str(work_dir),
                    "batch_id": batch_id,
                    "worker": "personal-dot",
                    "channel": channel,
                })

                # 1. Prepare produces inspectable task-1.json without dispatching.
                prep_res = subprocess.run(["sh", "-eu", "-c", prepare_cmd], env=env, capture_output=True, text=True)
                self.assertEqual(prep_res.returncode, 0, prep_res.stderr)
                self.assertTrue((work_dir / "task-1.json").is_file())
                prepared_payload = (work_dir / "task-1.json").read_text(encoding="utf-8")
                patch = json.loads(prepared_payload)["artifacts"][".dot-bridge/diff.patch"]
                self.assertEqual(patch.strip(), f"Base commit {head_sha}\nHead commit {head_sha}")

                manifest_res = subprocess.run(["sh", "-eu", "-c", manifest_cmd], env=env, capture_output=True, text=True)
                self.assertEqual(manifest_res.returncode, 0, manifest_res.stderr)
                env["manifest_sha256"] = json.loads(manifest_res.stdout)["sha256"]

                # A harmless whitespace change must invalidate the approved bytes.
                task_path.write_text(prepared_payload + " ", encoding="utf-8")
                changed = subprocess.run(["sh", "-eu", "-c", submit_cmd], env=env, capture_output=True, text=True)
                self.assertEqual(changed.returncode, 2, changed.stderr)
                self.assertEqual(json.loads(changed.stderr)["error"]["code"], "INVALID_SUBMISSION")
                self.assertFalse((tmp_path / "state.sqlite3").exists())
                task_path.write_text(prepared_payload, encoding="utf-8")
                disp_res = subprocess.run(["sh", "-eu", "-c", submit_cmd], env=env, capture_output=True, text=True)
                self.assertEqual(disp_res.returncode, 0, disp_res.stderr)
                disp_payload = json.loads(disp_res.stdout)
                self.assertEqual(disp_payload["batch_id"], batch_id)
                # This queue has neither SMTP nor a subscriber. Poll immediately.
                status_cmd = re.sub(r"--wait +[0-9]+", "--wait 0", status_cmd)
                stat_res = subprocess.run(["sh", "-eu", "-c", status_cmd], env=env, capture_output=True, text=True)
                self.assertEqual(stat_res.returncode, 0, stat_res.stderr)
                status = json.loads(stat_res.stdout)
                self.assertEqual(status["batch_id"], batch_id)
                task, = status["tasks"]
                self.assertEqual((task["state"], task["worker"]), ("queued", "personal-dot"))
                notice, = status["notifications"]
                self.assertEqual(notice["id"], disp_payload["notification"]["id"])
                manifest = json.loads((work_dir / "manifest.json").read_text(encoding="utf-8"))
                self.assertEqual(manifest["channel"], channel)


if __name__ == "__main__":
    unittest.main()
