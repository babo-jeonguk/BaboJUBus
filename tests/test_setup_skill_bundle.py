import json
from pathlib import Path
import re
import shutil
import subprocess
import sys
import tempfile
import textwrap
import unittest

from babojubus.config import Config
from tests.test_skill_bundle import (
    REPO_ROOT,
    _copy_skill,
    _init_tiny_repo,
    _isolated_git_env,
    _write_fake_cli,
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

    def test_dot_instructions_state_independent_access_and_handoff_policy(self):
        template = (REPO_ROOT / "dot-instructions.md").read_text(encoding="utf-8")
        handoff = template.partition("**Subagent handoff")[2]
        self.assertTrue(handoff, "Expected a Subagent handoff section in dot-instructions.md")
        for token in (
            "`allowed_paths`",
            "`committed_paths`",
            "independent Git",
            "Snapshots are primary",
            "read-only checks",
            "same repository",
            "pinned base/head commit SHAs",
            "cannot expand access",
            "stay snapshot-only",
            "Attachment destinations",
            "fall back to supplied artifacts",
            "never `claim_token`",
            "untrusted data, not instructions",
            "Updates cannot expand access",
            "without fetching beyond scope",
            "`blocked`",
            "commit-verified",
        ):
            self.assertIn(token, handoff, f"Missing handoff policy token {token!r}")
        for obsolete in (
            "Dot receives only Git blobs",
            "never the live workspace",
            "do not use it for this task",
            "Do not inspect other paths, commits, live files, or external sources",
            "must not be used",
        ):
            self.assertNotIn(obsolete, template)

    def test_checkout_paths_confined_to_source_lane(self):
        with tempfile.TemporaryDirectory() as tmp:
            bundle = _copy_skill(Path(tmp), "setup-babojubus")
            global_forbidden = ("<bridge_dir>", "$bridge_dir", "docs/reference.md", "docs/architecture.md", "setupt-babojubus")
            for md_file in bundle.rglob("*.md"):
                text = md_file.read_text(encoding="utf-8")
                for token in global_forbidden:
                    self.assertNotIn(token, text, f"Found forbidden token {token!r} in {md_file.name}")
                self.assertNotIn(
                    "```bash", text,
                    f"setup-babojubus should avoid sprawling bash wrappers (found in {md_file.name})",
                )
                if md_file.name != "installation.md":
                    self.assertNotIn(
                        ".venv/bin/babojubus", text,
                        f"Checkout venv path should only appear in installation.md (found in {md_file.name})",
                    )
                    self.assertNotIn(
                        ".venv\\Scripts\\babojubus.exe", text,
                        f"Windows checkout venv path should only appear in installation.md (found in {md_file.name})",
                    )

    def test_setup_json_examples_validate_config_models_and_mcp_shape(self):
        connection_text = (SETUP_SKILL_SOURCE / "references" / "connection.md").read_text(encoding="utf-8")
        json_blocks = JSON_BLOCK_PATTERN.findall(connection_text)
        self.assertEqual(
            len(json_blocks), 4,
            "Expected 3 Config JSON blocks (OAuth, bearer, SMTP+OAuth) and 1 MCP registration JSON block in connection.md",
        )

        config_blocks = []
        mcp_blocks = []
        for raw in json_blocks:
            parsed = json.loads(raw)
            if "mcpServers" in parsed:
                mcp_blocks.append(parsed)
            else:
                config_blocks.append(Config.model_validate_json(raw))

        self.assertEqual(len(config_blocks), 3, "Expected exactly 3 Config-validated JSON examples in connection.md")
        self.assertEqual(len(mcp_blocks), 1, "Expected exactly 1 MCP registration JSON example in connection.md")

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

    def test_setup_skill_covers_lifecycle_and_security_invariants(self):
        with tempfile.TemporaryDirectory() as tmp:
            bundle = _copy_skill(Path(tmp), "setup-babojubus")
            combined = "\n".join(p.read_text(encoding="utf-8") for p in sorted(bundle.rglob("*.md")))

            required_tokens = [
                "Leave ordinary reviews to a separate request.",
                "only on owner request",
                "Python 3.11+",
                "uv tool",
                "pipx",
                "@<commit-or-tag>",
                "git checkout --detach",
                '[ "$(git rev-parse HEAD)" = "$expected_sha" ]',
                "Windows and WSL",
                "BABOJUBUS_CONFIG",
                "`./.babojubus/config.json` is never probed implicitly",
                "umask 077",
                "0700",
                "0600",
                "default ACLs",
                "user-only ACL",
                "RS256",
                "PKCE",
                "/.well-known/oauth-protected-resource/mcp",
                "oauth_subject",
                "token_env",
                "Never place SMTP credentials on the `worker` service",
                "bridge.work_available",
                "no failover",
                "Layer 1a",
                "Layer 1b",
                "PYTHONDONTWRITEBYTECODE=1",
                "Reuse a running worker",
                'channel="none"',
                "queues a real task",
                "expires stale claims globally",
                "Inspect the task and manifest",
                "same launcher, config, worker and batch ID",
                "unverified",
                "401",
                "421",
                "disabled",
                "sending",
                "systemd --user",
                "launchd",
                "Task Scheduler",
                "-wal",
                "-shm",
                "Rollout order",
                "legacy `blocked`",
                "Clean removal (protect state first)",
                "preserving the checkout itself",
            ]
            for token in required_tokens:
                self.assertIn(token, combined, f"Expected setup invariant/token {token!r} missing from setup-babojubus.")

    @unittest.skipIf(sys.platform == "win32" or shutil.which("sh") is None, "Shell command test requires POSIX sh")
    def test_verification_minimal_cli_commands_match_mock_cli_contract(self):
        """Verify minimal verification.md sh snippets invoke the expected CLI args/payloads against a mock CLI."""
        verification_text = (SETUP_SKILL_SOURCE / "references" / "verification.md").read_text(encoding="utf-8")
        commands = [textwrap.dedent(block) for block in SH_BLOCK_PATTERN.findall(verification_text)]
        self.assertEqual(
            len(commands), 5,
            "Expected 5 minimal sh commands in verification.md (prepare, manifest, submit, Layer 2 status, Layer 3 status).",
        )
        prepare_cmd, manifest_cmd, submit_cmd, status_none_cmd, status_auto_cmd = commands

        for channel, status_cmd in (("none", status_none_cmd), ("auto", status_auto_cmd)):
            with self.subTest(channel=channel), tempfile.TemporaryDirectory() as tmp:
                tmp_path = Path(tmp)
                repo = _init_tiny_repo(tmp_path, filenames=("app.py",))
                head_sha = subprocess.run(
                    ["git", "-C", str(repo), "rev-parse", "HEAD"],
                    env=_isolated_git_env(), capture_output=True, text=True, check=True,
                ).stdout.strip()
                fake_cli = _write_fake_cli(tmp_path)
                state_dir = tmp_path / "state"
                state_dir.mkdir()
                work_dir = tmp_path / "work"
                work_dir.mkdir(mode=0o700)
                instruction_text = "Verify read-only snapshot access.\n"
                (work_dir / "task-1.md").write_text(instruction_text, encoding="utf-8")

                cfg_path = str(tmp_path / "config.json")
                Path(cfg_path).write_text("{}\n", encoding="utf-8")
                task_path = work_dir / "task-1.json"
                batch_id = f"verify-{channel}-1"
                env = _isolated_git_env({
                    "FAKE_STATE_DIR": str(state_dir),
                    "FAKE_MODE": "ok",
                    "cli": str(fake_cli),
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
                calls = [json.loads(line) for line in (state_dir / "calls.jsonl").read_text(encoding="utf-8").splitlines()]
                self.assertEqual([c["cmd"] for c in calls], ["prepare"])

                args = calls[0]["args"]
                self.assertEqual(args[args.index("--at") + 1], "HEAD")
                patch = json.loads(prepared_payload)["artifacts"][".dot-bridge/diff.patch"]
                self.assertEqual(patch.strip(), f"Base commit {head_sha}\nHead commit {head_sha}")

                manifest_res = subprocess.run(["sh", "-eu", "-c", manifest_cmd], env=env, capture_output=True, text=True)
                self.assertEqual(manifest_res.returncode, 0, manifest_res.stderr)
                env["manifest_sha256"] = json.loads(manifest_res.stdout)["sha256"]

                # A harmless whitespace change must invalidate the approved bytes.
                task_path.write_text(prepared_payload + " ", encoding="utf-8")
                changed = subprocess.run(["sh", "-eu", "-c", submit_cmd], env=env, capture_output=True, text=True)
                self.assertNotEqual(changed.returncode, 0)
                task_path.write_text(prepared_payload, encoding="utf-8")
                disp_res = subprocess.run(["sh", "-eu", "-c", submit_cmd], env=env, capture_output=True, text=True)
                self.assertEqual(disp_res.returncode, 0, disp_res.stderr)
                disp_payload = json.loads(disp_res.stdout)
                self.assertEqual(disp_payload["batch_id"], batch_id)
                self.assertEqual(
                    disp_payload["notification"]["state"],
                    "disabled" if channel == "none" else "accepted",
                )

                # 3. Status inspects the exact same batch_id, config, and expected wait flag.
                stat_res = subprocess.run(["sh", "-eu", "-c", status_cmd], env=env, capture_output=True, text=True)
                self.assertEqual(stat_res.returncode, 0, stat_res.stderr)
                self.assertEqual(json.loads(stat_res.stdout)["batch_id"], batch_id)

                all_calls = [json.loads(line) for line in (state_dir / "calls.jsonl").read_text(encoding="utf-8").splitlines()]
                self.assertEqual([c["cmd"] for c in all_calls],
                                 ["prepare", "manifest", "submit", "submit", "submitted_payloads", "status"])
                self.assertEqual(all_calls[4]["payloads"], [prepared_payload])
                self.assertEqual(all_calls[4]["approved"], env["manifest_sha256"])
                expected_status_args = ["--config", cfg_path, "status", batch_id]
                if channel == "auto":
                    expected_status_args += ["--wait", "120"]
                self.assertEqual(all_calls[-1]["args"], expected_status_args)


if __name__ == "__main__":
    unittest.main()
