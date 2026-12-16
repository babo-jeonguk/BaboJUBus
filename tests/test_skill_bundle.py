import json
import os
from pathlib import Path
import re
import shlex
import shutil
import stat
import subprocess
import sys
import tempfile
import textwrap
import unittest
from unittest.mock import patch


REPO_ROOT = Path(__file__).resolve().parent.parent
SKILLS_ROOT = REPO_ROOT / "skills"
SKILL_SOURCE = SKILLS_ROOT / "babojubus"
LINK_PATTERN = re.compile(r"\[[^\]]+\]\(([^)]+)\)")
BASH_BLOCK_PATTERN = re.compile(r"```bash\n(.*?)\n```", re.DOTALL)
BUNDLES = (
    ("babojubus", ("references/workflow.md",)),
    (
        "setup-babojubus",
        (
            "references/installation.md",
            "references/connection.md",
            "references/verification.md",
            "references/maintenance.md",
            "references/dot-instructions.md",
        ),
    ),
)


def _copy_skill(root: Path, skill_name: str = "babojubus") -> Path:
    dest = root / "isolated-root" / skill_name
    shutil.copytree(SKILLS_ROOT / skill_name, dest, symlinks=True)
    return dest


def _parse_frontmatter(text: str) -> dict[str, str]:
    if not text.startswith("---\n"):
        raise AssertionError("SKILL.md must start with YAML frontmatter.")
    end = text.index("\n---\n", 4)
    block = text[4:end]
    fields: dict[str, str] = {}
    for line in block.splitlines():
        if not line.strip():
            continue
        key, sep, value = line.partition(":")
        if not sep:
            raise AssertionError(f"Malformed frontmatter line: {line!r}")
        fields[key.strip()] = value.strip()
    return fields


def _isolated_git_env(extra: dict[str, str] | None = None) -> dict[str, str]:
    env = {k: v for k, v in os.environ.items() if not k.startswith("GIT_")}
    env.update({
        "GIT_CONFIG_GLOBAL": os.devnull,
        "GIT_CONFIG_NOSYSTEM": "1",
        "GIT_TERMINAL_PROMPT": "0",
        "GIT_AUTHOR_NAME": "Test",
        "GIT_AUTHOR_EMAIL": "test@example.com",
        "GIT_COMMITTER_NAME": "Test",
        "GIT_COMMITTER_EMAIL": "test@example.com",
    })
    if extra:
        env.update(extra)
    return env


def _init_tiny_repo(root: Path, filenames: tuple[str, ...] = ("app.py",), *, commits: int = 1) -> Path:
    repo = root / "repo"
    repo.mkdir()
    git_env = _isolated_git_env()
    git_base = ["git", "-c", f"core.hooksPath={os.devnull}"]
    subprocess.run([*git_base, "init", "-q"], cwd=repo, env=git_env, check=True)

    resolved_repo = repo.resolve()
    toplevel = Path(
        subprocess.run(
            [*git_base, "rev-parse", "--show-toplevel"], cwd=repo, env=git_env,
            capture_output=True, text=True, check=True,
        ).stdout.strip()
    ).resolve()
    git_dir = Path(
        subprocess.run(
            [*git_base, "rev-parse", "--absolute-git-dir"], cwd=repo, env=git_env,
            capture_output=True, text=True, check=True,
        ).stdout.strip()
    ).resolve()
    if toplevel != resolved_repo or not git_dir.is_relative_to(resolved_repo):
        raise AssertionError(f"Git fixture escaped temp repo: toplevel={toplevel}, git_dir={git_dir}")

    for commit_idx in range(1, commits + 1):
        for filename in filenames:
            target = repo / filename
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_text(f"print('commit {commit_idx}')\n", encoding="utf-8")
            subprocess.run([*git_base, "add", "--", filename], cwd=repo, env=git_env, check=True)
        subprocess.run([*git_base, "commit", "-q", "-m", f"commit {commit_idx}"], cwd=repo, env=git_env, check=True)
    return repo


def _write_fake_cli(root: Path) -> Path:
    impl = root / "fake-babojubus.py"
    impl.write_text(
        textwrap.dedent(
            """\
            import json
            import os
            from pathlib import Path
            import signal
            import sys

            state_dir = Path(os.environ["FAKE_STATE_DIR"])
            log_file = state_dir / "calls.jsonl"
            args = sys.argv[1:]

            def record(entry):
                with log_file.open("a", encoding="utf-8") as handle:
                    handle.write(json.dumps(entry) + "\\n")

            if args and args[0] == "prepare":
                record({"cmd": "prepare", "args": args})
                if os.environ.get("FAKE_MODE") == "prepare-fail":
                    sys.stderr.write("Expected an exact regular Git file.\\n")
                    sys.exit(2)
                instruction_text = ""
                if "--instruction-file" in args:
                    inst_path = Path(args[args.index("--instruction-file") + 1])
                    instruction_text = inst_path.read_text(encoding="utf-8")
                print(json.dumps({"role": "reviewer", "instruction": instruction_text, "args": args}, ensure_ascii=False, sort_keys=True))
                sys.exit(0)

            assert len(args) >= 3 and args[0] == "--config", f"Unexpected args: {args}"
            subcommand = args[2]
            if subcommand == "dispatch":
                count_file = state_dir / "dispatch_count"
                attempt = int(count_file.read_text()) + 1 if count_file.exists() else 1
                count_file.write_text(str(attempt))
                task_payloads = []
                idx = 0
                while idx < len(args):
                    if args[idx] == "--task":
                        task_payloads.append(Path(args[idx + 1]).read_text(encoding="utf-8"))
                        idx += 2
                    else:
                        idx += 1
                record({"cmd": "dispatch", "attempt": attempt, "args": args, "payloads": task_payloads})
                mode = os.environ["FAKE_MODE"]
                if mode == "ok":
                    channel = args[args.index("--channel") + 1] if "--channel" in args else "auto"
                    if channel == "none":
                        notice = {"state": "disabled", "detail": "Notification suppressed by channel=none."}
                    else:
                        notice = {"state": "accepted", "transport": "mcp-events"}
                    print(json.dumps({"batch_id": args[3], "notification": notice}))
                    sys.exit(0)
                if mode == "conflict":
                    sys.stderr.write("This batch ID was already used for a different submission.\\n")
                    sys.exit(2)
                if mode == "conflict-with-warning":
                    sys.stderr.write("Warning: stderr prefix\\nThis batch ID was already used for a different submission.\\n")
                    sys.exit(2)
                if mode == "config-error":
                    sys.stderr.write("Could not load config at /bad/config.json: Invalid JSON. Pass --config PATH or set BABOJUBUS_CONFIG.\\n")
                    sys.exit(2)
                if mode == "unclassified-error":
                    sys.stderr.write("Unexpected local validation failure.\\n")
                    sys.exit(2)
                if mode == "empty-error":
                    sys.exit(2)
                if mode == "mixed-diagnostic":
                    sys.stderr.write("Warning: context\\nTemporary transport interruption.\\n")
                    sys.exit(2)
                if mode == "flaky":
                    if attempt == 1:
                        sys.stderr.write("Temporary transport interruption.\\n")
                        sys.exit(2)
                    print(json.dumps({"batch_id": args[3], "notification": {"state": "accepted"}}))
                    sys.exit(0)
                if mode == "always-fail":
                    sys.stderr.write("Temporary transport interruption.\\n")
                    sys.exit(2)
                if mode == "sigterm":
                    os.kill(os.getppid(), signal.SIGTERM)
                    sys.exit(143)
                raise AssertionError(f"Unknown mode: {mode}")

            if subcommand == "status":
                record({"cmd": "status", "args": args})
                print(json.dumps({"batch_id": args[3], "tasks": [{"state": "completed"}]}))
                sys.exit(0)

            raise AssertionError(f"Unhandled subcommand: {args}")
            """
        ),
        encoding="utf-8",
    )
    wrapper = root / "fake-babojubus"
    wrapper.write_text(
        f"#!/bin/sh\nexec {shlex.quote(sys.executable)} {shlex.quote(str(impl))} \"$@\"\n",
        encoding="utf-8",
    )
    wrapper.chmod(0o700)
    return wrapper


class SkillBundleTests(unittest.TestCase):
    def test_skill_bundle_is_self_contained_when_copied(self):
        for skill_name, expected_refs in BUNDLES:
            with self.subTest(skill=skill_name), tempfile.TemporaryDirectory() as tmp:
                bundle = _copy_skill(Path(tmp), skill_name)
                skill_md = bundle / "SKILL.md"
                self.assertTrue(skill_md.is_file())
                for rel_ref in expected_refs:
                    self.assertTrue((bundle / rel_ref).is_file(), f"Missing {rel_ref} in {skill_name}")

                files = list(bundle.rglob("*"))
                self.assertTrue(all(not path.is_symlink() for path in files), "Skill bundle must not contain symlinks.")

                skill_text = skill_md.read_text(encoding="utf-8")
                self.assertLess(len(skill_text.splitlines()), 500)
                self.assertNotIn("```bash", skill_text, f"{skill_name}/SKILL.md should keep bash recipes in references/")
                frontmatter = _parse_frontmatter(skill_text)
                self.assertEqual(frontmatter["name"], skill_name)
                self.assertIsNotNone(re.fullmatch(r"[a-z0-9-]{1,64}", frontmatter["name"]))
                self.assertTrue(1 <= len(frontmatter["description"]) <= 1024)

                bundle_root = bundle.resolve()
                for md_file in bundle.rglob("*.md"):
                    content = md_file.read_text(encoding="utf-8")
                    for forbidden_cross in ("../babojubus", "../setup-babojubus", "docs/reference.md", "docs/architecture.md"):
                        self.assertNotIn(
                            forbidden_cross, content,
                            f"Found external/cross-skill dependency {forbidden_cross!r} in {skill_name}/{md_file.name}",
                        )
                    for raw_target in LINK_PATTERN.findall(content):
                        self.assertFalse(
                            raw_target.startswith(("http://", "https://")),
                            f"Skill bundle should not depend on external URLs: {raw_target}",
                        )
                        target_path = raw_target.split("#", 1)[0]
                        self.assertFalse(Path(target_path).is_absolute(), f"Link must be relative: {raw_target}")
                        resolved = (md_file.parent / target_path).resolve()
                        self.assertTrue(resolved.is_file(), f"Broken relative link {raw_target} in {md_file.name}")
                        self.assertTrue(
                            resolved.is_relative_to(bundle_root),
                            f"Link escapes skill bundle: {raw_target} in {md_file.name}",
                        )
                        if md_file == skill_md:
                            rel = resolved.relative_to(bundle_root)
                            self.assertLessEqual(len(rel.parts), 2, f"SKILL.md links should stay one level deep: {rel}")

    def test_skill_bundle_has_no_checkout_assumptions(self):
        with tempfile.TemporaryDirectory() as tmp:
            bundle = _copy_skill(Path(tmp))
            forbidden = ("<bridge_dir>", "$bridge_dir", ".venv/bin/babojubus", "docs/reference.md")
            for md_file in bundle.rglob("*.md"):
                text = md_file.read_text(encoding="utf-8")
                for token in forbidden:
                    self.assertNotIn(token, text, f"Found forbidden checkout token {token!r} in {md_file.name}")

    def test_skill_bundle_covers_cli_mcp_and_recovery_invariants(self):
        with tempfile.TemporaryDirectory() as tmp:
            bundle = _copy_skill(Path(tmp))
            skill_text = (bundle / "SKILL.md").read_text(encoding="utf-8")
            workflow_text = (bundle / "references" / "workflow.md").read_text(encoding="utf-8")
            combined = "\n".join(p.read_text(encoding="utf-8") for p in sorted(bundle.rglob("*.md")))

            self.assertNotIn("```bash", skill_text)

            required_tokens = [
                "prepare",
                "dispatch",
                "status",
                "--config",
                "--worker",
                "--repo",
                "--role",
                "--effort",
                "--base",
                "--head",
                "--include=",
                "--artifact",
                "--channel",
                "--end-of-options",
                "BABOJUBUS_CONFIG",
                "dot-bridge-dispatcher",
                "bridge_batch_send",
                "bridge_batch_status",
                "bridge_add_instruction",
                "bridge_reassign_task",
                "bridge_ring_doorbell",
                "submission_hash",
                "Skips `$cli` and `$config` discovery completely",
                "literal **absolute** `--config`",
                "readOnlyHint=False",
                "total deadline or max poll count",
                "Unknown batch.",
                "Unknown worker.",
                "This batch ID was already used for a different submission.",
                "umask 077",
                "chmod 700",
                "pending",
                "sending",
                "uncertain",
                "disabled",
                "Do not install, configure, or modify the bridge environment.",
                "GIT_DIR",
                "GIT_WORK_TREE",
                "never fall back between MCP and CLI",
                "Non-retryable or unclassified dispatch error",
                "deleted diff lines",
                "never sourced or executed",
                "6 active leases",
                "channel=channel",
            ]
            for token in required_tokens:
                self.assertIn(token, combined, f"Expected invariant/token {token!r} missing from skill bundle.")

            terminal_outcomes = "`completed`, `unverified`, or `blocked`"
            legacy_findings = "Legacy `blocked` results may contain full findings."
            step_four = skill_text.partition("\n## 4. ")[2].partition("\n## 5. ")[0]
            self.assertIn(f"**Done when** every task has reached {terminal_outcomes}", step_four)
            self.assertIn("Read `result.body` for all three outcomes.", step_four)
            self.assertIn(legacy_findings, step_four)

            delivery_states = workflow_text.partition("\n## 4. Delivery states and error recovery\n")[2]
            expected_rows = {
                '`notification.state == "accepted"`': f"Poll task `state` until {terminal_outcomes}",
                'Task `state == "completed"`': "Worker reports an answer with verified matching execution evidence.",
                'Task `state == "unverified"`': "Worker produced an answer with missing, partial, or mismatched execution evidence.",
                'Task `state == "blocked"`': legacy_findings,
            }
            for label, phrase in expected_rows.items():
                with self.subTest(row=label):
                    self.assertRegex(delivery_states, rf"(?m)^\| {re.escape(label)} \| [^\n]*{re.escape(phrase)}")
            self.assertIn("Terminal tasks are ineligible for follow-ups", delivery_states)
            self.assertIn("A fresh review requires a new authorized batch.", delivery_states)

    def test_public_docs_state_independent_access_not_isolation(self):
        texts = {
            "README.md": (REPO_ROOT / "README.md").read_text(encoding="utf-8"),
            "docs/architecture.md": (REPO_ROOT / "docs" / "architecture.md").read_text(encoding="utf-8"),
            "docs/reference.md": (REPO_ROOT / "docs" / "reference.md").read_text(encoding="utf-8"),
            "skills/babojubus/SKILL.md": (SKILL_SOURCE / "SKILL.md").read_text(encoding="utf-8"),
            "skills/babojubus/references/workflow.md": (SKILL_SOURCE / "references" / "workflow.md").read_text(encoding="utf-8"),
            "dot-instructions.md": (REPO_ROOT / "dot-instructions.md").read_text(encoding="utf-8"),
        }
        obsolete = (
            "without giving the remote worker direct access",
            "Dot receives only Git blobs",
            "never the live workspace",
            "Workers can only inspect the selected Git snapshots",
            "Scoped, secret-free snapshots",
        )
        for name, text in texts.items():
            for phrase in obsolete:
                self.assertNotIn(phrase, text, f"Obsolete capability/isolation claim in {name}: {phrase!r}")
        for name, phrase in (
            ("README.md", "neither grants nor restricts independent Git"),
            ("README.md", "not a sandbox"),
            ("docs/architecture.md", "Local packaging boundary (`prepare`)"),
            ("docs/architecture.md", "not a Git or filesystem permission boundary"),
            ("docs/reference.md", "not a Git or filesystem permission boundary"),
            ("skills/babojubus/SKILL.md", "Scoped payloads, independent permissions"),
            ("skills/babojubus/SKILL.md", "no automatic scanner"),
            ("skills/babojubus/references/workflow.md", "screen the exact frozen task JSON"),
            ("skills/babojubus/references/workflow.md", "destination approval"),
            ("skills/babojubus/references/workflow.md", "Preparation and submission are **separate steps**"),
        ):
            self.assertIn(phrase, texts[name], f"Missing independent-access wording in {name}: {phrase!r}")

    def test_skill_separates_prepare_only_and_submission_branch_before_dispatch(self):
        skill_text = (SKILL_SOURCE / "SKILL.md").read_text(encoding="utf-8")
        step_three = skill_text.partition("\n## 3. ")[2].partition("\n## 4. ")[0]
        self.assertTrue(step_three, "Expected Step 3 in SKILL.md")
        local_heading = "### Local preparation (all requests)"
        submission_heading = "### Submission branch (required before either CLI or MCP dispatch)"
        self.assertIn(local_heading, step_three)
        self.assertIn(submission_heading, step_three)
        local_branch, separator, submission_branch = step_three.partition(submission_heading)
        self.assertTrue(separator)
        local_only = local_branch.partition(local_heading)[2]
        for token in (
            "Requires only `$cli`",
            "`$config`, `$worker`, `$channel`, `batch_id`, destination approval, and notice checks are not required yet",
            "If the request is `prepare`-only, stop here",
        ):
            self.assertIn(token, local_only)
        screening = submission_branch.find("Pre-dispatch screening and approval")
        validation = submission_branch.find("Validate manifest")
        cli_dispatch = submission_branch.find("Dispatch (CLI)")
        mcp_dispatch = submission_branch.find("Dispatch (MCP)")
        self.assertGreaterEqual(screening, 0)
        self.assertGreater(validation, screening)
        self.assertGreater(cli_dispatch, validation)
        self.assertGreater(mcp_dispatch, validation)
        self.assertIn("zero dispatch and no cleanup", submission_branch[validation:cli_dispatch])

    @unittest.skipIf(sys.platform == "win32" or shutil.which("bash") is None, "Bash recipe test requires POSIX bash")
    def test_workflow_bash_recipe_handles_success_conflict_replay_multitask_and_interrupt(self):
        workflow_text = (SKILL_SOURCE / "references" / "workflow.md").read_text(encoding="utf-8")
        blocks = BASH_BLOCK_PATTERN.findall(workflow_text)
        self.assertEqual(len(blocks), 2, "Expected separate prepare and submit ```bash recipes in references/workflow.md")
        prepare_recipe, submit_recipe = blocks
        self.assertNotIn('dispatch "', prepare_recipe, "Prepare recipe must not dispatch")
        self.assertIn("dispatch", submit_recipe)

        cases = [
            ("ok", False, "-dash-file.py"),
            ("ok", False, "한글-파일.py"),
            ("cancelled", False, "-dash-file.py"),
            ("conflict", False, "-dash-file.py"),
            ("conflict-with-warning", False, "-dash-file.py"),
            ("config-error", False, "-dash-file.py"),
            ("unclassified-error", False, "-dash-file.py"),
            ("empty-error", False, "-dash-file.py"),
            ("mixed-diagnostic", False, "-dash-file.py"),
            ("prepare-fail", False, "-dash-file.py"),
            ("flaky", True, "-dash-file.py"),
            ("always-fail", True, "-dash-file.py"),
            ("sigterm", False, "-dash-file.py"),
        ]
        for mode, multi_task, first_file in cases:
            with self.subTest(mode=mode, multi_task=multi_task, first_file=first_file), tempfile.TemporaryDirectory() as tmp:
                tmp_path = Path(tmp)
                second_file = "second.py"
                repo = _init_tiny_repo(tmp_path, filenames=(first_file, second_file))
                fake_cli = _write_fake_cli(tmp_path)
                state_dir = tmp_path / "state"
                state_dir.mkdir()
                work_root = tmp_path / "tmp"
                work_root.mkdir()
                (tmp_path / "config.json").write_text("{}\n", encoding="utf-8")

                extra_env = {
                    "TMPDIR": str(work_root),
                    "FAKE_STATE_DIR": str(state_dir),
                    "FAKE_MODE": mode,
                    "cli": str(fake_cli),
                    "config": str(tmp_path / "config.json"),
                    "target_dir": str(repo),
                    "base_ref": "HEAD",
                    "head_ref": "HEAD",
                    "project": "BaboJUBus",
                    "batch_id": f"batch-{mode}",
                    "worker": "personal-dot",
                    "channel": "auto",
                    "first_instruction": "한글 경로 변경사항 검토." if first_file.startswith("한글") else "Review first change.",
                    "first_file": first_file,
                }
                if multi_task:
                    extra_env["second_instruction"] = "Review second change."
                    extra_env["second_file"] = second_file
                env = _isolated_git_env(extra_env)

                def read_calls():
                    calls_file = state_dir / "calls.jsonl"
                    if not calls_file.exists():
                        return []
                    return [
                        json.loads(line)
                        for line in calls_file.read_text(encoding="utf-8").splitlines()
                    ]

                prepared = subprocess.run(
                    ["bash", "-c", "sleep() { :; }\n" + prepare_recipe], env=env, capture_output=True, text=True,
                )
                calls_before_submit = read_calls()
                prepare_calls = [c for c in calls_before_submit if c["cmd"] == "prepare"]
                remaining_dirs = list(work_root.glob("babojubus.*"))
                expected_tasks = 2 if multi_task else 1

                if mode == "prepare-fail":
                    self.assertNotEqual(prepared.returncode, 0)
                    self.assertEqual([c for c in calls_before_submit if c["cmd"] == "dispatch"], [])
                    self.assertEqual(len(prepare_calls), 1, "Prepare failure must stop before any dispatch.")
                    continue

                self.assertEqual(prepared.returncode, 0, prepared.stderr)
                self.assertEqual(len(prepare_calls), expected_tasks, "Prepare step must never run dispatch or re-run prepare.")
                self.assertEqual([c["cmd"] for c in calls_before_submit], ["prepare"] * expected_tasks)
                self.assertIn(f"--include={first_file}", prepare_calls[0]["args"])
                if multi_task:
                    self.assertIn(f"--include={second_file}", prepare_calls[1]["args"])
                self.assertIn("Prepared task directory:", prepared.stderr)
                self.assertEqual(len(remaining_dirs), 1, "Prepared directory must remain until approved submission succeeds.")
                prepared_dir = remaining_dirs[0]
                self.assertEqual(stat.S_IMODE(prepared_dir.stat().st_mode), 0o700)
                approved_payloads = [
                    (prepared_dir / f"task-{index}.json").read_text(encoding="utf-8")
                    for index in range(1, expected_tasks + 1)
                ]

                if mode == "cancelled":
                    self.assertEqual([c["cmd"] for c in calls_before_submit], ["prepare"] * expected_tasks)
                    self.assertTrue(prepared_dir.exists(), "Canceling before approval must preserve prepared files.")
                    self.assertEqual(read_calls(), calls_before_submit, "Canceling must not dispatch.")
                    continue

                submit_env = {**env, "work": str(prepared_dir)}
                result = subprocess.run(
                    ["bash", "-c", "sleep() { :; }\n" + submit_recipe], env=submit_env, capture_output=True, text=True,
                )
                calls = read_calls()
                dispatch_calls = [c for c in calls if c["cmd"] == "dispatch"]
                status_calls = [c for c in calls if c["cmd"] == "status"]
                remaining_dirs = list(work_root.glob("babojubus.*"))

                self.assertEqual(len([c for c in calls if c["cmd"] == "prepare"]), expected_tasks, "Recipe must never re-run prepare.")
                self.assertEqual(status_calls, [], "Recipe must not treat status existence as submission success.")
                for dispatch_call in dispatch_calls:
                    self.assertEqual(dispatch_call["payloads"], approved_payloads, "Must submit only the exact approved payloads.")

                if mode == "ok":
                    self.assertEqual(result.returncode, 0, result.stderr)
                    self.assertEqual(json.loads(result.stdout)["batch_id"], "batch-ok")
                    self.assertEqual(len(dispatch_calls), 1)
                    dispatched_task = json.loads(dispatch_calls[0]["payloads"][0])
                    self.assertEqual(dispatched_task["instruction"].strip(), extra_env["first_instruction"])
                    self.assertEqual(remaining_dirs, [], "Temp dir must be removed after confirmed success.")
                elif mode in ("conflict", "conflict-with-warning"):
                    self.assertNotEqual(result.returncode, 0)
                    self.assertEqual(result.stdout, "")
                    self.assertIn("Batch ID conflict", result.stderr)
                    self.assertEqual(len(dispatch_calls), 1, "Must fail immediately on batch_id conflict without retry.")
                    self.assertEqual(len(remaining_dirs), 1)
                elif mode in ("config-error", "unclassified-error", "empty-error", "mixed-diagnostic"):
                    self.assertNotEqual(result.returncode, 0)
                    self.assertEqual(result.stdout, "")
                    self.assertIn("Non-retryable or unclassified dispatch error", result.stderr)
                    self.assertEqual(len(dispatch_calls), 1, "Must fail immediately on non-retryable/unclassified errors without retry.")
                    self.assertEqual(len(remaining_dirs), 1)
                elif mode == "flaky":
                    self.assertEqual(result.returncode, 0, result.stderr)
                    self.assertEqual(json.loads(result.stdout)["batch_id"], "batch-flaky")
                    self.assertEqual(len(dispatch_calls), 2)
                    self.assertEqual(dispatch_calls[0]["args"], dispatch_calls[1]["args"])
                    self.assertEqual(dispatch_calls[0]["payloads"], dispatch_calls[1]["payloads"])
                    self.assertEqual(len(dispatch_calls[0]["payloads"]), 2)
                    self.assertEqual(remaining_dirs, [], "Temp dir must be removed once replay succeeds.")
                elif mode in ("always-fail", "sigterm"):
                    self.assertNotEqual(result.returncode, 0)
                    self.assertEqual(result.stdout, "")
                    self.assertEqual(len(remaining_dirs), 1, "Original payloads must be preserved on unresolved failure.")
                    preserved = remaining_dirs[0]
                    self.assertEqual(stat.S_IMODE(preserved.stat().st_mode), 0o700)
                    if mode == "always-fail":
                        self.assertIn(str(preserved), result.stderr)
                    manifest = (preserved / "bindings.txt").read_text(encoding="utf-8")
                    self.assertIn(f"cli={fake_cli}\n", manifest)
                    self.assertIn(f"config={tmp_path / 'config.json'}\n", manifest)
                    self.assertIn(f"batch_id=batch-{mode}\n", manifest)
                    self.assertIn("worker=personal-dot\n", manifest)
                    self.assertIn("channel=auto\n", manifest)
                    self.assertIn(f"task={preserved / 'task-1.json'}\n", manifest)
                    if multi_task:
                        self.assertIn(f"task={preserved / 'task-2.json'}\n", manifest)
                        self.assertEqual(dispatch_calls[0]["args"], dispatch_calls[1]["args"])
                        self.assertEqual(dispatch_calls[0]["payloads"], dispatch_calls[1]["payloads"])

    @unittest.skipIf(sys.platform == "win32" or shutil.which("bash") is None, "Bash recipe test requires POSIX bash")
    def test_public_doc_examples_preserve_payloads_and_bindings_on_failure(self):
        readme_text = (REPO_ROOT / "README.md").read_text(encoding="utf-8")
        ref_text = (REPO_ROOT / "docs" / "reference.md").read_text(encoding="utf-8")
        workflow_blocks = BASH_BLOCK_PATTERN.findall(
            (SKILL_SOURCE / "references" / "workflow.md").read_text(encoding="utf-8"),
        )
        self.assertEqual(len(workflow_blocks), 2)
        _, submit_recipe = workflow_blocks

        readme_all = BASH_BLOCK_PATTERN.findall(readme_text)
        readme_prepare_blocks = [b for b in readme_all if "prepare" in b and "bindings.txt" in b]
        readme_submit_blocks = [b for b in readme_all if "dispatch" in b]
        readme_status_blocks = [b for b in readme_all if 'status "test-none-1"' in b]
        ref_all = BASH_BLOCK_PATTERN.findall(ref_text)
        ref_prepare_blocks = [b for b in ref_all if "prepare" in b and "bindings.txt" in b]
        ref_submit_blocks = [b for b in ref_all if "dispatch" in b]
        ref_status_blocks = [
            b for b in re.findall(r"```sh\n(.*?)\n```", ref_text, re.DOTALL) if "status review-round-1" in b
        ]
        self.assertEqual(len(readme_prepare_blocks), 1, "Expected one prepare example in README.md")
        self.assertEqual(readme_submit_blocks, [], "README should link to the validated submit recipe instead of duplicating dispatch arguments")
        self.assertEqual(len(readme_status_blocks), 1, "Expected one test-none-1 status example in README.md")
        self.assertEqual(len(ref_prepare_blocks), 1, "Expected one prepare example in docs/reference.md")
        self.assertEqual(ref_submit_blocks, [], "reference should link to the validated submit recipe instead of duplicating dispatch arguments")
        self.assertEqual(len(ref_status_blocks), 1, "Expected one status example in docs/reference.md")
        self.assertIn("workflow reference", readme_text)
        self.assertIn("workflow reference", ref_text)

        for doc_name, prepare_block, tasks, batch_id, channel, status_block in (
            ("README.md", readme_prepare_blocks[0], ("task-1.json",), "test-none-1", "none", readme_status_blocks[0]),
            ("docs/reference.md", ref_prepare_blocks[0], ("app.json", "tests.json"), "review-round-1", "auto", ref_status_blocks[0]),
        ):
            for mode in ("ok", "always-fail"):
                with self.subTest(doc=doc_name, mode=mode), tempfile.TemporaryDirectory() as tmp:
                    tmp_path = Path(tmp)
                    repo = _init_tiny_repo(
                        tmp_path,
                        filenames=("path/to/changed-file.py", "src/app.py", "tests/test_app.py"),
                        commits=2,
                    )
                    request_file = tmp_path / "review-request.md"
                    request_file.write_text("Review the changes.\n", encoding="utf-8")
                    fake_cli = _write_fake_cli(tmp_path)
                    state_dir = tmp_path / "state"
                    state_dir.mkdir()
                    work_root = tmp_path / "tmp"
                    work_root.mkdir()
                    cfg = tmp_path / "config.json"
                    cfg.write_text("{}\n", encoding="utf-8")

                    prefix = ""
                    if doc_name == "README.md":
                        # Mirror the README "Pin your CLI and config paths" step in each shell (no pre-seeded env).
                        prefix = f"cli={shlex.quote(str(fake_cli))}\nconfig={shlex.quote(str(cfg))}\n"

                    def render(block):
                        return (
                            (prefix + block)
                            .replace("/absolute/path/to/babojubus", str(fake_cli))
                            .replace("/absolute/private/path/to/config.json", str(cfg))
                            .replace("/path/to/your-repo", str(repo))
                            .replace("/path/to/repo", str(repo))
                            .replace("/path/to/review-request.md", str(request_file))
                        )

                    def read_calls():
                        calls_file = state_dir / "calls.jsonl"
                        return [
                            json.loads(line)
                            for line in calls_file.read_text(encoding="utf-8").splitlines()
                        ]

                    env = _isolated_git_env({
                        "TMPDIR": str(work_root),
                        "FAKE_STATE_DIR": str(state_dir),
                        "FAKE_MODE": mode,
                    })
                    env.pop("cli", None)
                    env.pop("config", None)
                    prepared = subprocess.run(["bash", "-c", render(prepare_block)], env=env, capture_output=True, text=True)
                    self.assertEqual(prepared.returncode, 0, prepared.stderr)
                    self.assertIn("Prepared task directory:", prepared.stderr)
                    remaining_dirs = list(work_root.glob("babojubus.*"))
                    self.assertEqual(len(remaining_dirs), 1)
                    preserved = remaining_dirs[0].resolve()
                    self.assertEqual(stat.S_IMODE(preserved.stat().st_mode), 0o700)
                    calls_after_prepare = read_calls()
                    self.assertEqual([c["cmd"] for c in calls_after_prepare], ["prepare"] * len(tasks))
                    approved_payloads = [(preserved / task).read_text(encoding="utf-8") for task in tasks]

                    # Canceling before approval means not running the submit recipe; prepared files remain and nothing is dispatched.
                    self.assertTrue(preserved.exists())
                    self.assertEqual(read_calls(), calls_after_prepare)

                    submit_env = {
                        **env,
                        "work": str(preserved),
                        "cli": str(fake_cli),
                        "config": str(cfg),
                        "batch_id": batch_id,
                        "worker": "personal-dot",
                        "channel": channel,
                    }
                    submit_script = (
                        f"cli={shlex.quote(str(fake_cli))}\nconfig={shlex.quote(str(cfg))}\n"
                        + "sleep() { :; }\n" + submit_recipe
                        + (f"\n{render(status_block)}" if mode == "ok" else "")
                    )
                    result = subprocess.run(["bash", "-c", submit_script], env=submit_env, capture_output=True, text=True)
                    remaining_dirs = list(work_root.glob("babojubus.*"))
                    calls = read_calls()
                    dispatch_calls = [c for c in calls if c["cmd"] == "dispatch"]
                    for dispatch_call in dispatch_calls:
                        self.assertEqual(dispatch_call["payloads"], approved_payloads)

                    if mode == "ok":
                        self.assertEqual(result.returncode, 0, result.stderr)
                        self.assertEqual(remaining_dirs, [])
                        status_call = next(c for c in calls if c["cmd"] == "status")
                        self.assertEqual(dispatch_calls[0]["args"][1], str(cfg))
                        self.assertEqual(status_call["args"][1], str(cfg))
                    else:
                        self.assertNotEqual(result.returncode, 0)
                        self.assertEqual(len(remaining_dirs), 1)
                        self.assertEqual(remaining_dirs[0].resolve(), preserved)
                        manifest = (preserved / "bindings.txt").read_text(encoding="utf-8")
                        self.assertIn(f"cli={fake_cli}\n", manifest)
                        self.assertIn(f"config={cfg}\n", manifest)
                        self.assertIn(f"work={preserved}\n", manifest)
                        self.assertIn(f"batch_id={batch_id}\n", manifest)
                        self.assertIn("worker=personal-dot\n", manifest)
                        self.assertIn(f"channel={channel}\n", manifest)
                        self.assertIn(f"task_count={len(tasks)}\n", manifest)
                        self.assertIn("task_sha256=", manifest)
                        self.assertIn("task=", manifest)

    @unittest.skipIf(sys.platform == "win32" or shutil.which("bash") is None, "Bash recipe test requires POSIX bash")
    def test_workflow_submit_rejects_approval_binding_payload_and_manifest_mismatches(self):
        workflow_text = (SKILL_SOURCE / "references" / "workflow.md").read_text(encoding="utf-8")
        prepare_recipe, submit_recipe = BASH_BLOCK_PATTERN.findall(workflow_text)
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            first_file, second_file = "-dash-file.py", "second.py"
            repo = _init_tiny_repo(tmp_path, filenames=(first_file, second_file))
            fake_cli = _write_fake_cli(tmp_path)
            state_dir = tmp_path / "state"
            state_dir.mkdir()
            work_root = tmp_path / "tmp"
            work_root.mkdir()
            cfg = tmp_path / "config.json"
            cfg.write_text("{}\n", encoding="utf-8")
            env = _isolated_git_env({
                "TMPDIR": str(work_root),
                "FAKE_STATE_DIR": str(state_dir),
                "FAKE_MODE": "ok",
                "cli": str(fake_cli),
                "config": str(cfg),
                "target_dir": str(repo),
                "base_ref": "HEAD",
                "head_ref": "HEAD",
                "project": "BaboJUBus",
                "batch_id": "batch-approval",
                "worker": "personal-dot",
                "channel": "auto",
                "first_instruction": "Review first change.",
                "first_file": first_file,
                "second_instruction": "Review second change.",
                "second_file": second_file,
            })
            prepared = subprocess.run(
                ["bash", "-c", "sleep() { :; }\n" + prepare_recipe], env=env, capture_output=True, text=True,
            )
            self.assertEqual(prepared.returncode, 0, prepared.stderr)
            prepared_dir = next(work_root.glob("babojubus.*")).resolve()
            manifest_path = prepared_dir / "bindings.txt"
            original_manifest = manifest_path.read_text(encoding="utf-8")
            original_payloads = {
                name: (prepared_dir / name).read_text(encoding="utf-8")
                for name in ("task-1.json", "task-2.json")
            }
            base_env = {
                **env,
                "work": str(prepared_dir),
                "cli": str(fake_cli),
                "config": str(cfg),
                "batch_id": "batch-approval",
                "worker": "personal-dot",
                "channel": "auto",
            }

            def restore():
                manifest_path.write_text(original_manifest, encoding="utf-8")
                for name, content in original_payloads.items():
                    (prepared_dir / name).write_text(content, encoding="utf-8")

            def dispatch_count():
                calls_file = state_dir / "calls.jsonl"
                if not calls_file.exists():
                    return 0
                return sum(
                    1 for line in calls_file.read_text(encoding="utf-8").splitlines()
                    if json.loads(line)["cmd"] == "dispatch"
                )

            def run_submit(overrides=None, *, manifest_text=None):
                if manifest_text is not None:
                    manifest_path.write_text(manifest_text, encoding="utf-8")
                before = dispatch_count()
                result = subprocess.run(
                    ["bash", "-c", "sleep() { :; }\n" + submit_recipe],
                    env={**base_env, **(overrides or {})}, capture_output=True, text=True,
                )
                return result, before, dispatch_count()

            wrong_dir = tmp_path / "wrong"
            wrong_dir.mkdir(mode=0o700)
            shutil.copy2(manifest_path, wrong_dir / "bindings.txt")
            other_cfg = tmp_path / "other.json"
            other_cfg.write_text("{}\n", encoding="utf-8")
            lines = original_manifest.splitlines()
            truncated_task = "\n".join(lines[:-2]) + "\n"
            missing_key = "".join(f"{line}\n" for line in lines if not line.startswith("config="))
            duplicate_key = original_manifest + "worker=personal-dot\n"
            count_mismatch = original_manifest.replace("task_count=2\n", "task_count=3\n")
            cut_final_record = original_manifest.rsplit("task_sha256=", 1)[0] + "task_sha256=abcd"

            cases = [
                ("changed-config", {"config": str(other_cfg)}, None, "Approved config does not match"),
                ("changed-worker", {"worker": "other-dot"}, None, "Approved worker does not match"),
                ("wrong-directory", {"work": str(wrong_dir.resolve())}, None, "Approved work directory does not match"),
                ("missing-final-newline", {}, original_manifest.rstrip("\n"), "lacks a trailing newline"),
                ("cut-final-record", {}, cut_final_record, "lacks a trailing newline"),
                ("truncated-complete-task", {}, truncated_task, "task count does not match"),
                ("duplicate-key", {}, duplicate_key, "Duplicate manifest key"),
                ("missing-key", {}, missing_key, "missing a required binding key"),
                ("count-mismatch", {}, count_mismatch, "task count does not match"),
            ]
            for name, overrides, manifest_text, expected_error in cases:
                with self.subTest(case=name):
                    restore()
                    result, before, after = run_submit(overrides, manifest_text=manifest_text)
                    self.assertNotEqual(result.returncode, 0, f"{name} should fail")
                    self.assertIn(expected_error, result.stderr)
                    self.assertEqual(after, before, f"{name} must not dispatch")
                    self.assertTrue(prepared_dir.exists(), f"{name} must not remove prepared directory")
                    self.assertTrue((prepared_dir / "bindings.txt").is_file())
            self.assertTrue(wrong_dir.exists(), "Rejected wrong directory must also remain untouched")

            with self.subTest(case="changed-payload"):
                restore()
                task_path = prepared_dir / "task-1.json"
                task_path.write_text(original_payloads["task-1.json"] + " ", encoding="utf-8")
                result, before, after = run_submit()
                self.assertNotEqual(result.returncode, 0)
                self.assertIn("Task payload changed after approval", result.stderr)
                self.assertEqual(after, before)
                self.assertTrue(prepared_dir.exists())
                self.assertTrue(task_path.exists(), "Changed payload must not be removed")
            restore()

    @unittest.skipIf(sys.platform == "win32" or shutil.which("bash") is None, "Bash recipe test requires POSIX bash")
    def test_fixture_and_recipe_do_not_touch_external_git_repo_when_git_env_is_set(self):
        workflow_text = (SKILL_SOURCE / "references" / "workflow.md").read_text(encoding="utf-8")
        recipe = BASH_BLOCK_PATTERN.search(workflow_text).group(1)

        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            external_root = tmp_path / "external"
            external_root.mkdir()
            external_repo = _init_tiny_repo(external_root, filenames=("sentinel.txt",))
            ext_git_dir = external_repo / ".git"
            ext_head_before = subprocess.run(
                ["git", "-C", str(external_repo), "rev-parse", "HEAD"],
                env=_isolated_git_env(), capture_output=True, text=True, check=True,
            ).stdout
            ext_index_before = (ext_git_dir / "index").read_bytes()

            poisoned_env = {
                "GIT_DIR": str(ext_git_dir),
                "GIT_WORK_TREE": str(external_repo),
                "GIT_INDEX_FILE": str(ext_git_dir / "index"),
            }
            with patch.dict(os.environ, poisoned_env):
                fixture_root = tmp_path / "fixture"
                fixture_root.mkdir()
                repo = _init_tiny_repo(fixture_root, filenames=("app.py",))
                target_head_sha = subprocess.run(
                    ["git", "-C", str(repo), "rev-parse", "HEAD"],
                    env=_isolated_git_env(), capture_output=True, text=True, check=True,
                ).stdout.strip()
                self.assertNotEqual(target_head_sha, ext_head_before.strip())
                fake_cli = _write_fake_cli(fixture_root)
                state_dir = fixture_root / "state"
                state_dir.mkdir()
                work_root = fixture_root / "tmp"
                work_root.mkdir()
                # Feed poisoned GIT_* variables directly into the real recipe environment.
                env = _isolated_git_env({
                    **poisoned_env,
                    "TMPDIR": str(work_root),
                    "FAKE_STATE_DIR": str(state_dir),
                    "FAKE_MODE": "ok",
                    "cli": str(fake_cli),
                    "config": str(fixture_root / "config.json"),
                    "target_dir": str(repo),
                    "base_ref": "HEAD",
                    "head_ref": "HEAD",
                    "project": "BaboJUBus",
                    "batch_id": "batch-isolated",
                    "worker": "personal-dot",
                    "channel": "auto",
                    "first_instruction": "Review.",
                    "first_file": "app.py",
                })
                result = subprocess.run(["bash", "-c", recipe], env=env, capture_output=True, text=True)
                self.assertEqual(result.returncode, 0, result.stderr)
                calls = [
                    json.loads(line)
                    for line in (state_dir / "calls.jsonl").read_text(encoding="utf-8").splitlines()
                ]
                prepare_args = next(c for c in calls if c["cmd"] == "prepare")["args"]
                self.assertEqual(prepare_args[prepare_args.index("--repo") + 1], str(repo.resolve()))
                self.assertEqual(prepare_args[prepare_args.index("--base") + 1], target_head_sha)
                self.assertEqual(prepare_args[prepare_args.index("--head") + 1], target_head_sha)

            ext_head_after = subprocess.run(
                ["git", "-C", str(external_repo), "rev-parse", "HEAD"],
                env=_isolated_git_env(), capture_output=True, text=True, check=True,
            ).stdout
            ext_index_after = (ext_git_dir / "index").read_bytes()
            self.assertEqual(ext_head_before, ext_head_after)
            self.assertEqual(ext_index_before, ext_index_after)


if __name__ == "__main__":
    unittest.main()
