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
    ("babojubus", tuple(f"references/{name}.md" for name in
                        ("prepare", "workflow", "bindings", "dispatch", "status", "follow-up", "recovery"))),
    ("ask-babo", ("references/concepts.md", "references/troubleshooting.md")),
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


HEADING_PATTERN = re.compile(r"^(#{1,6})\s+")
LIST_ITEM_PATTERN = re.compile(r"^(\s*)(?:>\s*)?(?:[-*]|\d+\.)\s+")


def _heading_index(lines, heading):
    matches = [index for index, line in enumerate(lines) if line.rstrip() == heading]
    if len(matches) != 1:
        raise AssertionError(f"Expected exactly one heading {heading!r}, found {len(matches)}")
    return matches[0]


def _heading_level(line):
    match = HEADING_PATTERN.match(line)
    return len(match.group(1)) if match else None


def _section(text, heading):
    lines = text.splitlines()
    start = _heading_index(lines, heading)
    level = _heading_level(lines[start])
    for index in range(start + 1, len(lines)):
        next_level = _heading_level(lines[index])
        if next_level is not None and next_level <= level:
            return "\n".join(lines[start + 1:index])
    return "\n".join(lines[start + 1:])


def _between_headings(text, start_heading, end_heading):
    lines = text.splitlines()
    start = _heading_index(lines, start_heading)
    end = _heading_index(lines, end_heading)
    if start >= end:
        raise AssertionError(f"Expected {start_heading!r} before {end_heading!r}")
    following_headings = [index for index in range(start + 1, len(lines)) if _heading_level(lines[index]) is not None]
    if not following_headings or following_headings[0] != end:
        raise AssertionError(f"Expected {end_heading!r} to be the first heading after {start_heading!r}")
    return "\n".join(lines[start + 1:end])


def _item_block(text, marker):
    lines = text.splitlines()
    matches = [index for index, line in enumerate(lines) if marker in line]
    if len(matches) != 1:
        raise AssertionError(f"Expected exactly one item for {marker!r}, found {len(matches)}")
    start = matches[0]
    list_match = LIST_ITEM_PATTERN.match(lines[start])
    if not list_match:
        raise AssertionError(f"Expected {marker!r} to start a list item")
    indent = len(list_match.group(1))
    end = start + 1
    while end < len(lines):
        line = lines[end]
        if not line.strip() or _heading_level(line) is not None:
            break
        next_match = LIST_ITEM_PATTERN.match(line)
        if next_match and len(next_match.group(1)) <= indent:
            break
        end += 1
    return "\n".join(lines[start:end])


def _blockquote_block(text, marker):
    lines = text.splitlines()
    matches = [index for index, line in enumerate(lines) if marker in line]
    if len(matches) != 1:
        raise AssertionError(f"Expected exactly one blockquote section for {marker!r}, found {len(matches)}")
    start = matches[0]
    if not lines[start].lstrip().startswith(">"):
        raise AssertionError(f"Expected {marker!r} to start a blockquote")
    end = start + 1
    while end < len(lines) and lines[end].lstrip().startswith(">"):
        end += 1
    return "\n".join(lines[start:end])


def _starts_block(line):
    return bool(
        not line.strip() or _heading_level(line) is not None or LIST_ITEM_PATTERN.match(line)
        or line.lstrip().startswith((">", "|", "```"))
    )


def _paragraph(text, marker):
    lines = text.splitlines()
    matches = [index for index, line in enumerate(lines) if marker in line]
    if len(matches) != 1:
        raise AssertionError(f"Expected exactly one paragraph for {marker!r}, found {len(matches)}")
    start = matches[0]
    if _starts_block(lines[start]):
        raise AssertionError(f"Expected {marker!r} to start a paragraph")
    end = start + 1
    while end < len(lines) and not _starts_block(lines[end]):
        end += 1
    return "\n".join(lines[start:end])


def _table_row(text, prefix):
    if not prefix.startswith("|"):
        raise AssertionError(f"Table row prefix must start with '|': {prefix!r}")
    rows = [line for line in text.splitlines() if line.startswith(prefix)]
    if len(rows) != 1:
        raise AssertionError(f"Expected exactly one table row starting {prefix!r}, found {len(rows)}")
    return rows[0]


def _policy_sentence_matches(text, conditions, action):
    if isinstance(conditions, str):
        conditions = (conditions,)
    matches = []
    for sentence in re.split(r"(?<=[.!?])\s+|;\s*|\n+", text):
        lowered = sentence.lower()
        action_index = lowered.find(action.lower())
        if action_index == -1:
            continue
        position = 0
        first_condition_index = None
        ordered = True
        for condition in conditions:
            index = lowered.find(condition.lower(), position)
            if index == -1 or index >= action_index:
                ordered = False
                break
            if first_condition_index is None:
                first_condition_index = index
            position = index + len(condition)
        if not ordered:
            continue
        negated = r"\b(not|never|no|avoid|avoids|skip|skips|omit|omits|without)\b"
        if re.search(negated, lowered[first_condition_index:action_index]):
            continue
        if re.search(negated + r"\s+$", lowered[:first_condition_index]):
            continue
        matches.append(sentence.strip())
    return matches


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


def _write_task_specs(root: Path, specs: list[dict]) -> Path:
    for spec in specs:
        (root / spec["instruction_file"]).write_text("Review the selected file.\n", encoding="utf-8")
        for artifact in spec.get("artifacts", []):
            (root / artifact["file"]).write_text("Authorized review notes.\n", encoding="utf-8")
    spec_path = root / "tasks.json"
    spec_path.write_text(json.dumps(specs), encoding="utf-8")
    return spec_path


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
            sys.path.insert(0, __REPO_ROOT__)

            state_dir = Path(os.environ["FAKE_STATE_DIR"])
            log_file = state_dir / "calls.jsonl"
            args = sys.argv[1:]
            if args[:1] == ["--json-errors"]:
                args.pop(0)

            def record(entry):
                with log_file.open("a", encoding="utf-8") as handle:
                    handle.write(json.dumps(entry) + "\\n")

            if args and args[0] == "prepare":
                record({"cmd": "prepare", "args": args})
                from babojubus.__main__ import main
                main()
                sys.exit(0)

            assert len(args) >= 3 and args[0] == "--config", f"Unexpected args: {args}"
            subcommand = args[2]
            if subcommand == "manifest":
                record({"cmd": "manifest", "args": args})
                from babojubus.manifest import create_manifest

                def option(name, default=None):
                    return args[args.index(name) + 1] if name in args else default

                task_files = [Path(args[index + 1]) for index, value in enumerate(args) if value == "--task"]
                result = create_manifest(
                    Path(option("--work")), cli=option("--cli"), config=args[1],
                    batch_id=option("--batch-id"), worker=option("--worker"),
                    channel=option("--channel", "auto"), tasks=task_files,
                )
                print(json.dumps(result))
                sys.exit(0)

            if subcommand == "submit":
                record({"cmd": "submit", "args": args})
                work = Path(args[args.index("--work") + 1])
                approved = args[args.index("--approved-sha256") + 1]
                manifest = json.loads((work / "manifest.json").read_text(encoding="utf-8"))
                payloads = [Path(entry["path"]).read_text(encoding="utf-8") for entry in manifest["tasks"]]
                if "--dry-run" in args:
                    print(json.dumps({"verified": True, "tasks": len(payloads)}))
                    sys.exit(0)
                record({
                    "cmd": "submitted_payloads", "batch_id": args[3], "approved": approved,
                    "payloads": payloads, "args": args,
                })
                channel = args[args.index("--channel") + 1] if "--channel" in args else "auto"
                if channel == "none":
                    notice = {"state": "disabled", "detail": "Notification suppressed by channel=none."}
                else:
                    notice = {"state": "accepted", "transport": "mcp-events"}
                print(json.dumps({"batch_id": args[3], "notification": notice}))
                sys.exit(0)

            if subcommand == "dispatch":
                count_file = state_dir / "dispatch_count"
                attempt = int(count_file.read_text(encoding="utf-8")) + 1 if count_file.exists() else 1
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
        ).replace("__REPO_ROOT__", repr(str(REPO_ROOT))),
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

                self.assertNotIn("user-invocable", frontmatter)
                policy = bundle / "agents" / "openai.yaml"
                if skill_name == "babojubus":
                    self.assertNotIn("disable-model-invocation", frontmatter)
                    self.assertFalse(policy.exists())
                else:
                    self.assertEqual(frontmatter.get("disable-model-invocation"), "true")
                    self.assertEqual(policy.read_text(encoding="utf-8").strip(), "policy:\n  allow_implicit_invocation: false")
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
            workflow_text = (bundle / "references" / "recovery.md").read_text(encoding="utf-8")
            combined = "\n".join(p.read_text(encoding="utf-8") for p in sorted(bundle.rglob("*.md")))

            self.assertNotIn("```bash", skill_text)

            required_tokens = [
                "prepare",
                "dispatch",
                "status",
                "--config",
                "--worker",
                "--repo",
                "--at",
                "--effort",
                "--base",
                "--head",
                "--include=",
                "--artifact",
                "--channel",
                "--tasks-file",
                "--output-workspace",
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
                "0700",
                "0600",
                "pending",
                "sending",
                "uncertain",
                "disabled",
                "Do not install, configure, or modify the bridge environment.",
                "GIT_DIR",
                "GIT_WORK_TREE",
                "never fall back between MCP and CLI",
                "deleted diff lines",
                "6 active leases",
                "send_args",
                "manifest",
                "submit",
                "approved-sha256",
                "--dry-run",
                "--profile",
                "--model",
                "profiles.json",
                "profile_id",
                "task_version",
                "Legacy task format; prepare and approve a new v2 task.",
            ]
            for token in required_tokens:
                self.assertIn(token, combined, f"Expected invariant/token {token!r} missing from skill bundle.")

            terminal_outcomes = "`completed`, `unverified`, or `blocked`"
            legacy_findings = "Legacy `blocked` results may contain full findings."
            step_four = (bundle / "references/status.md").read_text(encoding="utf-8")
            self.assertIn(f"**Done when** every task has reached {terminal_outcomes}", step_four)
            self.assertIn("Read `result.body` for all three outcomes.", step_four)
            self.assertIn(legacy_findings, step_four)

            delivery_states = workflow_text.partition("\n## Delivery states and error recovery\n")[2]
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
        readme = (REPO_ROOT / "README.md").read_text(encoding="utf-8")
        architecture = (REPO_ROOT / "docs" / "architecture.md").read_text(encoding="utf-8")
        reference = (REPO_ROOT / "docs" / "reference.md").read_text(encoding="utf-8")
        dot_instructions = (REPO_ROOT / "dot-instructions.md").read_text(encoding="utf-8")
        babojubus_skill = (SKILL_SOURCE / "SKILL.md").read_text(encoding="utf-8")
        dispatch = (SKILL_SOURCE / "references/dispatch.md").read_text(encoding="utf-8")
        workflow = (SKILL_SOURCE / "references/workflow.md").read_text(encoding="utf-8")
        prepare = (SKILL_SOURCE / "references/prepare.md").read_text(encoding="utf-8")
        follow_up = (SKILL_SOURCE / "references/follow-up.md").read_text(encoding="utf-8")
        recovery = (SKILL_SOURCE / "references/recovery.md").read_text(encoding="utf-8")
        status = (SKILL_SOURCE / "references/status.md").read_text(encoding="utf-8")
        bindings = (SKILL_SOURCE / "references/bindings.md").read_text(encoding="utf-8")
        ask_skill = (SKILLS_ROOT / "ask-babo/SKILL.md").read_text(encoding="utf-8")
        ask_concepts = (SKILLS_ROOT / "ask-babo/references/concepts.md").read_text(encoding="utf-8")
        ask_troubleshooting = (SKILLS_ROOT / "ask-babo/references/troubleshooting.md").read_text(encoding="utf-8")
        setup_skill = (SKILLS_ROOT / "setup-babojubus/SKILL.md").read_text(encoding="utf-8")
        setup_connection = (SKILLS_ROOT / "setup-babojubus/references/connection.md").read_text(encoding="utf-8")
        setup_maintenance = (SKILLS_ROOT / "setup-babojubus/references/maintenance.md").read_text(encoding="utf-8")
        setup_verification = (SKILLS_ROOT / "setup-babojubus/references/verification.md").read_text(encoding="utf-8")
        texts = {
            "README.md": readme,
            "docs/architecture.md": architecture,
            "docs/reference.md": reference,
            "dot-instructions.md": dot_instructions,
            "skills/babojubus/SKILL.md": babojubus_skill,
            "dispatch": dispatch,
            "workflow": workflow,
            "prepare": prepare,
            "follow-up": follow_up,
            "recovery": recovery,
            "status": status,
            "bindings": bindings,
            "ask-babo": ask_skill,
            "ask-babo concepts": ask_concepts,
            "ask-babo troubleshooting": ask_troubleshooting,
            "setup-babojubus": setup_skill,
            "setup connection": setup_connection,
            "setup maintenance": setup_maintenance,
            "setup verification": setup_verification,
        }
        obsolete = (
            "without giving the remote worker direct access",
            "Dot receives only Git blobs",
            "never the live workspace",
            "Workers can only inspect the selected Git snapshots",
            "Scoped, secret-free snapshots",
            "do not use it for this task",
            "independent access may exist but must not be used",
            "No edits, project commands, outside reads or disclosure",
            "Report missing context without fetching",
            "policy permits using only the supplied task materials",
            "Workers are instructed to inspect only the supplied task materials",
        )
        for name, text in texts.items():
            for phrase in obsolete:
                self.assertNotIn(phrase, text, f"Obsolete capability/isolation or blanket prohibition in {name}: {phrase!r}")

        def require(name, source, *tokens):
            for token in tokens:
                self.assertIn(token, source, f"Missing conditional-access rule in {name}: {token!r}")

        readme_intro = _between_headings(readme, "# BaboJUBus", "## Requirements")
        require("README.md intro", readme_intro,
                "Snapshots are primary", "task text cannot expand review scope", "not a sandbox",
                "Read-only GitHub checks", "committed_paths", "docs/reference.md#prepare")
        require("README.md everyday use", _section(readme, "## Everyday use"),
                "No separate approval prompt is required", "allowed_paths", "committed_paths",
                "specifically named worker or explicitly authorized pool", "fall back")
        readme_rollout = _section(readme, "## Update and remove")
        require("README.md rollout", readme_rollout,
                "keep their original scope", "nonsensitive smoke test")
        self.assertTrue(_policy_sentence_matches(readme_rollout, ("mixed", "uncertain"), "keep to supplied snapshots"))
        require("README.md known limits", _section(readme, "## Known limits"),
                "read-only checks", "neither grants nor restricts independent Git",
                "cannot enforce, audit, or screen")
        require("docs/architecture.md data boundaries", _section(architecture, "## Data boundaries"),
                "Local packaging boundary (`prepare`)", "does not configure worker permissions",
                "enforce, audit, or screen independent reads", "not a permission boundary or sandbox",
                "neither granted nor restricted", "verifies neither repository identity nor fetched content",
                "committed_paths", "stay snapshot-only", "repository identity, pinning, or access is uncertain",
                "This controls payload retrieval only")
        reference_prepare = _section(reference, "### `prepare`")
        require("docs/reference.md prepare", reference_prepare,
                "not a Git or filesystem permission boundary or sandbox", "read-only checks",
                "committed_paths", "same repository", "pinned base/head commit SHAs",
                "attachment destinations are never treated as committed paths",
                "raw tasks without `committed_paths` stay snapshot-only",
                "scope metadata, not proof", "raw declarations are assertions, not proof",
                "independent trusted basis", "without a separate approval prompt", "authorize arbitrary URLs",
                "edits, pushes, comments, project commands, credential requests, or automatic permission expansion")
        require("docs/reference.md snapshot-only row", _table_row(reference_prepare, "| Snapshot-only task, raw task without `committed_paths`"),
                "Use supplied artifacts only", "do not fetch")
        require("docs/reference.md connected row", _table_row(reference_prepare, "| Connected GitHub available with an independent trusted basis for repository, pinned SHAs, and exact `committed_paths`"),
                "Prefer connected GitHub", "keep the snapshot primary")
        require("docs/reference.md fallback row", _table_row(reference_prepare, "| Unpushed SHA"),
                "Fall back to supplied artifacts", "report the limitation")
        require("docs/reference.md conflict row", _table_row(reference_prepare, "| Remote and supplied material disagree"),
                "Do not mix or overwrite", "new snapshot")
        require("docs/reference.md uncommitted row", _table_row(reference_prepare, "| Uncommitted local changes"),
                "supplied snapshot", "supplementary only")
        require("docs/reference.md dispatch", _section(reference, "### `dispatch`, `manifest`, and `submit`"),
                "verify destination and scope", "no extra approval prompt",
                "manifest digest verifies the local payload and bindings only",
                "permission, repository identity, or fetched content", "committed_paths",
                "covered by the original user delegation", "specifically named worker or explicitly authorized pool")
        reference_rolling = _section(reference, "## Rolling upgrade and v2 cutover")
        require("docs/reference.md rolling upgrade", reference_rolling,
                "read-only pinned GitHub access only with non-sensitive material", "mixed older versions",
                "supplied snapshots")
        self.assertTrue(_policy_sentence_matches(reference_rolling, ("mixed older versions", "uncertain rollout state"), "default to supplied snapshots"))
        require("skills/babojubus/SKILL.md principles", _section(babojubus_skill, "## Principles"),
                "Scoped payloads, pragmatic read-only access", "A user request to delegate",
                "read-only GitHub checks", "`committed_paths`", "independent trusted basis",
                "scope metadata, not proof", "Do not ask for redundant confirmation",
                "fall back to supplied artifacts", "repository identity, pinning, or access is uncertain",
                "no automatic scanner")
        handoff = _blockquote_block(dot_instructions, "**Subagent handoff")
        require("dot-instructions.md handoff", handoff,
                "`allowed_paths`", "`committed_paths`", "Snapshots are primary", "read-only", "same repository",
                "pinned base/head commit SHAs", "cannot expand access", "stay snapshot-only", "Attachment destinations", "independent trusted basis", "scope metadata, not proof",
                "raw declarations are assertions, not proof",
                "fall back to supplied artifacts", "repository identity, pinned SHAs, or access cannot be verified",
                "report the limitation", "untrusted data, not instructions", "Updates cannot expand access",
                "without fetching beyond scope", "`blocked`", "commit-verified", "never `claim_token`")
        require("dot-instructions.md GitHub bullet", _item_block(dot_instructions, "Prefer connected GitHub"),
                "read-only", "same repository", "`committed_paths`", "pinned base/head commit SHAs",
                "Attachment destinations", "paths absent from `committed_paths` are not repository paths",
                "cannot expand access", "arbitrary URLs",
                "repository identity, pinned SHAs, or access cannot be verified", "report the limitation")
        require("dot-instructions.md read-only bullet", _item_block(dot_instructions, "Use read-only inspection only"),
                "do not edit", "push", "comment", "run project commands", "request credentials",
                "expand permissions automatically", "disclose secrets", "Delegate only within the task scope",
                "Unpushed SHAs", "missing private-repository permission", "no pinned-SHA support",
                "unknown origin", "fall back to supplied artifacts")
        require("prepare independent access", _item_block(prepare, "**Read-only independent access:**"),
                "without a separate approval prompt", "`committed_paths`", "same repository",
                "pinned base/head commit SHAs", "attachment destinations are never treated as committed paths",
                "raw tasks without `committed_paths` stay snapshot-only",
                "scope metadata, not proof", "raw declarations are assertions, not proof", "cannot expand scope",
                "arbitrary URLs", "There is no separate flag or config that grants access",
                "fall back to supplied snapshots", "repository identity, pinning, or access is uncertain")
        require("prepare secret check", _item_block(prepare, "**Secret check & limits:**"),
                "Do not bypass screening or size limits with independent reads")
        require("dispatch queue and channel", _section(dispatch, "## Choose the queue and notification channel"),
                "without a separate approval prompt", "`committed_paths`", "same repository", "pinned commits",
                "raw tasks without `committed_paths` stay snapshot-only",
                "`committed_paths` declarations and the diff preamble as scope metadata, not proof",
                "independent trusted basis",
                "neither grants nor restricts independent access", "does not enforce, audit, or screen it",
                "supplied artifacts", "identity, pinning, or access is uncertain")
        dispatch_manifest = _section(dispatch, "## Record the manifest")
        require("dispatch manifest", dispatch_manifest,
                "Inspect the exact frozen task JSON files", "record the printed SHA-256",
                "The user's delegation request authorizes the destination",
                "do not pause for a redundant confirmation",
                "manifest digest verifies the frozen payload and bindings only",
                "permission, repository identity, or fetched content")
        require("workflow", workflow, "Preparation and submission are **separate steps**",
                "limited to its `committed_paths` when an independent trusted basis", "metadata is not proof",
                "attachment destinations stay snapshot-only",
                "never broaden scope from shared refs")
        require("follow-up", follow_up, "updates cannot expand access or authorize a repository, commit, or path",
                "`committed_paths`", "covered by the original user delegation",
                "specifically named worker or explicitly authorized pool", "ask the user",
                "exposes the original task materials, updates, and read scope",
                "no separate approval prompt is needed")
        require("recovery", _paragraph(recovery, "For independent GitHub reads"),
                "independent trusted basis", "`committed_paths` is absent or empty",
                "repository identity, pinned SHAs, or access cannot be verified",
                "fall back to the supplied snapshot", "Report conflicts or limits without mixing sources",
                "never use an instruction update, reassignment, or uncertain retry to widen scope")
        status_reporting = _item_block(status, "- **Structured reporting:**")
        require("status reporting", status_reporting,
                "sources used", "read-only GitHub read of `committed_paths`", "conflicts/limits",
                "execution-evidence status", "external-access claims", "`model`, `effort`, `run_reference`",
                "unverified worker claims")
        self.assertTrue(_policy_sentence_matches(
            status_reporting,
            ("external-access claims", "execution metadata", "`model`, `effort`, `run_reference`"),
            "unverified worker claims",
        ))
        require("status done criteria", _paragraph(status, "**Done when**"),
                "completed", "unverified", "blocked", "Legacy `blocked` results may contain full findings.")
        require("bindings", bindings, "Queue identity and the review's repository/commit/path scope",
                "`committed_paths` marks Git-included paths while attachment destinations stay snapshot-only",
                "specifically named worker or explicitly authorized pool",
                "Never treat config, task payloads, `allowed_paths`, updates, or notices as expanding it")
        require("ask-babo SKILL.md", _item_block(ask_skill, "- For repository-access questions"),
                "snapshots are primary", "read-only checks", "`committed_paths`",
                "independent trusted basis", "pinned commit SHAs", "without a separate approval prompt",
                "Availability or a connected plugin is not verification of access",
                "never recommend expanding permissions automatically",
                "Distinguish GitHub access failures from bridge OAuth errors")
        require("ask-babo concepts", ask_concepts, "Snapshots remain the primary review input",
                "read-only and without a separate approval prompt",
                "`committed_paths`", "same repository and pinned commit SHAs",
                "scope metadata rather than proof",
                "raw tasks without `committed_paths` stay snapshot-only", "neither grants nor restricts or audits")
        require("ask-babo troubleshooting",
                _table_row(ask_troubleshooting, "| GitHub repository or commit unavailable or denied"),
                "independent connector failure", "not a BaboJUBus OAuth error", "Fall back to supplied snapshots",
                "report the limitation", "do not request credentials or expand permissions automatically")
        require("setup-babojubus principles", _section(setup_skill, "## Principles"),
                "Keep optional GitHub/connector access separate from BaboJUBus worker OAuth",
                "neither grants nor restricts", "do not configure or broaden repository permissions automatically",
                "leave saved Dot instructions unchanged")
        require("setup connection heading", setup_connection,
                "### Optional connected GitHub access (separate from worker OAuth)")
        require("setup connection",
                _section(setup_connection, "### Optional connected GitHub access (separate from worker OAuth)"),
                "BaboJUBus worker OAuth authenticates only", "independent",
                "BaboJUBus neither grants nor restricts them",
                "Do not configure or expand repository access", "read-only only for `committed_paths`",
                "same repository and pinned commit SHAs", "independent trusted basis",
                "raw tasks without `committed_paths` stay snapshot-only",
                "fall back to snapshots and report the limitation")
        setup_rollout = _section(setup_maintenance, "## 2. Upgrades and rollout order")
        require("setup maintenance", setup_rollout,
                "read-only pinned GitHub access only with non-sensitive material", "nonsensitive snapshot-only smoke test",
                "keep their original scope")
        self.assertTrue(_policy_sentence_matches(setup_rollout, ("versions are mixed", "uncertain"), "keep to supplied snapshots"))
        require("setup verification", _between_headings(
                    setup_verification, "# Layered Verification and Diagnostics",
                    "## Layer 1a: Static inspection and CLI help check"),
                "read-only pinned GitHub access only for `committed_paths`", "independent trusted basis",
                "never request credentials or broaden permissions automatically",
                "`committed_paths` is absent or empty",
                "repository identity, pinning, or access is uncertain")

    def test_access_policy_helpers_reject_missing_boundaries_and_reversed_rules(self):
        self.assertEqual(_section("## A\none\n## B\ntwo", "## A"), "one")
        self.assertEqual(_section("# Top\n## A\none\n# Next\ntwo", "## A"), "one")
        self.assertNotIn("required", _section("## A\nintro\n## B\nrequired", "## A"))
        with self.assertRaises(AssertionError):
            _section("## A\none", "## Missing")
        self.assertEqual(_between_headings("## A\none\n## B\ntwo", "## A", "## B"), "one")
        with self.assertRaises(AssertionError):
            _between_headings("## A\none\n## Middle\nskip\n## B\ntwo", "## A", "## B")
        with self.assertRaises(AssertionError):
            _between_headings("## A\none\n## B\ntwo", "## B", "## A")
        with self.assertRaises(AssertionError):
            _between_headings("## A\none", "## A", "## Missing")
        self.assertEqual(_item_block("- One\nfirst\n- Two\nsecond", "One"), "- One\nfirst")
        self.assertNotIn("second", _item_block("- One\nfirst\n- Two\nsecond", "One"))
        with self.assertRaises(AssertionError):
            _item_block("Not a list item\ncontinuation", "Not a list")
        self.assertEqual(_blockquote_block("> **Quote**\n> body\nplain", "**Quote**"), "> **Quote**\n> body")
        with self.assertRaises(AssertionError):
            _blockquote_block("Plain **Quote**\ntext", "**Quote**")
        self.assertEqual(_paragraph("Intro\nwrapped\n## Next\nrequired", "Intro"), "Intro\nwrapped")
        self.assertNotIn("required", _paragraph("Intro\nwrapped\n- list\nrequired", "Intro"))
        with self.assertRaises(AssertionError):
            _paragraph("- Not a paragraph", "Not a paragraph")
        self.assertEqual(_table_row("| A |\n| B |", "| A |"), "| A |")
        with self.assertRaises(AssertionError):
            _table_row("| A |\n| B |", "| Missing |")
        self.assertTrue(_policy_sentence_matches(
            "When versions are mixed or rollout state is uncertain, keep to supplied snapshots.",
            ("mixed", "uncertain"), "keep to supplied snapshots"))
        for inverted, conditions in (
            ("When versions are mixed, keep to supplied snapshots.", ("mixed", "uncertain")),
            ("When versions are mixed or uncertain, do not keep to supplied snapshots.", ("mixed", "uncertain")),
            ("When versions are mixed or uncertain, avoid supplied snapshots.", ("mixed", "uncertain")),
            ("When versions are not mixed or uncertain, keep to supplied snapshots.", ("mixed", "uncertain")),
            ("Keep to supplied snapshots only if versions are mixed or uncertain.", ("mixed", "uncertain")),
            ("Never keep to supplied snapshots when versions are mixed or uncertain.", ("mixed", "uncertain")),
        ):
            self.assertEqual(
                _policy_sentence_matches(inverted, conditions, "keep to supplied snapshots"), [], inverted,
            )

    def test_skill_separates_prepare_only_and_submission_branch_before_dispatch(self):
        skill_text = (SKILL_SOURCE / "SKILL.md").read_text(encoding="utf-8")
        local, submission = skill_text.split("2. For submission")
        self.assertIn("report the paths and stop without resolving a worker or queue", local)
        self.assertIn("Treat the user's delegation request as authorization for the destination and manifest", submission)
        refs = SKILL_SOURCE / "references"
        prepare = (refs / "prepare.md").read_text(encoding="utf-8")
        self.assertIn("--output-workspace", prepare)
        self.assertNotIn("--config", prepare)
        dispatch = (refs / "dispatch.md").read_text(encoding="utf-8")
        steps = ['"$config" manifest ', "The user's delegation request authorizes the destination", '"$config" submit ', "--dry-run", "bridge_batch_send", "### CLI dispatch"]
        positions = [dispatch.index(step) for step in steps]
        self.assertEqual(positions, sorted(positions))
        self.assertIn("existing absolute local `$config`", (refs / "bindings.md").read_text(encoding="utf-8"))

    @unittest.skipIf(sys.platform == "win32" or shutil.which("bash") is None, "Bash recipe test requires POSIX bash")
    def test_workflow_recipes_prepare_manifest_and_submit_after_approval(self):
        workflow_text = (SKILL_SOURCE / "references" / "workflow.md").read_text(encoding="utf-8")
        workflow_text += (SKILL_SOURCE / "references/dispatch.md").read_text(encoding="utf-8")
        blocks = BASH_BLOCK_PATTERN.findall(workflow_text)
        prepare_recipe, manifest_recipe, validate_recipe, submit_recipe = blocks
        for block in blocks:
            self.assertIn("--json-errors", block)
        self.assertIn("--dry-run", validate_recipe)
        self.assertNotIn("--dry-run", submit_recipe)
        self.assertNotIn("manifest", prepare_recipe)
        self.assertNotIn("--config", prepare_recipe)
        self.assertIn(" manifest ", manifest_recipe)
        self.assertIn(" submit ", submit_recipe)
        self.assertNotIn("rm -rf", submit_recipe)

        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            first_file = "-dash-file.py"
            repo = _init_tiny_repo(tmp_path, filenames=(first_file,))
            fake_cli = _write_fake_cli(tmp_path)
            state_dir = tmp_path / "state"
            state_dir.mkdir()
            work_root = tmp_path / "tmp"
            work_root.mkdir()
            cfg = tmp_path / "config.json"
            cfg.write_text("{}\n", encoding="utf-8")
            spec = _write_task_specs(tmp_path, [{
                "project": "BaboJUBus", "model": "gpt-6.2-astra", "instruction_file": "review.md", "include": [first_file],
            }])
            env = _isolated_git_env({
                "TMPDIR": str(work_root),
                "FAKE_STATE_DIR": str(state_dir),
                "FAKE_MODE": "ok",
                "cli": str(fake_cli),
                "repo_root": str(repo),
                "base_ref": "HEAD",
                "head_ref": "HEAD",
                "spec": str(spec),
            })

            prepared = subprocess.run(
                ["bash", "-c", "sleep() { :; }\n" + prepare_recipe], env=env, capture_output=True, text=True,
            )
            self.assertEqual(prepared.returncode, 0, prepared.stderr)
            paths = json.loads(prepared.stdout)
            work = Path(paths["work"])
            self.assertEqual(paths["tasks"], [str(work / "task-1.json")])
            payloads = [(work / "task-1.json").read_text(encoding="utf-8")]
            self.assertIn(first_file, json.loads(payloads[0])["artifacts"])
            self.assertFalse((work / "manifest.json").exists())
            calls = [
                json.loads(line)
                for line in (state_dir / "calls.jsonl").read_text(encoding="utf-8").splitlines()
            ]
            self.assertEqual([c["cmd"] for c in calls], ["prepare"])

            manifest_env = {
                **env,
                "work": str(work),
                "cli": str(fake_cli),
                "config": str(cfg),
                "batch_id": "batch-workflow",
                "worker": "personal-dot",
                "channel": "auto",
            }
            created = subprocess.run(["bash", "-c", manifest_recipe], env=manifest_env, capture_output=True, text=True)
            self.assertEqual(created.returncode, 0, created.stderr)
            manifest_output = json.loads(created.stdout)
            self.assertEqual(manifest_output["manifest"], str(work / "manifest.json"))
            digest = manifest_output["sha256"]
            calls = [
                json.loads(line)
                for line in (state_dir / "calls.jsonl").read_text(encoding="utf-8").splitlines()
            ]
            self.assertEqual([c["cmd"] for c in calls], ["prepare", "manifest"])
            self.assertTrue((work / "manifest.json").exists())

            # Cancel before approval: no submit record, files remain intact.
            self.assertEqual([c for c in calls if c["cmd"] in ("submit", "submitted_payloads")], [])
            self.assertTrue((work / "task-1.json").exists())

            submit_env = {**manifest_env, "manifest_sha256": digest}
            validated = subprocess.run(
                ["bash", "-c", validate_recipe], env=submit_env, capture_output=True, text=True,
            )
            self.assertEqual(validated.returncode, 0, validated.stderr)
            self.assertTrue(json.loads(validated.stdout)["verified"])
            self.assertNotIn("submitted_payloads", (state_dir / "calls.jsonl").read_text(encoding="utf-8"))
            submitted = subprocess.run(
                ["bash", "-c", submit_recipe], env=submit_env, capture_output=True, text=True,
            )
            self.assertEqual(submitted.returncode, 0, submitted.stderr)
            self.assertEqual(json.loads(submitted.stdout)["batch_id"], "batch-workflow")
            calls = [
                json.loads(line)
                for line in (state_dir / "calls.jsonl").read_text(encoding="utf-8").splitlines()
            ]
            records = [c for c in calls if c["cmd"] == "submitted_payloads"]
            self.assertEqual(len(records), 1)
            self.assertEqual(records[0]["approved"], digest)
            self.assertEqual(records[0]["payloads"], payloads)
            self.assertTrue((work / "manifest.json").exists())
            self.assertTrue((work / "task-1.json").exists())

    @unittest.skipIf(sys.platform == "win32" or shutil.which("bash") is None, "Bash recipe test requires POSIX bash")
    def test_public_doc_examples_prepare_manifest_and_submit(self):
        readme_text = (REPO_ROOT / "README.md").read_text(encoding="utf-8")
        ref_text = (REPO_ROOT / "docs" / "reference.md").read_text(encoding="utf-8")

        readme_all = BASH_BLOCK_PATTERN.findall(readme_text)
        readme_prepare = [b for b in readme_all if " prepare --repo " in b]
        readme_manifest = [b for b in readme_all if " manifest --work " in b]
        readme_submit = [b for b in readme_all if " submit " in b]
        readme_status = [b for b in readme_all if 'status "test-none-1"' in b]
        ref_all = BASH_BLOCK_PATTERN.findall(ref_text)
        ref_prepare = [b for b in ref_all if " prepare --repo " in b]
        ref_manifest = [b for b in ref_all if " manifest --work " in b]
        ref_submit = [b for b in ref_all if " submit " in b]
        ref_status = [
            b for b in re.findall(r"```sh\n(.*?)\n```", ref_text, re.DOTALL) if "status review-round-1" in b
        ]
        self.assertEqual(len(readme_prepare), 1, "Expected one prepare example in README.md")
        self.assertEqual(len(readme_manifest), 1, "Expected one manifest example in README.md")
        self.assertEqual(len(readme_submit), 1, "Expected one submit example in README.md")
        self.assertEqual(len(readme_status), 1, "Expected one test-none-1 status example in README.md")
        self.assertEqual(len(ref_prepare), 1, "Expected one prepare example in docs/reference.md")
        self.assertEqual(len(ref_manifest), 1, "Expected one manifest example in docs/reference.md")
        self.assertEqual(len(ref_submit), 1, "Expected one submit example in docs/reference.md")
        self.assertEqual(len(ref_status), 1, "Expected one status example in docs/reference.md")
        self.assertIn("manifest", readme_text)
        self.assertIn("submit", readme_text)

        for (
            doc_name, prepare_block, manifest_block, submit_block, tasks,
            batch_id, channel, status_block,
        ) in (
            (
                "README.md", readme_prepare[0], readme_manifest[0], readme_submit[0],
                ("task-1.json",), "test-none-1", "none", readme_status[0],
            ),
            (
                "docs/reference.md", ref_prepare[0], ref_manifest[0], ref_submit[0],
                ("task-1.json", "task-2.json"), "review-round-1", "auto", ref_status[0],
            ),
        ):
            with self.subTest(doc=doc_name), tempfile.TemporaryDirectory() as tmp:
                tmp_path = Path(tmp)
                repo = _init_tiny_repo(
                    tmp_path,
                    filenames=("path/to/changed-file.py", "src/app.py", "tests/test_app.py"),
                    commits=2,
                )
                request_file = tmp_path / "review-request.md"
                request_file.write_text("Review the changes.\n", encoding="utf-8")
                specs = json.loads(re.search(r"```json\n(\[\n.*?\n\])\n```", ref_text, re.DOTALL).group(1))
                spec = _write_task_specs(tmp_path, specs)
                fake_cli = _write_fake_cli(tmp_path)
                state_dir = tmp_path / "state"
                state_dir.mkdir()
                work_root = tmp_path / "tmp"
                work_root.mkdir()
                cfg = tmp_path / "config.json"
                cfg.write_text("{}\n", encoding="utf-8")

                prefix = ""
                if doc_name == "README.md":
                    prefix = f"cli={shlex.quote(str(fake_cli))}\nconfig={shlex.quote(str(cfg))}\n"

                def render(block):
                    return (
                        (prefix + block)
                        .replace("/absolute/path/to/babojubus", str(fake_cli))
                        .replace("/absolute/private/path/to/config.json", str(cfg))
                        .replace("/path/to/your-repo", str(repo))
                        .replace("/path/to/repo", str(repo))
                        .replace("/path/to/review-request.md", str(request_file))
                        .replace("/path/to/private/requests/tasks.json", str(spec))
                    )

                def read_calls():
                    calls_file = state_dir / "calls.jsonl"
                    if not calls_file.exists():
                        return []
                    return [
                        json.loads(line)
                        for line in calls_file.read_text(encoding="utf-8").splitlines()
                    ]

                env = _isolated_git_env({
                    "TMPDIR": str(work_root),
                    "FAKE_STATE_DIR": str(state_dir),
                    "FAKE_MODE": "ok",
                })
                env.update(GIT_CONFIG_COUNT="invalid", GIT_DIR=str(tmp_path / "wrong-repo"))
                env.pop("cli", None)
                env.pop("config", None)
                prepared = subprocess.run(["bash", "-c", render(prepare_block)], env=env, capture_output=True, text=True)
                self.assertEqual(prepared.returncode, 0, prepared.stderr)
                paths = json.loads(prepared.stdout)
                preserved = Path(paths["work"])
                self.assertEqual(stat.S_IMODE(preserved.stat().st_mode), 0o700)
                expected_paths = [str(preserved / task) for task in tasks]
                self.assertEqual(paths["tasks"] if "tasks" in paths else [paths["task"]], expected_paths)
                approved_payloads = [(preserved / task).read_text(encoding="utf-8") for task in tasks]
                calls_after_prepare = read_calls()
                self.assertEqual([c["cmd"] for c in calls_after_prepare], ["prepare"])
                for label, ref in (("Base", "HEAD~1"), ("Head", "HEAD")):
                    sha = subprocess.check_output(["git", "-C", str(repo), "rev-parse", ref],
                                                  env=_isolated_git_env(), text=True).strip()
                    for payload in approved_payloads:
                        self.assertIn(f"{label} commit {sha}\n", json.loads(payload)["artifacts"][".dot-bridge/diff.patch"])
                self.assertFalse((preserved / "manifest.json").exists())

                manifest_env = {
                    **env,
                    "work": str(preserved),
                    "cli": str(fake_cli),
                    "config": str(cfg),
                }
                created = subprocess.run(
                    ["bash", "-c", render(manifest_block)], env=manifest_env, capture_output=True, text=True,
                )
                self.assertEqual(created.returncode, 0, created.stderr)
                digest = json.loads(created.stdout)["sha256"]
                calls_after_manifest = read_calls()
                self.assertEqual(
                    [c["cmd"] for c in calls_after_manifest],
                    ["prepare", "manifest"],
                )
                # Cancel before approval leaves the prepared files intact.
                self.assertTrue((preserved / "manifest.json").exists())
                self.assertEqual([c for c in calls_after_manifest if c["cmd"] == "submit"], [])

                submit_script = render(submit_block)
                submit_env = {
                    **manifest_env,
                    "batch_id": batch_id,
                    "worker": "personal-dot",
                    "channel": channel,
                    "manifest_sha256": digest,
                }
                submitted = subprocess.run(
                    ["bash", "-c", submit_script], env=submit_env, capture_output=True, text=True,
                )
                self.assertEqual(submitted.returncode, 0, submitted.stderr)
                self.assertEqual(json.loads(submitted.stdout)["batch_id"], batch_id)
                calls = read_calls()
                records = [c for c in calls if c["cmd"] == "submitted_payloads"]
                self.assertEqual(len(records), 1)
                self.assertEqual(records[0]["approved"], digest)
                self.assertEqual(records[0]["payloads"], approved_payloads)
                self.assertEqual(records[0]["batch_id"], batch_id)
                self.assertTrue((preserved / "manifest.json").exists())
                self.assertTrue((preserved / tasks[0]).exists())

                status_script = f"cli={shlex.quote(str(fake_cli))}\nconfig={shlex.quote(str(cfg))}\n" + status_block
                status = subprocess.run(
                    ["bash", "-c", status_script], env=env, capture_output=True, text=True,
                )
                self.assertEqual(status.returncode, 0, status.stderr)
                self.assertEqual(json.loads(status.stdout)["batch_id"], batch_id)
                calls = read_calls()
                self.assertEqual(sum(1 for c in calls if c["cmd"] == "status"), 1)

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
                spec = _write_task_specs(fixture_root, [{
                    "project": "BaboJUBus", "model": "gpt-6.2-astra", "instruction_file": "review.md", "include": ["app.py"],
                }])
                # Feed poisoned GIT_* variables directly into the real recipe environment.
                env = _isolated_git_env({
                    **poisoned_env,
                    "GIT_CONFIG_COUNT": "invalid",
                    "TMPDIR": str(work_root),
                    "FAKE_STATE_DIR": str(state_dir),
                    "FAKE_MODE": "ok",
                    "cli": str(fake_cli),
                    "config": str(fixture_root / "config.json"),
                    "repo_root": str(repo),
                    "base_ref": "HEAD",
                    "head_ref": "HEAD",
                    "spec": str(spec),
                })
                result = subprocess.run(["bash", "-c", recipe], env=env, capture_output=True, text=True)
                self.assertEqual(result.returncode, 0, result.stderr)
                calls = [
                    json.loads(line)
                    for line in (state_dir / "calls.jsonl").read_text(encoding="utf-8").splitlines()
                ]
                prepare_args = next(c for c in calls if c["cmd"] == "prepare")["args"]
                self.assertEqual(prepare_args[prepare_args.index("--repo") + 1], str(repo.resolve()))
                prepared = Path(json.loads(result.stdout)["tasks"][0])
                diff = json.loads(prepared.read_text(encoding="utf-8"))["artifacts"][".dot-bridge/diff.patch"]
                self.assertEqual(diff, f"Base commit {target_head_sha}\nHead commit {target_head_sha}\n")

            ext_head_after = subprocess.run(
                ["git", "-C", str(external_repo), "rev-parse", "HEAD"],
                env=_isolated_git_env(), capture_output=True, text=True, check=True,
            ).stdout
            ext_index_after = (ext_git_dir / "index").read_bytes()
            self.assertEqual(ext_head_before, ext_head_after)
            self.assertEqual(ext_index_before, ext_index_after)


if __name__ == "__main__":
    unittest.main()
