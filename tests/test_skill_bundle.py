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
import time
import unittest
from unittest.mock import patch

from babojubus.core._incident_review import format_utc
from babojubus.core._task_outcome import Result
from babojubus.core.task_snapshot import Task
from babojubus.queue.queue import Queue
from babojubus.storage._storage import _Store


REPO_ROOT = Path(__file__).resolve().parent.parent
SKILLS_ROOT = REPO_ROOT / "skills"
SKILL_SOURCE = SKILLS_ROOT / "babojubus"
LINK_PATTERN = re.compile(r"\[[^\]]+\]\(([^)]+)\)")
BASH_BLOCK_PATTERN = re.compile(r"```bash\n(.*?)\n```", re.DOTALL)
BUNDLES = (
    ("setup-babojubus-hub", tuple(f"references/{name}.md" for name in
                                 ("deploy", "operations", "recovery", "dot-instructions"))),
    ("babojubus", tuple(f"references/{name}.md" for name in
                        ("prepare", "workflow", "bindings", "dispatch", "status", "follow-up", "recovery"))),
    ("ask-babo", ("references/concepts.md", "references/troubleshooting.md")),
    (
        "setup-babojubus",
        (
            "references/installation.md",
            "references/remote.md",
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


def _write_task_specs(root: Path, specs: list[dict]) -> Path:
    for spec in specs:
        (root / spec["instruction_file"]).write_text("Review the selected file.\n", encoding="utf-8")
        for artifact in spec.get("artifacts", []):
            (root / artifact["file"]).write_text("Authorized review notes.\n", encoding="utf-8")
    spec_path = root / "tasks.json"
    spec_path.write_text(json.dumps(specs), encoding="utf-8")
    return spec_path


def _write_cli(root: Path) -> Path:
    launcher = root / "babojubus"
    launcher.write_text(
        "#!/bin/sh\n"
        "unset BABOJUBUS_CONFIG XDG_CONFIG_HOME\n"
        f"export HOME={shlex.quote(str(root))}\n"
        f'exec {shlex.quote(sys.executable)} -B -m babojubus "$@"\n',
        encoding="utf-8",
    )
    launcher.chmod(0o700)
    return launcher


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
                self.assertNotIn("```", skill_text, f"Keep recipes in {skill_name}/references/")
                linked = {link.split("#", 1)[0] for link in LINK_PATTERN.findall(skill_text)}
                for reference in (bundle / "references").glob("*.md"):
                    self.assertIn(reference.relative_to(bundle).as_posix(), linked)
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

    def test_skill_documents_worker_binding_and_results(self):
        refs = SKILL_SOURCE / "references"
        bindings = (refs / "bindings.md").read_text(encoding="utf-8")
        for field in ("remote_default_worker", "doctor --json"):
            self.assertIn(field, bindings)
        status = (refs / "status.md").read_text(encoding="utf-8")
        self.assertIn("result.body", status)
        for state in ("completed", "unverified", "blocked"):
            self.assertIn(f"`{state}`", status)
        recovery = (refs / "recovery.md").read_text(encoding="utf-8")
        for state in ("pending", "sending", "accepted", "uncertain", "failed", "disabled"):
            self.assertIn(f"`{state}`", recovery)

    @unittest.skipIf(sys.platform == "win32" or shutil.which("bash") is None, "Bash recipe test requires POSIX bash")
    def test_workflow_recipes_prepare_manifest_and_submit_after_approval(self):
        workflow_text = (SKILL_SOURCE / "references" / "workflow.md").read_text(encoding="utf-8")
        workflow_text += (SKILL_SOURCE / "references/dispatch.md").read_text(encoding="utf-8")
        blocks = BASH_BLOCK_PATTERN.findall(workflow_text)
        prepare_recipe, = [cmd for cmd in blocks if " prepare " in cmd]
        manifest_recipe, = [cmd for cmd in blocks if " manifest " in cmd]
        validate_recipe, = [cmd for cmd in blocks if " submit " in cmd and "--dry-run" in cmd]
        submit_recipe, = [cmd for cmd in blocks if " submit " in cmd and "--dry-run" not in cmd]
        self.assertNotIn("--config", prepare_recipe)

        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            first_file = "-dash-file.py"
            repo = _init_tiny_repo(tmp_path, filenames=(first_file,))
            cli = _write_cli(tmp_path)
            work_root = tmp_path / "tmp"
            work_root.mkdir()
            cfg = tmp_path / "config.json"
            cfg.write_text('{"workers":{"personal-dot":{}}}\n', encoding="utf-8")
            specs = json.loads(workflow_text.split("```json\n", 1)[1].split("```", 1)[0])
            for spec_item in specs:
                spec_item["include"] = [first_file]
            spec = _write_task_specs(tmp_path, specs)
            env = _isolated_git_env({
                "TMPDIR": str(work_root),
                "cli": str(cli),
                "repo_root": str(repo),
                "base_ref": "HEAD",
                "head_ref": "HEAD",
                "spec": str(spec),
            })

            prepared = subprocess.run(
                ["bash", "-c", prepare_recipe], env=env, capture_output=True, text=True,
            )
            self.assertEqual(prepared.returncode, 0, prepared.stderr)
            paths = json.loads(prepared.stdout)
            work = Path(paths["work"])
            self.assertEqual(paths["tasks"], [str(work / f"task-{n}.json") for n in (1, 2)])
            payloads = [Path(path).read_text(encoding="utf-8") for path in paths["tasks"]]
            self.assertIn(first_file, json.loads(payloads[0])["artifacts"])
            self.assertEqual(json.loads(payloads[1])["profile_id"], specs[1]["profile"])
            self.assertIn("notes.md", json.loads(payloads[1])["artifacts"])
            manifest_recipe += ' --task "$work/task-2.json"'
            self.assertFalse((work / "manifest.json").exists())

            manifest_env = {
                **env,
                "work": str(work),
                "cli": str(cli),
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
            self.assertEqual(json.loads((work / "manifest.json").read_text())["worker"], manifest_env["worker"])

            submit_env = {**manifest_env, "manifest_sha256": digest}
            validated = subprocess.run(
                ["bash", "-c", validate_recipe], env=submit_env, capture_output=True, text=True,
            )
            self.assertEqual(validated.returncode, 0, validated.stderr)
            preview = json.loads(validated.stdout)
            self.assertEqual(preview["tasks"], [json.loads(data) for data in payloads])
            self.assertFalse((tmp_path / "state.sqlite3").exists())
            submitted = subprocess.run(
                ["bash", "-c", submit_recipe], env=submit_env, capture_output=True, text=True,
            )
            self.assertEqual(submitted.returncode, 0, submitted.stderr)
            self.assertEqual(json.loads(submitted.stdout)["batch_id"], "batch-workflow")
            status = subprocess.run([cli, "--config", cfg, "status", "batch-workflow"],
                                    capture_output=True, text=True, check=True)
            self.assertEqual([task["state"] for task in json.loads(status.stdout)["tasks"]], ["queued", "queued"])
            self.assertTrue((work / "manifest.json").exists())
            self.assertTrue((work / "task-1.json").exists())

    @unittest.skipIf(sys.platform == "win32" or shutil.which("bash") is None, "Bash recipe test requires POSIX bash")
    def test_suspect_answer_recipes_find_flag_and_clear(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp).resolve()
            status_text = (_copy_skill(root) / "references" / "status.md").read_text(encoding="utf-8")
            # The recipes are indented under their numbered steps.
            find, flag, clear = BASH_BLOCK_PATTERN.findall(status_text.replace("\n   ", "\n"))
            config = root / "config.json"
            config.write_text('{"workers":{"personal-dot":{}},"database":"state.sqlite3"}\n', encoding="utf-8")
            submitted = int(time.time()) - 60
            queue = Queue(_Store(str(root / "state.sqlite3"), clock=lambda: submitted), 1800, clock=lambda: submitted)
            queue.enqueue("suspect", "personal-dot", [Task(
                task_version=2, project="Example", instruction="Review.", model="gpt-6.3-astra", effort="high",
                allowed_paths=["a.txt"], artifacts={"a.txt": "x"},
            )], "none")
            claim, = queue.claim("personal-dot", 1, "suspect")
            queue.submit(
                "personal-dot", claim["task_id"], claim["claim_token"], 1, Result(outcome="blocked", body="No access."),
            )
            env = _isolated_git_env({
                "cli": str(_write_cli(root)), "config": str(config), "worker": "personal-dot",
                "from_utc": format_utc(submitted), "until_utc": format_utc(submitted + 1),
            })

            def run(command):
                done = subprocess.run(["bash", "-eu", "-c", command], env=env, capture_output=True, text=True)
                self.assertEqual(done.returncode, 0, done.stderr)
                return json.loads(done.stdout)

            row, = run(find)["results"]
            for command, flagged in ((flag, True), (clear, False)):
                env |= {
                    "task_id": row["task_id"], "epoch": row["review"]["epoch"],
                    "generation": str(row["review"]["generation"]),
                }
                run(command)
                row, = run(find)["results"]
                self.assertEqual(row["review"]["flagged"], flagged)

    def test_public_doc_examples_prepare_manifest_and_submit(self):
        readme_text = (REPO_ROOT / "README.md").read_text(encoding="utf-8")
        ref_text = (REPO_ROOT / "docs" / "reference.md").read_text(encoding="utf-8")

        for doc_name, text, tasks, batch_id, channel in (
            ("README.md", readme_text, ("task-1.json",), "test-none-1", "none"),
            ("docs/reference.md", ref_text, ("task-1.json", "task-2.json"), "review-round-1", "auto"),
        ):
            blocks = re.findall(r"```(?:bash|sh)\n(.*?)\n```", text, re.DOTALL)
            prepare_block, = [b for b in blocks if " prepare --repo " in b]
            manifest_block, = [b for b in blocks if " manifest --work " in b]
            submit_block, = [b for b in blocks if '"$config" submit ' in b]
            status_block, = [b for b in blocks if '"$config" status ' in b]
            with self.subTest(doc=doc_name), tempfile.TemporaryDirectory() as tmp:
                tmp_path = Path(tmp)
                repo = _init_tiny_repo(
                    tmp_path,
                    filenames=("README.md", "src/app.py", "tests/test_app.py"),
                    commits=1 if doc_name == "README.md" else 2,
                )
                request_file = tmp_path / "review-request.md"
                request_file.write_text("Review the changes.\n", encoding="utf-8")
                specs = json.loads(re.search(r"```json\n(\[\n.*?\n\])\n```", ref_text, re.DOTALL).group(1))
                spec = _write_task_specs(tmp_path, specs)
                cli = _write_cli(tmp_path)
                work_root = tmp_path / "tmp"
                work_root.mkdir()
                cfg = tmp_path / "config.json"
                cfg.write_text('{"workers":{"personal-dot":{}}}\n', encoding="utf-8")

                prefix = ""
                if doc_name == "README.md":
                    prefix = f"cli={shlex.quote(str(cli))}\nconfig={shlex.quote(str(cfg))}\n"

                def render(block):
                    return (
                        (prefix + block)
                        .replace("/absolute/path/to/babojubus", str(cli))
                        .replace("/absolute/private/path/to/config.json", str(cfg))
                        .replace("/path/to/your-repo", str(repo))
                        .replace("/path/to/repo", str(repo))
                        .replace("/path/to/review-request.md", str(request_file))
                        .replace("/path/to/private/requests/tasks.json", str(spec))
                    )

                env = _isolated_git_env({
                    "TMPDIR": str(work_root),
                })
                env.update(GIT_CONFIG_COUNT="invalid", GIT_DIR=str(tmp_path / "wrong-repo"))
                for name in ("cli", "config", "work", "manifest_sha256"):
                    env.pop(name, None)
                env.update(batch_id="unrelated", channel="smtp")
                prepared = subprocess.run(["bash", "-c", render(prepare_block)], env=env, capture_output=True, text=True)
                self.assertEqual(prepared.returncode, 0, prepared.stderr)
                paths = json.loads(prepared.stdout)
                preserved = Path(paths["work"])
                self.assertEqual(stat.S_IMODE(preserved.stat().st_mode), 0o700)
                expected_paths = [str(preserved / task) for task in tasks]
                self.assertEqual(paths["tasks"] if "tasks" in paths else [paths["task"]], expected_paths)
                approved_payloads = [(preserved / task).read_text(encoding="utf-8") for task in tasks]
                base = "HEAD" if doc_name == "README.md" else "HEAD~1"
                for label, ref in (("Base", base), ("Head", "HEAD")):
                    sha = subprocess.check_output(["git", "-C", str(repo), "rev-parse", ref],
                                                  env=_isolated_git_env(), text=True).strip()
                    for payload in approved_payloads:
                        self.assertIn(f"{label} commit {sha}\n", json.loads(payload)["artifacts"][".dot-bridge/diff.patch"])
                self.assertFalse((preserved / "manifest.json").exists())

                # Carry forward the documented values from the first shell block.
                bindings = {}
                if doc_name == "README.md":
                    for name in ("batch_id", "channel"):
                        assignment = re.search(rf'^{name}=(.+)$', prepare_block, re.MULTILINE)
                        bindings[name] = shlex.split(assignment[1])[0]
                    self.assertEqual(bindings, {"batch_id": batch_id, "channel": channel})
                manifest_env = {
                    **env,
                    **bindings,
                    **({} if bindings else {"work": str(preserved)}),
                    "cli": str(cli),
                    "config": str(cfg),
                }
                created = subprocess.run(
                    ["bash", "-c", render(manifest_block)], env=manifest_env, input=f"{preserved}\n", capture_output=True, text=True,
                )
                self.assertEqual(created.returncode, 0, created.stderr)
                digest = json.loads(created.stdout)["sha256"]
                self.assertTrue((preserved / "manifest.json").exists())
                self.assertFalse((tmp_path / "state.sqlite3").exists())

                submit_script = render(submit_block)
                submit_env = {
                    **manifest_env,
                    "work": str(preserved),
                    **({} if bindings else {"manifest_sha256": digest}),
                }
                submitted = subprocess.run(
                    ["bash", "-c", submit_script], env=submit_env, input=f"{digest}\n", capture_output=True, text=True,
                )
                self.assertEqual(submitted.returncode, 0, submitted.stderr)
                self.assertEqual(json.loads(submitted.stdout)["batch_id"], batch_id)
                self.assertTrue((preserved / "manifest.json").exists())
                self.assertTrue((preserved / tasks[0]).exists())

                status_script = f"cli={shlex.quote(str(cli))}\nconfig={shlex.quote(str(cfg))}\n" + status_block
                # No worker runs in the temporary queue.
                status_script = re.sub(r"--wait +[0-9]+", "--wait 0", status_script)
                status = subprocess.run(
                    ["bash", "-c", status_script], env={**env, **bindings}, capture_output=True, text=True,
                )
                self.assertEqual(status.returncode, 0, status.stderr)
                self.assertEqual(json.loads(status.stdout)["batch_id"], batch_id)
                self.assertEqual([t["state"] for t in json.loads(status.stdout)["tasks"]], ["queued"] * len(tasks))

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
                cli = _write_cli(fixture_root)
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
                    "cli": str(cli),
                    "config": str(fixture_root / "config.json"),
                    "repo_root": str(repo),
                    "base_ref": "HEAD",
                    "head_ref": "HEAD",
                    "spec": str(spec),
                })
                result = subprocess.run(["bash", "-c", recipe], env=env, capture_output=True, text=True)
                self.assertEqual(result.returncode, 0, result.stderr)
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
