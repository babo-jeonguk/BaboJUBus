import os
import re
from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path

from pydantic import TypeAdapter

from . import bounded_capture, bounded_file
from ._encoding import MAX_TASK_BYTES
from .bounded_capture import MAX_GIT_STDERR_BYTES as MAX_GIT_STDERR_BYTES
from .model_catalog import (
    EffortId,
    ModelCatalog,
    ModelId,
    load_bundled_catalog,
    validate_model_selection,
    validate_profile_selection,
)
from .prepare_inputs import (
    Attachment as Attachment,
    GitSource as GitSource,
    MAX_SPEC_BYTES as MAX_SPEC_BYTES,
    TaskSpec as TaskSpec,
    git_source,
    load_task_specs as load_task_specs,
    selector_fields,
    single_spec,
)
from .private_workspace import create_task_files
from .profiles import BUILTIN_PROFILES, resolve_profiles
from .queue import (
    DIFF_ARTIFACT,
    MAX_ARTIFACT_BYTES,
    MAX_TASK_PATHS,
    Instruction,
    Parallelism,
    Task,
    validate_path,
)


POSIX = os.name == "posix"
_DIFF_MISMATCH = "Git diff did not match the selected regular files."
_ARTIFACT_BUDGET_ERROR = "Keep the task's text artifacts within 512 KiB."
MAX_INSTRUCTION_CHARS = 16000
MAX_INSTRUCTION_BYTES = MAX_INSTRUCTION_CHARS * 4
MAX_GIT_METADATA_BYTES = 2 * 1024 * 1024
_instruction_adapter = TypeAdapter(Instruction)


class _ArtifactBudget:
    def __init__(self, limit: int | None = None):
        self.remaining = MAX_ARTIFACT_BYTES if limit is None else limit

    def consume(self, size: int) -> None:
        if size > self.remaining:
            raise ValueError(_ARTIFACT_BUDGET_ERROR)
        self.remaining -= size

    def read_text(self, path: Path) -> str:
        data = bounded_file.read_bytes(path, self.remaining, _ARTIFACT_BUDGET_ERROR)
        text = data.decode("utf-8")
        self.remaining -= len(data)
        return text


@dataclass(frozen=True)
class _ResolvedSelection:
    model: ModelId
    effort: EffortId
    profile_id: str | None = None


def _resolve_spec_selection(
    spec: TaskSpec, catalog: ModelCatalog, resolved_profiles: dict,
) -> _ResolvedSelection:
    if spec.profile is not None:
        profile = resolved_profiles[spec.profile]
        validate_profile_selection(
            catalog, profile.model, profile.effort,
            builtin_profile=spec.profile if spec.profile in BUILTIN_PROFILES else None,
        )
        return _ResolvedSelection(
            model=profile.model, effort=profile.effort, profile_id=profile.profile_id,
        )
    assert spec.model is not None
    model, effort = validate_model_selection(catalog, spec.model, effort=spec.effort)
    return _ResolvedSelection(model=model, effort=effort)


def _regular_entry(output: bytes, path: str, oid_length: int) -> tuple[bytes, bytes] | None:
    if not output:
        return None
    record, end, trailing = output.partition(b"\0")
    metadata, tab, filename = record.partition(b"\t")
    fields = metadata.split(b" ")
    if (
        end and not trailing and tab and filename == path.encode()
        and len(fields) == 3 and fields[0] in (b"100644", b"100755") and fields[1] == b"blob"
        and len(fields[2]) == oid_length and re.fullmatch(rb"[0-9a-f]+", fields[2])
    ):
        return fields[0], fields[2]
    raise ValueError(f"Expected an exact regular Git file at {path}.")


def _selected_patch(output: bytes, expected: dict[bytes, bytes]) -> str:
    if not expected:
        if output:
            raise ValueError(_DIFF_MISMATCH)
        return ""
    offset = 0
    remaining = expected.copy()
    while remaining:
        metadata_end = output.find(b"\0", offset)
        path_end = output.find(b"\0", metadata_end + 1)
        if metadata_end < 0 or path_end < 0:
            raise ValueError(_DIFF_MISMATCH)
        metadata = output[offset:metadata_end]
        path = output[metadata_end + 1:path_end]
        if remaining.pop(path, None) != metadata:
            raise ValueError(_DIFF_MISMATCH)
        offset = path_end + 1
    if not output.startswith(b"\0diff --git ", offset):
        raise ValueError(_DIFF_MISMATCH)
    return output[offset + 1:].decode("utf-8")


class _PinnedSource:
    def __init__(self, source: GitSource):
        self._repo = source.repo.resolve()
        self._env = {k: os.environ[k] for k in ("PATH", "SYSTEMROOT", "TEMP", "TMP") if k in os.environ}
        self._env.update(GIT_CONFIG_GLOBAL=os.devnull, GIT_CONFIG_NOSYSTEM="1", GIT_TERMINAL_PROMPT="0")
        root = Path(self._git("rev-parse", "--show-toplevel", max_stdout=64 * 1024).decode("utf-8").rstrip("\n")).resolve()
        if root != self._repo:
            raise ValueError("--repo must point to the Git worktree root.")
        if source.single_commit:
            self._base = self._head = self._commit(source.base)
        else:
            self._base = self._commit(source.base)
            self._head = self._commit(source.head)
        self._blobs: dict[bytes, tuple[str, int]] = {}

    def _git(
        self, *arguments: str, max_stdout: int = MAX_GIT_METADATA_BYTES,
        stdout_message: str = bounded_capture.OUTPUT_LIMIT_ERROR,
    ) -> bytes:
        returncode, stdout, stderr = bounded_capture.run(
            ["git", "--no-replace-objects", "--literal-pathspecs", "-C", str(self._repo), *arguments],
            env=self._env, timeout=30, max_stdout=max_stdout, stdout_message=stdout_message,
        )
        if returncode:
            message = stderr.decode("utf-8", errors="replace").strip()
            raise ValueError(message or "Git command failed.")
        return stdout

    def _commit(self, ref: str) -> str:
        return self._git(
            "rev-parse", "--verify", "--end-of-options", f"{ref}^{{commit}}", max_stdout=4096,
        ).decode("ascii").strip()

    def _blob(self, oid: bytes, budget: _ArtifactBudget) -> str:
        if oid not in self._blobs:
            data = self._git(
                "cat-file", "blob", oid.decode("ascii"),
                max_stdout=budget.remaining, stdout_message=_ARTIFACT_BUDGET_ERROR,
            )
            self._blobs[oid] = (data.decode("utf-8"), len(data))
        content, size = self._blobs[oid]
        budget.consume(size)
        return content

    def artifacts(self, includes: Sequence[str], budget: _ArtifactBudget) -> dict[str, str]:
        absent = (b"000000", b"0" * len(self._head))
        snapshots = {}
        expected = {}
        for path in includes:
            old, new = (
                _regular_entry(
                    self._git(
                        "ls-tree", "--full-tree", "-z", revision, "--", path,
                        max_stdout=MAX_GIT_METADATA_BYTES,
                    ),
                    path, len(revision),
                )
                for revision in (self._base, self._head)
            )
            if old is None and new is None:
                raise ValueError(f"Expected a Git file at {path} in the base or head commit.")
            if new is not None:
                snapshots[path] = new[1]
            if old != new:
                old_mode, old_oid = old or absent
                new_mode, new_oid = new or absent
                status = b"A" if old is None else b"D" if new is None else b"M"
                expected[path.encode()] = b":" + b" ".join((old_mode, new_mode, old_oid, new_oid, status))
        artifacts = {path: self._blob(oid, budget) for path, oid in snapshots.items()}
        raw_overhead = sum(len(metadata) + len(path) + 2 for path, metadata in expected.items()) + 1
        raw_diff = self._git(
            "diff", "--patch-with-raw", "-z", "--no-abbrev", "--no-renames", "--no-ext-diff", "--no-textconv",
            "--no-color", "--no-relative", "--src-prefix=a/", "--dst-prefix=b/", self._base, self._head, "--", *includes,
            max_stdout=budget.remaining + raw_overhead, stdout_message=_ARTIFACT_BUDGET_ERROR,
        )
        patch = _selected_patch(raw_diff, expected)
        preamble = f"Base commit {self._base}\nHead commit {self._head}\n"
        diff_text = preamble + (f"\n{patch}" if patch else "")
        budget.consume(len(diff_text.encode("utf-8")))
        artifacts[DIFF_ARTIFACT] = diff_text
        return artifacts


def prepare_tasks(
    source: GitSource, specs: Sequence[TaskSpec], *,
    profiles_file: str | os.PathLike[str] | None = None,
    config: str | os.PathLike[str] | None = None,
    catalog: ModelCatalog | None = None,
) -> tuple[Task, ...]:
    """Prepare ordered tasks from a common commit pair, each with its own allowlist."""
    if not 1 <= len(specs) <= Parallelism:
        raise ValueError("Prepare 1–6 tasks at a time.")
    profile_names = [spec.profile for spec in specs if spec.profile is not None]
    resolved_profiles = resolve_profiles(profile_names, profiles_file=profiles_file, config=config) if profile_names else {}
    scopes = []
    for spec in specs:
        if not spec.include:
            raise ValueError("Include at least one Git file.")
        paths = [*spec.include, DIFF_ARTIFACT, *(artifact.path for artifact in spec.artifacts)]
        if len(paths) != len(set(paths)):
            raise ValueError("Provide distinct file paths and leave the bridge's generated diff path free.")
        if len(paths) > MAX_TASK_PATHS:
            raise ValueError(f"Use at most {MAX_TASK_PATHS} allowed paths per task, including the diff and attachments.")
        for path in paths:
            validate_path(path)
        scopes.append((spec, paths))
    selected_catalog = load_bundled_catalog() if catalog is None else catalog
    selections = [
        _resolve_spec_selection(spec, selected_catalog, resolved_profiles)
        for spec in specs
    ]
    inputs = [
        (
            spec, selection, paths,
            _instruction_adapter.validate_python(
                bounded_file.read_text(
                    spec.instruction_file, MAX_INSTRUCTION_BYTES,
                    "Instruction exceeds the allowed size.",
                ),
            ),
        )
        for (spec, paths), selection in zip(scopes, selections)
    ]
    pinned = _PinnedSource(source)
    tasks = []
    for spec, selection, paths, instruction in inputs:
        budget = _ArtifactBudget()
        artifacts = pinned.artifacts(spec.include, budget)
        for attachment in spec.artifacts:
            artifacts[attachment.path] = budget.read_text(attachment.file)
        kwargs = {
            "task_version": 2, "model": selection.model, "effort": selection.effort,
            "project": spec.project, "instruction": instruction, "allowed_paths": paths,
            "artifacts": artifacts, "committed_paths": list(spec.include),
        }
        if selection.profile_id is not None:
            kwargs["profile_id"] = selection.profile_id
        tasks.append(Task(**kwargs))
    return tuple(tasks)


def prepare_task(
    repo: Path, project: str, instruction: Path, includes: Sequence[str], *,
    profile: str | None = None, model: str | None = None, effort: str | None = None,
    base: str | None = None, head: str | None = None, at: str | None = None,
    attachments: list[str] | None = None,
    profiles_file: str | os.PathLike[str] | None = None,
    config: str | os.PathLike[str] | None = None,
    catalog: ModelCatalog | None = None,
) -> Task:
    selectors = selector_fields(profile, model, effort)
    source = git_source(repo, at=at, base=base, head=head)
    spec = single_spec(project, instruction, includes, attachments, selectors)
    task, = prepare_tasks(
        source, (spec,), profiles_file=profiles_file, config=config, catalog=catalog,
    )
    return task


def require_private_workspace() -> None:
    if not POSIX:
        raise ValueError("Private workspaces require POSIX permissions. Use WSL or prepare to stdout.")


def save_workspace(tasks: Sequence[Task], *, parent: Path | None = None) -> tuple[Path, ...]:
    """Keep the private workspace available for inspection and subsequent submission."""
    require_private_workspace()
    if not 1 <= len(tasks) <= Parallelism:
        raise ValueError("Prepare 1–6 tasks at a time.")
    payloads = []
    for index, task in enumerate(tasks, start=1):
        payload = (task.model_dump_json(indent=2) + "\n").encode("utf-8")
        if len(payload) > MAX_TASK_BYTES:
            limit = MAX_TASK_BYTES // (1024 * 1024)
            raise ValueError(f"Task {index} exceeds the {limit} MiB limit for a workspace task file.")
        payloads.append(payload)
    return create_task_files(payloads, parent=parent)
