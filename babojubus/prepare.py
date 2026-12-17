import os
import re
import stat
import subprocess
import tempfile
from collections.abc import Sequence
from dataclasses import dataclass
from json import JSONDecodeError
from pathlib import Path

from pydantic import BaseModel, ConfigDict, TypeAdapter, model_validator

from ._encoding import MAX_TASK_BYTES, load_unique_json
from .model_catalog import (
    DEFAULT_EFFORT,
    EffortId,
    ModelCatalog,
    ModelId,
    load_bundled_catalog,
    validate_legacy_role_selection,
    validate_model_selection,
    validate_profile_selection,
)
from .profiles import ProfileId, Role, resolve_profiles
from .queue import MAX_TASK_PATHS, Instruction, Parallelism, Task, validate_path


DIFF_ARTIFACT = ".dot-bridge/diff.patch"
POSIX = os.name == "posix"
_DIFF_MISMATCH = "Git diff did not match the selected regular files."
_instruction_adapter = TypeAdapter(Instruction)


@dataclass(frozen=True)
class GitSource:
    repo: Path
    base: str
    head: str = "HEAD"


class Attachment(BaseModel):
    model_config = ConfigDict(extra="forbid")
    path: str
    file: Path


class TaskSpec(BaseModel):
    model_config = ConfigDict(extra="forbid")
    project: str
    profile: ProfileId | None = None
    model: ModelId | None = None
    role: Role | None = None
    effort: EffortId | None = None
    instruction_file: Path
    include: tuple[str, ...]
    artifacts: tuple[Attachment, ...] = ()

    @model_validator(mode="after")
    def validate_selector(self):
        fields = self.model_fields_set
        for name in ("profile", "model", "role", "effort"):
            if name in fields and getattr(self, name) is None:
                raise ValueError(f"{name} must not be null.")
        if self.profile is not None:
            if any(name in fields for name in ("model", "role", "effort")):
                raise ValueError("Provide either profile or model/role/effort, not both.")
            return self
        if self.model is not None:
            return self
        if self.role is not None:
            return self
        if self.effort is not None:
            raise ValueError("Provide profile, model, or role; effort alone is not a selector.")
        raise ValueError("Provide profile, model, or role.")


@dataclass(frozen=True)
class _ResolvedSelection:
    role: Role
    model: ModelId
    effort: EffortId
    profile_id: str | None = None


def _resolve_spec_selection(
    spec: TaskSpec, catalog: ModelCatalog, resolved_profiles: dict,
) -> _ResolvedSelection:
    if spec.profile is not None:
        profile = resolved_profiles[spec.profile]
        validate_profile_selection(catalog, profile.model, profile.effort)
        return _ResolvedSelection(
            role=profile.role, model=profile.model, effort=profile.effort, profile_id=profile.profile_id,
        )
    if spec.model is not None:
        role = spec.role if spec.role is not None else "reviewer"
        role, model, effort = validate_model_selection(
            catalog, spec.model, effort=spec.effort, role=role,
        )
        return _ResolvedSelection(role=role, model=model, effort=effort)
    assert spec.role is not None
    role, model, effort = validate_legacy_role_selection(
        catalog, role=spec.role, effort=spec.effort,
    )
    return _ResolvedSelection(role=role, model=model, effort=effort)


_specs = TypeAdapter(list[TaskSpec])


def load_task_specs(path: Path) -> tuple[TaskSpec, ...]:
    parent = path.absolute().parent
    text = path.read_bytes().decode("utf-8")
    try:
        load_unique_json(text, document="Task spec file")
    except (JSONDecodeError, RecursionError) as error:
        _specs.validate_json(text)  # Preserve the schema reader's diagnostic for malformed JSON.
        raise ValueError("Task spec file is not valid JSON.") from error
    # Keep the task schema's JSON validation, including rejection of lone surrogates.
    specs = _specs.validate_json(text)
    return tuple(spec.model_copy(update={
        "instruction_file": parent / spec.instruction_file,
        "artifacts": tuple(artifact.model_copy(update={"file": parent / artifact.file}) for artifact in spec.artifacts),
    }) for spec in specs)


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
        root = Path(self._git("rev-parse", "--show-toplevel").decode("utf-8").rstrip("\n")).resolve()
        if root != self._repo:
            raise ValueError("--repo must point to the Git worktree root.")
        self._base = self._commit(source.base)
        self._head = self._commit(source.head)
        self._blobs: dict[bytes, str] = {}

    def _git(self, *arguments: str) -> bytes:
        process = subprocess.run(
            ["git", "--no-replace-objects", "--literal-pathspecs", "-C", str(self._repo), *arguments],
            env=self._env, capture_output=True, timeout=30, check=False,
        )
        if process.returncode:
            raise ValueError(process.stderr.decode("utf-8", errors="replace").strip() or "Git command failed.")
        return process.stdout

    def _commit(self, ref: str) -> str:
        return self._git("rev-parse", "--verify", "--end-of-options", f"{ref}^{{commit}}").decode("ascii").strip()

    def _blob(self, oid: bytes) -> str:
        if oid not in self._blobs:
            self._blobs[oid] = self._git("cat-file", "blob", oid.decode("ascii")).decode("utf-8")
        return self._blobs[oid]

    def artifacts(self, includes: Sequence[str]) -> dict[str, str]:
        absent = (b"000000", b"0" * len(self._head))
        snapshots = {}
        expected = {}
        for path in includes:
            old, new = (
                _regular_entry(self._git("ls-tree", "--full-tree", "-z", revision, "--", path), path, len(revision))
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
        patch = _selected_patch(self._git(
            "diff", "--patch-with-raw", "-z", "--no-abbrev", "--no-renames", "--no-ext-diff", "--no-textconv",
            "--no-color", "--no-relative", "--src-prefix=a/", "--dst-prefix=b/", self._base, self._head, "--", *includes,
        ), expected)
        artifacts = {path: self._blob(oid) for path, oid in snapshots.items()}
        preamble = f"Base commit {self._base}\nHead commit {self._head}\n"
        artifacts[DIFF_ARTIFACT] = preamble + (f"\n{patch}" if patch else "")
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
        (spec, selection, paths, _instruction_adapter.validate_python(spec.instruction_file.read_bytes().decode("utf-8")))
        for (spec, paths), selection in zip(scopes, selections)
    ]
    pinned = _PinnedSource(source)
    tasks = []
    for spec, selection, paths, instruction in inputs:
        artifacts = pinned.artifacts(spec.include)
        for attachment in spec.artifacts:
            artifacts[attachment.path] = attachment.file.read_text(encoding="utf-8")
        if selection.profile_id is not None:
            tasks.append(Task(
                role=selection.role, model=selection.model, effort=selection.effort, profile_id=selection.profile_id,
                project=spec.project, instruction=instruction, allowed_paths=paths, artifacts=artifacts,
            ))
        else:
            tasks.append(Task(
                role=selection.role, model=selection.model, effort=selection.effort,
                project=spec.project, instruction=instruction, allowed_paths=paths, artifacts=artifacts,
            ))
    return tuple(tasks)


def prepare_task(repo: Path, role: str | None, project: str, effort: str | None, instruction: Path,
                 base: str, head: str, includes: list[str], *, attachments: list[str] | None = None,
                 profile: str | None = None, model: str | None = None,
                 profiles_file: str | os.PathLike[str] | None = None,
                 config: str | os.PathLike[str] | None = None,
                 catalog: ModelCatalog | None = None) -> Task:
    artifacts = []
    for attachment in attachments or ():
        destination, separator, source = attachment.partition("=")
        if not separator or not source:
            raise ValueError("Pass attachments as --artifact ARTIFACT_PATH=LOCAL_FILE.")
        artifacts.append(Attachment(path=destination, file=Path(source)))
    if profile is not None:
        if model is not None or role is not None or effort is not None:
            raise ValueError("Provide either profile or model/role/effort, not both.")
        spec = TaskSpec(
            project=project, profile=profile, instruction_file=instruction, include=includes, artifacts=artifacts,
        )
    else:
        fields = {"project": project}
        if model is not None:
            fields["model"] = model
        if role is not None:
            fields["role"] = role
        if effort is not None:
            fields["effort"] = effort
        if model is None and role is None:
            raise ValueError("Provide profile, model, or role.")
        spec = TaskSpec(**fields, instruction_file=instruction, include=includes, artifacts=artifacts)
    task, = prepare_tasks(
        GitSource(repo, base, head), (spec,), profiles_file=profiles_file, config=config, catalog=catalog,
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
    parent = Path(tempfile.gettempdir() if parent is None else parent).resolve()
    work = Path(tempfile.mkdtemp(prefix="babojubus-", dir=parent))
    created = []

    def create(path: str, flags: int) -> int:
        descriptor = os.open(path, flags, 0o600)
        created.append(Path(path))
        return descriptor

    try:
        work.chmod(0o700)
        for index, payload in enumerate(payloads, start=1):
            path = work / f"task-{index}.json"
            with open(path, "xb", opener=create) as file:
                os.fchmod(file.fileno(), 0o600)
                if stat.S_IMODE(os.fstat(file.fileno()).st_mode) != 0o600:
                    raise OSError("Could not secure the prepared task file.")
                file.write(payload)
    except BaseException:
        cleanup_failed = False
        for path in created:
            try:
                path.unlink(missing_ok=True)
            except OSError:
                cleanup_failed = True
        try:
            work.rmdir()
        except OSError:
            cleanup_failed = True
        if cleanup_failed:
            raise OSError(f"Could not clean up the incomplete prepared workspace at {work}.") from None
        raise
    return tuple(created)
