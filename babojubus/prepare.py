import os
import re
import selectors
import stat
import subprocess
import tempfile
import threading
import time
from collections.abc import Sequence
from dataclasses import dataclass
from json import JSONDecodeError
from pathlib import Path

from pydantic import BaseModel, ConfigDict, TypeAdapter, ValidationError, model_validator

from ._encoding import MAX_TASK_BYTES, load_unique_json
from .model_catalog import (
    EffortId,
    ModelCatalog,
    ModelId,
    load_bundled_catalog,
    validate_model_selection,
    validate_profile_selection,
)
from .profiles import BUILTIN_PROFILES, ProfileId, resolve_profiles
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
_OUTPUT_LIMIT_ERROR = "Git output exceeds the allowed size."
_CHUNK_BYTES = 64 * 1024
MAX_SPEC_BYTES = 2 * 1024 * 1024
MAX_INSTRUCTION_CHARS = 16000
MAX_INSTRUCTION_BYTES = MAX_INSTRUCTION_CHARS * 4
MAX_GIT_METADATA_BYTES = 2 * 1024 * 1024
MAX_GIT_STDERR_BYTES = 64 * 1024
_PROCESS_CLEANUP_TIMEOUT = 0.1
_instruction_adapter = TypeAdapter(Instruction)


def _read_bounded_bytes(path: Path, limit: int, message: str) -> bytes:
    chunks: list[bytes] = []
    total = 0
    with path.open("rb") as handle:
        while True:
            chunk = handle.read(min(_CHUNK_BYTES, limit + 1 - total))
            if not chunk:
                break
            if total + len(chunk) > limit:
                raise ValueError(message)
            chunks.append(chunk)
            total += len(chunk)
    return b"".join(chunks)


def _read_bounded_text(path: Path, limit: int, message: str) -> str:
    return _read_bounded_bytes(path, limit, message).decode("utf-8")


class _ArtifactBudget:
    def __init__(self, limit: int | None = None):
        self.remaining = MAX_ARTIFACT_BYTES if limit is None else limit

    def consume(self, size: int) -> None:
        if size > self.remaining:
            raise ValueError(_ARTIFACT_BUDGET_ERROR)
        self.remaining -= size

    def read_text(self, path: Path) -> str:
        data = _read_bounded_bytes(path, self.remaining, _ARTIFACT_BUDGET_ERROR)
        text = data.decode("utf-8")
        self.remaining -= len(data)
        return text


def _terminate_process_bounded(process, cleanup_deadline: float) -> None:
    try:
        if process.poll() is None:
            try:
                process.kill()
            except BaseException:
                pass
        if process.poll() is None:
            try:
                process.wait(timeout=max(0.0, cleanup_deadline - time.monotonic()))
            except subprocess.TimeoutExpired:
                pass
            except BaseException:
                pass
    except BaseException:
        pass


def _emergency_cleanup(process, state: dict) -> None:
    """Best-effort bounded cleanup for failures outside a path's own guard.

    Only supervisor-owned streams are closed; reader-owned streams stay owned by
    their reader, and cleanup failures never replace the original exception.
    """
    cleanup_deadline = time.monotonic() + _PROCESS_CLEANUP_TIMEOUT
    try:
        _terminate_process_bounded(process, cleanup_deadline)
        for key in ("stdout", "stderr"):
            if state["owners"].get(key) == "supervisor":
                stream = getattr(process, key, None)
                if stream is not None:
                    try:
                        stream.close()
                    except BaseException:
                        pass
                state["owners"][key] = "closed"
    finally:
        state["cleanup_done"] = True


def _run_bounded_threads(
    process, *, state: dict, command: list[str], timeout: int, deadline: float,
    max_stdout: int, max_stderr: int, stdout_message: str,
) -> tuple[int, bytes, bytes]:
    """Non-POSIX inspection fallback.

    Reader threads own and close their own streams; the supervisor never closes a
    stream that a reader may still be blocked on and never waits past a bound.
    """
    lock = threading.Lock()
    results: dict[str, dict] = {}
    first_error: list[BaseException | None] = [None]
    readers_done = 0
    abort_event = threading.Event()

    def record_error(error: BaseException) -> None:
        with lock:
            if first_error[0] is None:
                first_error[0] = error

    def drain(stream, limit: int, key: str) -> None:
        nonlocal readers_done
        entry = {"chunks": [], "eof": False, "error": None, "oversized": False}
        total = 0
        try:
            while True:
                chunk = stream.read(min(_CHUNK_BYTES, limit + 1 - total))
                if chunk == b"":
                    entry["eof"] = True
                    break
                if not isinstance(chunk, bytes):
                    raise ValueError("Process stream read returned non-bytes.")
                if total + len(chunk) > limit:
                    entry["oversized"] = True
                    abort_event.set()
                    break
                entry["chunks"].append(chunk)
                total += len(chunk)
        except BaseException as error:
            entry["error"] = error
            record_error(error)
            abort_event.set()
        finally:
            try:
                stream.close()
            except BaseException as error:
                if entry["error"] is None:
                    entry["error"] = error
                record_error(error)
                abort_event.set()
            with lock:
                results[key] = entry
                readers_done += 1
                if entry["error"] is not None or entry["oversized"] or not entry["eof"]:
                    abort_event.set()

    def launch_ambiguous(thread: threading.Thread, launched: threading.Event) -> bool:
        try:
            if launched.is_set() or thread.is_alive() or thread.ident is not None:
                return True
        except BaseException:
            return True
        # On CPython, a native thread may already exist in threading's limbo/active
        # table even if start() raised before the managed started event was set.
        try:
            limbo = getattr(threading, "_limbo", None)
            active = getattr(threading, "_active", None)
            if limbo is not None and thread in limbo.values():
                return True
            if active is not None and thread in active.values():
                return True
        except BaseException:
            return True
        return False

    threads: list[threading.Thread] = []
    timed_out = False
    try:
        for key, stream, limit in (
            ("stdout", process.stdout, max_stdout),
            ("stderr", process.stderr, max_stderr),
        ):
            launched = threading.Event()

            def launch(stream=stream, limit=limit, key=key, launched=launched) -> None:
                launched.set()
                drain(stream, limit, key)

            thread = threading.Thread(target=launch, daemon=True)
            state["owners"][key] = "starting"
            try:
                thread.start()
            except BaseException:
                if launch_ambiguous(thread, launched):
                    # Native reader may already own the stream. Keep it out of the
                    # supervisor's synchronous close path and join it only boundedly.
                    state["owners"][key] = "uncertain"
                    threads.append(thread)
                else:
                    state["owners"][key] = "supervisor"
                raise
            state["owners"][key] = "reader"
            threads.append(thread)
        while True:
            with lock:
                done = readers_done
            if done == 2 and process.poll() is not None:
                break
            if abort_event.is_set():
                break
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                timed_out = True
                break
            abort_event.wait(min(0.01, remaining))
    finally:
        cleanup_deadline = time.monotonic() + _PROCESS_CLEANUP_TIMEOUT
        try:
            _terminate_process_bounded(process, cleanup_deadline)
            for thread in threads:
                try:
                    thread.join(timeout=max(0.0, cleanup_deadline - time.monotonic()))
                except BaseException:
                    pass
            for key in ("stdout", "stderr"):
                if state["owners"].get(key) == "supervisor":
                    stream = getattr(process, key, None)
                    if stream is not None:
                        try:
                            stream.close()
                        except BaseException:
                            pass
                    state["owners"][key] = "closed"
        finally:
            state["cleanup_done"] = True
    with lock:
        done = readers_done
        snapshot = {key: results.get(key, {}) for key in ("stdout", "stderr")}
        error = first_error[0]
    readers_alive = any(thread.is_alive() for thread in threads)
    process_running = process.poll() is None
    if timed_out:
        raise subprocess.TimeoutExpired(command, timeout)
    stdout_entry = snapshot["stdout"]
    stderr_entry = snapshot["stderr"]
    if stdout_entry.get("oversized"):
        raise ValueError(stdout_message)
    if stderr_entry.get("oversized"):
        raise ValueError(_OUTPUT_LIMIT_ERROR)
    if error is not None:
        raise error
    if (
        process_running or done != 2 or readers_alive
        or not stdout_entry.get("eof") or not stderr_entry.get("eof")
    ):
        raise ValueError("Git process streams did not reach EOF; failing closed.")
    return (
        process.returncode,
        b"".join(stdout_entry.get("chunks", ())),
        b"".join(stderr_entry.get("chunks", ())),
    )


def _run_bounded_posix(
    process, *, state: dict, command: list[str], timeout: int, deadline: float,
    max_stdout: int, max_stderr: int, stdout_message: str,
) -> tuple[int, bytes, bytes] | None:
    if os.name != "posix":
        return None
    selector = None
    try:
        try:
            stdout_fd = process.stdout.fileno()
            stderr_fd = process.stderr.fileno()
        except (AttributeError, OSError, ValueError):
            return None
        if not isinstance(stdout_fd, int) or not isinstance(stderr_fd, int) or stdout_fd == stderr_fd:
            return None
        try:
            selector = selectors.DefaultSelector()
            os.set_blocking(stdout_fd, False)
            os.set_blocking(stderr_fd, False)
            selector.register(stdout_fd, selectors.EVENT_READ, "stdout")
            selector.register(stderr_fd, selectors.EVENT_READ, "stderr")
        except BaseException:
            if selector is not None:
                try:
                    selector.close()
                except BaseException:
                    pass
                selector = None
            for fd in (stdout_fd, stderr_fd):
                try:
                    os.set_blocking(fd, True)
                except BaseException:
                    pass
            raise
        state_entries = {
            "stdout": {"fd": stdout_fd, "chunks": [], "total": 0, "limit": max_stdout,
                       "eof": False, "oversized": False, "error": None},
            "stderr": {"fd": stderr_fd, "chunks": [], "total": 0, "limit": max_stderr,
                       "eof": False, "oversized": False, "error": None},
        }
        timed_out = False
        try:
            while True:
                if (
                    state_entries["stdout"]["eof"] and state_entries["stderr"]["eof"]
                    and process.poll() is not None
                ):
                    break
                if (
                    state_entries["stdout"]["error"] is not None
                    or state_entries["stderr"]["error"] is not None
                    or state_entries["stdout"]["oversized"] or state_entries["stderr"]["oversized"]
                ):
                    break
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    timed_out = True
                    break
                if state_entries["stdout"]["eof"] and state_entries["stderr"]["eof"]:
                    try:
                        process.wait(timeout=min(0.05, remaining))
                    except subprocess.TimeoutExpired:
                        pass
                    continue
                try:
                    ready = selector.select(timeout=min(0.05, remaining))
                except OSError as error:
                    state_entries["stdout"]["error"] = error
                    break
                for key, _mask in ready:
                    name = key.data
                    entry = state_entries[name]
                    if entry["eof"]:
                        try:
                            selector.unregister(key.fd)
                        except (KeyError, ValueError):
                            pass
                        continue
                    read_size = min(_CHUNK_BYTES, entry["limit"] + 1 - entry["total"])
                    try:
                        chunk = os.read(key.fd, max(1, read_size))
                    except BlockingIOError:
                        continue
                    except OSError as error:
                        entry["error"] = error
                        break
                    if chunk == b"":
                        entry["eof"] = True
                        try:
                            selector.unregister(key.fd)
                        except (KeyError, ValueError):
                            pass
                        continue
                    if entry["total"] + len(chunk) > entry["limit"]:
                        entry["oversized"] = True
                        break
                    entry["chunks"].append(chunk)
                    entry["total"] += len(chunk)
        finally:
            try:
                if selector is not None:
                    selector.close()
                    selector = None
            except BaseException:
                pass
            _terminate_process_bounded(process, time.monotonic() + _PROCESS_CLEANUP_TIMEOUT)
            # Supervisor owns both streams in this loop; no reader thread holds a pipe lock.
            for key in ("stdout", "stderr"):
                if state["owners"].get(key) == "supervisor":
                    stream = getattr(process, key, None)
                    if stream is not None:
                        try:
                            stream.close()
                        except BaseException as error:
                            if (
                                state_entries["stdout"]["error"] is None
                                and state_entries["stderr"]["error"] is None
                            ):
                                state_entries["stdout"]["error"] = error
                    state["owners"][key] = "closed"
            state["cleanup_done"] = True
        stdout_entry = state_entries["stdout"]
        stderr_entry = state_entries["stderr"]
        error = stdout_entry["error"] if stdout_entry["error"] is not None else stderr_entry["error"]
        if timed_out:
            raise subprocess.TimeoutExpired(command, timeout)
        if stdout_entry["oversized"]:
            raise ValueError(stdout_message)
        if stderr_entry["oversized"]:
            raise ValueError(_OUTPUT_LIMIT_ERROR)
        if error is not None:
            raise error
        if (
            process.poll() is None or not stdout_entry["eof"] or not stderr_entry["eof"]
        ):
            raise ValueError("Git process streams did not reach EOF; failing closed.")
        return (
            process.returncode,
            b"".join(stdout_entry["chunks"]),
            b"".join(stderr_entry["chunks"]),
        )
    finally:
        if selector is not None:
            try:
                selector.close()
            except BaseException:
                pass


def _run_bounded(
    command: list[str], *, env: dict[str, str], timeout: int,
    max_stdout: int, stdout_message: str, max_stderr: int = MAX_GIT_STDERR_BYTES,
) -> tuple[int, bytes, bytes]:
    max_stdout = max(0, max_stdout)
    max_stderr = max(0, max_stderr)
    process = None
    state = None
    try:
        process = subprocess.Popen(
            command, env=env, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
        )
        state = {
            "owners": {"stdout": "supervisor", "stderr": "supervisor"},
            "cleanup_done": False,
        }
        deadline = time.monotonic() + timeout
        result = _run_bounded_posix(
            process, state=state, command=command, timeout=timeout, deadline=deadline,
            max_stdout=max_stdout, max_stderr=max_stderr, stdout_message=stdout_message,
        )
        if result is not None:
            return result
        return _run_bounded_threads(
            process, state=state, command=command, timeout=timeout, deadline=deadline,
            max_stdout=max_stdout, max_stderr=max_stderr, stdout_message=stdout_message,
        )
    except BaseException:
        if process is not None:
            if state is None:
                state = {
                    "owners": {"stdout": "supervisor", "stderr": "supervisor"},
                    "cleanup_done": False,
                }
            if not state["cleanup_done"]:
                _emergency_cleanup(process, state)
        raise


@dataclass(frozen=True)
class GitSource:
    repo: Path
    base: str
    head: str = "HEAD"
    single_commit: bool = False


class Attachment(BaseModel):
    model_config = ConfigDict(extra="forbid", hide_input_in_errors=True)
    path: str
    file: Path


class TaskSpec(BaseModel):
    model_config = ConfigDict(extra="forbid", hide_input_in_errors=True)
    project: str
    profile: ProfileId | None = None
    model: ModelId | None = None
    effort: EffortId | None = None
    instruction_file: Path
    include: tuple[str, ...]
    artifacts: tuple[Attachment, ...] = ()

    @model_validator(mode="after")
    def validate_selector(self):
        fields = self.model_fields_set
        for name in ("profile", "model", "effort"):
            if name in fields and getattr(self, name) is None:
                raise ValueError(f"{name} must not be null.")
        if self.profile is not None:
            if any(name in fields for name in ("model", "effort")):
                raise ValueError("Provide either profile or model/effort, not both.")
            return self
        if self.model is not None:
            return self
        if self.effort is not None:
            raise ValueError("Provide profile or model; effort alone is not a selector.")
        raise ValueError("Provide profile or model.")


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


_specs = TypeAdapter(list[TaskSpec])


def _spec_validation_reason(error: ValidationError) -> str:
    details = error.errors(include_input=False, include_context=False, include_url=False)
    if details and details[0]["type"] == "json_invalid":
        return "Invalid JSON in task spec file."
    issues: list[str] = []
    for issue in details:
        location = ".".join(str(part) for part in issue["loc"]) or "task"
        message = issue["msg"]
        if message.startswith("Value error, "):
            message = message[len("Value error, "):]
        entry = f"{location}: {message}"
        if entry not in issues:
            issues.append(entry)
    return "Invalid task spec: " + "; ".join(issues) + "."


def load_task_specs(path: Path) -> tuple[TaskSpec, ...]:
    parent = path.absolute().parent
    text = _read_bounded_text(path, MAX_SPEC_BYTES, "Task spec file exceeds the allowed size.")
    try:
        load_unique_json(text, document="Task spec file")
    except JSONDecodeError as error:
        try:
            _specs.validate_json(text)
        except ValidationError as validation:
            raise ValueError(_spec_validation_reason(validation)) from error
        raise ValueError("Task spec file is not valid JSON.") from error
    except RecursionError as error:
        raise ValueError("Task spec file is not valid JSON.") from error
    # Keep the task schema's JSON validation, including rejection of lone surrogates.
    try:
        specs = _specs.validate_json(text)
    except ValidationError as error:
        raise ValueError(_spec_validation_reason(error)) from None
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
        stdout_message: str = _OUTPUT_LIMIT_ERROR,
    ) -> bytes:
        returncode, stdout, stderr = _run_bounded(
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
                _read_bounded_text(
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
    if profile is not None and (model is not None or effort is not None):
        raise ValueError("--profile cannot be combined with --model or --effort.")
    if profile is None and model is None:
        if effort is not None:
            raise ValueError("--effort requires --model NAME.")
        raise ValueError("Choose --profile NAME or --model NAME.")
    if at is not None:
        if base is not None or head is not None:
            raise ValueError("--at cannot be combined with --base or --head.")
        source = GitSource(repo, at, at, single_commit=True)
    else:
        if base is None:
            if head is not None:
                raise ValueError("--head requires --base.")
            raise ValueError("Choose --at REF or --base REF.")
        source = GitSource(repo, base, "HEAD" if head is None else head)
    artifacts = []
    for attachment in attachments or ():
        destination, separator, source_file = attachment.partition("=")
        if not separator or not source_file:
            raise ValueError("Pass attachments as --artifact ARTIFACT_PATH=LOCAL_FILE.")
        artifacts.append(Attachment(path=destination, file=Path(source_file)))
    fields: dict = {"project": project}
    if profile is not None:
        fields["profile"] = profile
    else:
        fields["model"] = model
        if effort is not None:
            fields["effort"] = effort
    try:
        spec = TaskSpec(
            **fields, instruction_file=instruction, include=includes, artifacts=artifacts,
        )
    except ValidationError as error:
        raise ValueError(_spec_validation_reason(error)) from None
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
