"""Private work-directory manifest creation and approved submission validation."""

from __future__ import annotations

import hashlib
import hmac
import json
import os
import re
import stat
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, TypedDict

from ._encoding import MAX_TASK_BYTES as MAX_TASK_BYTES, load_unique_json
from .config import identifier
from .queue import Task, parse_task_json


MANIFEST_NAME = "manifest.json"
MANIFEST_VERSION = 2
BINDING_KEYS = ("cli", "config", "batch_id", "worker", "channel", "work")
MANIFEST_KEYS = frozenset(("version", *BINDING_KEYS, "tasks"))
TASK_KEYS = frozenset(("path", "sha256"))
SHA256_PATTERN = re.compile(r"[0-9a-f]{64}")
CHANNELS = ("auto", "smtp", "events", "none")
MAX_MANIFEST_BYTES = 256 * 1024
POSIX = os.name == "posix"


@dataclass(frozen=True)
class VerifiedBindings:
    cli: str
    config: str
    batch_id: str
    worker: str
    channel: str
    work: Path


class _SendArgs(TypedDict):
    batch_id: str
    worker: str
    tasks: list[Task]
    channel: str


@dataclass(frozen=True)
class ApprovedSubmission:
    bindings: VerifiedBindings
    _tasks: tuple[Task, ...] = field(repr=False)

    @property
    def tasks(self) -> tuple[Task, ...]:
        return tuple(task.model_copy(deep=True) for task in self._tasks)

    def send_args(self) -> _SendArgs:
        return {
            "batch_id": self.bindings.batch_id, "worker": self.bindings.worker,
            "tasks": list(self.tasks), "channel": self.bindings.channel,
        }


def _has_control(value: str) -> bool:
    return any(ord(char) < 32 or ord(char) == 127 for char in value)


def _validate_text(value: Any, name: str) -> str:
    if not isinstance(value, str) or not value:
        raise ValueError(f"Manifest {name} must be a non-empty string.")
    if _has_control(value):
        raise ValueError(f"Manifest {name} must not contain control characters.")
    return value


def _validate_absolute(value: Any, name: str) -> str:
    text = _validate_text(value, name)
    if not Path(text).is_absolute():
        raise ValueError(f"Manifest {name} must be an absolute path.")
    return text


def _validate_bindings(
    *, cli: Any, config: Any, batch_id: Any, worker: Any, channel: Any,
) -> tuple[str, str, str, str, str]:
    cli_value = _validate_absolute(cli, "cli")
    config_value = _validate_absolute(config, "config")
    if not Path(cli_value).is_file() or not os.access(cli_value, os.X_OK):
        raise ValueError("Manifest cli must be an executable file.")
    if not Path(config_value).is_file():
        raise ValueError("Manifest config must be a regular file.")
    batch_value = _validate_text(batch_id, "batch_id")
    identifier(batch_value)
    worker_value = _validate_text(worker, "worker")
    identifier(worker_value)
    channel_value = _validate_text(channel, "channel")
    if channel_value not in CHANNELS:
        raise ValueError(f"Manifest channel must be one of: {', '.join(CHANNELS)}.")
    return cli_value, config_value, batch_value, worker_value, channel_value


def _require_posix() -> None:
    if not POSIX:
        raise ValueError("Private work-directory verification is only supported on POSIX platforms.")


def _validate_private_work_directory(work: Path) -> Path:
    _require_posix()
    if not work.is_absolute():
        raise ValueError("The work directory must be an absolute path.")
    try:
        before = os.lstat(work)
    except OSError as error:
        raise ValueError(f"Cannot inspect work directory: {error.strerror or error}.") from None
    if stat.S_ISLNK(before.st_mode):
        raise ValueError("The work directory must not be a symlink.")
    if not stat.S_ISDIR(before.st_mode):
        raise ValueError("The work path must be a directory.")
    if before.st_uid != os.geteuid():
        raise ValueError("The work directory must be owned by the current user.")
    if stat.S_IMODE(before.st_mode) & 0o077:
        raise ValueError("The work directory must not grant group or other permissions.")
    resolved = work.resolve(strict=True)
    after = os.lstat(resolved)
    if not stat.S_ISDIR(after.st_mode) or after.st_ino != before.st_ino or after.st_dev != before.st_dev:
        raise ValueError("The work directory identity changed during validation.")
    return resolved


def _regular_file(path: Path, *, parent: Path, name: str, max_bytes: int) -> bytes:
    try:
        info = os.lstat(path)
    except OSError as error:
        raise ValueError(f"Cannot inspect {name}: {error.strerror or error}.") from None
    if stat.S_ISLNK(info.st_mode) or not stat.S_ISREG(info.st_mode):
        raise ValueError(f"{name} must be a regular file (not a symlink).")
    if info.st_uid != os.geteuid():
        raise ValueError(f"{name} must be owned by the current user.")
    if info.st_size > max_bytes:
        raise ValueError(f"{name} exceeds the allowed size.")
    try:
        resolved_parent = path.parent.resolve(strict=True)
    except OSError as error:
        raise ValueError(f"Cannot resolve {name} parent: {error.strerror or error}.") from None
    if resolved_parent != parent:
        raise ValueError(f"{name} must be directly inside the approved work directory.")
    flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0)
    try:
        descriptor = os.open(path, flags)
    except OSError as error:
        raise ValueError(f"Cannot open {name}: {error.strerror or error}.") from None
    try:
        opened = os.fstat(descriptor)
        if not stat.S_ISREG(opened.st_mode):
            raise ValueError(f"{name} must be a regular file.")
        if opened.st_uid != os.geteuid():
            raise ValueError(f"{name} must be owned by the current user.")
        if opened.st_size > max_bytes:
            raise ValueError(f"{name} exceeds the allowed size.")
        chunks = []
        total = 0
        while True:
            chunk = os.read(descriptor, min(65536, max_bytes + 1 - total))
            if not chunk:
                break
            chunks.append(chunk)
            total += len(chunk)
            if total > max_bytes:
                raise ValueError(f"{name} exceeds the allowed size.")
        return b"".join(chunks)
    except OSError as error:
        raise ValueError(f"Cannot read {name}: {error.strerror or error}.") from None
    finally:
        os.close(descriptor)


def _sha256(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def create_manifest(
    work: Path, *, cli: str, config: str, batch_id: str, worker: str, channel: str, tasks: list[Path],
) -> dict[str, Any]:
    """Record approved bindings and task hashes in a new manifest file."""
    _require_posix()
    cli_value, config_value, batch_value, worker_value, channel_value = _validate_bindings(
        cli=cli, config=config, batch_id=batch_id, worker=worker, channel=channel,
    )
    if not 1 <= len(tasks) <= 6:
        raise ValueError("A manifest requires 1–6 task files.")
    work_real = _validate_private_work_directory(work)
    task_entries = []
    seen: set[Path] = set()
    for index, raw in enumerate(tasks, start=1):
        if not raw.is_absolute():
            raise ValueError("Task paths must be absolute.")
        if _has_control(str(raw)):
            raise ValueError("Task path must not contain control characters.")
        try:
            info = os.lstat(raw)
        except OSError as error:
            raise ValueError(f"Cannot inspect task file: {error.strerror or error}.") from None
        if stat.S_ISLNK(info.st_mode):
            raise ValueError("Task files must not be symlinks.")
        resolved = raw.resolve(strict=True)
        if resolved in seen:
            raise ValueError("Task paths must be unique.")
        seen.add(resolved)
        data = _regular_file(resolved, parent=work_real, name="Task file", max_bytes=MAX_TASK_BYTES)
        try:
            parse_task_json(data)
        except (ValueError, UnicodeDecodeError) as error:
            raise ValueError(f"Task file {index} is not a valid v2 task JSON: {error}.") from None
        task_entries.append({"path": str(resolved), "sha256": _sha256(data)})
    manifest = {
        "version": MANIFEST_VERSION,
        "cli": cli_value,
        "config": config_value,
        "batch_id": batch_value,
        "worker": worker_value,
        "channel": channel_value,
        "work": str(work_real),
        "tasks": task_entries,
    }
    content = (json.dumps(manifest, ensure_ascii=False, indent=2, sort_keys=True) + "\n").encode("utf-8")
    path = work_real / MANIFEST_NAME
    try:
        descriptor = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    except FileExistsError:
        raise ValueError(f"Manifest already exists: {path}") from None
    except OSError as error:
        raise ValueError(f"Cannot create manifest: {error.strerror or error}.") from None
    try:
        if hasattr(os, "fchmod"):
            os.fchmod(descriptor, 0o600)
        with os.fdopen(descriptor, "wb") as handle:
            descriptor = -1
            handle.write(content)
    finally:
        if descriptor >= 0:
            os.close(descriptor)
    return {"manifest": str(path), "sha256": _sha256(content)}


def _parse_manifest(raw: bytes) -> dict[str, Any]:
    if not raw:
        raise ValueError("Manifest is empty.")
    if len(raw) > MAX_MANIFEST_BYTES:
        raise ValueError("Manifest exceeds the allowed size.")
    if b"\x00" in raw or any(byte < 0x20 and byte != 0x0A for byte in raw):
        raise ValueError("Manifest contains disallowed control bytes.")
    if not raw.endswith(b"\n"):
        raise ValueError("Manifest must end with a newline byte.")
    try:
        text = raw.decode("utf-8")
    except UnicodeDecodeError:
        raise ValueError("Manifest must be valid UTF-8.") from None
    try:
        parsed = load_unique_json(text, document="Manifest")
    except json.JSONDecodeError as error:
        raise ValueError(f"Manifest is not valid JSON: {error.msg}.") from None
    if not isinstance(parsed, dict):
        raise ValueError("Manifest must be a JSON object.")
    if set(parsed) != MANIFEST_KEYS:
        raise ValueError("Manifest keys do not match the required schema.")
    if type(parsed["version"]) is not int or parsed["version"] != MANIFEST_VERSION:
        raise ValueError(f"Manifest version must be {MANIFEST_VERSION}.")
    return parsed


def load_approved_manifest(
    work: Path, approved_sha256: str, *, cli: str, config: str, batch_id: str, worker: str, channel: str,
) -> ApprovedSubmission:
    """Validate the manifest digest, approved bindings, POSIX directory, and task payloads."""
    _require_posix()
    cli_value, config_value, batch_value, worker_value, channel_value = _validate_bindings(
        cli=cli, config=config, batch_id=batch_id, worker=worker, channel=channel,
    )
    if not isinstance(approved_sha256, str) or not SHA256_PATTERN.fullmatch(approved_sha256):
        raise ValueError("approved-sha256 must be a 64-character lowercase SHA-256 digest.")
    work_real = _validate_private_work_directory(work)
    manifest_path = work_real / MANIFEST_NAME
    raw = _regular_file(manifest_path, parent=work_real, name="Manifest", max_bytes=MAX_MANIFEST_BYTES)
    if not hmac.compare_digest(_sha256(raw), approved_sha256):
        raise ValueError("Approved manifest SHA-256 does not match the manifest file.")
    manifest = _parse_manifest(raw)
    bindings = VerifiedBindings(cli_value, config_value, batch_value, worker_value, channel_value, work_real)
    for key in BINDING_KEYS[:-1]:
        if manifest[key] != getattr(bindings, key):
            raise ValueError(f"Approved {key} does not match the manifest.")
    if _validate_absolute(manifest["work"], "work") != str(work_real):
        raise ValueError("Approved work directory does not match the manifest.")
    entries = manifest["tasks"]
    if not isinstance(entries, list) or not 1 <= len(entries) <= 6:
        raise ValueError("Manifest must list 1–6 ordered task entries.")
    tasks: list[Task] = []
    seen: set[Path] = set()
    for index, entry in enumerate(entries, start=1):
        if not isinstance(entry, dict) or set(entry) != TASK_KEYS:
            raise ValueError(f"Manifest task entry {index} has an invalid shape.")
        path_text = _validate_absolute(entry["path"], f"tasks[{index}].path")
        digest = entry["sha256"]
        if not isinstance(digest, str) or not SHA256_PATTERN.fullmatch(digest):
            raise ValueError(f"Manifest task entry {index} has an invalid SHA-256.")
        path = Path(path_text)
        if path in seen:
            raise ValueError("Manifest contains duplicate task paths.")
        seen.add(path)
        if path.parent != work_real:
            raise ValueError(f"Manifest task entry {index} is outside the approved work directory.")
        data = _regular_file(path, parent=work_real, name=f"Task {index}", max_bytes=MAX_TASK_BYTES)
        if not hmac.compare_digest(_sha256(data), digest):
            raise ValueError(f"Task {index} payload does not match the approved SHA-256.")
        try:
            task = parse_task_json(data)
        except (ValueError, UnicodeDecodeError) as error:
            raise ValueError(f"Task {index} is not a valid UTF-8 task JSON: {error}.") from None
        tasks.append(task)
    return ApprovedSubmission(bindings, tuple(tasks))
