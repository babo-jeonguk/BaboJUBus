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
from typing import Any, Literal, TypedDict

from ._encoding import MAX_TASK_BYTES as MAX_TASK_BYTES, load_unique_json
from ._hub_nodes import PROTOCOL_VERSION
from .config import Config, canonical_https_origin, identifier
from .private_workspace import MANIFEST_NAME as MANIFEST_NAME, inspect_work
from .queue import Task, parse_task_json


MANIFEST_VERSION = 2
DESTINATION_MANIFEST_VERSION = 3
BINDING_KEYS = ("cli", "config", "batch_id", "worker", "channel", "work")
MANIFEST_KEYS = frozenset(("version", *BINDING_KEYS, "tasks"))
DESTINATION_MANIFEST_KEYS = MANIFEST_KEYS | {"destination"}
TASK_KEYS = frozenset(("path", "sha256"))
SHA256_PATTERN = re.compile(r"[0-9a-f]{64}")
CHANNELS = ("auto", "smtp", "events", "none")
MAX_MANIFEST_BYTES = 256 * 1024
POSIX = os.name == "posix"
_DESTINATION_ID_PATTERN = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,127}\Z")


@dataclass(frozen=True)
class Standalone:
    """Approval destination for one local standalone Dispatcher queue/config identity."""

    identity: str | None = None
    kind: Literal["standalone"] = field(init=False, default="standalone")

    def public(self) -> dict[str, Any]:
        document: dict[str, Any] = {"kind": "standalone"}
        if self.identity is not None:
            document["identity"] = self.identity
        return document


@dataclass(frozen=True)
class Remote:
    """Approval destination bound to one enrolled Hub node identity."""

    origin: str
    hub_id: str
    node_id: str
    protocol_version: int = PROTOCOL_VERSION
    kind: Literal["remote"] = field(init=False, default="remote")

    def public(self) -> dict[str, Any]:
        return {
            "kind": "remote",
            "origin": self.origin,
            "hub_id": self.hub_id,
            "node_id": self.node_id,
            "protocol_version": self.protocol_version,
        }


Destination = Standalone | Remote


@dataclass(frozen=True)
class VerifiedBindings:
    cli: str
    config: str
    batch_id: str
    worker: str
    channel: str
    work: Path
    destination: Destination = Standalone()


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


def resolve_standalone_database(config: Config) -> str:
    """Resolve a standalone database path once for queue identity and store binding."""
    return str(Path(config.database).resolve(strict=False))


def standalone_destination(
    config_path: str, config: Config, *, resolved_database: str | None = None,
) -> Standalone:
    """Derive a stable local queue/config identity without exposing either path."""
    canonical_config = str(Path(config_path).resolve(strict=False))
    if resolved_database is None:
        resolved_database = resolve_standalone_database(config)
    payload = json.dumps(
        [canonical_config, resolved_database], ensure_ascii=False, separators=(",", ":"),
    ).encode("utf-8")
    identity = _sha256(b"babojubus-standalone-destination-v1\x00" + payload)
    return Standalone(identity)


def _parse_destination(value: Any) -> Destination:
    if not isinstance(value, dict):
        raise ValueError("Manifest destination must be an object.")
    kind = value.get("kind")
    if kind == "standalone":
        if not set(value) <= {"kind", "identity"}:
            raise ValueError("Manifest standalone destination has invalid fields.")
        identity = value.get("identity")
        if identity is not None and (
            not isinstance(identity, str) or not SHA256_PATTERN.fullmatch(identity)
        ):
            raise ValueError("Manifest standalone destination identity is invalid.")
        return Standalone(identity)
    if kind != "remote":
        raise ValueError("Manifest destination kind must be standalone or remote.")
    if set(value) != {"kind", "origin", "hub_id", "node_id", "protocol_version"}:
        raise ValueError("Manifest remote destination has invalid fields.")
    origin = value["origin"]
    hub_id = value["hub_id"]
    node_id = value["node_id"]
    protocol_version = value["protocol_version"]
    try:
        canonical_origin = canonical_https_origin(origin)
    except ValueError:
        raise ValueError("Manifest remote destination origin is invalid.") from None
    if canonical_origin != origin:
        raise ValueError("Manifest remote destination origin is invalid.")
    if (
        not isinstance(hub_id, str) or not _DESTINATION_ID_PATTERN.fullmatch(hub_id)
        or not isinstance(node_id, str) or not _DESTINATION_ID_PATTERN.fullmatch(node_id)
    ):
        raise ValueError("Manifest remote destination identity is invalid.")
    if type(protocol_version) is not int or protocol_version != PROTOCOL_VERSION:
        raise ValueError("Manifest remote destination protocol version is invalid.")
    return Remote(origin, hub_id, node_id, protocol_version)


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


def _sha256(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def create_manifest(
    work: Path, *, cli: str, config: str, batch_id: str, worker: str, channel: str, tasks: list[Path],
) -> dict[str, Any]:
    """Record approved bindings, destination and task hashes in a new manifest file."""
    _require_posix()
    cli_value, config_value, batch_value, worker_value, channel_value = _validate_bindings(
        cli=cli, config=config, batch_id=batch_id, worker=worker, channel=channel,
    )
    config_object = Config.load_verified(Path(config_value))
    destination: Destination = Standalone()
    version = MANIFEST_VERSION
    if config_object.mode == "remote":
        from . import remote as remote_client
        destination = remote_client.bound_destination(config_object, config_value)
        version = DESTINATION_MANIFEST_VERSION
    elif config_object.mode != "standalone":
        raise ValueError("Hub mode configuration cannot approve a local Dispatcher manifest.")
    if not 1 <= len(tasks) <= 6:
        raise ValueError("A manifest requires 1–6 task files.")
    checked = inspect_work(work)
    work_real = checked.root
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
        data = checked.read_child(resolved, label="Task file", max_bytes=MAX_TASK_BYTES)
        try:
            parse_task_json(data)
        except (ValueError, UnicodeDecodeError) as error:
            raise ValueError(f"Task file {index} is not a valid v2 task JSON: {error}.") from None
        task_entries.append({"path": str(resolved), "sha256": _sha256(data)})
    manifest = {
        "version": version,
        "cli": cli_value,
        "config": config_value,
        "batch_id": batch_value,
        "worker": worker_value,
        "channel": channel_value,
        "work": str(work_real),
        "tasks": task_entries,
    }
    if version == DESTINATION_MANIFEST_VERSION:
        manifest["destination"] = destination.public()
    content = (json.dumps(manifest, ensure_ascii=False, indent=2, sort_keys=True) + "\n").encode("utf-8")
    path = checked.create_manifest_exclusive(content)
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
    version = parsed.get("version")
    if type(version) is not int or version not in (MANIFEST_VERSION, DESTINATION_MANIFEST_VERSION):
        raise ValueError(f"Manifest version must be {MANIFEST_VERSION} or {DESTINATION_MANIFEST_VERSION}.")
    expected_keys = MANIFEST_KEYS if version == MANIFEST_VERSION else DESTINATION_MANIFEST_KEYS
    if set(parsed) != expected_keys:
        raise ValueError("Manifest keys do not match the required schema.")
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
    checked = inspect_work(work)
    work_real = checked.root
    manifest_path = work_real / MANIFEST_NAME
    raw = checked.read_child(manifest_path, label="Manifest", max_bytes=MAX_MANIFEST_BYTES)
    if not hmac.compare_digest(_sha256(raw), approved_sha256):
        raise ValueError("Approved manifest SHA-256 does not match the manifest file.")
    manifest = _parse_manifest(raw)
    approved_bindings = {
        "cli": cli_value, "config": config_value, "batch_id": batch_value,
        "worker": worker_value, "channel": channel_value,
    }
    for key in BINDING_KEYS[:-1]:
        if manifest[key] != approved_bindings[key]:
            raise ValueError(f"Approved {key} does not match the manifest.")
    if _validate_absolute(manifest["work"], "work") != str(work_real):
        raise ValueError("Approved work directory does not match the manifest.")
    config_object = Config.load_verified(Path(config_value))
    destination: Destination
    if manifest["version"] == MANIFEST_VERSION:
        if config_object.mode == "remote":
            raise ValueError(
                "Remote submission requires a fresh destination-bound manifest; recreate and approve it offline.",
            )
        if config_object.mode != "standalone":
            raise ValueError("Hub mode configuration cannot dispatch a local submission.")
        destination = standalone_destination(config_value, config_object)
    else:
        destination = _parse_destination(manifest["destination"])
        if isinstance(destination, Remote):
            from . import remote as remote_client
            if config_object.mode != "remote":
                raise ValueError("Approved remote destination does not match this configuration.")
            current = remote_client.bound_destination(config_object, config_value)
            if current != destination:
                raise ValueError("Approved destination does not match the currently enrolled remote identity.")
        else:
            if config_object.mode == "remote":
                raise ValueError("Approved standalone destination does not match a remote configuration.")
            if config_object.mode != "standalone":
                raise ValueError("Hub mode configuration cannot dispatch a local submission.")
            current_standalone = standalone_destination(config_value, config_object)
            if destination.identity is not None and destination.identity != current_standalone.identity:
                raise ValueError("Approved standalone destination does not match this configuration.")
            destination = current_standalone
    bindings = VerifiedBindings(
        cli_value, config_value, batch_value, worker_value, channel_value, work_real, destination,
    )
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
        data = checked.read_child(path, label=f"Task {index}", max_bytes=MAX_TASK_BYTES)
        if not hmac.compare_digest(_sha256(data), digest):
            raise ValueError(f"Task {index} payload does not match the approved SHA-256.")
        try:
            task = parse_task_json(data)
        except (ValueError, UnicodeDecodeError) as error:
            raise ValueError(f"Task {index} is not a valid UTF-8 task JSON: {error}.") from None
        tasks.append(task)
    return ApprovedSubmission(bindings, tuple(tasks))
