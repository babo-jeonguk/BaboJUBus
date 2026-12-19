"""Offline maintenance for an authenticated Hub: backup, restore staging and
standalone-to-Hub migration staging.

The facade never constructs a normal writable queue while inspecting inputs.
All Hub records are authenticated with the separately held Hub key; manifests
and publication receipts are MAC-authenticated with that key as well.  Results
returned to callers are redacted inventories.
"""

from __future__ import annotations

import ctypes
import errno
import hashlib
import hmac
import json
import os
import re
import secrets
import shutil
import sqlite3
import stat
import tempfile
import time
import uuid
from contextlib import ExitStack, contextmanager
from pathlib import Path
from typing import Any, Iterator

from pydantic import TypeAdapter

from . import _notifications
from ._encoding import DuplicateJsonKeyError, encoded, load_unique_json
from ._hub_storage import (
    FORMAT_VERSION,
    HubStorageError,
    keyed_mac,
)
from ._storage import (
    _Store,
    _maintenance_hub_view,
    _open_sqlite_readonly,
    inspect_hub_database,
    inspect_standalone_database,
    HUB_STORAGE_VERSION,
)
from ._subscriptions import EVENT as SUBSCRIPTION_EVENT, VERIFY_CACHE_SECONDS
from ._webhook import _callback_url
from .config import Config, canonical_https_origin, identifier
from .errors import BridgeError, BridgeRejection
from .queue import (
    Instruction,
    Parallelism,
    Result,
    encoded as queue_encoded,
    parse_task_json,
    task_wire_payload,
)


MAX_CONFIG_BYTES = 1024 * 1024
MAX_METADATA_BYTES = 1024 * 1024
MAX_MANIFEST_BYTES = 16 * 1024 * 1024
_SHA256 = re.compile(r"[0-9a-f]{64}\Z")
_instruction_adapter = TypeAdapter(Instruction)
_CHANNELS = frozenset({"auto", "smtp", "events", "none"})
_NOTICE_KINDS = frozenset({"new", "manual", "update", "new_assignment", "revoked"})
_NOTIFICATION_STATES = frozenset({"pending", "sending", "accepted", "failed", "uncertain", "disabled"})
_DELIVERY_STATES = frozenset({"sending", "accepted", "failed", "uncertain", "disabled"})
_TRANSPORTS = frozenset({"smtp", "mcp-events"})
_TASK_STATES = frozenset({"queued", "claimed", "completed", "unverified", "blocked"})
_TERMINAL_STATES = frozenset({"completed", "unverified", "blocked"})

_MANIFEST_KEYS = frozenset({
    "version", "kind", "format_version", "storage_version", "hub_id", "origin",
    "captured_at", "image_file", "image_bytes", "image_sha256",
    "config_binding_sha256", "config_sha256", "config_backup",
    "counts", "inventory", "mac",
})
_RECEIPT_VERSION = 1
_RECEIPT_KIND_RESTORE = "babojubus-hub-restore-receipt"
_RECEIPT_KIND_MIGRATION = "babojubus-hub-migration-receipt"
_RESTORE_RECEIPT_KEYS = frozenset({
    "version", "kind", "hub_id", "origin", "input_binding_sha256",
    "source_image_sha256", "manifest_sha256", "config_binding_sha256",
    "expected_hub_id", "expected_origin", "revoke_nodes", "apply_retention",
    "output_image_sha256", "published_at", "inventory", "mac",
})
_MIGRATION_RECEIPT_KEYS = frozenset({
    "version", "kind", "hub_id", "origin", "input_binding_sha256",
    "source_image_sha256", "target_image_sha256", "source_config_sha256",
    "target_config_binding_sha256", "owners_map_sha256", "completed_at_sha256",
    "missing_timestamp_policy", "output_image_sha256", "published_at",
    "mapping", "inventory", "summary", "mac",
})


class MaintenanceError(BridgeError):
    """Stable maintenance refusal with a fixed, redacted message."""


def _fail(code: str, message: str) -> MaintenanceError:
    return MaintenanceError(code, message)


def _sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def _sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        while True:
            chunk = handle.read(1024 * 1024)
            if not chunk:
                break
            digest.update(chunk)
    return digest.hexdigest()


def _hash_database_image(database: Path) -> str:
    source = None
    snapshot = None
    try:
        source = _open_sqlite_readonly(database, immutable=False)
        snapshot = sqlite3.connect(":memory:")
        source.backup(snapshot)
        serialize = getattr(snapshot, "serialize", None)
        if not callable(serialize):
            raise _fail(
                "MAINTENANCE_UNSUPPORTED",
                "SQLite snapshot serialization is unavailable.",
            )
        image = serialize()
    except MaintenanceError:
        raise
    except (OSError, sqlite3.Error, ValueError, AttributeError):
        raise _fail("MAINTENANCE_IO", "SQLite snapshot could not be hashed.") from None
    finally:
        if snapshot is not None:
            try:
                snapshot.close()
            except sqlite3.Error:
                pass
        if source is not None:
            try:
                source.close()
            except sqlite3.Error:
                pass
    if not isinstance(image, bytes):
        raise _fail("MAINTENANCE_IO", "SQLite snapshot could not be hashed.")
    return _sha256_bytes(image)


def _no_ckpt_on_close_option() -> int | None:
    option = getattr(sqlite3, "SQLITE_DBCONFIG_NO_CKPT_ON_CLOSE", None)
    connection_type = getattr(sqlite3, "Connection", None)
    if option is None or not callable(getattr(connection_type, "setconfig", None)):
        return None
    probe = None
    try:
        probe = sqlite3.connect(":memory:")
        probe.setconfig(option, True)
    except (AttributeError, sqlite3.Error):
        return None
    finally:
        if probe is not None:
            try:
                probe.close()
            except sqlite3.Error:
                pass
    return option


def _lexical(path: str | os.PathLike[str]) -> Path:
    return Path(os.path.abspath(os.fspath(path)))


def _reject_parent_traversal(path: str | os.PathLike[str], label: str) -> None:
    if ".." in Path(os.fspath(path)).parts:
        raise _fail("MAINTENANCE_UNSAFE_PATH", f"{label} path must not contain parent traversal.")


def _reject_symlink_components(path: Path, label: str) -> None:
    target = _lexical(path)
    for component in reversed((target, *target.parents)):
        try:
            info = os.lstat(component)
        except FileNotFoundError:
            continue
        except OSError:
            raise _fail("MAINTENANCE_UNSAFE_PATH", f"{label} path is inaccessible.") from None
        if stat.S_ISLNK(info.st_mode):
            raise _fail("MAINTENANCE_UNSAFE_PATH", f"{label} path must not contain symbolic links.")


def _require_regular(path: str | os.PathLike[str], label: str) -> Path:
    target = _lexical(path)
    _reject_symlink_components(target, label)
    try:
        info = os.lstat(target)
    except FileNotFoundError:
        raise _fail("MAINTENANCE_MISSING", f"{label} is missing.") from None
    except OSError:
        raise _fail("MAINTENANCE_IO", f"{label} is inaccessible.") from None
    if not stat.S_ISREG(info.st_mode):
        raise _fail("MAINTENANCE_UNSAFE_PATH", f"{label} must be a regular file.")
    return target


def _require_dir(path: str | os.PathLike[str], label: str) -> Path:
    target = _lexical(path)
    _reject_symlink_components(target, label)
    try:
        info = os.lstat(target)
    except FileNotFoundError:
        raise _fail("MAINTENANCE_MISSING", f"{label} is missing.") from None
    except OSError:
        raise _fail("MAINTENANCE_IO", f"{label} is inaccessible.") from None
    if not stat.S_ISDIR(info.st_mode):
        raise _fail("MAINTENANCE_UNSAFE_PATH", f"{label} must be a directory.")
    return target


def _read_bounded(path: Path, label: str, limit: int) -> bytes:
    target = _require_regular(path, label)
    flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_BINARY", 0)
    descriptor = -1
    try:
        descriptor = os.open(target, flags)
        info = os.fstat(descriptor)
        if not stat.S_ISREG(info.st_mode):
            raise _fail("MAINTENANCE_UNSAFE_PATH", f"{label} must be a regular file.")
        if info.st_size > limit:
            raise _fail("MAINTENANCE_INVALID", f"{label} exceeds the allowed size.")
        with os.fdopen(descriptor, "rb", closefd=False) as handle:
            data = handle.read(limit + 1)
        if len(data) > limit:
            raise _fail("MAINTENANCE_INVALID", f"{label} exceeds the allowed size.")
        return data
    except MaintenanceError:
        raise
    except OSError:
        raise _fail("MAINTENANCE_IO", f"{label} could not be read.") from None
    finally:
        if descriptor >= 0:
            os.close(descriptor)


def _parse_json_unique(raw: bytes, label: str) -> Any:
    try:
        text = raw.decode("utf-8")
        return load_unique_json(text, document=label)
    except (UnicodeDecodeError, DuplicateJsonKeyError, json.JSONDecodeError, RecursionError, ValueError):
        raise _fail("MAINTENANCE_INVALID", f"{label} is not valid unique-key UTF-8 JSON.") from None


def _sidecar_paths(database: Path) -> tuple[Path, Path, Path]:
    return (
        Path(str(database) + "-wal"),
        Path(str(database) + "-shm"),
        Path(str(database) + "-journal"),
    )


def _paths_overlap(first: Path, second: Path) -> bool:
    left, right = _lexical(first), _lexical(second)
    return left == right or left in right.parents or right in left.parents


def _reserved_live_paths(config: Config) -> list[tuple[str, Path]]:
    _reject_parent_traversal(config.database, "Hub database")
    database = _lexical(config.database)
    from . import runtime
    reserved = [
        ("live Hub database", database),
        ("live Hub instance lock", _lexical(runtime.hub_lock_path(config))),
    ]
    for sidecar in _sidecar_paths(database):
        reserved.append(("live Hub SQLite sidecar", _lexical(sidecar)))
    for label, path in reserved:
        _reject_symlink_components(path, label)
    return reserved


def _ensure_outputs_outside_reserved(outputs: list[tuple[str, Path]], config: Config) -> None:
    reserved = _reserved_live_paths(config)
    for label, raw in outputs:
        output = _lexical(raw)
        _reject_symlink_components(output, label)
        for reserved_label, reserved_path in reserved:
            if _paths_overlap(output, reserved_path):
                raise _fail(
                    "MAINTENANCE_CONFLICT",
                    f"{label} overlaps the {reserved_label}; reserve live Hub paths and sidecars.",
                )


def _reject_unsafe_sidecars(database: Path, label: str) -> None:
    for sidecar in _sidecar_paths(database):
        target = _lexical(sidecar)
        _reject_symlink_components(target, f"{label} SQLite sidecar")
        try:
            info = os.lstat(target)
        except FileNotFoundError:
            continue
        except OSError:
            raise _fail("MAINTENANCE_UNSAFE_PATH", f"{label} SQLite sidecar path is inaccessible.") from None
        if not stat.S_ISREG(info.st_mode):
            raise _fail("MAINTENANCE_UNSAFE_PATH", f"{label} SQLite sidecar path must be a regular file.")
        if info.st_nlink != 1:
            raise _fail("MAINTENANCE_UNSAFE_PATH", f"{label} SQLite sidecar path must not be a hardlink.")


def _reject_output(path: Path, label: str) -> None:
    target = _lexical(path)
    _reject_symlink_components(target, label)
    if os.path.lexists(target):
        raise _fail("MAINTENANCE_CONFLICT", f"{label} already exists; refusing to overwrite it.")
    for sidecar in _sidecar_paths(target):
        if os.path.lexists(sidecar):
            raise _fail("MAINTENANCE_CONFLICT", f"{label} has a conflicting SQLite sidecar path.")


def _ensure_distinct_inputs(entries: list[tuple[str, Path]]) -> None:
    seen_paths: dict[Path, str] = {}
    seen_inodes: dict[tuple[int, int], str] = {}
    for label, raw in entries:
        path = _require_regular(raw, label)
        if path in seen_paths:
            raise _fail("MAINTENANCE_CONFLICT", f"{label} aliases another maintenance input.")
        seen_paths[path] = label
        info = os.stat(path)
        key = (info.st_dev, info.st_ino)
        if key in seen_inodes and info.st_nlink > 1:
            raise _fail("MAINTENANCE_CONFLICT", f"{label} is a hardlink alias of another maintenance input.")
        seen_inodes[key] = label


def _ensure_no_overlap(output: Path, inputs: list[tuple[str, Path]], *, input_dirs: list[tuple[str, Path]] = ()) -> None:
    out = _lexical(output)
    for _label, raw in inputs:
        ip = _lexical(raw)
        if out == ip or out in ip.parents:
            raise _fail("MAINTENANCE_CONFLICT", "Output path overlaps a maintenance input.")
    for _label, raw in input_dirs:
        directory = _lexical(raw)
        if out == directory or directory in out.parents:
            raise _fail("MAINTENANCE_CONFLICT", "Output path overlaps a maintenance input directory.")


def _ensure_parent(output: Path, *, create: bool) -> Path:
    parent = _lexical(output).parent
    _reject_symlink_components(parent, "Output parent")
    if create:
        missing: list[Path] = []
        cursor = parent
        while not os.path.lexists(cursor):
            missing.append(cursor)
            if cursor.parent == cursor:
                break
            cursor = cursor.parent
        created: list[Path] = []
        try:
            for directory in reversed(missing):
                try:
                    os.mkdir(directory, 0o700)
                    created.append(directory)
                except FileExistsError:
                    pass
                except OSError:
                    raise _fail("MAINTENANCE_IO", "Output parent directory is unavailable.") from None
                try:
                    info = os.lstat(directory)
                except OSError:
                    raise _fail("MAINTENANCE_IO", "Output parent directory is unavailable.") from None
                if stat.S_ISLNK(info.st_mode):
                    raise _fail(
                        "MAINTENANCE_UNSAFE_PATH",
                        "Output parent path must not contain symbolic links.",
                    )
                if not stat.S_ISDIR(info.st_mode):
                    raise _fail("MAINTENANCE_IO", "Output parent directory is unavailable.")
                _fsync_path(directory.parent, directory=True)
        except BaseException:
            for directory in reversed(created):
                try:
                    os.rmdir(directory)
                except OSError:
                    pass
            raise
    if not parent.is_dir():
        raise _fail("MAINTENANCE_MISSING", "Output parent directory is missing.")
    _reject_symlink_components(parent, "Output parent")
    return parent


def _write_private_file(path: Path, data: bytes) -> None:
    descriptor = -1
    try:
        descriptor = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        os.fchmod(descriptor, 0o600)
        with os.fdopen(descriptor, "wb") as handle:
            descriptor = -1
            handle.write(data)
            handle.flush()
            os.fsync(handle.fileno())
    except FileExistsError:
        raise _fail("MAINTENANCE_CONFLICT", "Publication target already exists; refusing to overwrite it.") from None
    except OSError:
        raise _fail("MAINTENANCE_IO", "Protected maintenance output could not be written.") from None
    finally:
        if descriptor >= 0:
            os.close(descriptor)


def _stage_private_file(parent: Path, prefix: str, data: bytes) -> Path:
    descriptor = -1
    path: Path | None = None
    try:
        descriptor, name = tempfile.mkstemp(prefix=prefix, dir=str(parent))
        path = Path(name)
        os.fchmod(descriptor, 0o600)
        with os.fdopen(descriptor, "wb") as handle:
            descriptor = -1
            handle.write(data)
            handle.flush()
            os.fsync(handle.fileno())
        return path
    except OSError:
        if path is not None:
            try:
                path.unlink()
            except OSError:
                pass
        raise _fail("MAINTENANCE_IO", "Protected maintenance output could not be written.") from None
    finally:
        if descriptor >= 0:
            os.close(descriptor)


def _bounded_json_bytes(document: Any, label: str) -> bytes:
    raw = (json.dumps(document, ensure_ascii=False, sort_keys=True, indent=2) + "\n").encode("utf-8")
    if len(raw) > MAX_MANIFEST_BYTES:
        raise _fail("MAINTENANCE_INVALID", f"{label} exceeds the allowed size.")
    return raw


def _fsync_path(path: Path, *, directory: bool = False) -> None:
    flags = os.O_RDONLY | (getattr(os, "O_DIRECTORY", 0) if directory else 0)
    descriptor = -1
    try:
        descriptor = os.open(path, flags)
        os.fsync(descriptor)
    except OSError:
        raise _fail("MAINTENANCE_IO", "Maintenance output could not be made durable.") from None
    finally:
        if descriptor >= 0:
            os.close(descriptor)


def _rename_no_replace(source: Path, destination: Path) -> None:
    renameat2 = None
    try:
        libc = ctypes.CDLL(None, use_errno=True)
        renameat2 = libc.renameat2
        renameat2.argtypes = [
            ctypes.c_int, ctypes.c_char_p, ctypes.c_int, ctypes.c_char_p, ctypes.c_uint,
        ]
        renameat2.restype = ctypes.c_int
    except (AttributeError, OSError):
        renameat2 = None
    if renameat2 is not None:
        at_fdcwd = -100
        rename_noreplace = 1
        if renameat2(
            at_fdcwd, os.fsencode(source), at_fdcwd, os.fsencode(destination), rename_noreplace,
        ) == 0:
            return
        error = ctypes.get_errno()
        if error not in (errno.ENOSYS, errno.EINVAL):
            if error in (errno.EEXIST, errno.ENOTEMPTY):
                raise FileExistsError(error, os.strerror(error), str(destination))
            raise OSError(error, os.strerror(error), str(destination))
    # A check followed by POSIX rename can overwrite a concurrently created target.
    if os.name == "nt":
        os.rename(source, destination)
        return
    raise OSError(errno.ENOTSUP, "Atomic no-replace publication is unavailable.")


def _publish_no_clobber(staged: Path, final: Path) -> None:
    """Publish a synced file or a complete directory in its final parent."""
    _fsync_path(staged, directory=staged.is_dir())
    try:
        _rename_no_replace(staged, final)
    except FileExistsError:
        raise _fail("MAINTENANCE_CONFLICT", "Publication target already exists; refusing to overwrite it.") from None
    except OSError:
        raise _fail("MAINTENANCE_IO", "Maintenance output could not be published.") from None
    try:
        _fsync_path(final.parent, directory=True)
    except MaintenanceError:
        try:
            _rename_no_replace(final, staged)
        except OSError:
            pass
        raise


def _remove_tree(path: Path) -> None:
    try:
        if path.is_dir() and not path.is_symlink():
            shutil.rmtree(path)
        elif os.path.lexists(path):
            path.unlink()
    except OSError:
        pass


def _load_hub_config(config_path: str | os.PathLike[str]) -> tuple[Config, Path, Path, bytes]:
    path = _require_regular(config_path, "Hub config")
    raw_config = _read_bounded(path, "Hub config", MAX_CONFIG_BYTES)
    try:
        config = Config.parse_verified(raw_config, path)
    except BridgeError as error:
        raise _fail(error.code, str(error)) from None
    if config.mode != "hub" or config.hub is None:
        raise _fail("MAINTENANCE_HUB_MODE_REQUIRED", "Hub mode configuration is required for maintenance.")
    _reject_parent_traversal(config.database, "Hub database")
    from . import runtime
    try:
        runtime.require_hub_operator(config)
    except BridgeError as error:
        raise _fail(error.code, str(error)) from None
    key_path = _require_regular(config.hub.key_file, "Hub encryption key")
    return config, path, key_path, raw_config


def _load_standalone_config(source_config: str | os.PathLike[str]) -> tuple[Config, Path, bytes]:
    path = _require_regular(source_config, "Source config")
    raw_config = _read_bounded(path, "Source config", MAX_CONFIG_BYTES)
    try:
        config = Config.parse_verified(raw_config, path)
    except BridgeError as error:
        raise _fail(error.code, str(error)) from None
    if config.mode != "standalone":
        raise _fail("MAINTENANCE_STANDALONE_MODE_REQUIRED", "A standalone v2 source configuration is required.")
    _reject_parent_traversal(config.database, "Standalone database")
    return config, path, raw_config


def _config_binding(config: Config) -> dict[str, Any]:
    return {
        "mode": config.mode,
        "workers": {key: config.workers[key].model_dump(mode="json") for key in sorted(config.workers)},
        "smtp": config.smtp.model_dump(mode="json") if config.smtp is not None else None,
        "oauth": config.oauth.model_dump(mode="json") if config.oauth is not None else None,
        "lease_seconds": config.lease_seconds,
        "completed_retention": config.completed_retention,
        "hub_origin": config.hub.origin if config.hub is not None else None,
    }


def _config_binding_sha256(config: Config) -> str:
    return _sha256_bytes(encoded(_config_binding(config)).encode("utf-8"))


def _check_hub_not_running(config: Config) -> None:
    from . import runtime
    held, _instance = runtime._hub_lock_state(config)
    if held:
        raise _fail(
            "MAINTENANCE_BUSY",
            "The Hub instance lock is held; stop the Hub and all senders before maintenance.",
        )


@contextmanager
def _writer_lock(path: Path, label: str) -> Iterator[None]:
    """Acquire SQLite's writer lock and leave source bytes/sidecars unchanged."""
    target = _require_regular(path, label)
    _reject_unsafe_sidecars(target, label)
    wal, shm, journal = _sidecar_paths(target)
    if journal.exists():
        raise _fail(
            "MAINTENANCE_BUSY",
            f"{label} has a rollback journal; recover or stop its writer before maintenance.",
        )
    no_ckpt = _no_ckpt_on_close_option()
    if os.path.lexists(wal) and no_ckpt is None:
        raise _fail(
            "MAINTENANCE_UNSUPPORTED",
            f"{label} has a WAL that cannot be preserved by this Python/SQLite configuration.",
        )
    connection = None
    try:
        try:
            connection = sqlite3.connect(str(target), timeout=0)
            if no_ckpt is not None:
                connection.setconfig(no_ckpt, True)
            connection.execute("PRAGMA foreign_keys = ON")
            connection.execute("BEGIN IMMEDIATE")
        except sqlite3.OperationalError:
            raise _fail(
                "MAINTENANCE_BUSY",
                f"{label} is locked by an active writer; stop all writers and retry.",
            ) from None
        except sqlite3.Error:
            raise _fail("MAINTENANCE_INVALID", f"{label} is not a usable SQLite database.") from None
        yield
    finally:
        if connection is not None:
            try:
                if connection.in_transaction:
                    connection.rollback()
            except sqlite3.Error:
                pass
            try:
                connection.close()
            except sqlite3.Error:
                pass


@contextmanager
def _writer_locks(entries: list[tuple[str, Path]]) -> Iterator[None]:
    ordered = sorted(entries, key=lambda item: _lexical(item[1]))
    with ExitStack() as stack:
        for label, path in ordered:
            stack.enter_context(_writer_lock(path, label))
        yield


def _backup_sqlite(source: Path, destination: Path) -> None:
    source_uri = _open_sqlite_readonly(source, immutable=False)
    try:
        descriptor = os.open(destination, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        os.close(descriptor)
        os.chmod(destination, 0o600)
        target = sqlite3.connect(str(destination))
        try:
            source_uri.backup(target)
            target.commit()
        finally:
            target.close()
    except MaintenanceError:
        raise
    except (sqlite3.Error, OSError):
        raise _fail("MAINTENANCE_IO", "Consistent SQLite snapshot could not be created.") from None
    finally:
        source_uri.close()
    _fsync_path(destination)


def _copy_verified_snapshot_image(
    source: Path, destination: Path, *, expected_sha256: str, expected_bytes: int,
) -> None:
    """Copy one snapshot image privately and verify the copy against its manifest."""
    source_path = _require_regular(source, "Snapshot database")
    flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_BINARY", 0)
    source_fd = -1
    destination_fd = -1
    try:
        try:
            source_fd = os.open(source_path, flags)
        except OSError:
            raise _fail("MAINTENANCE_SNAPSHOT_INVALID", "Snapshot database image could not be read.") from None
        source_info = os.fstat(source_fd)
        if not stat.S_ISREG(source_info.st_mode):
            raise _fail("MAINTENANCE_UNSAFE_PATH", "Snapshot database must be a regular file.")
        if source_info.st_size != expected_bytes:
            raise _fail("MAINTENANCE_SNAPSHOT_INVALID", "Snapshot database image digest does not match its manifest.")
        try:
            destination_fd = os.open(destination, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
            os.fchmod(destination_fd, 0o600)
        except OSError:
            raise _fail("MAINTENANCE_IO", "Verified snapshot copy could not be created.") from None
        remaining = expected_bytes
        with os.fdopen(source_fd, "rb") as reader:
            source_fd = -1
            with os.fdopen(destination_fd, "wb") as writer:
                destination_fd = -1
                while remaining > 0:
                    chunk = reader.read(min(1024 * 1024, remaining))
                    if not chunk:
                        break
                    writer.write(chunk)
                    remaining -= len(chunk)
                writer.flush()
                os.fsync(writer.fileno())
        if remaining != 0:
            raise _fail("MAINTENANCE_SNAPSHOT_INVALID", "Snapshot database image digest does not match its manifest.")
        if (
            _sha256_file(destination) != expected_sha256
            or destination.stat().st_size != expected_bytes
        ):
            raise _fail("MAINTENANCE_SNAPSHOT_INVALID", "Snapshot database image digest does not match its manifest.")
    except MaintenanceError:
        raise
    except OSError:
        raise _fail("MAINTENANCE_IO", "Verified snapshot copy could not be created.") from None
    finally:
        if source_fd >= 0:
            try:
                os.close(source_fd)
            except OSError:
                pass
        if destination_fd >= 0:
            try:
                os.close(destination_fd)
            except OSError:
                pass


def _finalize_single_file(database: Path) -> None:
    """Checkpoint a staged/backup database and remove transient WAL sidecars."""
    try:
        connection = sqlite3.connect(str(database))
        try:
            connection.execute("PRAGMA wal_checkpoint(TRUNCATE)")
            connection.execute("PRAGMA journal_mode = DELETE")
            connection.commit()
        finally:
            connection.close()
    except sqlite3.Error:
        raise _fail("MAINTENANCE_IO", "Maintenance SQLite image could not be finalized.") from None
    for suffix in ("-wal", "-shm", "-journal"):
        sidecar = Path(str(database) + suffix)
        if sidecar.exists():
            try:
                sidecar.unlink()
            except OSError:
                pass
    _fsync_path(database)


def _validate_hub_snapshot_image(
    database: Path, *, config: Config, key_path: Path, expected_store_id: str | None,
    clock: Any,
) -> dict[str, Any]:
    try:
        return inspect_hub_database(
            database, key_source=key_path, immutable=True,
            expected_store_id=expected_store_id,
            completed_retention=config.completed_retention, clock=clock,
        )
    except HubStorageError as error:
        raise _fail("MAINTENANCE_KEY_INVALID", str(error)) from None
    except ValueError as error:
        raise _fail("MAINTENANCE_SNAPSHOT_INVALID", str(error)) from None


def _validate_standalone_image(database: Path, *, clock: Any) -> dict[str, Any]:
    try:
        return inspect_standalone_database(database, immutable=False, clock=clock)
    except HubStorageError as error:
        raise _fail("MAINTENANCE_INVALID", str(error)) from None
    except ValueError as error:
        raise _fail("MAINTENANCE_SOURCE_INVALID", str(error)) from None


def _manifest_mac(key_path: Path, hub_id: str, payload_without_mac: dict[str, Any]) -> str:
    view = _maintenance_hub_view("/nonexistent", key_source=key_path, store_id=hub_id)
    return keyed_mac(view._hub_keys, hub_id, "maintenance-manifest-v1", encoded(payload_without_mac))


def _receipt_mac(key_path: Path, hub_id: str, payload_without_mac: dict[str, Any]) -> str:
    view = _maintenance_hub_view("/nonexistent", key_source=key_path, store_id=hub_id)
    return keyed_mac(view._hub_keys, hub_id, "maintenance-receipt-v1", encoded(payload_without_mac))


def _sign_manifest(manifest: dict[str, Any], key_path: Path) -> dict[str, Any]:
    payload = {key: value for key, value in manifest.items() if key != "mac"}
    payload["mac"] = _manifest_mac(key_path, manifest["hub_id"], payload)
    return payload


def _sign_receipt(receipt: dict[str, Any], key_path: Path) -> dict[str, Any]:
    payload = {key: value for key, value in receipt.items() if key != "mac"}
    payload["mac"] = _receipt_mac(key_path, receipt["hub_id"], payload)
    return payload


def _read_manifest(path: Path, *, config: Config, key_path: Path) -> tuple[dict[str, Any], bytes]:
    raw = _read_bounded(path, "Snapshot manifest", MAX_MANIFEST_BYTES)
    document = _parse_json_unique(raw, "Snapshot manifest")
    if not isinstance(document, dict) or set(document) != _MANIFEST_KEYS:
        raise _fail("MAINTENANCE_SNAPSHOT_INVALID", "Snapshot manifest has an invalid shape.")
    if document.get("version") != 1 or document.get("kind") != "babojubus-hub-backup":
        raise _fail("MAINTENANCE_SNAPSHOT_INVALID", "Snapshot manifest is invalid or unsupported.")
    hub_id = document.get("hub_id")
    origin = document.get("origin")
    if not isinstance(hub_id, str) or not hub_id or len(hub_id) > 128:
        raise _fail("MAINTENANCE_SNAPSHOT_INVALID", "Snapshot manifest has an invalid Hub ID.")
    if not isinstance(origin, str):
        raise _fail("MAINTENANCE_SNAPSHOT_INVALID", "Snapshot manifest has an invalid origin.")
    try:
        if canonical_https_origin(origin) != origin:
            raise ValueError
    except ValueError:
        raise _fail("MAINTENANCE_SNAPSHOT_INVALID", "Snapshot manifest has an invalid origin.") from None
    for field in ("format_version", "storage_version", "captured_at", "image_bytes"):
        if isinstance(document.get(field), bool) or not isinstance(document.get(field), int):
            raise _fail("MAINTENANCE_SNAPSHOT_INVALID", "Snapshot manifest has invalid metadata.")
    if document["format_version"] != FORMAT_VERSION or document["storage_version"] != HUB_STORAGE_VERSION:
        raise _fail("MAINTENANCE_SNAPSHOT_INVALID", "Snapshot manifest has incompatible format metadata.")
    for field in ("image_sha256", "config_binding_sha256", "config_sha256"):
        value = document.get(field)
        if not isinstance(value, str) or not _SHA256.fullmatch(value):
            raise _fail("MAINTENANCE_SNAPSHOT_INVALID", "Snapshot manifest has an invalid digest.")
    if not isinstance(document.get("image_file"), str) or not document["image_file"]:
        raise _fail("MAINTENANCE_SNAPSHOT_INVALID", "Snapshot manifest has an invalid image file.")
    backup = document.get("config_backup")
    if backup is not None:
        if (
            not isinstance(backup, dict) or set(backup) != {"name", "sha256"}
            or not isinstance(backup.get("name"), str) or not backup["name"]
            or not isinstance(backup.get("sha256"), str) or not _SHA256.fullmatch(backup["sha256"])
        ):
            raise _fail("MAINTENANCE_SNAPSHOT_INVALID", "Snapshot manifest has invalid config backup metadata.")
    if not isinstance(document.get("counts"), dict) or not isinstance(document.get("inventory"), dict):
        raise _fail("MAINTENANCE_SNAPSHOT_INVALID", "Snapshot manifest has invalid inventory metadata.")
    mac = document.get("mac")
    if not isinstance(mac, str) or not mac:
        raise _fail("MAINTENANCE_SNAPSHOT_AUTH", "Snapshot manifest authentication failed.")
    payload = {key: value for key, value in document.items() if key != "mac"}
    try:
        expected = _manifest_mac(key_path, hub_id, payload)
    except HubStorageError as error:
        raise _fail("MAINTENANCE_KEY_INVALID", str(error)) from None
    if not hmac.compare_digest(mac.encode("utf-8"), expected.encode("utf-8")):
        raise _fail(
            "MAINTENANCE_SNAPSHOT_AUTH",
            "Snapshot manifest authentication failed; the key or manifest is incorrect.",
        )
    if document["config_binding_sha256"] != _config_binding_sha256(config):
        raise _fail(
            "MAINTENANCE_CONFIG_MISMATCH",
            "Snapshot configuration binding does not match the current Hub configuration.",
        )
    if config.hub is None or document["origin"] != config.hub.origin:
        raise _fail(
            "MAINTENANCE_ORIGIN_MISMATCH",
            "Snapshot origin does not match the configured Hub origin.",
        )
    return document, raw


def _snapshot_layout(source: str | os.PathLike[str]) -> tuple[Path, Path, Path]:
    src = _require_dir(source, "Snapshot")
    entries = sorted(entry.name for entry in src.iterdir())
    if entries != ["hub.sqlite3", "manifest.json"]:
        raise _fail(
            "MAINTENANCE_SNAPSHOT_INVALID",
            "Snapshot directory must contain only the Hub database image and manifest.",
        )
    database = _require_regular(src / "hub.sqlite3", "Snapshot database")
    manifest = _require_regular(src / "manifest.json", "Snapshot manifest")
    return database, manifest, src


def _bundle_layout(out: str | os.PathLike[str]) -> tuple[Path, Path]:
    target = _lexical(out)
    return target / "hub.sqlite3", target / "manifest.json"


def _stage_layout(stage: str | os.PathLike[str]) -> tuple[Path, Path, Path]:
    target = _lexical(stage)
    return target / "hub.sqlite3", target / "maintenance.json", target


def _inventory_summary(inventory: dict[str, Any]) -> dict[str, Any]:
    return {
        "counts": inventory.get("counts", {}),
        "active_claims": inventory.get("active_claims", []),
        "uncertain_deliveries": inventory.get("uncertain_deliveries", []),
        "pending_notifications": inventory.get("pending_notifications", 0),
        "retention_due_tasks": inventory.get("retention_due_tasks", 0),
        "retention_due_task_ids": inventory.get("retention_due_task_ids", []),
        "nodes": inventory.get("nodes", []),
    }


def _read_existing_receipt(
    receipt_path: Path, *, key_path: Path, expected_kind: str, expected_keys: frozenset[str],
    hub_id: str,
) -> dict[str, Any]:
    raw = _read_bounded(receipt_path, "Maintenance receipt", MAX_MANIFEST_BYTES)
    document = _parse_json_unique(raw, "Maintenance receipt")
    if (
        not isinstance(document, dict) or set(document) != expected_keys
        or document.get("version") != _RECEIPT_VERSION
        or document.get("kind") != expected_kind
        or document.get("hub_id") != hub_id
    ):
        raise _fail("MAINTENANCE_CONFLICT", "Maintenance destination has an unknown or incompatible receipt.")
    mac = document.get("mac")
    if not isinstance(mac, str) or not mac:
        raise _fail("MAINTENANCE_CONFLICT", "Maintenance destination has an unknown receipt.")
    payload = {key: value for key, value in document.items() if key != "mac"}
    try:
        expected = _receipt_mac(key_path, hub_id, payload)
    except HubStorageError as error:
        raise _fail("MAINTENANCE_KEY_INVALID", str(error)) from None
    if not hmac.compare_digest(mac.encode("utf-8"), expected.encode("utf-8")):
        raise _fail("MAINTENANCE_CONFLICT", "Maintenance destination receipt authentication failed.")
    return document


def backup(
    config_path: str | os.PathLike[str], out: str | os.PathLike[str], *,
    config_out: str | os.PathLike[str] | None = None, stopped: bool = False,
    clock: Any = time.time,
) -> dict[str, Any]:
    """Create a consistent, authenticated Hub snapshot bundle without moving originals."""
    if not stopped:
        raise _fail(
            "MAINTENANCE_STOPPED_REQUIRED",
            "Confirm that all Hub writers and notification senders are stopped (--stopped) before backup.",
        )
    config, config_path_abs, key_path, raw_config = _load_hub_config(config_path)
    database = _require_regular(config.database, "Hub database")
    if database == key_path or database == config_path_abs:
        raise _fail("MAINTENANCE_CONFLICT", "Hub database aliases its config or key file.")
    _ensure_distinct_inputs([
        ("Hub config", config_path_abs), ("Hub encryption key", key_path), ("Hub database", database),
    ])
    _check_hub_not_running(config)
    out_path = _lexical(out)
    db_target, manifest_target = _bundle_layout(out_path)
    _reject_output(out_path, "Backup output")
    _ensure_no_overlap(out_path, [
        ("Hub config", config_path_abs), ("Hub encryption key", key_path), ("Hub database", database),
    ])
    config_out_path: Path | None = None
    if config_out is not None:
        config_out_path = _lexical(config_out)
        _reject_output(config_out_path, "Config backup output")
        _ensure_no_overlap(config_out_path, [
            ("Hub config", config_path_abs), ("Hub encryption key", key_path), ("Hub database", database),
        ])
        if _paths_overlap(out_path, config_out_path):
            raise _fail("MAINTENANCE_CONFLICT", "Config backup must be stored outside the database bundle.")
    output_paths = [
        ("Backup output", out_path),
        ("Backup database", db_target),
        ("Backup manifest", manifest_target),
    ]
    if config_out_path is not None:
        output_paths.append(("Config backup output", config_out_path))
    _ensure_outputs_outside_reserved(output_paths, config)
    parent = _ensure_parent(out_path, create=True)
    config_parent: Path | None = None
    if config_out_path is not None:
        config_parent = _ensure_parent(config_out_path, create=True)

    work = Path(tempfile.mkdtemp(prefix=f".{out_path.name}.tmp-", dir=str(parent)))
    os.chmod(work, 0o700)
    temp_db = work / "hub.sqlite3"
    temp_manifest = work / "manifest.json"
    temp_config: Path | None = None
    try:
        with _writer_locks([("Hub database", database)]):
            _backup_sqlite(database, temp_db)
            _finalize_single_file(temp_db)
            inventory = _validate_hub_snapshot_image(
                temp_db, config=config, key_path=key_path,
                expected_store_id=None, clock=clock,
            )
            captured_at = int(clock())
            image_sha = _sha256_file(temp_db)
            image_bytes = temp_db.stat().st_size
            backup_meta = None
            if config_out_path is not None:
                assert config_parent is not None
                temp_config = _stage_private_file(
                    config_parent, f".{config_out_path.name}.tmp-", raw_config,
                )
                backup_meta = {
                    "name": config_out_path.name,
                    "sha256": _sha256_bytes(raw_config),
                }
            manifest = {
                "version": 1,
                "kind": "babojubus-hub-backup",
                "format_version": inventory.get("format_version", FORMAT_VERSION),
                "storage_version": inventory.get("storage_version", HUB_STORAGE_VERSION),
                "hub_id": inventory["hub_id"],
                "origin": config.hub.origin,
                "captured_at": captured_at,
                "image_file": temp_db.name,
                "image_bytes": image_bytes,
                "image_sha256": image_sha,
                "config_binding_sha256": _config_binding_sha256(config),
                "config_sha256": _sha256_bytes(raw_config),
                "config_backup": backup_meta,
                "counts": inventory["counts"],
                "inventory": _inventory_summary(inventory),
                "mac": "",
            }
            manifest = _sign_manifest(manifest, key_path)
            _write_private_file(
                temp_manifest,
                _bounded_json_bytes(manifest, "Snapshot manifest"),
            )
            os.chmod(temp_db, 0o600)
            _fsync_path(temp_db)
            _fsync_path(temp_manifest)
        config_published = False
        if config_out_path is not None and temp_config is not None:
            _publish_no_clobber(temp_config, config_out_path)
            config_published = True
        try:
            _publish_no_clobber(work, out_path)
        except BridgeError:
            if not config_published:
                raise
            raise _fail(
                "MAINTENANCE_PARTIAL_OUTPUT",
                f"The configuration copy was published at {config_out_path}, but database bundle "
                f"publication failed for {out_path}. Keep the copy and retry backup with a "
                "new bundle output path and a new or omitted config output path.",
            ) from None
        result = {
            "status": "backed_up",
            "out": str(out_path),
            "database": str(db_target),
            "manifest": str(manifest_target),
            "hub_id": inventory["hub_id"],
            "origin": config.hub.origin,
            "captured_at": captured_at,
            "image_sha256": image_sha,
            "image_bytes": image_bytes,
            "config_binding_sha256": _config_binding_sha256(config),
            "config_sha256": _sha256_bytes(raw_config),
            "counts": inventory["counts"],
            "inventory": _inventory_summary(inventory),
            "active_claims": inventory["active_claims"],
            "uncertain_deliveries": inventory["uncertain_deliveries"],
            "pending_notifications": inventory["pending_notifications"],
            "config_backup": None if config_out_path is None else {
                "path": str(config_out_path), "sha256": _sha256_bytes(raw_config),
            },
            "key_outside_backup": True,
        }
        return result
    finally:
        if temp_config is not None:
            try:
                temp_config.unlink()
            except OSError:
                pass
        _remove_tree(work)


def _check_stage_retry_restore(
    stage_path: Path, *, key_path: Path, config: Config, hub_id: str,
    input_binding: str, clock: Any,
) -> dict[str, Any] | None:
    if not os.path.lexists(stage_path):
        return None
    _reject_symlink_components(stage_path, "Stage")
    database, receipt_path, _root = _stage_layout(stage_path)
    if not stage_path.is_dir():
        raise _fail("MAINTENANCE_CONFLICT", "Stage destination exists with unknown contents.")
    entries = sorted(entry.name for entry in stage_path.iterdir())
    if entries != ["hub.sqlite3", "maintenance.json"]:
        raise _fail("MAINTENANCE_CONFLICT", "Stage destination exists with unknown contents.")
    database = _require_regular(database, "Staged database")
    receipt_path = _require_regular(receipt_path, "Staged receipt")
    receipt = _read_existing_receipt(
        receipt_path, key_path=key_path, expected_kind=_RECEIPT_KIND_RESTORE,
        expected_keys=_RESTORE_RECEIPT_KEYS, hub_id=hub_id,
    )
    if receipt.get("input_binding_sha256") != input_binding:
        raise _fail(
            "MAINTENANCE_CONFLICT",
            "Stage destination belongs to different or unknown inputs; refusing to overwrite it.",
        )
    if receipt.get("output_image_sha256") != _sha256_file(database):
        raise _fail("MAINTENANCE_CONFLICT", "Existing stage database does not match its receipt.")
    inventory = _validate_hub_snapshot_image(
        database, config=config, key_path=key_path, expected_store_id=hub_id, clock=clock,
    )
    return {
        "receipt": receipt,
        "inventory": inventory,
        "database": database,
        "receipt_path": receipt_path,
        "root": stage_path,
    }


def stage_restore(
    config_path: str | os.PathLike[str], snapshot: str | os.PathLike[str],
    stage: str | os.PathLike[str], *, check_only: bool = False,
    expected_hub_id: str | None = None, expected_origin: str | None = None,
    revoke_nodes: list[str] | tuple[str, ...] = (),
    apply_retention: bool = False, clock: Any = time.time,
) -> dict[str, Any]:
    """Validate a Hub backup and stage a restored copy without touching the backup."""
    config, config_path_abs, key_path, raw_config = _load_hub_config(config_path)
    snapshot_db, manifest_path, snapshot_dir = _snapshot_layout(snapshot)
    manifest, manifest_raw = _read_manifest(manifest_path, config=config, key_path=key_path)
    if expected_origin is not None:
        try:
            canonical = canonical_https_origin(expected_origin)
        except ValueError:
            raise _fail("MAINTENANCE_ORIGIN_MISMATCH", "Expected Hub origin is invalid.") from None
        if canonical != config.hub.origin or canonical != manifest["origin"]:
            raise _fail("MAINTENANCE_ORIGIN_MISMATCH", "Expected Hub origin does not match the snapshot.")
    if expected_hub_id is not None:
        if not isinstance(expected_hub_id, str) or not expected_hub_id or not hmac.compare_digest(
            manifest["hub_id"], expected_hub_id,
        ):
            raise _fail("MAINTENANCE_IDENTITY_MISMATCH", "Expected Hub ID does not match the snapshot.")
    if not isinstance(revoke_nodes, (list, tuple)) or any(
        not isinstance(node_id, str) or not node_id for node_id in revoke_nodes
    ):
        raise _fail("MAINTENANCE_INVALID", "Revoke-node arguments must be bounded node IDs.")
    revoke_list = sorted(set(revoke_nodes))
    stage_path = _lexical(stage)
    _reject_symlink_components(stage_path, "Stage")
    database_path, receipt_path, root_path = _stage_layout(stage_path)
    inputs = [
        ("Hub config", config_path_abs), ("Hub encryption key", key_path),
        ("Snapshot database", snapshot_db), ("Snapshot manifest", manifest_path),
    ]
    _ensure_distinct_inputs(inputs)
    input_dirs = [("Snapshot directory", snapshot_dir)] if snapshot_dir is not None else []
    _ensure_no_overlap(stage_path, inputs, input_dirs=input_dirs)
    _ensure_outputs_outside_reserved([
        ("Stage output", root_path),
        ("Staged database", database_path),
        ("Staged receipt", receipt_path),
    ], config)

    def validate_verified_copy(destination: Path) -> dict[str, Any]:
        _copy_verified_snapshot_image(
            snapshot_db, destination,
            expected_sha256=manifest["image_sha256"], expected_bytes=manifest["image_bytes"],
        )
        verified_inventory = _validate_hub_snapshot_image(
            destination, config=config, key_path=key_path,
            expected_store_id=manifest["hub_id"], clock=clock,
        )
        if verified_inventory["hub_id"] != manifest["hub_id"]:
            raise _fail("MAINTENANCE_SNAPSHOT_INVALID", "Snapshot Hub identity does not match its manifest.")
        return verified_inventory

    if check_only or os.path.lexists(stage_path):
        scratch = Path(tempfile.mkdtemp(prefix=".babojubus-restore-input-"))
        os.chmod(scratch, 0o700)
        try:
            inventory = validate_verified_copy(scratch / "hub.sqlite3")
        finally:
            _remove_tree(scratch)
        if check_only:
            return _restore_report(
                stage_path, database_path, receipt_path, None, inventory, config,
                snapshot_manifest=manifest, replayed=False, check_only=True,
                expected_origin=expected_origin,
            )
        # Existing stage is only accepted as an authenticated idempotent retry.
        input_binding = _sha256_bytes(encoded({
            "kind": "restore", "source_image_sha256": manifest["image_sha256"],
            "manifest_sha256": _sha256_bytes(manifest_raw),
            "config_binding_sha256": _config_binding_sha256(config),
            "config_sha256": _sha256_bytes(raw_config),
            "expected_hub_id": expected_hub_id, "expected_origin": expected_origin,
            "revoke_nodes": revoke_list, "apply_retention": bool(apply_retention),
        }).encode("utf-8"))
        existing = _check_stage_retry_restore(
            stage_path, key_path=key_path, config=config, hub_id=manifest["hub_id"],
            input_binding=input_binding, clock=clock,
        )
        assert existing is not None
        return _restore_report(
            existing["root"], existing["database"], existing["receipt_path"],
            existing["receipt"], existing["inventory"], config, snapshot_manifest=manifest,
            replayed=True, check_only=False, expected_origin=expected_origin,
        )

    _reject_output(stage_path, "Stage output")
    for sidecar in _sidecar_paths(database_path):
        if os.path.lexists(sidecar):
            raise _fail("MAINTENANCE_CONFLICT", "Stage destination has a conflicting SQLite sidecar path.")

    parent = _ensure_parent(stage_path, create=True)
    work = Path(tempfile.mkdtemp(prefix=f".{stage_path.name}.tmp-", dir=str(parent)))
    os.chmod(work, 0o700)
    temp_db = work / "hub.sqlite3"
    temp_receipt = work / "maintenance.json"
    try:
        inventory = validate_verified_copy(temp_db)
        if revoke_list or apply_retention:
            view = _maintenance_hub_view(
                temp_db, key_source=key_path, store_id=manifest["hub_id"],
                completed_retention=config.completed_retention, clock=clock,
            )
            if revoke_list:
                from ._hub_nodes import HubNodes
                nodes = HubNodes(view, origin=config.hub.origin, clock=clock)
                for node_id in revoke_list:
                    nodes.revoke(node_id)
            if apply_retention and config.completed_retention is not None:
                now = int(clock())
                while True:
                    removed = view.prune_completed(now, limit=1000)
                    if removed <= 0:
                        break
            _finalize_single_file(temp_db)
            restored_inventory = _validate_hub_snapshot_image(
                temp_db, config=config, key_path=key_path,
                expected_store_id=manifest["hub_id"], clock=clock,
            )
        else:
            restored_inventory = inventory
        input_binding = _sha256_bytes(encoded({
            "kind": "restore", "source_image_sha256": manifest["image_sha256"],
            "manifest_sha256": _sha256_bytes(manifest_raw),
            "config_binding_sha256": _config_binding_sha256(config),
            "config_sha256": _sha256_bytes(raw_config),
            "expected_hub_id": expected_hub_id, "expected_origin": expected_origin,
            "revoke_nodes": revoke_list, "apply_retention": bool(apply_retention),
        }).encode("utf-8"))
        published_at = int(clock())
        receipt = {
            "version": _RECEIPT_VERSION,
            "kind": _RECEIPT_KIND_RESTORE,
            "hub_id": manifest["hub_id"],
            "origin": manifest["origin"],
            "input_binding_sha256": input_binding,
            "source_image_sha256": manifest["image_sha256"],
            "manifest_sha256": _sha256_bytes(manifest_raw),
            "config_binding_sha256": _config_binding_sha256(config),
            "expected_hub_id": expected_hub_id,
            "expected_origin": expected_origin,
            "revoke_nodes": revoke_list,
            "apply_retention": bool(apply_retention),
            "output_image_sha256": _sha256_file(temp_db),
            "published_at": published_at,
            "inventory": _inventory_summary(restored_inventory),
            "mac": "",
        }
        receipt = _sign_receipt(receipt, key_path)
        _write_private_file(
            temp_receipt,
            _bounded_json_bytes(receipt, "Maintenance receipt"),
        )
        os.chmod(temp_db, 0o600)
        _fsync_path(temp_db)
        _fsync_path(temp_receipt)
        _publish_no_clobber(work, stage_path)
        return _restore_report(
            stage_path, database_path, receipt_path, receipt, restored_inventory, config,
            snapshot_manifest=manifest, replayed=False, check_only=False,
            expected_origin=expected_origin,
        )
    finally:
        _remove_tree(work)


def _restore_report(
    root: Path, database: Path, receipt_path: Path, receipt: dict[str, Any] | None,
    inventory: dict[str, Any], config: Config, *, snapshot_manifest: dict[str, Any],
    replayed: bool, check_only: bool, expected_origin: str | None,
) -> dict[str, Any]:
    return {
        "status": "checked" if check_only else ("replayed" if replayed else "staged"),
        "check_only": bool(check_only),
        "replayed": bool(replayed),
        "stage": str(root),
        "database": str(database),
        "receipt": str(receipt_path),
        "hub_id": snapshot_manifest["hub_id"],
        "origin": snapshot_manifest["origin"],
        "format_version": snapshot_manifest["format_version"],
        "storage_version": snapshot_manifest["storage_version"],
        "source_image_sha256": snapshot_manifest["image_sha256"],
        "config_binding_sha256": snapshot_manifest["config_binding_sha256"],
        "inventory": _inventory_summary(inventory),
        "counts": inventory.get("counts", {}),
        "active_claims": inventory.get("active_claims", []),
        "uncertain_deliveries": inventory.get("uncertain_deliveries", []),
        "pending_notifications": inventory.get("pending_notifications", 0),
        "retention_due_tasks": inventory.get("retention_due_tasks", 0),
        "retention_due_task_ids": inventory.get("retention_due_task_ids", []),
        "nodes": inventory.get("nodes", []),
        "published_at": None if receipt is None else receipt.get("published_at"),
        "senders_enabled": False,
        "warning": "No Hub service or notification sender was started; reconcile before activation.",
    }


def _load_owners_map(argument: str | os.PathLike[str]) -> tuple[dict[str, str], str, Path | None]:
    raw_arg = os.fspath(argument)
    path_used: Path | None = None
    stripped = raw_arg.lstrip()
    if stripped.startswith("{"):
        raw = raw_arg.encode("utf-8")
        if len(raw) > MAX_METADATA_BYTES:
            raise _fail("MAINTENANCE_INVALID", "Owners map exceeds the allowed size.")
    else:
        path_used = _require_regular(raw_arg, "Owners map")
        raw = _read_bounded(path_used, "Owners map", MAX_METADATA_BYTES)
    document = _parse_json_unique(raw, "Owners map")
    if not isinstance(document, dict):
        raise _fail("MAINTENANCE_INVALID", "Owners map must be a JSON object from legacy batch ID to node ID.")
    owners: dict[str, str] = {}
    for key, value in document.items():
        if not isinstance(key, str) or not key or not isinstance(value, str) or not value:
            raise _fail("MAINTENANCE_INVALID", "Owners map entries must be non-empty strings.")
        owners[key] = value
    return owners, _sha256_bytes(encoded(document).encode("utf-8")), path_used


def _load_completed_at(path: str | os.PathLike[str] | None) -> tuple[dict[str, int], str | None, Path | None]:
    if path is None:
        return {}, None, None
    target = _require_regular(path, "Completion timestamp map")
    raw = _read_bounded(target, "Completion timestamp map", MAX_METADATA_BYTES)
    document = _parse_json_unique(raw, "Completion timestamp map")
    if not isinstance(document, dict):
        raise _fail("MAINTENANCE_INVALID", "Completion timestamp map must be a JSON object.")
    result: dict[str, int] = {}
    for key, value in document.items():
        if not isinstance(key, str) or not key:
            raise _fail("MAINTENANCE_INVALID", "Completion timestamp map keys must be task IDs.")
        if isinstance(value, bool) or not isinstance(value, int) or value < 0:
            raise _fail("MAINTENANCE_INVALID", "Completion timestamps must be non-negative integers.")
        result[key] = value
    return result, _sha256_bytes(encoded(document).encode("utf-8")), target


def _normalize_policy(policy: str) -> str:
    if policy not in ("block", "expire"):
        raise _fail("MAINTENANCE_UNSUPPORTED", "Unknown missing-timestamp policy. Use block or expire.")
    return policy


def _safe_detail_ok(state: str, detail: Any) -> bool:
    if detail is None:
        return True
    if not isinstance(detail, str):
        return False
    return _notifications._safe_detail(state, detail) == detail


def _source_notification_event_plan(
    row: sqlite3.Row, *, tasks_by_id: dict[str, sqlite3.Row],
    changes_by_request: dict[str, sqlite3.Row],
) -> tuple[str, str | None, str]:
    """Return (event_namespace, request_id, task_id) after validating source event."""
    batch_id = row["batch"]
    event = row["event"]
    kind = row["kind"]
    if kind == "new":
        if event != f"batch:{batch_id}" or row["task"] is not None:
            raise _fail("MAINTENANCE_UNSUPPORTED", "A standalone notification event is unsupported.")
        return "batch", None, None  # type: ignore[return-value]
    if kind == "manual":
        if not isinstance(event, str) or not event.startswith("ring:") or row["task"] is not None:
            raise _fail("MAINTENANCE_UNSUPPORTED", "A standalone notification event is unsupported.")
        request_id = event[5:]
        try:
            identifier(request_id)
        except ValueError:
            raise _fail("MAINTENANCE_UNSUPPORTED", "A standalone notification event is unsupported.") from None
        return "ring", request_id, None  # type: ignore[return-value]
    if kind in ("update", "new_assignment", "revoked"):
        if not isinstance(event, str) or not event.startswith("change:") or row["task"] is None:
            raise _fail("MAINTENANCE_UNSUPPORTED", "A standalone notification event is unsupported.")
        request_id = event[7:]
        try:
            identifier(request_id)
        except ValueError:
            raise _fail("MAINTENANCE_UNSUPPORTED", "A standalone notification event is unsupported.") from None
        change = changes_by_request.get(request_id)
        if change is None or change["task"] != row["task"]:
            raise _fail("MAINTENANCE_UNSUPPORTED", "A standalone notification event is unsupported.")
        expected_operation = "instruction" if kind == "update" else "reassign"
        if change["operation"] != expected_operation:
            raise _fail("MAINTENANCE_UNSUPPORTED", "A standalone notification event is unsupported.")
        if kind == "new_assignment" and change["value"] != row["worker"]:
            raise _fail("MAINTENANCE_UNSUPPORTED", "A standalone reassignment notification is unsupported.")
        if kind == "revoked" and change["value"] == row["worker"]:
            raise _fail("MAINTENANCE_UNSUPPORTED", "A standalone reassignment notification is unsupported.")
        return "change", request_id, row["task"]  # type: ignore[return-value]
    raise _fail("MAINTENANCE_UNSUPPORTED", "A standalone notification kind is unsupported.")


def _read_source_rows(database: Path) -> dict[str, list[sqlite3.Row]]:
    connection = _open_sqlite_readonly(database, immutable=False)
    try:
        return {
            "batches": list(connection.execute("SELECT * FROM batches ORDER BY rowid")),
            "tasks": list(connection.execute("SELECT * FROM tasks ORDER BY rowid")),
            "changes": list(connection.execute("SELECT * FROM changes ORDER BY rowid")),
            "notifications": list(connection.execute("SELECT * FROM notifications ORDER BY rowid")),
            "deliveries": list(connection.execute("SELECT * FROM deliveries ORDER BY rowid")),
            "event_subscriptions": list(connection.execute("SELECT * FROM event_subscriptions ORDER BY rowid")),
            "event_verifications": list(connection.execute("SELECT * FROM event_verifications ORDER BY rowid")),
        }
    finally:
        connection.close()


def _standalone_view(database: Path, clock: Any) -> _Store:
    view = _Store.__new__(_Store)
    from ._storage import StoreMode
    view._mode = StoreMode.STANDALONE
    view._database = str(database)
    view._clock = clock
    view._hub_keys = None
    view._store_id = None
    view._completed_retention = None
    return view


class _PlanBuilder:
    def __init__(
        self, *, source_db: Path, target_db: Path, config: Config, key_path: Path,
        target_hub_id: str, owners: dict[str, str], policy: str,
        completed_at: dict[str, int], now: int, clock: Any,
    ):
        self.source_db = source_db
        self.target_db = target_db
        self.config = config
        self.key_path = key_path
        self.target_hub_id = target_hub_id
        self.owners = owners
        self.policy = policy
        self.completed_at = completed_at
        self.now = now
        self.clock = clock
        self.target_view = _maintenance_hub_view(
            target_db, key_source=key_path, store_id=target_hub_id,
            completed_retention=config.completed_retention, clock=clock,
        )

    def build(self) -> dict[str, Any]:
        rows = _read_source_rows(self.source_db)
        batch_rows = rows["batches"]
        task_rows = rows["tasks"]
        change_rows = rows["changes"]
        notice_rows = rows["notifications"]
        delivery_rows = rows["deliveries"]
        subscription_rows = rows["event_subscriptions"]
        verification_rows = rows["event_verifications"]
        batches_by_id = {row["id"]: row for row in batch_rows}
        if len(batches_by_id) != len(batch_rows):
            raise _fail("MAINTENANCE_SOURCE_INVALID", "Standalone batches are not uniquely identified.")
        if set(batches_by_id) != set(self.owners):
            raise _fail(
                "MAINTENANCE_OWNER_MAP_MISMATCH",
                "Owners map must contain exactly one entry for every standalone batch.",
            )
        tasks_by_id = {row["id"]: row for row in task_rows}
        if len(tasks_by_id) != len(task_rows):
            raise _fail("MAINTENANCE_SOURCE_INVALID", "Standalone task IDs are not unique.")
        changes_by_request = {row["request_id"]: row for row in change_rows}
        if len(changes_by_request) != len(change_rows):
            raise _fail("MAINTENANCE_SOURCE_INVALID", "Standalone change request IDs are not unique.")
        notices_by_id = {row["id"]: row for row in notice_rows}
        if len(notices_by_id) != len(notice_rows):
            raise _fail("MAINTENANCE_SOURCE_INVALID", "Standalone notification IDs are not unique.")

        # Target existing state and authenticated node records.
        target_conn = _open_sqlite_readonly(self.target_db, immutable=True)
        try:
            target_accessor = self.target_view.accessor(target_conn)
            target_batches = {row["id"] for row in target_conn.execute("SELECT id FROM batches")}
            target_pairs = {
                (row["owner"], row["local_id"])
                for row in target_conn.execute("SELECT owner, local_id FROM dispatcher_batches")
            }
            target_changes = {row["request_id"] for row in target_conn.execute("SELECT request_id FROM changes")}
            target_notice_ids = {row["id"] for row in target_conn.execute("SELECT id FROM notifications")}
            target_notice_events = {
                (row["event"], row["worker"])
                for row in target_conn.execute("SELECT event, worker FROM notifications")
            }
            target_subscriptions = {row["id"] for row in target_conn.execute("SELECT id FROM event_subscriptions")}
            target_tombstones = {
                (row["kind"], row["lookup"])
                for row in target_conn.execute("SELECT kind, lookup FROM hub_tombstones")
            }
            active_nodes: set[str] = set()
            credentials = {
                row["node_id"]: row["generation"]
                for row in target_conn.execute("SELECT node_id, generation FROM hub_node_credentials")
            }
            for row in target_conn.execute("SELECT id, record FROM hub_nodes"):
                node = json.loads(target_accessor.open_node(row["id"], row["record"]))
                if (
                    node["state"] == "active"
                    and credentials.get(node["id"]) == node["generation"]
                ):
                    active_nodes.add(node["id"])
            for owner in self.owners.values():
                try:
                    identifier(owner)
                except ValueError:
                    raise _fail("MAINTENANCE_OWNER_MAP_INVALID", "An owners map value is not a valid node ID.") from None
                if owner not in active_nodes:
                    raise _fail(
                        "MAINTENANCE_OWNER_MAP_INVALID",
                        "Every owners map value must be an active registered Hub node with a current credential.",
                    )
            target_commitments = {
                "batches": target_batches,
                "pairs": target_pairs,
                "changes": target_changes,
                "notification_ids": target_notice_ids,
                "notification_events": target_notice_events,
                "subscriptions": target_subscriptions,
                "tombstones": target_tombstones,
            }
        finally:
            target_conn.close()

        # Validate ordered source tasks, payloads and original submission reservation.
        source_view = _standalone_view(self.source_db, self.clock)
        accessor = source_view.accessor(None)
        hub_accessor = self.target_view.accessor(None)
        ordered_batches = []
        task_plans_by_old: dict[str, dict[str, Any]] = {}
        for batch_row in batch_rows:
            batch_id = batch_row["id"]
            try:
                identifier(batch_id)
            except ValueError:
                raise _fail("MAINTENANCE_SOURCE_INVALID", "A standalone batch ID is unsupported.") from None
            if isinstance(batch_row["created_at"], bool) or not isinstance(batch_row["created_at"], int):
                raise _fail("MAINTENANCE_SOURCE_INVALID", "A standalone batch timestamp is unsupported.")
            batch_tasks = [row for row in task_rows if row["batch"] == batch_id]
            if not 1 <= len(batch_tasks) <= Parallelism:
                raise _fail("MAINTENANCE_SOURCE_INVALID", "A standalone batch has an unsupported task count.")
            parsed_tasks = []
            for row in batch_tasks:
                task_id = row["id"]
                prefix, sep, ordinal_text = str(task_id).rpartition(":")
                if not sep or prefix != batch_id or not ordinal_text.isdigit():
                    raise _fail("MAINTENANCE_SOURCE_INVALID", "A standalone task ID is unsupported.")
                ordinal = int(ordinal_text)
                if ordinal < 1 or str(ordinal) != ordinal_text:
                    raise _fail("MAINTENANCE_SOURCE_INVALID", "A standalone task ID is unsupported.")
                parsed_tasks.append((ordinal, row))
            parsed_tasks.sort(key=lambda item: item[0])
            if [ordinal for ordinal, _row in parsed_tasks] != list(range(1, len(parsed_tasks) + 1)):
                raise _fail("MAINTENANCE_SOURCE_INVALID", "Standalone task ordinals are not contiguous.")
            payloads = []
            for ordinal, row in parsed_tasks:
                if not isinstance(row["payload"], str):
                    raise _fail("MAINTENANCE_SOURCE_INVALID", "A standalone task payload is invalid.")
                try:
                    parsed = parse_task_json(row["payload"])
                except (ValueError, UnicodeError, RecursionError):
                    raise _fail("MAINTENANCE_SOURCE_INVALID", "A standalone task payload is invalid.") from None
                if parsed.task_version != 2 or queue_encoded(task_wire_payload(parsed)) != row["payload"]:
                    raise _fail("MAINTENANCE_SOURCE_INVALID", "A standalone task payload is unsupported.")
                payloads.append(row["payload"])
            new_reservations = [
                row for row in notice_rows
                if row["batch"] == batch_id and row["kind"] == "new"
            ]
            if len(new_reservations) != 1:
                raise _fail(
                    "MAINTENANCE_UNSUPPORTED",
                    "Each standalone batch requires one unique original new-work reservation.",
                )
            reservation = new_reservations[0]
            if reservation["event"] != f"batch:{batch_id}" or reservation["task"] is not None:
                raise _fail("MAINTENANCE_UNSUPPORTED", "A standalone new-work reservation is invalid.")
            orig_worker = reservation["worker"]
            orig_channel = reservation["channel"]
            if not isinstance(orig_worker, str) or not isinstance(orig_channel, str) or orig_channel not in _CHANNELS:
                raise _fail("MAINTENANCE_UNSUPPORTED", "A standalone new-work reservation is invalid.")
            try:
                identifier(orig_worker)
            except ValueError:
                raise _fail("MAINTENANCE_UNSUPPORTED", "A standalone worker ID is invalid.") from None
            fingerprint = accessor.admission_fingerprint(
                None, batch_id, orig_worker, payloads, orig_channel,
            )
            if not isinstance(batch_row["submission_hash"], str) or not hmac.compare_digest(
                batch_row["submission_hash"], fingerprint,
            ):
                raise _fail(
                    "MAINTENANCE_UNSUPPORTED",
                    "Standalone submission fingerprint does not match the original reservation.",
                )
            owner = self.owners[batch_id]
            new_ref = self._allocate_ref(target_commitments, ordered_batches)
            if (owner, batch_id) in target_commitments["pairs"]:
                raise _fail("MAINTENANCE_CONFLICT", "A migrated batch conflicts with an existing Hub ownership mapping.")
            batch_tomb = hub_accessor.tombstone_lookup("batch", owner, batch_id)
            if ("batch", batch_tomb) in target_commitments["tombstones"]:
                raise _fail("MAINTENANCE_CONFLICT", "A migrated batch ID conflicts with an expired Hub batch.")
            batch_plan = {
                "old_id": batch_id,
                "owner": owner,
                "new_ref": new_ref,
                "created_at": batch_row["created_at"],
                "original_worker": orig_worker,
                "channel": orig_channel,
                "payloads": payloads,
                "hub_submission_hash": self.target_view.accessor(None).admission_fingerprint(
                    owner, batch_id, orig_worker, payloads, orig_channel,
                ),
                "tasks": [],
                "all_expired": True,
            }
            for ordinal, row in parsed_tasks:
                task_plan = self._task_plan(
                    row, batch_plan, ordinal, owner, new_ref, accessor,
                )
                batch_plan["tasks"].append(task_plan)
                task_plans_by_old[row["id"]] = task_plan
                if task_plan["state"] != "expired":
                    batch_plan["all_expired"] = False
            ordered_batches.append(batch_plan)

        # Completion timestamp map must only reference terminal standalone tasks.
        terminal_ids = {
            task_id for task_id, task in task_plans_by_old.items()
            if task["original_state"] in _TERMINAL_STATES
        }
        if not set(self.completed_at) <= terminal_ids:
            raise _fail(
                "MAINTENANCE_MISSING_TIMESTAMP",
                "Completion timestamp map may only name terminal standalone tasks.",
            )
        # Apply timestamp map to tasks planned above (recompute expiry decisions once).
        for batch_plan in ordered_batches:
            batch_plan["all_expired"] = True
            for task_plan in batch_plan["tasks"]:
                self._apply_timestamp_policy(task_plan)
                if task_plan["state"] != "expired":
                    batch_plan["all_expired"] = False

        # Validate changes.
        changes_by_task: dict[str, list[dict[str, Any]]] = {}
        change_plans: list[dict[str, Any]] = []
        for row in change_rows:
            request_id = row["request_id"]
            task_id = row["task"]
            if not isinstance(request_id, str) or task_id not in task_plans_by_old:
                raise _fail("MAINTENANCE_SOURCE_INVALID", "A standalone change record is invalid.")
            try:
                identifier(request_id)
            except ValueError:
                raise _fail("MAINTENANCE_SOURCE_INVALID", "A standalone change record is invalid.") from None
            operation = row["operation"]
            value = row["value"]
            if operation == "instruction":
                if not isinstance(value, str):
                    raise _fail("MAINTENANCE_SOURCE_INVALID", "A standalone change record is invalid.")
                try:
                    if _instruction_adapter.validate_python(value) != value:
                        raise ValueError
                except Exception:
                    raise _fail("MAINTENANCE_SOURCE_INVALID", "A standalone change record is invalid.") from None
            elif operation == "reassign":
                if not isinstance(value, str):
                    raise _fail("MAINTENANCE_SOURCE_INVALID", "A standalone change record is invalid.")
                try:
                    identifier(value)
                except ValueError:
                    raise _fail("MAINTENANCE_SOURCE_INVALID", "A standalone change record is invalid.") from None
            else:
                raise _fail("MAINTENANCE_SOURCE_INVALID", "A standalone change operation is unsupported.")
            revision = row["revision"]
            created_at = row["created_at"]
            if (
                isinstance(revision, bool) or not isinstance(revision, int) or revision < 2
                or isinstance(created_at, bool) or not isinstance(created_at, int)
            ):
                raise _fail("MAINTENANCE_SOURCE_INVALID", "A standalone change record is invalid.")
            task_plan = task_plans_by_old[task_id]
            if revision > task_plan["revision"]:
                raise _fail("MAINTENANCE_SOURCE_INVALID", "A standalone change revision is inconsistent.")
            owner = next(
                batch["owner"] for batch in ordered_batches
                if batch["old_id"] == task_plan["old_batch"]
            )
            new_change_key = self.target_view.change_tag(owner, request_id)
            new_event_key = self.target_view.event_tag(owner, "change", request_id)
            if new_change_key in target_commitments["changes"]:
                raise _fail("MAINTENANCE_CONFLICT", "A migrated change request ID conflicts with existing Hub work.")
            change_tomb = hub_accessor.tombstone_lookup("change", owner, new_change_key)
            if ("change", change_tomb) in target_commitments["tombstones"]:
                raise _fail("MAINTENANCE_CONFLICT", "A migrated change request ID conflicts with expired Hub work.")
            plan = {
                "old_request_id": request_id,
                "new_change_key": new_change_key,
                "new_event_key": new_event_key,
                "old_task_id": task_id,
                "new_task_id": task_plan["new_task_id"],
                "operation": operation,
                "value": value,
                "revision": revision,
                "created_at": created_at,
                "include": task_plan["state"] != "expired",
                "owner": owner,
            }
            changes_by_task.setdefault(task_id, []).append(plan)
            change_plans.append(plan)
        for task_id, plans in changes_by_task.items():
            revisions = [plan["revision"] for plan in plans]
            if len(revisions) != len(set(revisions)):
                raise _fail("MAINTENANCE_SOURCE_INVALID", "Standalone change revisions are inconsistent.")

        # Validate notifications.
        deliveries_by_notice: dict[str, list[sqlite3.Row]] = {}
        for row in delivery_rows:
            notice_id = row["notification"]
            if notice_id not in notices_by_id:
                raise _fail("MAINTENANCE_SOURCE_INVALID", "A standalone delivery record is invalid.")
            if (
                isinstance(row["sequence"], bool) or not isinstance(row["sequence"], int) or row["sequence"] < 1
                or row["transport"] not in _TRANSPORTS
                or row["state"] not in _DELIVERY_STATES
                or not _safe_detail_ok(row["state"], row["detail"])
                or isinstance(row["updated_at"], bool) or not isinstance(row["updated_at"], int)
            ):
                raise _fail("MAINTENANCE_UNSUPPORTED", "A standalone delivery record is unsupported.")
            deliveries_by_notice.setdefault(notice_id, []).append(row)
        for task_id, task_plan in task_plans_by_old.items():
            try:
                identifier(task_plan["worker"])
            except ValueError:
                raise _fail("MAINTENANCE_SOURCE_INVALID", "A standalone task worker is invalid.") from None
            if task_plan["worker"] not in self.config.workers:
                raise _fail(
                    "MAINTENANCE_UNSUPPORTED",
                    "Every migrated task worker must be registered in the destination Hub configuration.",
                )
        notice_plans: list[dict[str, Any]] = []
        notice_events_seen: set[tuple[str, str]] = set()
        batch_manual_events: dict[str, list[str]] = {}
        allocated_notice_ids = set(target_commitments["notification_ids"])
        for row in notice_rows:
            notice_id = row["id"]
            batch_id = row["batch"]
            if batch_id not in batches_by_id or not isinstance(notice_id, str) or not notice_id:
                raise _fail("MAINTENANCE_SOURCE_INVALID", "A standalone notification record is invalid.")
            if (
                row["kind"] not in _NOTICE_KINDS or row["channel"] not in _CHANNELS
                or row["state"] not in _NOTIFICATION_STATES
                or not isinstance(row["worker"], str) or not row["worker"]
                or not _safe_detail_ok(row["state"], row["detail"])
                or isinstance(row["updated_at"], bool) or not isinstance(row["updated_at"], int)
            ):
                raise _fail("MAINTENANCE_UNSUPPORTED", "A standalone notification record is unsupported.")
            try:
                identifier(row["worker"])
            except ValueError:
                raise _fail("MAINTENANCE_UNSUPPORTED", "A standalone notification worker is invalid.") from None
            task_id = row["task"]
            if task_id is not None and (task_id not in task_plans_by_old or tasks_by_id[task_id]["batch"] != batch_id):
                raise _fail("MAINTENANCE_SOURCE_INVALID", "A standalone notification task reference is invalid.")
            event_namespace, request_id, event_task = _source_notification_event_plan(
                row, tasks_by_id=tasks_by_id, changes_by_request=changes_by_request,
            )
            if event_task is not None and event_task != task_id:
                raise _fail("MAINTENANCE_SOURCE_INVALID", "A standalone notification task reference is invalid.")
            batch_plan = next(batch for batch in ordered_batches if batch["old_id"] == batch_id)
            owner = batch_plan["owner"]
            new_ref = batch_plan["new_ref"]
            if event_namespace == "batch":
                if row["kind"] != "new":
                    raise _fail("MAINTENANCE_UNSUPPORTED", "A standalone notification event is unsupported.")
                new_event = self.target_view.event_tag(owner, "batch", new_ref)
            elif event_namespace == "ring":
                new_event = self.target_view.event_tag(owner, "ring", request_id)
                batch_manual_events.setdefault(batch_id, []).append(new_event)
                ring_tomb = hub_accessor.tombstone_lookup("ring", owner, new_event)
                if ("ring", ring_tomb) in target_commitments["tombstones"]:
                    raise _fail("MAINTENANCE_CONFLICT", "A migrated reminder request ID conflicts with expired Hub work.")
            elif event_namespace == "change":
                new_event = self.target_view.event_tag(owner, "change", request_id)
            else:  # pragma: no cover - validated above
                raise _fail("MAINTENANCE_UNSUPPORTED", "A standalone notification event is unsupported.")
            if (new_event, row["worker"]) in target_commitments["notification_events"]:
                raise _fail("MAINTENANCE_CONFLICT", "A migrated notification conflicts with existing Hub notifications.")
            if (new_event, row["worker"]) in notice_events_seen:
                raise _fail("MAINTENANCE_SOURCE_INVALID", "Standalone notification events are not unique.")
            notice_events_seen.add((new_event, row["worker"]))
            deliveries = deliveries_by_notice.get(notice_id, [])
            unresolved_attempt = any(
                delivery["state"] in ("sending", "uncertain") for delivery in deliveries
            )
            unresolved = row["state"] in ("sending", "uncertain") or unresolved_attempt
            migrated_state = (
                "uncertain" if row["state"] == "pending" and unresolved_attempt else row["state"]
            )
            task_plan = task_plans_by_old.get(task_id) if task_id is not None else None
            if task_id is not None:
                preserve = not (task_plan is not None and task_plan["state"] == "expired" and not unresolved)
            else:
                preserve = not (batch_plan["all_expired"] and not unresolved)
            if not preserve:
                notice_plans.append({
                    "preserve": False, "old_id": notice_id, "new_id": None,
                    "batch": new_ref, "task": None, "deliveries": [],
                })
                continue
            if migrated_state == "pending" and row["worker"] not in self.config.workers:
                raise _fail(
                    "MAINTENANCE_UNSUPPORTED",
                    "Pending migrated notifications require a worker registered in the destination Hub configuration.",
                )
            if notice_id in allocated_notice_ids:
                new_notice_id = None
                for _attempt in range(10):
                    candidate = str(uuid.uuid4())
                    if candidate not in allocated_notice_ids:
                        new_notice_id = candidate
                        break
                if new_notice_id is None:
                    raise _fail("MAINTENANCE_CONFLICT", "Could not allocate a non-conflicting notification ID.")
                allocated_notice_ids.add(new_notice_id)
            else:
                new_notice_id = notice_id
                allocated_notice_ids.add(new_notice_id)
            new_task_id = None if task_id is None else task_plans_by_old[task_id]["new_task_id"]
            delivery_plans = [
                {
                    "sequence": delivery["sequence"], "transport": delivery["transport"],
                    "state": delivery["state"], "detail": delivery["detail"],
                    "updated_at": delivery["updated_at"],
                }
                for delivery in sorted(deliveries, key=lambda item: item["sequence"])
            ]
            notice_plans.append({
                "preserve": True,
                "old_id": notice_id,
                "new_id": new_notice_id,
                "event": new_event,
                "batch": new_ref,
                "task": new_task_id,
                "old_task": task_id,
                "worker": row["worker"],
                "kind": row["kind"],
                "channel": row["channel"],
                "state": migrated_state,
                "detail": row["detail"],
                "updated_at": row["updated_at"],
                "deliveries": delivery_plans,
                "owner": owner,
            })

        # Validate subscriptions and reject live verification tickets.
        live_cutoff = self.now - VERIFY_CACHE_SECONDS
        for row in verification_rows:
            if (
                isinstance(row["created_at"], bool) or not isinstance(row["created_at"], int)
                or row["created_at"] > live_cutoff
            ):
                raise _fail(
                    "MAINTENANCE_UNSUPPORTED",
                    "Live subscription verification rows cannot be migrated; re-register after cutover.",
                )
        subscription_plans = []
        for row in subscription_rows:
            sub_id = row["id"]
            worker = row["worker"]
            url = row["url"]
            secret = row["secret"]
            previous = row["previous_secret"]
            rotate_until = row["rotate_until"]
            if (
                not isinstance(sub_id, str) or not sub_id
                or not isinstance(worker, str) or not worker
                or not isinstance(url, str)
                or not isinstance(secret, (bytes, bytearray))
                or not 24 <= len(secret) <= 64
                or isinstance(row["verified_at"], bool) or not isinstance(row["verified_at"], int)
                or isinstance(row["expires_at"], bool) or not isinstance(row["expires_at"], int)
            ):
                raise _fail("MAINTENANCE_UNSUPPORTED", "A standalone subscription record is unsupported.")
            try:
                identifier(worker)
                _callback_url(url)
            except (ValueError, BridgeRejection):
                raise _fail("MAINTENANCE_UNSUPPORTED", "A standalone subscription record is unsupported.") from None
            if (previous is None) != (rotate_until is None):
                raise _fail("MAINTENANCE_UNSUPPORTED", "A standalone subscription rotation record is unsupported.")
            if previous is not None:
                if (
                    not isinstance(previous, (bytes, bytearray)) or not 24 <= len(previous) <= 64
                    or isinstance(rotate_until, bool) or not isinstance(rotate_until, int)
                ):
                    raise _fail("MAINTENANCE_UNSUPPORTED", "A standalone subscription rotation record is unsupported.")
            if row["expires_at"] > self.now and worker not in self.config.workers:
                raise _fail(
                    "MAINTENANCE_UNSUPPORTED",
                    "Live migrated subscriptions require a worker registered in the destination Hub configuration.",
                )
            new_sub_id = self.target_view.subscription_id(worker, SUBSCRIPTION_EVENT, url)
            if new_sub_id in target_commitments["subscriptions"]:
                raise _fail("MAINTENANCE_CONFLICT", "A migrated subscription conflicts with an existing Hub subscription.")
            target_commitments["subscriptions"].add(new_sub_id)
            subscription_plans.append({
                "old_id": sub_id,
                "new_id": new_sub_id,
                "worker": worker,
                "url": url,
                "secret": bytes(secret),
                "previous_secret": None if previous is None else bytes(previous),
                "rotate_until": rotate_until,
                "verified_at": row["verified_at"],
                "expires_at": row["expires_at"],
            })

        return {
            "batches": ordered_batches,
            "tasks": task_plans_by_old,
            "changes": change_plans,
            "notifications": notice_plans,
            "batch_manual_events": batch_manual_events,
            "subscriptions": subscription_plans,
            "dropped_verifications": len(verification_rows),
            "target_inventory": None,
        }

    def _allocate_ref(self, target_commitments: dict[str, Any], ordered_batches: list[dict[str, Any]]) -> str:
        existing = set(target_commitments["batches"])
        existing.update(batch["new_ref"] for batch in ordered_batches)
        for _attempt in range(20):
            candidate = f"batch-{secrets.token_hex(16)}"
            if candidate not in existing:
                target_commitments["batches"].add(candidate)
                return candidate
        raise _fail("MAINTENANCE_CONFLICT", "Could not allocate a non-conflicting Hub batch reference.")

    def _task_plan(
        self, row: sqlite3.Row, batch_plan: dict[str, Any], ordinal: int, owner: str,
        new_ref: str, accessor: Any,
    ) -> dict[str, Any]:
        old_task_id = row["id"]
        new_task_id = f"{new_ref}:{ordinal}"
        worker = row["worker"]
        state = row["state"]
        revision = row["revision"]
        if (
            not isinstance(worker, str) or not worker
            or state not in _TASK_STATES
            or isinstance(revision, bool) or not isinstance(revision, int) or revision < 1
        ):
            raise _fail("MAINTENANCE_SOURCE_INVALID", "A standalone task record is unsupported.")
        payload = row["payload"]
        progress = row["progress"]
        result = row["result"]
        claim_token = row["claim_token"]
        claimed_at = row["claimed_at"]
        lease_until = row["lease_until"]
        for field_value in (claimed_at, lease_until):
            if field_value is not None and (isinstance(field_value, bool) or not isinstance(field_value, int)):
                raise _fail("MAINTENANCE_SOURCE_INVALID", "A standalone task lease record is unsupported.")
        if progress is not None and not isinstance(progress, str):
            raise _fail("MAINTENANCE_SOURCE_INVALID", "A standalone task progress record is unsupported.")
        task_plan: dict[str, Any] = {
            "old_task_id": old_task_id,
            "new_task_id": new_task_id,
            "old_batch": batch_plan["old_id"],
            "ordinal": ordinal,
            "worker": worker,
            "original_state": state,
            "state": state,
            "payload": payload,
            "progress": progress,
            "result": result,
            "claim_verifier": None,
            "claimed_at": claimed_at,
            "lease_until": lease_until,
            "revision": revision,
            "terminal_at": None,
            "expired_at": None,
            "expired_by_policy": False,
            "expired_by_retention": False,
        }
        if state == "claimed":
            if (
                not isinstance(claim_token, str) or not claim_token
                or claimed_at is None or lease_until is None
            ):
                raise _fail("MAINTENANCE_SOURCE_INVALID", "A standalone claimed task record is invalid.")
            if lease_until > self.now:
                raise _fail(
                    "MAINTENANCE_ACTIVE_LEASE",
                    "An active standalone claim lease must be drained before migration.",
                )
            task_plan.update({
                "state": "queued", "claim_verifier": None, "lease_until": None,
                "progress": None, "result": None,
            })
        elif state == "queued":
            if claim_token is not None or lease_until is not None or progress is not None or result is not None:
                raise _fail("MAINTENANCE_SOURCE_INVALID", "A standalone queued task record is invalid.")
        elif state in _TERMINAL_STATES:
            if (
                not isinstance(result, str) or not result
                or lease_until is not None
            ):
                raise _fail("MAINTENANCE_SOURCE_INVALID", "A standalone terminal task record is invalid.")
            try:
                parsed_result = json.loads(result)
                validated = Result.model_validate(parsed_result)
            except (TypeError, ValueError):
                raise _fail("MAINTENANCE_SOURCE_INVALID", "A standalone task result is invalid.") from None
            if validated.outcome != state:
                raise _fail("MAINTENANCE_SOURCE_INVALID", "A standalone task result is invalid.")
            if claim_token is not None:
                if not isinstance(claim_token, str) or not 1 <= len(claim_token) <= 1024:
                    raise _fail("MAINTENANCE_SOURCE_INVALID", "A standalone terminal claim state is unsupported.")
                task_plan["claim_verifier"] = self.target_view.accessor(None).protect_claim(
                    new_task_id, worker, claim_token,
                )
            # Terminal completion timestamp is applied after the map is validated.
            task_plan["terminal_at"] = None
        return task_plan

    def _apply_timestamp_policy(self, task_plan: dict[str, Any]) -> None:
        if task_plan["original_state"] not in _TERMINAL_STATES:
            return
        provided = self.completed_at.get(task_plan["old_task_id"])
        if provided is None:
            if self.policy == "block":
                raise _fail(
                    "MAINTENANCE_MISSING_TIMESTAMP",
                    "Terminal standalone tasks have no completion timestamp; supply completion timestamps "
                    "or choose the explicit expire policy.",
                )
            task_plan.update({
                "state": "expired",
                "payload": None,
                "progress": None,
                "result": None,
                "claim_verifier": None,
                "claimed_at": None,
                "lease_until": None,
                "terminal_at": self.now,
                "expired_at": self.now,
                "expired_by_policy": True,
            })
            return
        retention = self.config.completed_retention
        if retention is not None and provided <= self.now - retention:
            task_plan.update({
                "state": "expired",
                "payload": None,
                "progress": None,
                "result": None,
                "claim_verifier": None,
                "claimed_at": None,
                "lease_until": None,
                "terminal_at": provided,
                "expired_at": self.now,
                "expired_by_retention": True,
            })
            return
        task_plan["terminal_at"] = provided


def _apply_migration_plan(
    stage_db: Path, *, plan: dict[str, Any], config: Config, key_path: Path,
    hub_id: str, clock: Any,
) -> dict[str, Any]:
    view = _maintenance_hub_view(
        stage_db, key_source=key_path, store_id=hub_id,
        completed_retention=config.completed_retention, clock=clock,
    )
    connection = sqlite3.connect(str(stage_db))
    connection.row_factory = sqlite3.Row
    connection.execute("PRAGMA foreign_keys = ON")
    connection.execute("PRAGMA temp_store = MEMORY")
    mapping: dict[str, Any] = {
        "batches": {}, "tasks": {}, "notifications": {}, "changes": {}, "subscriptions": {},
    }
    inserted = {
        "batches": 0, "tasks": 0, "changes": 0, "notifications": 0, "deliveries": 0,
        "subscriptions": 0, "tombstones": 0, "expired_tasks": 0, "expired_batches": 0,
        "dropped_notifications": 0,
    }
    try:
        connection.execute("BEGIN IMMEDIATE")
        accessor = view.accessor(connection)
        # Batches, ownership mappings and tasks.
        for batch in plan["batches"]:
            owner = batch["owner"]
            old_id = batch["old_id"]
            ref = batch["new_ref"]
            connection.execute(
                "INSERT INTO batches(id, submission_hash, created_at) VALUES (?, ?, ?)",
                (ref, batch["hub_submission_hash"], batch["created_at"]),
            )
            connection.execute(
                "INSERT INTO dispatcher_batches(owner, local_id, ref) VALUES (?, ?, ?)",
                (owner, old_id, ref),
            )
            mapping["batches"][old_id] = {"owner": owner, "ref": ref}
            inserted["batches"] += 1
            for task in batch["tasks"]:
                task_id = task["new_task_id"]
                state = task["state"]
                payload = None if task["payload"] is None else accessor.seal_task_payload(task_id, task["payload"])
                progress = (
                    None if task["progress"] is None
                    else accessor.seal_task_progress(task_id, task["progress"])
                )
                result = None if task["result"] is None else accessor.seal_task_result(task_id, task["result"])
                connection.execute(
                    """INSERT INTO tasks(id, batch, worker, payload, state, revision, claim_token,
                           claimed_at, lease_until, progress, result, terminal_at, expired_at)
                       VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
                    (
                        task_id, ref, task["worker"], payload, state, task["revision"],
                        task["claim_verifier"], task["claimed_at"],
                        None if state != "claimed" else task["lease_until"],
                        progress, result, task["terminal_at"], task["expired_at"],
                    ),
                )
                mapping["tasks"][task["old_task_id"]] = task_id
                inserted["tasks"] += 1
                if state == "expired":
                    inserted["expired_tasks"] += 1
        # Changes (skip content for expired tasks; tombstone their request IDs instead).
        expired_tasks = {
            task_id: task for task_id, task in plan["tasks"].items() if task["state"] == "expired"
        }
        for change in plan["changes"]:
            mapping["changes"][change["old_request_id"]] = change["new_change_key"]
            if not change["include"]:
                continue
            sealed = accessor.seal_change_value(change["new_change_key"], change["value"])
            connection.execute(
                "INSERT INTO changes(request_id, task, operation, value, revision, created_at) "
                "VALUES (?, ?, ?, ?, ?, ?)",
                (
                    change["new_change_key"], change["new_task_id"], change["operation"],
                    sealed, change["revision"], change["created_at"],
                ),
            )
            inserted["changes"] += 1
        # Notifications and deliveries.
        for notice in plan["notifications"]:
            if not notice["preserve"]:
                inserted["dropped_notifications"] += 1
                continue
            notice_id = notice["new_id"]
            connection.execute(
                """INSERT INTO notifications(id, event, batch, worker, kind, channel, task,
                       state, detail, updated_at)
                   VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
                (
                    notice_id, notice["event"], notice["batch"], notice["worker"],
                    notice["kind"], notice["channel"], notice["task"], notice["state"],
                    notice["detail"], notice["updated_at"],
                ),
            )
            mapping["notifications"][notice["old_id"]] = notice_id
            inserted["notifications"] += 1
            for delivery in notice["deliveries"]:
                connection.execute(
                    """INSERT INTO deliveries(notification, sequence, transport, state, detail, updated_at)
                       VALUES (?, ?, ?, ?, ?, ?)""",
                    (
                        notice_id, delivery["sequence"], delivery["transport"],
                        delivery["state"], delivery["detail"], delivery["updated_at"],
                    ),
                )
                inserted["deliveries"] += 1
        # Tombstones for expired tasks/batches and replay protection.
        for change in plan["changes"]:
            task = plan["tasks"].get(change["old_task_id"])
            if task is not None and task["state"] == "expired":
                lookup = accessor.tombstone_lookup("change", change["owner"], change["new_change_key"])
                if not accessor.is_tombstoned("change", lookup):
                    accessor.mark_tombstone("change", lookup, plan["now"])
                    inserted["tombstones"] += 1
        for batch in plan["batches"]:
            if not batch["all_expired"]:
                continue
            inserted["expired_batches"] += 1
            owner = batch["owner"]
            lookup = accessor.tombstone_lookup("batch", owner, batch["old_id"])
            if not accessor.is_tombstoned("batch", lookup):
                accessor.mark_tombstone("batch", lookup, plan["now"])
                inserted["tombstones"] += 1
            for new_event in plan["batch_manual_events"].get(batch["old_id"], []):
                ring_lookup = accessor.tombstone_lookup("ring", owner, new_event)
                if not accessor.is_tombstoned("ring", ring_lookup):
                    accessor.mark_tombstone("ring", ring_lookup, plan["now"])
                    inserted["tombstones"] += 1
        # Subscriptions, preserving scopes (implicit work-available), timestamps and rotation.
        for subscription in plan["subscriptions"]:
            sub_id = subscription["new_id"]
            connection.execute(
                """INSERT INTO event_subscriptions(id, worker, url, secret, verified_at, expires_at,
                       previous_secret, rotate_until)
                   VALUES (?, ?, ?, ?, ?, ?, ?, ?)""",
                (
                    sub_id, subscription["worker"],
                    accessor.seal_subscription_url(sub_id, subscription["url"]),
                    accessor.seal_subscription_secret(sub_id, "secret", subscription["secret"]),
                    subscription["verified_at"], subscription["expires_at"],
                    None if subscription["previous_secret"] is None else accessor.seal_subscription_secret(
                        sub_id, "previous_secret", subscription["previous_secret"],
                    ),
                    subscription["rotate_until"],
                ),
            )
            mapping["subscriptions"][subscription["old_id"]] = sub_id
            inserted["subscriptions"] += 1
        connection.commit()
    except BaseException as error:
        try:
            connection.rollback()
        except sqlite3.Error:
            pass
        connection.close()
        if isinstance(error, MaintenanceError):
            raise
        raise _fail("MAINTENANCE_IMPORT_FAILED", "Migration import failed; no staged generation was published.") from None
    else:
        connection.close()
    return {"mapping": mapping, "inserted": inserted}


def _verify_migration_mapping(stage_db: Path, plan: dict[str, Any]) -> None:
    connection = _open_sqlite_readonly(stage_db, immutable=True)
    try:
        for batch in plan["batches"]:
            row = connection.execute(
                "SELECT ref FROM dispatcher_batches WHERE owner = ? AND local_id = ?",
                (batch["owner"], batch["old_id"]),
            ).fetchone()
            if row is None or row["ref"] != batch["new_ref"]:
                raise _fail("MAINTENANCE_IMPORT_FAILED", "Migrated ownership mapping did not verify.")
            for task in batch["tasks"]:
                task_row = connection.execute(
                    "SELECT batch, state, payload, result FROM tasks WHERE id = ?",
                    (task["new_task_id"],),
                ).fetchone()
                if task_row is None or task_row["batch"] != batch["new_ref"]:
                    raise _fail("MAINTENANCE_IMPORT_FAILED", "Migrated task mapping did not verify.")
                if task_row["state"] == "expired":
                    if task_row["payload"] is not None or task_row["result"] is not None:
                        raise _fail("MAINTENANCE_IMPORT_FAILED", "Migrated expired task did not verify.")
                elif task_row["payload"] is None:
                    raise _fail("MAINTENANCE_IMPORT_FAILED", "Migrated task payload did not verify.")
        for notice in plan["notifications"]:
            if not notice["preserve"]:
                continue
            row = connection.execute(
                "SELECT event, batch, task FROM notifications WHERE id = ?", (notice["new_id"],),
            ).fetchone()
            if row is None or row["event"] != notice["event"] or row["batch"] != notice["batch"]:
                raise _fail("MAINTENANCE_IMPORT_FAILED", "Migrated notification mapping did not verify.")
    finally:
        connection.close()


def stage_migration(
    config_path: str | os.PathLike[str], source_config: str | os.PathLike[str],
    owners: str | os.PathLike[str], stage: str | os.PathLike[str], *,
    check_only: bool = False, missing_timestamp_policy: str = "block",
    completed_at: str | os.PathLike[str] | None = None, stopped: bool = False,
    clock: Any = time.time,
) -> dict[str, Any]:
    """Stage a standalone v2 queue into a clone of a stopped Hub without touching originals."""
    if not stopped:
        raise _fail(
            "MAINTENANCE_STOPPED_REQUIRED",
            "Confirm that all standalone and Hub writers and senders are stopped (--stopped) before migration.",
        )
    policy = _normalize_policy(missing_timestamp_policy)
    config, config_path_abs, key_path, _raw_config = _load_hub_config(config_path)
    target_database = _require_regular(config.database, "Destination Hub database")
    source_config_obj, source_config_path, source_config_raw = _load_standalone_config(source_config)
    source_database = _require_regular(source_config_obj.database, "Standalone database")
    owners_map, owners_sha, owners_path = _load_owners_map(owners)
    completion_map, completed_at_sha, completed_at_path = _load_completed_at(completed_at)
    input_entries: list[tuple[str, Path]] = [
        ("Hub config", config_path_abs), ("Hub encryption key", key_path),
        ("Destination Hub database", target_database),
        ("Source config", source_config_path), ("Standalone database", source_database),
    ]
    if owners_path is not None:
        input_entries.append(("Owners map", owners_path))
    if completed_at_path is not None:
        input_entries.append(("Completion timestamp map", completed_at_path))
    _ensure_distinct_inputs(input_entries)
    _check_hub_not_running(config)
    stage_path = _lexical(stage)
    _reject_symlink_components(stage_path, "Stage")
    _ensure_no_overlap(stage_path, input_entries)
    if any(_paths_overlap(stage_path, sidecar) for sidecar in _sidecar_paths(source_database)):
        raise _fail("MAINTENANCE_CONFLICT", "Stage overlaps a standalone SQLite sidecar.")
    database_path, receipt_path, root_path = _stage_layout(stage_path)
    _ensure_outputs_outside_reserved([
        ("Stage output", root_path),
        ("Staged database", database_path),
        ("Staged receipt", receipt_path),
    ], config)

    def migration_binding() -> tuple[str, str, str, str]:
        # Bind the exact source and target images while their writer locks are held.
        source_config_sha = _sha256_bytes(source_config_raw)
        source_image_sha = _hash_database_image(source_database)
        target_image_sha = _hash_database_image(target_database)
        binding = _sha256_bytes(encoded({
            "kind": "migration",
            "source_image_sha256": source_image_sha,
            "target_image_sha256": target_image_sha,
            "source_config_sha256": source_config_sha,
            "target_config_binding_sha256": _config_binding_sha256(config),
            "owners_map_sha256": owners_sha,
            "completed_at_sha256": completed_at_sha,
            "missing_timestamp_policy": policy,
        }).encode("utf-8"))
        return source_image_sha, target_image_sha, binding, source_config_sha

    if not check_only and os.path.lexists(stage_path):
        with _writer_locks([
            ("Standalone database", source_database),
            ("Destination Hub database", target_database),
        ]):
            source_image_sha, target_image_sha, input_binding, source_config_sha = migration_binding()
            if not stage_path.is_dir():
                raise _fail("MAINTENANCE_CONFLICT", "Stage destination exists with unknown contents.")
            entries = sorted(entry.name for entry in stage_path.iterdir())
            if entries != ["hub.sqlite3", "maintenance.json"]:
                raise _fail("MAINTENANCE_CONFLICT", "Stage destination exists with unknown contents.")
            database_path = _require_regular(database_path, "Staged database")
            receipt_path = _require_regular(receipt_path, "Staged receipt")
            # We need the receipt's hub_id to authenticate; read it from the receipt database identity after
            # checking a bounded receipt whose hub_id is authenticated by the current key.
            raw_receipt = _read_bounded(receipt_path, "Staged receipt", MAX_MANIFEST_BYTES)
            provisional = _parse_json_unique(raw_receipt, "Staged receipt")
            if not isinstance(provisional, dict) or not isinstance(provisional.get("hub_id"), str):
                raise _fail("MAINTENANCE_CONFLICT", "Stage destination has an unknown receipt.")
            receipt = _read_existing_receipt(
                receipt_path, key_path=key_path, expected_kind=_RECEIPT_KIND_MIGRATION,
                expected_keys=_MIGRATION_RECEIPT_KEYS, hub_id=provisional["hub_id"],
            )
            if receipt.get("input_binding_sha256") != input_binding:
                raise _fail(
                    "MAINTENANCE_CONFLICT",
                    "Stage destination belongs to different or unknown inputs; refusing to overwrite it.",
                )
            if receipt.get("output_image_sha256") != _sha256_file(database_path):
                raise _fail("MAINTENANCE_CONFLICT", "Existing stage database does not match its receipt.")
            staged_inventory = _validate_hub_snapshot_image(
                database_path, config=config, key_path=key_path,
                expected_store_id=receipt["hub_id"], clock=clock,
            )
            return _migration_report(
                stage_path, database_path, receipt_path, receipt, staged_inventory, config,
                source_inventory=None, target_inventory=None, plan_summary=receipt.get("summary", {}),
                replayed=True, check_only=False, policy=policy,
            )

    if not check_only:
        if os.path.lexists(stage_path):
            raise _fail("MAINTENANCE_CONFLICT", "Stage destination already exists; refusing to overwrite it.")
        _reject_output(stage_path, "Stage output")
        for sidecar in _sidecar_paths(database_path):
            if os.path.lexists(sidecar):
                raise _fail("MAINTENANCE_CONFLICT", "Stage destination has a conflicting SQLite sidecar path.")
    parent = _ensure_parent(stage_path, create=not check_only)
    work_parent = parent if parent.is_dir() else Path(tempfile.gettempdir())
    work = Path(tempfile.mkdtemp(prefix=f".{stage_path.name}.tmp-", dir=str(work_parent)))
    os.chmod(work, 0o700)
    stage_db = work / "hub.sqlite3"
    temp_receipt = work / "maintenance.json"
    now = int(clock())
    try:
        with _writer_locks([
            ("Standalone database", source_database),
            ("Destination Hub database", target_database),
        ]):
            source_image_sha, target_image_sha, input_binding, source_config_sha = migration_binding()
            source_inventory = _validate_standalone_image(source_database, clock=clock)
            _backup_sqlite(target_database, stage_db)
            _finalize_single_file(stage_db)
            target_inventory = _validate_hub_snapshot_image(
                stage_db, config=config, key_path=key_path, expected_store_id=None, clock=clock,
            )
            plan_builder = _PlanBuilder(
                source_db=source_database, target_db=stage_db, config=config, key_path=key_path,
                target_hub_id=target_inventory["hub_id"], owners=owners_map, policy=policy,
                completed_at=completion_map, now=now, clock=clock,
            )
            plan = plan_builder.build()
            plan["now"] = now
            if check_only:
                # Validate everything and return a redacted preflight report without changing originals.
                planned = {
                    "batches": len(plan["batches"]),
                    "tasks": len(plan["tasks"]),
                    "changes": sum(1 for change in plan["changes"] if change["include"]),
                    "notifications": sum(1 for notice in plan["notifications"] if notice["preserve"]),
                    "dropped_notifications": sum(1 for notice in plan["notifications"] if not notice["preserve"]),
                    "subscriptions": len(plan["subscriptions"]),
                    "expired_tasks": sum(1 for task in plan["tasks"].values() if task["state"] == "expired"),
                    "expired_batches": sum(1 for batch in plan["batches"] if batch["all_expired"]),
                    "dropped_verifications": plan["dropped_verifications"],
                }
                return {
                    "status": "checked",
                    "check_only": True,
                    "replayed": False,
                    "stage": str(stage_path),
                    "database": str(database_path),
                    "receipt": str(receipt_path),
                    "hub_id": target_inventory["hub_id"],
                    "origin": config.hub.origin,
                    "missing_timestamp_policy": policy,
                    "source_inventory": {
                        "counts": source_inventory["counts"],
                        "active_claims": source_inventory["active_claims"],
                        "uncertain_deliveries": source_inventory["uncertain_deliveries"],
                        "pending_notifications": source_inventory["pending_notifications"],
                    },
                    "inventory": _inventory_summary(target_inventory),
                    "counts": target_inventory["counts"],
                    "active_claims": target_inventory["active_claims"],
                    "uncertain_deliveries": target_inventory["uncertain_deliveries"],
                    "pending_notifications": target_inventory["pending_notifications"],
                    "planned": planned,
                    "senders_enabled": False,
                }
            applied = _apply_migration_plan(
                stage_db, plan=plan, config=config, key_path=key_path,
                hub_id=target_inventory["hub_id"], clock=clock,
            )
            _finalize_single_file(stage_db)
        staged_inventory = _validate_hub_snapshot_image(
            stage_db, config=config, key_path=key_path,
            expected_store_id=target_inventory["hub_id"], clock=clock,
        )
        _verify_migration_mapping(stage_db, plan)
        # Verify target identity and untouched node/invite records persisted in the stage.
        if staged_inventory["hub_id"] != target_inventory["hub_id"]:
            raise _fail("MAINTENANCE_IMPORT_FAILED", "Migrated Hub identity did not verify.")
        if staged_inventory["nodes"] != target_inventory["nodes"]:
            raise _fail("MAINTENANCE_IMPORT_FAILED", "Migrated Hub node state did not verify.")
        summary = {
            **applied["inserted"],
            "source_batches": len(plan["batches"]),
            "source_tasks": len(plan["tasks"]),
            "source_changes": len(plan["changes"]),
            "source_notifications": len(plan["notifications"]),
        }
        receipt = {
            "version": _RECEIPT_VERSION,
            "kind": _RECEIPT_KIND_MIGRATION,
            "hub_id": target_inventory["hub_id"],
            "origin": config.hub.origin,
            "input_binding_sha256": input_binding,
            "source_image_sha256": source_image_sha,
            "target_image_sha256": target_image_sha,
            "source_config_sha256": source_config_sha,
            "target_config_binding_sha256": _config_binding_sha256(config),
            "owners_map_sha256": owners_sha,
            "completed_at_sha256": completed_at_sha,
            "missing_timestamp_policy": policy,
            "output_image_sha256": _sha256_file(stage_db),
            "published_at": now,
            "mapping": applied["mapping"],
            "inventory": _inventory_summary(staged_inventory),
            "summary": summary,
            "mac": "",
        }
        receipt = _sign_receipt(receipt, key_path)
        _write_private_file(
            temp_receipt,
            _bounded_json_bytes(receipt, "Maintenance receipt"),
        )
        os.chmod(stage_db, 0o600)
        _fsync_path(stage_db)
        _fsync_path(temp_receipt)
        _publish_no_clobber(work, stage_path)
        return _migration_report(
            stage_path, database_path, receipt_path, receipt, staged_inventory, config,
            source_inventory=source_inventory, target_inventory=target_inventory,
            plan_summary=summary, replayed=False, check_only=False, policy=policy,
        )
    finally:
        _remove_tree(work)


def _migration_report(
    root: Path, database: Path, receipt_path: Path, receipt: dict[str, Any],
    inventory: dict[str, Any], config: Config, *, source_inventory: dict[str, Any] | None,
    target_inventory: dict[str, Any] | None, plan_summary: dict[str, Any],
    replayed: bool, check_only: bool, policy: str,
) -> dict[str, Any]:
    report = {
        "status": "replayed" if replayed else ("checked" if check_only else "staged"),
        "check_only": bool(check_only),
        "replayed": bool(replayed),
        "stage": str(root),
        "database": str(database),
        "receipt": str(receipt_path),
        "hub_id": receipt["hub_id"],
        "origin": receipt["origin"],
        "missing_timestamp_policy": policy,
        "migration": plan_summary,
        "inventory": _inventory_summary(inventory),
        "counts": inventory.get("counts", {}),
        "active_claims": inventory.get("active_claims", []),
        "uncertain_deliveries": inventory.get("uncertain_deliveries", []),
        "pending_notifications": inventory.get("pending_notifications", 0),
        "retention_due_tasks": inventory.get("retention_due_tasks", 0),
        "retention_due_task_ids": inventory.get("retention_due_task_ids", []),
        "nodes": inventory.get("nodes", []),
        "published_at": receipt.get("published_at"),
        "senders_enabled": False,
        "warning": "No Hub service or notification sender was started; reconcile before activation.",
    }
    if source_inventory is not None:
        report["source_inventory"] = {
            "counts": source_inventory["counts"],
            "active_claims": source_inventory["active_claims"],
            "uncertain_deliveries": source_inventory["uncertain_deliveries"],
            "pending_notifications": source_inventory["pending_notifications"],
        }
    if target_inventory is not None:
        report["target_inventory"] = {
            "counts": target_inventory["counts"],
            "nodes": target_inventory["nodes"],
            "uncertain_deliveries": target_inventory["uncertain_deliveries"],
            "pending_notifications": target_inventory["pending_notifications"],
        }
    return report
