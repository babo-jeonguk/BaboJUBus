"""Offline maintenance for an authenticated Hub: backup, restore staging and
standalone-to-Hub migration staging.

The facade never constructs a normal writable queue while inspecting inputs.
All Hub records are authenticated with the separately held Hub key; manifests
and publication receipts are MAC-authenticated with that key as well.  Results
returned to callers are redacted inventories.
"""

from __future__ import annotations

import hashlib
import hmac
import json
import os
import re
import shutil
import sqlite3
import stat
import tempfile
import time
from collections.abc import Callable, Sequence
from contextlib import ExitStack, contextmanager
from pathlib import Path
from typing import Any, Iterator

from . import _maintenance_publication as publication
from ..hub import hub_instance
from ..core._encoding import DuplicateJsonKeyError, encoded, load_unique_json
from ..hub._hub_operator import require_hub_operator
from ..storage._hub_storage import FORMAT_VERSION, HubStorageError, derive_keys, keyed_mac, load_hub_key
from ._image_inspection import inspect_hub_database, inspect_standalone_database, open_sqlite_readonly
from ._maintenance_errors import MaintenanceError, _fail
from ._offline_migration import prepare_migration
from ..storage._incident_audit import mark_restored_in, prune_audit_age_in
from ..storage._storage import HUB_STORAGE_VERSION, StoreMode, _Store
from ..storage._worker_access import set_suspended_in
from ..core._wire_rules import identifier
from ..configuration.settings import Config, canonical_https_origin
from ..core.errors import BridgeError


MAX_CONFIG_BYTES = 1024 * 1024
MAX_METADATA_BYTES = 1024 * 1024
MAX_MANIFEST_BYTES = 16 * 1024 * 1024
_SHA256 = re.compile(r"[0-9a-f]{64}\Z")
_MANIFEST_KEYS = frozenset({
    "version", "kind", "format_version", "storage_version", "hub_id", "origin",
    "captured_at", "image_file", "image_bytes", "image_sha256",
    "config_binding_sha256", "config_sha256", "config_backup",
    "counts", "inventory", "mac",
})
_MIGRATION_RECEIPT_VERSION = 2
_RESTORE_RECEIPT_VERSION = 3
_RECEIPT_KIND_RESTORE = "babojubus-hub-restore-receipt"
_RECEIPT_KIND_MIGRATION = "babojubus-hub-migration-receipt"
_RESTORE_RECEIPT_KEYS = frozenset({
    "version", "kind", "hub_id", "origin", "input_binding_sha256",
    "source_image_sha256", "manifest_sha256", "config_binding_sha256",
    "expected_hub_id", "expected_origin", "revoke_nodes", "suspend_workers", "apply_retention",
    "output_image_sha256", "published_at", "inventory", "mac",
})
_NOT_STARTED_WARNING = "No Hub service or notification sender was started; reconcile before activation."
_STALE_GRANTS_WARNING = (
    "Snapshot Worker grants may predate suspension or recovery. Keep routes and senders closed; reconcile "
    "current Worker identities, claims, subscriptions and later suspensions before activation."
)
_STALE_REVIEW_WARNING = (
    "Set-aside markers and access history end at the snapshot. A missing marker does not clear an answer; "
    "reconcile later markers with their owning nodes and discard earlier review requests."
)
_MIGRATION_RECEIPT_KEYS = frozenset({
    "version", "kind", "hub_id", "origin", "input_binding_sha256",
    "source_image_sha256", "target_image_sha256", "source_config_sha256",
    "target_config_binding_sha256", "owners_map_sha256", "completed_at_sha256",
    "missing_timestamp_policy", "output_image_sha256", "published_at",
    "mapping", "inventory", "summary", "mac",
})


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
        source = open_sqlite_readonly(database, immutable=False)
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


def _paths_overlap(first: Path, second: Path) -> bool:
    left, right = _lexical(first), _lexical(second)
    return left == right or left in right.parents or right in left.parents


def _reserved_live_paths(config: Config) -> list[tuple[str, Path]]:
    _reject_parent_traversal(config.database, "Hub database")
    database = _lexical(config.database)
    reserved = [
        ("live Hub database", database),
        ("live Hub instance lock", _lexical(hub_instance.hub_lock_path(config))),
    ]
    for sidecar in hub_instance.sidecar_paths(database):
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
    for sidecar in hub_instance.sidecar_paths(database):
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
    for sidecar in hub_instance.sidecar_paths(target):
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
                publication.sync_path(directory.parent, directory=True)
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
    try:
        require_hub_operator(config)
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
        # A label is no identity: a rename must not reject earlier backups.
        "workers": {
            key: config.workers[key].model_dump(mode="json", exclude={"display_name"})
            for key in sorted(config.workers)
        },
        "smtp": config.smtp.model_dump(mode="json") if config.smtp is not None else None,
        "oauth": config.oauth.model_dump(mode="json") if config.oauth is not None else None,
        "lease_seconds": config.lease_seconds,
        "completed_retention": config.completed_retention,
        "hub_origin": config.hub.origin if config.hub is not None else None,
    }


def _config_binding_sha256(config: Config) -> str:
    return _sha256_bytes(encoded(_config_binding(config)).encode("utf-8"))


def _check_hub_not_running(config: Config) -> None:
    if hub_instance.owner_present(config):
        raise _fail(
            "MAINTENANCE_BUSY",
            "The Hub instance lock is held; stop the Hub and all senders before maintenance.",
        )


@contextmanager
def _writer_lock(path: Path, label: str) -> Iterator[None]:
    """Acquire SQLite's writer lock and leave source bytes/sidecars unchanged."""
    target = _require_regular(path, label)
    _reject_unsafe_sidecars(target, label)
    wal, shm, journal = hub_instance.sidecar_paths(target)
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
    source_uri = open_sqlite_readonly(source, immutable=False)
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
    publication.sync_path(destination)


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
    publication.sync_path(database)


def _prune_aged_events(view: _Store, clock: Any) -> None:
    """Drop every event past the age limit from a private copy before it is published."""
    now = int(clock())
    removed = True
    while removed:
        with view.transaction() as db:
            removed = prune_audit_age_in(db, now)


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
    keys = derive_keys(load_hub_key(key_path))
    return keyed_mac(keys, hub_id, "maintenance-manifest-v1", encoded(payload_without_mac))


def _receipt_mac(key_path: Path, hub_id: str, payload_without_mac: dict[str, Any]) -> str:
    keys = derive_keys(load_hub_key(key_path))
    return keyed_mac(keys, hub_id, "maintenance-receipt-v1", encoded(payload_without_mac))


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


class _Stage:
    """Validate an existing generation or publish a private stage atomically."""

    def __init__(self, stage: str | os.PathLike[str]):
        self.root = _lexical(stage)
        _reject_symlink_components(self.root, "Stage")
        self.database = self.root / "hub.sqlite3"
        self.receipt = self.root / "maintenance.json"

    def verify_existing(
        self, input_binding: str, read_receipt: Callable[[Path], dict[str, Any]],
    ) -> dict[str, Any]:
        _reject_symlink_components(self.root, "Stage")
        if not self.root.is_dir() or sorted(entry.name for entry in self.root.iterdir()) != [
            "hub.sqlite3", "maintenance.json",
        ]:
            raise _fail("MAINTENANCE_CONFLICT", "Stage destination exists with unknown contents.")
        database = _require_regular(self.database, "Staged database")
        receipt_path = _require_regular(self.receipt, "Staged receipt")
        receipt = read_receipt(receipt_path)
        if receipt.get("input_binding_sha256") != input_binding:
            raise _fail(
                "MAINTENANCE_CONFLICT",
                "Stage destination belongs to different or unknown inputs; refusing to overwrite it.",
            )
        if receipt.get("output_image_sha256") != _sha256_file(database):
            raise _fail("MAINTENANCE_CONFLICT", "Existing stage database does not match its receipt.")
        return receipt

    def run(
        self, *,
        reuse: Callable[[], dict[str, Any]],
        build: Callable[[Path], tuple[dict[str, Any], dict[str, Any] | None]],
        check_only: bool = False,
        key_path: Path,
    ) -> dict[str, Any]:
        if not check_only:
            if os.path.lexists(self.root):
                return reuse()
            _reject_output(self.root, "Stage output")
            if any(os.path.lexists(path) for path in hub_instance.sidecar_paths(self.database)):
                raise _fail("MAINTENANCE_CONFLICT", "Stage destination has a conflicting SQLite sidecar path.")
        parent = _ensure_parent(self.root, create=not check_only)
        work_parent = parent if parent.is_dir() else Path(tempfile.gettempdir())
        work = Path(tempfile.mkdtemp(prefix=f".{self.root.name}.tmp-", dir=str(work_parent)))
        original = work.lstat()
        try:
            os.chmod(work, 0o700)
            temp_db = work / self.database.name
            report, receipt = build(temp_db)
            if not check_only:
                assert receipt is not None
                temp_receipt = work / self.receipt.name
                _write_private_file(
                    temp_receipt,
                    _bounded_json_bytes(_sign_receipt(receipt, key_path), "Maintenance receipt"),
                )
                os.chmod(temp_db, 0o600)
                publication.sync_path(temp_db)
                publication.sync_path(temp_receipt)
                publication.publish_no_clobber(work, self.root)
            return report
        finally:
            try:
                if os.path.samestat(original, work.lstat()):
                    _remove_tree(work)
            except OSError:
                pass


def _inventory_summary(inventory: dict[str, Any]) -> dict[str, Any]:
    return {
        "counts": inventory.get("counts", {}),
        "active_claims": inventory.get("active_claims", []),
        "uncertain_deliveries": inventory.get("uncertain_deliveries", []),
        "pending_notifications": inventory.get("pending_notifications", 0),
        "retention_due_tasks": inventory.get("retention_due_tasks", 0),
        "retention_due_task_ids": inventory.get("retention_due_task_ids", []),
        "nodes": inventory.get("nodes", []),
        "suspended_workers": inventory.get("suspended_workers", []),
    }


def _read_existing_receipt(
    receipt_path: Path, *, key_path: Path, expected_kind: str, expected_version: int,
    expected_keys: frozenset[str], hub_id: str,
) -> dict[str, Any]:
    raw = _read_bounded(receipt_path, "Maintenance receipt", MAX_MANIFEST_BYTES)
    document = _parse_json_unique(raw, "Maintenance receipt")
    if (
        not isinstance(document, dict) or set(document) != expected_keys
        or document.get("version") != expected_version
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
            if inventory["counts"]["incident_age_due"]:
                _prune_aged_events(_Store.for_existing_image(
                    temp_db, mode=StoreMode.HUB, key_source=key_path, store_id=inventory["hub_id"],
                    completed_retention=config.completed_retention, clock=clock,
                ), clock)
                _finalize_single_file(temp_db)
                inventory = _validate_hub_snapshot_image(
                    temp_db, config=config, key_path=key_path,
                    expected_store_id=inventory["hub_id"], clock=clock,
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
            publication.sync_path(temp_db)
            publication.sync_path(temp_manifest)
        config_published = False
        if config_out_path is not None and temp_config is not None:
            publication.publish_no_clobber(temp_config, config_out_path)
            config_published = True
        try:
            publication.publish_no_clobber(work, out_path)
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


def stage_restore(
    config_path: str | os.PathLike[str], snapshot: str | os.PathLike[str],
    stage: str | os.PathLike[str], *, check_only: bool = False,
    expected_hub_id: str | None = None, expected_origin: str | None = None,
    revoke_nodes: list[str] | tuple[str, ...] = (), suspend_workers: Sequence[str] = (),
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
    try:
        suspend_list = sorted({identifier(worker) for worker in suspend_workers})
    except (TypeError, ValueError):
        raise _fail("MAINTENANCE_INVALID", "Suspend-worker arguments must be Worker IDs.") from None
    output = _Stage(stage)
    stage_path, database_path, receipt_path = output.root, output.database, output.receipt
    inputs = [
        ("Hub config", config_path_abs), ("Hub encryption key", key_path),
        ("Snapshot database", snapshot_db), ("Snapshot manifest", manifest_path),
    ]
    _ensure_distinct_inputs(inputs)
    input_dirs = [("Snapshot directory", snapshot_dir)] if snapshot_dir is not None else []
    _ensure_no_overlap(stage_path, inputs, input_dirs=input_dirs)
    _ensure_outputs_outside_reserved([
        ("Stage output", stage_path),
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

    def validate_input() -> dict[str, Any]:
        scratch = Path(tempfile.mkdtemp(prefix=".babojubus-restore-input-"))
        os.chmod(scratch, 0o700)
        try:
            inventory = validate_verified_copy(scratch / "hub.sqlite3")
        finally:
            _remove_tree(scratch)
        return inventory

    if check_only:
        return _restore_report(
            stage_path, database_path, receipt_path, None, validate_input(), config,
            snapshot_manifest=manifest, replayed=False, check_only=True,
            suspend_workers=suspend_list,
        )

    def restore_binding() -> str:
        return _sha256_bytes(encoded({
            "kind": "restore", "source_image_sha256": manifest["image_sha256"],
            "manifest_sha256": _sha256_bytes(manifest_raw),
            "config_binding_sha256": _config_binding_sha256(config),
            "config_sha256": _sha256_bytes(raw_config),
            "expected_hub_id": expected_hub_id, "expected_origin": expected_origin,
            "revoke_nodes": revoke_list, "suspend_workers": suspend_list,
            "apply_retention": bool(apply_retention),
        }).encode("utf-8"))

    def reuse() -> dict[str, Any]:
        validate_input()
        receipt = output.verify_existing(
            restore_binding(),
            lambda path: _read_existing_receipt(
                path, key_path=key_path, expected_kind=_RECEIPT_KIND_RESTORE,
                expected_version=_RESTORE_RECEIPT_VERSION, expected_keys=_RESTORE_RECEIPT_KEYS,
                hub_id=manifest["hub_id"],
            ),
        )
        inventory = _validate_hub_snapshot_image(
            database_path, config=config, key_path=key_path, expected_store_id=manifest["hub_id"], clock=clock,
        )
        return _restore_report(
            stage_path, database_path, receipt_path, receipt, inventory, config, snapshot_manifest=manifest,
            replayed=True, check_only=False, suspend_workers=suspend_list,
        )

    def build(temp_db: Path) -> tuple[dict[str, Any], dict[str, Any]]:
        validate_verified_copy(temp_db)
        view = _Store.for_existing_image(
            temp_db, mode=StoreMode.HUB, key_source=key_path, store_id=manifest["hub_id"],
            completed_retention=config.completed_retention, clock=clock,
        )
        with view.transaction() as db:
            mark_restored_in(db)
        _prune_aged_events(view, clock)
        if revoke_list:
            from ..hub._hub_nodes import HubNodes
            nodes = HubNodes(view, origin=config.hub.origin, clock=clock)
            for node_id in revoke_list:
                nodes.revoke(node_id)
        if suspend_list:
            with view.transaction() as db:
                for worker in suspend_list:
                    set_suspended_in(db, worker, True, int(clock()))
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
        input_binding = restore_binding()
        published_at = int(clock())
        receipt = {
            "version": _RESTORE_RECEIPT_VERSION,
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
            "suspend_workers": suspend_list,
            "apply_retention": bool(apply_retention),
            "output_image_sha256": _sha256_file(temp_db),
            "published_at": published_at,
            "inventory": _inventory_summary(restored_inventory),
            "mac": "",
        }
        report = _restore_report(
            stage_path, database_path, receipt_path, receipt, restored_inventory, config,
            snapshot_manifest=manifest, replayed=False, check_only=False,
            suspend_workers=suspend_list,
        )
        return report, receipt

    return output.run(reuse=reuse, build=build, key_path=key_path)


def _restore_report(
    root: Path, database: Path, receipt_path: Path, receipt: dict[str, Any] | None,
    inventory: dict[str, Any], config: Config, *, snapshot_manifest: dict[str, Any],
    replayed: bool, check_only: bool, suspend_workers: list[str],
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
        "suspended_workers": inventory.get("suspended_workers", []),
        "snapshot_suspended_workers": snapshot_manifest["inventory"].get("suspended_workers", []),
        "requested_suspend_workers": suspend_workers,
        "published_at": None if receipt is None else receipt.get("published_at"),
        "senders_enabled": False,
        "warning": f"{_NOT_STARTED_WARNING} {_STALE_GRANTS_WARNING} {_STALE_REVIEW_WARNING}",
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


def stage_migration(
    config_path: str | os.PathLike[str], source_config: str | os.PathLike[str],
    owners: str | os.PathLike[str], stage: str | os.PathLike[str], *,
    check_only: bool = False, missing_timestamp_policy: str = "block",
    completed_at: str | os.PathLike[str] | None = None, stopped: bool = False,
    clock: Any = time.time,
) -> dict[str, Any]:
    """Stage a standalone queue into a clone of a stopped Hub without touching originals."""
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
    output = _Stage(stage)
    stage_path, database_path, receipt_path = output.root, output.database, output.receipt
    _ensure_no_overlap(stage_path, input_entries)
    if any(_paths_overlap(stage_path, sidecar) for sidecar in hub_instance.sidecar_paths(source_database)):
        raise _fail("MAINTENANCE_CONFLICT", "Stage overlaps a standalone SQLite sidecar.")
    _ensure_outputs_outside_reserved([
        ("Stage output", stage_path),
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

    writers = [
        ("Standalone database", source_database),
        ("Destination Hub database", target_database),
    ]

    def read_migration_receipt(path: Path) -> dict[str, Any]:
        raw = _read_bounded(path, "Staged receipt", MAX_MANIFEST_BYTES)
        provisional = _parse_json_unique(raw, "Staged receipt")
        if not isinstance(provisional, dict) or not isinstance(provisional.get("hub_id"), str):
            raise _fail("MAINTENANCE_CONFLICT", "Stage destination has an unknown receipt.")
        return _read_existing_receipt(
            path, key_path=key_path, expected_kind=_RECEIPT_KIND_MIGRATION,
            expected_version=_MIGRATION_RECEIPT_VERSION, expected_keys=_MIGRATION_RECEIPT_KEYS,
            hub_id=provisional["hub_id"],
        )

    def reuse() -> dict[str, Any]:
        with _writer_locks(writers):
            _, _, input_binding, _ = migration_binding()
            receipt = output.verify_existing(input_binding, read_migration_receipt)
            staged_inventory = _validate_hub_snapshot_image(
                database_path, config=config, key_path=key_path,
                expected_store_id=receipt["hub_id"], clock=clock,
            )
            return _migration_report(
                stage_path, database_path, receipt_path, receipt, staged_inventory, config,
                source_inventory=None, target_inventory=None, plan_summary=receipt.get("summary", {}),
                replayed=True, check_only=False, policy=policy,
            )

    def build(stage_db: Path) -> tuple[dict[str, Any], dict[str, Any] | None]:
        now = int(clock())
        with _writer_locks(writers):
            source_image_sha, target_image_sha, input_binding, source_config_sha = migration_binding()
            source_inventory = _validate_standalone_image(source_database, clock=clock)
            _backup_sqlite(target_database, stage_db)
            _finalize_single_file(stage_db)
            target_inventory = _validate_hub_snapshot_image(
                stage_db, config=config, key_path=key_path, expected_store_id=None, clock=clock,
            )
            prepared = prepare_migration(
                source_db=source_database, staged_db=stage_db, config=config,
                key_path=key_path, hub_id=target_inventory["hub_id"],
                owners=owners_map, completed_at=completion_map, policy=policy,
                now=now, clock=clock,
            )
            if check_only:
                # Validate everything and return a redacted preflight report without changing originals.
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
                    "planned": prepared.preview(),
                    "senders_enabled": False,
                }, None
            applied = prepared.apply()
            _finalize_single_file(stage_db)
        staged_inventory = _validate_hub_snapshot_image(
            stage_db, config=config, key_path=key_path,
            expected_store_id=target_inventory["hub_id"], clock=clock,
        )
        verified = applied.verify()
        # Verify target identity and untouched node/invite records persisted in the stage.
        if staged_inventory["hub_id"] != target_inventory["hub_id"]:
            raise _fail("MAINTENANCE_IMPORT_FAILED", "Migrated Hub identity did not verify.")
        if staged_inventory["nodes"] != target_inventory["nodes"]:
            raise _fail("MAINTENANCE_IMPORT_FAILED", "Migrated Hub node state did not verify.")
        summary = verified.summary
        receipt = {
            "version": _MIGRATION_RECEIPT_VERSION,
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
            "mapping": verified.mapping,
            "inventory": _inventory_summary(staged_inventory),
            "summary": summary,
            "mac": "",
        }
        report = _migration_report(
            stage_path, database_path, receipt_path, receipt, staged_inventory, config,
            source_inventory=source_inventory, target_inventory=target_inventory,
            plan_summary=summary, replayed=False, check_only=False, policy=policy,
        )
        return report, receipt

    return output.run(reuse=reuse, build=build, check_only=check_only, key_path=key_path)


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
        "warning": f"{_NOT_STARTED_WARNING} {_STALE_REVIEW_WARNING}",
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
