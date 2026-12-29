"""Hub process ownership, private readiness marker and listener status."""

from __future__ import annotations

import errno
import json
import os
import secrets
import socket
import stat
import time
from contextlib import contextmanager
from pathlib import Path
from typing import Any, Iterator

from ..configuration.settings import Config
from ..core.errors import BridgeError

try:
    import fcntl
except ImportError:  # pragma: no cover - non-POSIX
    fcntl = None

_HUB_LOCK_RETRY_SECONDS = 0.25
_HUB_LOCK_RETRY_INTERVAL = 0.02
_BUSY_FLOCK_ERRNOS = (
    errno.EAGAIN, errno.EACCES, getattr(errno, "EWOULDBLOCK", errno.EAGAIN),
)


def sidecar_paths(database: str | os.PathLike[str]) -> tuple[Path, Path, Path]:
    base = os.fspath(database)
    return (
        Path(f"{base}-wal"),
        Path(f"{base}-shm"),
        Path(f"{base}-journal"),
    )


# Every configuration that reaches one database must share its lock, also through a symlink.
def hub_state_path(config: Config) -> Path:
    return Path(f"{os.path.realpath(config.database)}.hub-state.json")


def hub_lock_path(config: Config) -> Path:
    return Path(f"{os.path.realpath(config.database)}.hub.lock")


def _require_hub_origin(config: Config) -> str:
    if config.mode != "hub" or config.hub is None:
        raise BridgeError("HUB_MODE_REQUIRED", "Hub mode configuration is required.")
    return config.hub.origin


def _ensure_lock_parent(path: Path) -> None:
    try:
        path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    except OSError:
        raise BridgeError("HUB_LOCK_FAILED", "Hub instance lock directory is unavailable.") from None


def _open_private_lock(path: Path, *, create: bool) -> int | None:
    if os.name != "posix" or fcntl is None:
        raise BridgeError("HUB_LOCK_UNSUPPORTED", "Hub instance locking requires POSIX flock.")
    flags = os.O_RDWR | getattr(os, "O_NOFOLLOW", 0)
    try:
        if create:
            _ensure_lock_parent(path)
            try:
                descriptor = os.open(path, flags | os.O_CREAT | os.O_EXCL, 0o600)
                try:
                    os.fchmod(descriptor, 0o600)
                except OSError:
                    os.close(descriptor)
                    raise
            except FileExistsError:
                descriptor = os.open(path, flags)
        else:
            descriptor = os.open(path, flags)
    except FileNotFoundError:
        if not create:
            return None
        raise BridgeError("HUB_LOCK_FAILED", "Hub instance lock file is unavailable.") from None
    except BridgeError:
        raise
    except OSError:
        raise BridgeError("HUB_LOCK_FAILED", "Hub instance lock file is unavailable or not private.") from None
    try:
        info = os.fstat(descriptor)
        if (
            not stat.S_ISREG(info.st_mode) or info.st_uid != os.geteuid()
            or stat.S_IMODE(info.st_mode) != 0o600
        ):
            raise BridgeError(
                "HUB_LOCK_FAILED", "Hub instance lock file must be a regular owner-only file (mode 0600).",
            )
    except BaseException:
        os.close(descriptor)
        raise
    return descriptor


def _read_lock_instance(descriptor: int) -> str | None:
    try:
        os.lseek(descriptor, 0, os.SEEK_SET)
        data = os.read(descriptor, 128)
    except OSError:
        return None
    try:
        value = data.decode("ascii").strip()
    except UnicodeError:
        return None
    if len(value) != 32 or any(char not in "0123456789abcdef" for char in value):
        return None
    return value


def _write_lock_instance(descriptor: int, instance_id: str) -> None:
    try:
        os.ftruncate(descriptor, 0)
        os.lseek(descriptor, 0, os.SEEK_SET)
        os.write(descriptor, instance_id.encode("ascii"))
        os.fsync(descriptor)
    except OSError:
        raise BridgeError("HUB_LOCK_FAILED", "Hub instance lock file could not be recorded.") from None


@contextmanager
def _instance_lock(config: Config) -> Iterator[str]:
    """Own one Hub database using a stable private POSIX flock file."""
    path = hub_lock_path(config)
    descriptor = _open_private_lock(path, create=True)
    assert descriptor is not None
    try:
        deadline = time.monotonic() + _HUB_LOCK_RETRY_SECONDS
        while True:
            try:
                fcntl.flock(descriptor, fcntl.LOCK_EX | fcntl.LOCK_NB)
                break
            except OSError as error:
                if error.errno in _BUSY_FLOCK_ERRNOS:
                    if time.monotonic() < deadline:
                        time.sleep(_HUB_LOCK_RETRY_INTERVAL)
                        continue
                    try:
                        fcntl.flock(descriptor, fcntl.LOCK_SH | fcntl.LOCK_NB)
                    except OSError as shared_error:
                        if shared_error.errno in _BUSY_FLOCK_ERRNOS:
                            raise BridgeError(
                                "HUB_ALREADY_RUNNING",
                                "This Hub database is already owned by another Hub instance.",
                            ) from None
                        raise BridgeError("HUB_LOCK_FAILED", "Hub instance lock could not be acquired.") from None
                    else:
                        try:
                            fcntl.flock(descriptor, fcntl.LOCK_UN)
                        except OSError:
                            pass
                        raise BridgeError(
                            "HUB_LOCK_BUSY",
                            "Hub instance lock is temporarily held by a reader; retry startup.",
                        ) from None
                raise BridgeError("HUB_LOCK_FAILED", "Hub instance lock could not be acquired.") from None
        instance_id = secrets.token_hex(16)
        _write_lock_instance(descriptor, instance_id)
        yield instance_id
    finally:
        try:
            fcntl.flock(descriptor, fcntl.LOCK_UN)
        except OSError:
            pass
        os.close(descriptor)


def _lock_state(config: Config) -> tuple[bool, str | None]:
    if os.name != "posix" or fcntl is None:
        return False, None
    try:
        descriptor = _open_private_lock(hub_lock_path(config), create=False)
    except BridgeError:
        return False, None
    if descriptor is None:
        return False, None
    try:
        try:
            fcntl.flock(descriptor, fcntl.LOCK_SH | fcntl.LOCK_NB)
        except OSError as error:
            if error.errno in _BUSY_FLOCK_ERRNOS:
                return True, _read_lock_instance(descriptor)
            return False, None
        else:
            try:
                fcntl.flock(descriptor, fcntl.LOCK_UN)
            except OSError:
                pass
            return False, None
    finally:
        os.close(descriptor)


def _write_hub_state(path: Path, *, instance_id: str, origin: str, ready: bool) -> None:
    payload = json.dumps(
        {"instance_id": instance_id, "origin": origin, "ready": bool(ready)},
        sort_keys=True, separators=(",", ":"),
    ).encode("utf-8")
    path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    temp = path.with_name(f".{path.name}.{os.getpid()}.{time.time_ns()}.tmp")
    descriptor = -1
    try:
        descriptor = os.open(temp, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        os.fchmod(descriptor, 0o600)
        with os.fdopen(descriptor, "wb") as handle:
            descriptor = -1
            handle.write(payload)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(temp, path)
    finally:
        if descriptor >= 0:
            os.close(descriptor)
        try:
            temp.unlink()
        except OSError:
            pass


def _read_hub_state(path: Path) -> dict[str, Any] | None:
    try:
        if os.name == "posix":
            info = path.lstat()
            if (
                not stat.S_ISREG(info.st_mode) or info.st_uid != os.geteuid()
                or stat.S_IMODE(info.st_mode) != 0o600
            ):
                return None
        data = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError, UnicodeError):
        return None
    if (
        not isinstance(data, dict)
        or not isinstance(data.get("instance_id"), str) or not data["instance_id"]
        or not isinstance(data.get("origin"), str)
        or not isinstance(data.get("ready"), bool)
    ):
        return None
    return data


def remove_hub_state(path: Path, *, instance_id: str) -> None:
    try:
        data = _read_hub_state(path)
        if data is None or data.get("instance_id") != instance_id:
            return
        path.unlink()
    except OSError:
        pass


class _HubLease:
    __slots__ = ("_state_path", "_instance_id", "_origin")

    def __init__(self, state_path: Path, instance_id: str, origin: str) -> None:
        self._state_path = state_path
        self._instance_id = instance_id
        self._origin = origin

    def mark_listening(self) -> None:
        _write_hub_state(
            self._state_path, instance_id=self._instance_id,
            origin=self._origin, ready=True,
        )


def _remove_unix_socket(config: Config) -> None:
    listen = config.hub.listen if config.hub is not None else None
    if listen is None or listen.unix_socket is None:
        return
    try:
        info = os.lstat(listen.unix_socket)
        if stat.S_ISSOCK(info.st_mode):
            os.unlink(listen.unix_socket)
    except OSError:
        pass


@contextmanager
def own(config: Config) -> Iterator[_HubLease]:
    """Hold exclusive Hub ownership, publishing not-ready before startup."""
    origin = _require_hub_origin(config)
    state_path = hub_state_path(config)
    with _instance_lock(config) as instance_id:
        try:
            _write_hub_state(state_path, instance_id=instance_id, origin=origin, ready=False)
            yield _HubLease(state_path, instance_id, origin)
        finally:
            remove_hub_state(state_path, instance_id=instance_id)
            _remove_unix_socket(config)


def owner_present(config: Config) -> bool:
    """Return whether an exclusive Hub instance currently owns the lock."""
    held, _instance = _lock_state(config)
    return held


def _probe_hub_listener(config: Config) -> bool:
    listen = config.hub.listen if config.hub is not None else None
    if listen is None:
        return False
    if listen.unix_socket is not None:
        client = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        try:
            client.settimeout(0.5)
            client.connect(listen.unix_socket)
            return True
        except OSError:
            return False
        finally:
            client.close()
    host = listen.host
    if host in ("0.0.0.0", "*"):
        host = "127.0.0.1"
    elif host == "::":
        host = "::1"
    elif host == "localhost":
        host = "127.0.0.1"
    try:
        with socket.create_connection((host, listen.port), timeout=0.5):
            return True
    except OSError:
        return False


def status(config: Config) -> dict[str, Any]:
    """Inspect configured/reachable/ready from lock ownership, marker and listener reachability."""
    origin = _require_hub_origin(config)
    state = _read_hub_state(hub_state_path(config))
    if state is None or state["origin"] != origin:
        return {
            "configured": True, "reachable": False, "ready": False, "origin": origin,
        }
    lock_held, lock_instance = _lock_state(config)
    marker_valid = bool(
        lock_held and lock_instance and state["instance_id"] == lock_instance
    )
    if not marker_valid:
        return {
            "configured": True, "reachable": False, "ready": False, "origin": origin,
        }
    reachable = bool(_probe_hub_listener(config))
    ready = bool(reachable and state["ready"])
    return {
        "configured": True,
        "reachable": reachable,
        "ready": ready,
        "origin": origin,
    }
