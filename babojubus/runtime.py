"""Construct the local standalone Dispatcher/Worker or the self-hosted Hub."""

from __future__ import annotations

import asyncio
import errno
import json
import logging
import os
import secrets
import socket
import stat
import time
from contextlib import asynccontextmanager, contextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit

import uvicorn
from starlette.applications import Starlette
from starlette.routing import Mount

from ._dispatch_target import Remote, Standalone, bind_dispatch_target, require_standalone
from ._hub_nodes import HubNodes
from ._hub_storage import generate_hub_key
from ._storage import _Store, open_hub
from ._subscriptions import EventSubscriptions
from .config import Config
from .dispatcher import Dispatcher, DispatcherOperations
from .doorbell import Doorbell
from .errors import BridgeError, BridgeRejection
from .queue import Queue
from .residual_reminder import (
    RESIDUAL_REMINDER_SCAN_LIMIT as _RESIDUAL_SCAN_LIMIT,
    ResidualReminderScanner,
)
from .server import HubASGIErrorShield, hub_node_routes, hub_work_routes, worker_server

try:
    import fcntl
except ImportError:  # pragma: no cover - non-POSIX
    fcntl = None

_HUB_LOCK_RETRY_SECONDS = 0.25
_HUB_LOCK_RETRY_INTERVAL = 0.02


def _local_parts(config: Config, *, database: str | None = None):
    clock = time.time
    store = _Store(config.database if database is None else database)
    queue = Queue(store, config.lease_seconds, clock=clock)
    events = EventSubscriptions(store, clock=clock)
    return store, queue, events, clock


def select_dispatcher(
    config: Config, *, config_path: str | os.PathLike[str] | None = None,
    expected_destination: Standalone | Remote | None = None,
) -> DispatcherOperations:
    """Select once: pinned remote HTTPS client or the local standalone adapter."""
    target = bind_dispatch_target(config, config_path, expected_destination)
    if isinstance(target, Remote):
        from ._remote_dispatcher import RemoteDispatcher
        return RemoteDispatcher(config, config_path, target)
    store, queue, events, clock = _local_parts(config, database=target.database)
    doorbell = Doorbell(store, config, clock=clock, events=events)
    return Dispatcher(queue, config, doorbell=doorbell, destination=target.destination)


def build_worker_server(config: Config, port: int, *, oauth: bool = False, host: str = "127.0.0.1"):
    """Build the Worker server using only local storage; never select a Dispatcher."""
    require_standalone(config, "Worker service")
    _, queue, events, _ = _local_parts(config)
    if not 1 <= port <= 65535:
        raise ValueError("Port must be between 1 and 65535.")
    return worker_server(queue, config, port, events=events, oauth=oauth, host=host)


@dataclass
class HubParts:
    store: _Store
    queue: Queue
    events: EventSubscriptions
    doorbell: Doorbell
    nodes: HubNodes
    clock: Any


def require_hub_operator(config: Config) -> None:
    """Require local access to an owner-only Hub encryption key (POSIX verified)."""
    if config.mode != "hub" or config.hub is None:
        raise BridgeError("HUB_MODE_REQUIRED", "Hub mode configuration is required for this command.")
    if os.name != "posix":
        raise BridgeError(
            "HUB_KEY_PROTECTION_UNSUPPORTED",
            "Hub key ownership and access protection cannot be verified on this platform; use POSIX owner-only key storage.",
        )
    key_path = Path(config.hub.key_file)
    try:
        info = key_path.lstat()
    except FileNotFoundError:
        raise BridgeError("HUB_KEY_MISSING", "Hub encryption key is missing.") from None
    except OSError:
        raise BridgeError("HUB_KEY_INACCESSIBLE", "Hub encryption key is inaccessible.") from None
    if (
        not stat.S_ISREG(info.st_mode) or info.st_uid != os.geteuid()
        or stat.S_IMODE(info.st_mode) != 0o600
    ):
        raise BridgeError(
            "HUB_KEY_PERMISSIONS",
            "Hub encryption key must be a regular owner-only file (mode 0600) owned by the current user.",
        )


def hub_parts(config: Config, *, clock=time.time) -> HubParts:
    if config.mode != "hub" or config.hub is None:
        raise BridgeError("HUB_MODE_REQUIRED", "Hub mode configuration is required.")
    store = open_hub(
        config.database, key_source=config.hub.key_file,
        completed_retention=config.completed_retention, clock=clock,
    )
    queue = Queue(store, config.lease_seconds, clock=clock)
    events = EventSubscriptions(store, clock=clock)
    doorbell = Doorbell(store, config, clock=clock, events=events)
    nodes = HubNodes(store, origin=config.hub.origin, clock=clock)
    return HubParts(store, queue, events, doorbell, nodes, clock)


def open_hub_nodes(config: Config, *, clock=time.time) -> HubNodes:
    if config.mode != "hub" or config.hub is None:
        raise BridgeError("HUB_MODE_REQUIRED", "Hub mode configuration is required.")
    store = open_hub(
        config.database, key_source=config.hub.key_file,
        completed_retention=config.completed_retention, clock=clock,
    )
    return HubNodes(store, origin=config.hub.origin, clock=clock)


def hub_state_path(config: Config) -> Path:
    return Path(config.database + ".hub-state.json")


def hub_lock_path(config: Config) -> Path:
    return Path(config.database + ".hub.lock")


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
def _hub_instance_lock(config: Config):
    """Own one Hub database across startup and cleanup using a stable POSIX flock file."""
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
                if error.errno in (errno.EAGAIN, errno.EACCES, getattr(errno, "EWOULDBLOCK", errno.EAGAIN)):
                    if time.monotonic() < deadline:
                        time.sleep(_HUB_LOCK_RETRY_INTERVAL)
                        continue
                    try:
                        fcntl.flock(descriptor, fcntl.LOCK_SH | fcntl.LOCK_NB)
                    except OSError as shared_error:
                        if shared_error.errno in (
                            errno.EAGAIN, errno.EACCES, getattr(errno, "EWOULDBLOCK", errno.EAGAIN),
                        ):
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


def _hub_lock_state(config: Config) -> tuple[bool, str | None]:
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
            if error.errno in (errno.EAGAIN, errno.EACCES, getattr(errno, "EWOULDBLOCK", errno.EAGAIN)):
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


def remove_hub_state(path: Path, *, instance_id: str) -> None:
    try:
        data = _read_hub_state(path)
        if data is None or data.get("instance_id") != instance_id:
            return
        path.unlink()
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


def hub_status(config: Config) -> dict[str, Any]:
    """Inspect configured/reachable/ready from lock ownership, marker and listener reachability."""
    if config.mode != "hub" or config.hub is None:
        raise BridgeError("HUB_MODE_REQUIRED", "Hub mode configuration is required.")
    state = _read_hub_state(hub_state_path(config))
    if state is None or state["origin"] != config.hub.origin:
        return {
            "configured": True, "reachable": False, "ready": False, "origin": config.hub.origin,
        }
    lock_held, lock_instance = _hub_lock_state(config)
    marker_valid = bool(
        lock_held and lock_instance
        and state["instance_id"] == lock_instance
    )
    reachable = bool(marker_valid and _probe_hub_listener(config))
    ready = bool(reachable and state["ready"])
    return {
        "configured": True,
        "reachable": reachable,
        "ready": ready,
        "origin": config.hub.origin,
    }


_HUB_DRAIN_LIMIT = 20
_HUB_DRAIN_INTERVAL = 0.25
_HUB_RESIDUAL_SCAN_INTERVAL = 60.0


def _consume_scan_result(task: asyncio.Task) -> None:
    if task.cancelled():
        return
    try:
        task.exception()
    except BaseException:
        pass


async def _stop_task(task: asyncio.Task | None) -> None:
    if task is None:
        return
    if not task.done():
        task.cancel()
        try:
            await task
        except asyncio.CancelledError:
            pass
        except Exception:
            pass
    else:
        _consume_scan_result(task)


async def _hub_automatic_recovery_loop(parts: HubParts) -> None:
    while True:
        try:
            await parts.doorbell.drain_automatic(_HUB_DRAIN_LIMIT)
        except asyncio.CancelledError:
            raise
        except Exception:
            pass
        try:
            await asyncio.sleep(_HUB_DRAIN_INTERVAL)
        except asyncio.CancelledError:
            raise


async def _hub_delivery_loop(
    parts: HubParts, wake_event: asyncio.Event, *, config: Config | None = None,
    scanner: ResidualReminderScanner | None = None,
) -> None:
    if scanner is None and config is not None and config.residual_reminder.enabled:
        scanner = ResidualReminderScanner(
            parts.store, parts.doorbell, clock=parts.clock,
            worker_registered=lambda worker: worker in config.workers,
        )
    last_scan: float | None = None
    scan_task: asyncio.Task | None = None
    automatic_task = asyncio.create_task(_hub_automatic_recovery_loop(parts))
    try:
        while True:
            try:
                await parts.doorbell.drain_pending(_HUB_DRAIN_LIMIT)
            except asyncio.CancelledError:
                raise
            except Exception:
                pass
            if scanner is not None:
                if scan_task is not None and scan_task.done():
                    _consume_scan_result(scan_task)
                    scan_task = None
                moment = parts.clock()
                if scan_task is None and (
                    last_scan is None or moment - last_scan >= _HUB_RESIDUAL_SCAN_INTERVAL
                ):
                    last_scan = moment
                    scan_task = asyncio.create_task(
                        scanner.scan_once(limit=_RESIDUAL_SCAN_LIMIT),
                    )
                    scan_task.add_done_callback(_consume_scan_result)
            try:
                await asyncio.wait_for(wake_event.wait(), timeout=_HUB_DRAIN_INTERVAL)
            except asyncio.TimeoutError:
                pass
            except asyncio.CancelledError:
                raise
            wake_event.clear()
    finally:
        await _stop_task(scan_task)
        await _stop_task(automatic_task)


def build_hub_app(config: Config, *, parts: HubParts | None = None, clock=time.time):
    if config.mode != "hub" or config.hub is None:
        raise BridgeError("HUB_MODE_REQUIRED", "Hub mode configuration is required.")
    parts = hub_parts(config, clock=clock) if parts is None else parts
    listen = config.hub.listen
    host = "127.0.0.1" if listen.unix_socket is not None else listen.host
    server = worker_server(
        parts.queue, config, listen.port, events=parts.events,
        oauth=bool(config.oauth), host=host, hub_origin=config.hub.origin,
    )
    worker_app = server.streamable_http_app()
    wake_event = asyncio.Event()

    @asynccontextmanager
    async def lifespan(app):
        async with worker_app.router.lifespan_context(worker_app):
            delivery_task = asyncio.create_task(_hub_delivery_loop(parts, wake_event, config=config))
            try:
                yield
            finally:
                delivery_task.cancel()
                try:
                    await delivery_task
                except asyncio.CancelledError:
                    pass

    app = Starlette(
        routes=[
            *hub_node_routes(parts.nodes),
            *hub_work_routes(parts, config, wake=wake_event.set),
            Mount("/", app=worker_app),
        ],
        lifespan=lifespan,
    )
    return HubASGIErrorShield(app)


class _HubUvicornServer(uvicorn.Server):
    def __init__(self, config: uvicorn.Config, *, on_listening):
        super().__init__(config)
        self._on_listening = on_listening

    async def startup(self, sockets=None) -> None:
        await super().startup(sockets=sockets)
        if self.started:
            self._on_listening()


def write_protected_output(path: str | os.PathLike[str], payload: bytes) -> str:
    return _write_secret(path, payload, "INVITATION_OUTPUT_FAILED", "invitation output")


def initialize_hub_key(config: Config) -> None:
    """Create the storage key before the first Hub database open."""
    if config.mode != "hub" or config.hub is None:
        raise BridgeError("HUB_MODE_REQUIRED", "Hub mode configuration is required.")
    key = Path(config.hub.key_file)
    database = Path(config.database)
    reserved = [database, Path(f"{database}-wal"), Path(f"{database}-shm"), Path(f"{database}-journal")]
    if any(os.path.lexists(path) for path in reserved):
        raise BridgeError("HUB_DATABASE_EXISTS", "Recover the original key for existing Hub state.")
    reserved.extend((hub_state_path(config), hub_lock_path(config)))
    listen = config.hub.listen
    if listen.tls:
        reserved.extend((Path(listen.tls.key_file), Path(listen.tls.cert_file)))
    if listen.unix_socket:
        reserved.append(Path(listen.unix_socket))
    try:
        target = key.resolve()
        paths = [path.resolve() for path in reserved]
    except (RuntimeError, OSError):
        raise BridgeError("HUB_KEY_PATH_CONFLICT", "Cannot resolve Hub storage paths.") from None
    if any(target.is_relative_to(path) or path.is_relative_to(target) for path in paths):
        raise BridgeError("HUB_KEY_PATH_CONFLICT", "Choose a separate Hub key path.")
    _write_secret(key, generate_hub_key(), "HUB_KEY_OUTPUT_FAILED", "Hub key", expected=target)


def _write_secret(
    path: str | os.PathLike[str], payload: bytes, code: str, label: str, *, expected: Path | None = None,
) -> str:
    if os.name != "posix":
        raise BridgeError(code, f"Protected {label} requires owner-only POSIX file permissions.")
    target = Path(path)
    directory = descriptor = None
    try:
        target.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
        directory = os.open(target.parent, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
        parent = os.fstat(directory)
        if parent.st_uid != os.geteuid() or stat.S_IMODE(parent.st_mode) != 0o700:
            raise BridgeError(code, f"Protected {label} directory must be owner-only (0700).")
        if expected is not None and not os.path.samestat(parent, expected.parent.stat()):
            raise BridgeError(code, "Hub key directory changed.")

        descriptor = os.open(
            target.name, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600, dir_fd=directory,
        )
        os.fchmod(descriptor, 0o600)
        info = os.fstat(descriptor)
        if info.st_uid != os.geteuid() or stat.S_IMODE(info.st_mode) != 0o600:
            raise BridgeError(code, f"Protected {label} requires owner-only access (0600).")
        with os.fdopen(descriptor, "wb", closefd=False) as handle:
            handle.write(payload)
            handle.flush()
            os.fsync(descriptor)
        if not os.path.samestat(parent, target.parent.lstat()) or not os.path.samestat(info, target.lstat()):
            raise BridgeError(code, f"Protected {label} path changed.")
    except (OSError, BridgeError) as error:
        if descriptor is not None:
            try:
                current = os.stat(target.name, dir_fd=directory, follow_symlinks=False)
                if os.path.samestat(os.fstat(descriptor), current):
                    os.unlink(target.name, dir_fd=directory)
            except OSError:
                pass
        if isinstance(error, BridgeError):
            raise
        if isinstance(error, FileExistsError):
            raise BridgeError(code, f"Protected {label} path already exists.") from None
        raise BridgeError(code, f"Protected {label} could not be written.") from None
    finally:
        if descriptor is not None:
            os.close(descriptor)
        if directory is not None:
            os.close(directory)
    return str(target)


def start_hub(config: Config, *, clock=time.time) -> None:
    if config.mode != "hub" or config.hub is None:
        raise BridgeError("HUB_MODE_REQUIRED", "Hub mode configuration is required.")
    listen = config.hub.listen
    if listen.mode == "direct-tls":
        assert listen.tls is not None
        if not Path(listen.tls.cert_file).is_file() or not Path(listen.tls.key_file).is_file():
            raise BridgeError("HUB_TLS_MISSING", "Hub TLS certificate or key file is missing.")
    if listen.unix_socket is not None and os.path.exists(listen.unix_socket):
        raise BridgeError("HUB_SOCKET_EXISTS", "Hub Unix socket path already exists.")
    require_hub_operator(config)
    state_path = hub_state_path(config)
    with _hub_instance_lock(config) as instance_id:
        try:
            _write_hub_state(state_path, instance_id=instance_id, origin=config.hub.origin, ready=False)
            parts = hub_parts(config, clock=clock)
            app = build_hub_app(config, parts=parts, clock=clock)
            kwargs: dict[str, Any] = {
                "access_log": False, "log_level": "warning",
                "timeout_graceful_shutdown": 5,
            }
            if listen.unix_socket is not None:
                socket_parent = Path(listen.unix_socket).parent
                if not socket_parent.exists():
                    socket_parent.mkdir(mode=0o700, parents=True)
                kwargs["uds"] = listen.unix_socket
            else:
                kwargs["host"] = listen.host
                kwargs["port"] = listen.port
            if listen.mode == "direct-tls":
                assert listen.tls is not None
                kwargs["ssl_certfile"] = listen.tls.cert_file
                kwargs["ssl_keyfile"] = listen.tls.key_file
            logging.getLogger("mcp").setLevel(logging.WARNING)
            logging.getLogger("httpx").setLevel(logging.WARNING)
            server = _HubUvicornServer(
                uvicorn.Config(app, **kwargs),
                on_listening=lambda: _write_hub_state(
                    state_path, instance_id=instance_id, origin=config.hub.origin, ready=True,
                ),
            )
            previous_umask = os.umask(0o077)
            try:
                server.run()
            finally:
                os.umask(previous_umask)
        finally:
            remove_hub_state(state_path, instance_id=instance_id)
            if listen.unix_socket is not None:
                try:
                    info = os.lstat(listen.unix_socket)
                    if stat.S_ISSOCK(info.st_mode):
                        os.unlink(listen.unix_socket)
                except OSError:
                    pass
