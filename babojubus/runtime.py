"""Construct the local standalone Dispatcher/Worker or the self-hosted Hub."""

from __future__ import annotations

import logging
import os
import stat
import time
from contextlib import asynccontextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit

import uvicorn
from starlette.applications import Starlette
from starlette.routing import Mount

from . import hub_instance
from ._destination import Remote, Standalone
from ._dispatch_target import bind_dispatch_target, require_standalone
from ._dispatcher_contract import DispatcherOperations
from ._hub_nodes import HubNodes
from ._hub_storage import generate_hub_key
from ._storage import _Store, open_hub
from ._subscriptions import EventSubscriptions
from .config import Config
from .dispatcher import Dispatcher
from .doorbell import Doorbell
from .errors import BridgeError, BridgeRejection
from .hub_delivery import HubDelivery
from .queue import Queue
from .server import HubASGIErrorShield, hub_node_routes, hub_work_routes, worker_server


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


def hub_status(config: Config) -> dict[str, Any]:
    """Inspect configured/reachable/ready from lock ownership, marker and listener reachability."""
    return hub_instance.status(config)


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
    delivery = HubDelivery(parts, config)

    @asynccontextmanager
    async def lifespan(app):
        async with worker_app.router.lifespan_context(worker_app):
            async with delivery.running():
                yield

    app = Starlette(
        routes=[
            *hub_node_routes(parts.nodes),
            *hub_work_routes(parts, config, wake=delivery.wake),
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
    reserved = [database, *hub_instance.sidecar_paths(config.database)]
    if any(os.path.lexists(path) for path in reserved):
        raise BridgeError("HUB_DATABASE_EXISTS", "Recover the original key for existing Hub state.")
    reserved.extend((hub_instance.hub_state_path(config), hub_instance.hub_lock_path(config)))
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
    with hub_instance.own(config) as lease:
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
            on_listening=lease.mark_listening,
        )
        previous_umask = os.umask(0o077)
        try:
            server.run()
        finally:
            os.umask(previous_umask)
