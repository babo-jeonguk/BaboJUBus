"""Construct the local standalone Dispatcher/Worker or the self-hosted Hub."""

from __future__ import annotations

import asyncio
import logging
import os
import time
from collections.abc import Callable
from contextlib import asynccontextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit

import uvicorn
from starlette.applications import Starlette
from starlette.routing import Mount

from .hub import hub_instance
from .dispatch._destination import Remote, Standalone
from .dispatch._dispatch_target import bind_dispatch_target, require_standalone
from .dispatch._dispatcher_contract import DispatcherOperations
from .hub._hub_nodes import HubNodes
from .hub._hub_operator import require_hub_operator
from .storage._incident_audit import audit_due_in, prune_audit_age_in, resume_review_lineage_in
from .storage._notice_settlement import settle_interrupted_in
from .storage._storage import _Store, open_hub
from .storage._worker_access import suspended_ids_in
from .notify._subscriptions import EventSubscriptions
from .configuration.settings import Config
from .dispatch.dispatcher import Dispatcher
from .notify.doorbell import Doorbell
from .core.errors import BridgeError, BridgeRejection
from .notify.hub_delivery import HubDelivery
from .queue.queue import Queue
from .hub.server import HubASGIErrorShield, hub_node_routes, hub_work_routes
from .hub.worker_mcp import worker_server


logger = logging.getLogger(__name__)

_AUDIT_SWEEP_INTERVAL = 60.0
_AUDIT_SWEEP_FAILED = "Access history cleanup failed; it will be retried."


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
        from .dispatch._remote_dispatcher import RemoteDispatcher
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
    clock: Callable[[], float]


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
    nodes = HubNodes(
        store, origin=config.hub.origin, clock=clock,
        lifetime_days=config.hub.node_credential_lifetime_days,
    )
    return HubParts(store, queue, events, doorbell, nodes, clock)


def open_hub_nodes(config: Config, *, clock=time.time) -> HubNodes:
    if config.mode != "hub" or config.hub is None:
        raise BridgeError("HUB_MODE_REQUIRED", "Hub mode configuration is required.")
    store = open_hub(
        config.database, key_source=config.hub.key_file,
        completed_retention=config.completed_retention, clock=clock,
    )
    return HubNodes(
        store, origin=config.hub.origin, clock=clock,
        lifetime_days=config.hub.node_credential_lifetime_days,
    )


def hub_status(config: Config) -> dict[str, Any]:
    """Inspect configured/reachable/ready from lock ownership, marker and listener reachability."""
    return hub_instance.status(config)


def _prune_aged_audit(store: _Store, now: int) -> int:
    # Look first: an idle Hub must not take the writer lock every minute.
    with store.transaction(read_only=True) as db:
        if not audit_due_in(db, now):
            return 0
    with store.transaction() as db:
        return prune_audit_age_in(db, now)


async def _sweep_aged_audit(store: _Store, clock: Callable[[], float]) -> None:
    try:
        removed = 1
        while removed:
            chunk = asyncio.create_task(asyncio.to_thread(_prune_aged_audit, store, int(clock())))
            try:
                removed = await asyncio.shield(chunk)
            except asyncio.CancelledError:
                # The thread cannot be interrupted, so let its transaction end before shutdown goes on.
                await asyncio.wait({chunk})
                if chunk.exception() is not None:
                    logger.warning(_AUDIT_SWEEP_FAILED)
                raise
    except Exception:
        logger.warning(_AUDIT_SWEEP_FAILED)


@asynccontextmanager
async def _audit_retention(store: _Store, clock: Callable[[], float]):
    """Erase access history past its age limit before serving and every minute while the Hub runs."""
    async def sweep_forever():
        while True:
            await asyncio.sleep(_AUDIT_SWEEP_INTERVAL)
            await _sweep_aged_audit(store, clock)

    await _sweep_aged_audit(store, clock)
    task = asyncio.create_task(sweep_forever())
    try:
        yield
    finally:
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)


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
    delivery = HubDelivery(parts.store, parts.doorbell, config, clock=parts.clock)

    def read_suspended() -> set[str]:
        with parts.store.transaction(read_only=True) as db:
            return suspended_ids_in(db)

    @asynccontextmanager
    async def lifespan(app):
        async with worker_app.router.lifespan_context(worker_app):
            async with delivery.running(), _audit_retention(parts.store, parts.clock):
                yield

    app = Starlette(
        routes=[
            *hub_node_routes(parts.nodes),
            *hub_work_routes(
                parts.nodes, config, read_receipt=parts.doorbell.notification_receipt,
                read_suspended=read_suspended, clock=parts.clock, wake=delivery.wake,
            ),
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
        with parts.store.transaction() as db:
            now = int(clock())
            resume_review_lineage_in(db, now)
            settle_interrupted_in(db, now)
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
