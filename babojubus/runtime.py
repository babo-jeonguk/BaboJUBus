"""Construct the local standalone Dispatcher and Worker from validated configuration."""

import time

from ._storage import _Store
from ._subscriptions import EventSubscriptions
from .config import Config
from .dispatcher import Dispatcher, DispatcherOperations
from .doorbell import Doorbell
from .queue import Queue
from .server import worker_server


def _local_parts(config: Config):
    clock = time.time
    store = _Store(config.database)
    queue = Queue(store, config.lease_seconds, clock=clock)
    events = EventSubscriptions(store, clock=clock)
    return store, queue, events, clock


def select_dispatcher(config: Config) -> DispatcherOperations:
    """Select the Dispatcher backend; standalone is the unconditional default."""
    store, queue, events, clock = _local_parts(config)
    doorbell = Doorbell(store, config, clock=clock, events=events)
    return Dispatcher(queue, config, doorbell=doorbell)


def build_worker_server(config: Config, port: int, *, oauth: bool = False, host: str = "127.0.0.1"):
    """Build the Worker server using only local storage; never select a Dispatcher."""
    _, queue, events, _ = _local_parts(config)
    if not 1 <= port <= 65535:
        raise ValueError("Port must be between 1 and 65535.")
    return worker_server(queue, config, port, events=events, oauth=oauth, host=host)
