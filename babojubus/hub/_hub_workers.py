"""Local operator control over which configured Workers may use this Hub.

Reached only from the CLI after the owner-only key check. No route or tool exposes it.
"""

from __future__ import annotations

import sqlite3
import time
from collections.abc import Callable
from contextlib import AbstractContextManager
from typing import Any

from ..core._incident_review import DEFAULT_PAGE_LIMIT, AuditPage, parse_window
from ..core._wire_rules import identifier
from ..configuration.settings import Config
from ..core.errors import BridgeError
from ..storage._incident_audit import read_audit_in
from ..storage._storage import existing_hub_transaction
from ..storage._worker_access import is_suspended_in, set_suspended_in, suspended_ids_in


class HubWorkers:
    def __init__(self, config: Config, *, clock: Callable[[], float] = time.time):
        self._config = config
        self._clock = clock

    def _transaction(self, *, read_only: bool) -> AbstractContextManager[sqlite3.Connection]:
        return existing_hub_transaction(
            self._config.database, key_source=self._config.hub.key_file, read_only=read_only,
        )

    def _entry(self, worker: str, suspended: bool) -> dict[str, Any]:
        """Describe the gate only; an active Worker may still be unable to authenticate."""
        return {
            "worker_id": worker, "configured": worker in self._config.workers,
            "state": "suspended" if suspended else "active",
        }

    def list_workers(self) -> list[dict[str, Any]]:
        with self._transaction(read_only=True) as db:
            suspended = suspended_ids_in(db)
        return [self._entry(worker, worker in suspended) for worker in sorted({*self._config.workers, *suspended})]

    def audit(
        self, worker: str, start: str, until: str, *, limit: int = DEFAULT_PAGE_LIMIT, cursor: str | None = None,
    ) -> AuditPage:
        """Read one Worker's recorded grants and access changes, whether or not it is still configured."""
        identifier(worker)
        window = parse_window(start, until)
        with self._transaction(read_only=True) as db:
            return read_audit_in(db, worker, window, limit, cursor, int(self._clock()))

    def suspend(self, worker: str) -> dict[str, Any]:
        return self._set_suspended(worker, True)

    def resume(self, worker: str) -> dict[str, Any]:
        return self._set_suspended(worker, False)

    def _set_suspended(self, worker: str, suspended: bool) -> dict[str, Any]:
        identifier(worker)
        with self._transaction(read_only=False) as db:
            if worker not in self._config.workers:
                if not is_suspended_in(db, worker, hub=True):
                    raise BridgeError("UNKNOWN_WORKER", "Unknown worker.")
                if not suspended:
                    raise BridgeError(
                        "WORKER_NOT_CONFIGURED", "Restore this Worker's configuration before resuming it.",
                    )
            changed = set_suspended_in(db, worker, suspended, int(self._clock()))
        return {**self._entry(worker, suspended), "changed": changed}
