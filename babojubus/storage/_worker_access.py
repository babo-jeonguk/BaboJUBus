"""Single owner for which Workers a Hub operator has suspended.

A row denies one Worker ID. The connection and transaction belong to the caller.
"""

from __future__ import annotations

import sqlite3


def suspended_ids_in(db: sqlite3.Connection) -> set[str]:
    return {row["worker"] for row in db.execute("SELECT worker FROM hub_worker_suspensions")}
