"""Rewrite a current synthetic database as one an earlier release would have written."""

import os
import sqlite3
from contextlib import closing
from pathlib import Path

from babojubus.storage import _storage


_FORMATS = {
    ("standalone", 2): _storage.V2_SCHEMA_STATEMENTS,
    ("hub", 2): _storage.HUB_V2_SCHEMA_STATEMENTS,
    ("hub", 3): _storage.HUB_V3_SCHEMA_STATEMENTS,
    ("hub", 4): _storage.HUB_V4_SCHEMA_STATEMENTS,
}


def rewrite_as(database, mode: str, version: int, *, application_id: int | None = None) -> Path:
    """Rebuild the database from the older release's own statements and copy what that format can hold."""
    path = Path(database)
    older = path.with_name(path.name + ".older")
    with closing(sqlite3.connect(older)) as db:
        for statement in _FORMATS[mode, version]:
            db.execute(statement)
        db.execute("ATTACH DATABASE ? AS current", (str(path),))
        for table, in db.execute(
            "SELECT name FROM main.sqlite_schema WHERE type = 'table' AND name NOT LIKE 'sqlite_%'",
        ).fetchall():
            columns = ", ".join(row[1] for row in db.execute(f"PRAGMA main.table_info({table})"))
            db.execute(f"INSERT INTO main.{table}({columns}) SELECT {columns} FROM current.{table} ORDER BY rowid")
        if application_id is None:
            application_id = db.execute("PRAGMA current.application_id").fetchone()[0]
        db.execute(f"PRAGMA main.user_version = {version}")
        db.execute(f"PRAGMA main.application_id = {application_id}")
        db.commit()
    os.chmod(older, 0o600)
    for suffix in ("-wal", "-shm"):
        path.with_name(path.name + suffix).unlink(missing_ok=True)
    os.replace(older, path)
    return path
