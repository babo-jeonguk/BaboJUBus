import hmac
import json
import os
import secrets
import sqlite3
import stat
import time
from collections.abc import Iterator
from contextlib import contextmanager
from enum import Enum
from pathlib import Path
from typing import Any
from urllib.parse import quote

from ._hub_storage import (
    FORMAT_VERSION,
    HubStorageError,
    RecordAccessor,
    authenticate_records,
    derive_keys,
    forget_settled_notice as _forget_settled_notice,
    format_mac,
    load_hub_key,
    prune_completed_in as _prune_completed_in,
    validate_retention,
)
from ._retention_policy import DEFAULT_COMPLETED_RETENTION


class StoreMode(str, Enum):
    STANDALONE = "standalone"
    HUB = "hub"


STORAGE_VERSION = 2
# "BJB2" application sentinel written to fresh v2 databases. SQLite's default zero
# (untagged) is accepted for fresh initialization and exact-schema v2 compatibility;
# any other foreign application_id is refused before writes.
STORAGE_APPLICATION_ID = 0x424A4232
# "BJBH" application sentinel for the explicit Hub format. Hub keeps the v2
# relational shape plus dedicated protection, retention and ownership tables, and is
# never opened implicitly by standalone code or vice versa.
HUB_V2_STORAGE_VERSION = 2
HUB_STORAGE_VERSION = 3
HUB_STORAGE_APPLICATION_ID = 0x424A4248

SCHEMA_STATEMENTS = (
    """CREATE TABLE IF NOT EXISTS batches (
    id TEXT PRIMARY KEY, submission_hash TEXT NOT NULL, created_at INTEGER NOT NULL
)""",
    """CREATE TABLE IF NOT EXISTS tasks (
    id TEXT PRIMARY KEY, batch TEXT NOT NULL REFERENCES batches(id), worker TEXT NOT NULL,
    payload TEXT NOT NULL, state TEXT NOT NULL DEFAULT 'queued', revision INTEGER NOT NULL DEFAULT 1,
    claim_token TEXT, claimed_at INTEGER, lease_until INTEGER, progress TEXT, result TEXT
)""",
    "CREATE INDEX IF NOT EXISTS worker_queue ON tasks(worker, state, batch)",
    """CREATE TABLE IF NOT EXISTS changes (
    request_id TEXT PRIMARY KEY, task TEXT NOT NULL REFERENCES tasks(id), operation TEXT NOT NULL,
    value TEXT NOT NULL, revision INTEGER NOT NULL, created_at INTEGER NOT NULL
)""",
    """CREATE TABLE IF NOT EXISTS notifications (
    id TEXT PRIMARY KEY, event TEXT NOT NULL, batch TEXT NOT NULL REFERENCES batches(id),
    worker TEXT NOT NULL, kind TEXT NOT NULL, channel TEXT NOT NULL, task TEXT REFERENCES tasks(id),
    state TEXT NOT NULL DEFAULT 'pending', detail TEXT, updated_at INTEGER NOT NULL,
    UNIQUE(event, worker)
)""",
    """CREATE TABLE IF NOT EXISTS deliveries (
    notification TEXT NOT NULL REFERENCES notifications(id), sequence INTEGER NOT NULL,
    transport TEXT NOT NULL, state TEXT NOT NULL, detail TEXT, updated_at INTEGER NOT NULL,
    PRIMARY KEY(notification, sequence)
)""",
    """CREATE TABLE IF NOT EXISTS event_subscriptions (
    id TEXT PRIMARY KEY, worker TEXT NOT NULL, url TEXT NOT NULL, secret BLOB NOT NULL,
    verified_at INTEGER NOT NULL, expires_at INTEGER NOT NULL,
    previous_secret BLOB, rotate_until INTEGER
)""",
    "CREATE INDEX IF NOT EXISTS event_subscriptions_worker ON event_subscriptions(worker, expires_at)",
    """CREATE TABLE IF NOT EXISTS event_verifications (
    ticket TEXT PRIMARY KEY, worker TEXT NOT NULL,
    subscription_id TEXT NOT NULL, created_at INTEGER NOT NULL
)""",
    "CREATE INDEX IF NOT EXISTS event_verifications_owner ON event_verifications(worker, subscription_id)",
    "CREATE INDEX IF NOT EXISTS event_verifications_age ON event_verifications(created_at)",
)
SCHEMA = ";\n".join(SCHEMA_STATEMENTS) + ";\n"

HUB_SCHEMA_STATEMENTS = (
    """CREATE TABLE IF NOT EXISTS batches (
    id TEXT PRIMARY KEY, submission_hash TEXT NOT NULL, created_at INTEGER NOT NULL
)""",
    """CREATE TABLE IF NOT EXISTS tasks (
    id TEXT PRIMARY KEY, batch TEXT NOT NULL REFERENCES batches(id), worker TEXT NOT NULL,
    payload TEXT, state TEXT NOT NULL DEFAULT 'queued', revision INTEGER NOT NULL DEFAULT 1,
    claim_token TEXT, claimed_at INTEGER, lease_until INTEGER, progress TEXT, result TEXT,
    terminal_at INTEGER, expired_at INTEGER
)""",
    "CREATE INDEX IF NOT EXISTS worker_queue ON tasks(worker, state, batch)",
    "CREATE INDEX IF NOT EXISTS tasks_terminal ON tasks(state, terminal_at)",
    """CREATE TABLE IF NOT EXISTS changes (
    request_id TEXT PRIMARY KEY, task TEXT NOT NULL REFERENCES tasks(id), operation TEXT NOT NULL,
    value TEXT NOT NULL, revision INTEGER NOT NULL, created_at INTEGER NOT NULL
)""",
    """CREATE TABLE IF NOT EXISTS notifications (
    id TEXT PRIMARY KEY, event TEXT NOT NULL, batch TEXT NOT NULL REFERENCES batches(id),
    worker TEXT NOT NULL, kind TEXT NOT NULL, channel TEXT NOT NULL, task TEXT REFERENCES tasks(id),
    state TEXT NOT NULL DEFAULT 'pending', detail TEXT, updated_at INTEGER NOT NULL,
    UNIQUE(event, worker)
)""",
    """CREATE TABLE IF NOT EXISTS deliveries (
    notification TEXT NOT NULL REFERENCES notifications(id), sequence INTEGER NOT NULL,
    transport TEXT NOT NULL, state TEXT NOT NULL, detail TEXT, updated_at INTEGER NOT NULL,
    PRIMARY KEY(notification, sequence)
)""",
    """CREATE TABLE IF NOT EXISTS event_subscriptions (
    id TEXT PRIMARY KEY, worker TEXT NOT NULL, url TEXT NOT NULL, secret TEXT NOT NULL,
    verified_at INTEGER NOT NULL, expires_at INTEGER NOT NULL,
    previous_secret TEXT, rotate_until INTEGER
)""",
    "CREATE INDEX IF NOT EXISTS event_subscriptions_worker ON event_subscriptions(worker, expires_at)",
    """CREATE TABLE IF NOT EXISTS event_verifications (
    ticket TEXT PRIMARY KEY, worker TEXT NOT NULL,
    subscription_id TEXT NOT NULL, created_at INTEGER NOT NULL
)""",
    "CREATE INDEX IF NOT EXISTS event_verifications_owner ON event_verifications(worker, subscription_id)",
    "CREATE INDEX IF NOT EXISTS event_verifications_age ON event_verifications(created_at)",
    """CREATE TABLE IF NOT EXISTS dispatcher_batches (
    owner TEXT NOT NULL, local_id TEXT NOT NULL,
    ref TEXT NOT NULL UNIQUE REFERENCES batches(id),
    PRIMARY KEY(owner, local_id)
)""",
    """CREATE TABLE IF NOT EXISTS hub_format (
    singleton TEXT PRIMARY KEY CHECK (singleton = '1'),
    format_version INTEGER NOT NULL, store_id TEXT NOT NULL, mac TEXT NOT NULL
)""",
    """CREATE TABLE IF NOT EXISTS hub_tombstones (
    kind TEXT NOT NULL, lookup TEXT NOT NULL, expired_at INTEGER NOT NULL,
    PRIMARY KEY(kind, lookup)
)""",
)
HUB_V2_SCHEMA_STATEMENTS = HUB_SCHEMA_STATEMENTS
HUB_NODE_SCHEMA_STATEMENTS = (
    """CREATE TABLE IF NOT EXISTS hub_nodes (
    id TEXT PRIMARY KEY, record TEXT NOT NULL
)""",
    """CREATE TABLE IF NOT EXISTS hub_node_credentials (
    node_id TEXT PRIMARY KEY REFERENCES hub_nodes(id), verifier TEXT NOT NULL UNIQUE,
    generation INTEGER NOT NULL, record TEXT NOT NULL
)""",
    """CREATE TABLE IF NOT EXISTS hub_node_invites (
    verifier TEXT PRIMARY KEY, record TEXT NOT NULL
)""",
)
HUB_SCHEMA_STATEMENTS = HUB_V2_SCHEMA_STATEMENTS + HUB_NODE_SCHEMA_STATEMENTS
HUB_SCHEMA = ";\n".join(HUB_SCHEMA_STATEMENTS) + ";\n"
HUB_DISPATCHER_BATCHES_STATEMENT = HUB_V2_SCHEMA_STATEMENTS[-3]
EXPECTED_TABLES = frozenset((
    "batches", "tasks", "changes", "notifications", "deliveries",
    "event_subscriptions", "event_verifications",
))

# Exact metadata reported by PRAGMA table_info: (name, type, notnull, default, pk).
EXPECTED_COLUMNS = {
    "batches": (
        ("id", "TEXT", 0, None, 1),
        ("submission_hash", "TEXT", 1, None, 0),
        ("created_at", "INTEGER", 1, None, 0),
    ),
    "changes": (
        ("request_id", "TEXT", 0, None, 1),
        ("task", "TEXT", 1, None, 0),
        ("operation", "TEXT", 1, None, 0),
        ("value", "TEXT", 1, None, 0),
        ("revision", "INTEGER", 1, None, 0),
        ("created_at", "INTEGER", 1, None, 0),
    ),
    "deliveries": (
        ("notification", "TEXT", 1, None, 1),
        ("sequence", "INTEGER", 1, None, 2),
        ("transport", "TEXT", 1, None, 0),
        ("state", "TEXT", 1, None, 0),
        ("detail", "TEXT", 0, None, 0),
        ("updated_at", "INTEGER", 1, None, 0),
    ),
    "event_subscriptions": (
        ("id", "TEXT", 0, None, 1),
        ("worker", "TEXT", 1, None, 0),
        ("url", "TEXT", 1, None, 0),
        ("secret", "BLOB", 1, None, 0),
        ("verified_at", "INTEGER", 1, None, 0),
        ("expires_at", "INTEGER", 1, None, 0),
        ("previous_secret", "BLOB", 0, None, 0),
        ("rotate_until", "INTEGER", 0, None, 0),
    ),
    "event_verifications": (
        ("ticket", "TEXT", 0, None, 1),
        ("worker", "TEXT", 1, None, 0),
        ("subscription_id", "TEXT", 1, None, 0),
        ("created_at", "INTEGER", 1, None, 0),
    ),
    "notifications": (
        ("id", "TEXT", 0, None, 1),
        ("event", "TEXT", 1, None, 0),
        ("batch", "TEXT", 1, None, 0),
        ("worker", "TEXT", 1, None, 0),
        ("kind", "TEXT", 1, None, 0),
        ("channel", "TEXT", 1, None, 0),
        ("task", "TEXT", 0, None, 0),
        ("state", "TEXT", 1, "pending", 0),
        ("detail", "TEXT", 0, None, 0),
        ("updated_at", "INTEGER", 1, None, 0),
    ),
    "tasks": (
        ("id", "TEXT", 0, None, 1),
        ("batch", "TEXT", 1, None, 0),
        ("worker", "TEXT", 1, None, 0),
        ("payload", "TEXT", 1, None, 0),
        ("state", "TEXT", 1, "queued", 0),
        ("revision", "INTEGER", 1, "1", 0),
        ("claim_token", "TEXT", 0, None, 0),
        ("claimed_at", "INTEGER", 0, None, 0),
        ("lease_until", "INTEGER", 0, None, 0),
        ("progress", "TEXT", 0, None, 0),
        ("result", "TEXT", 0, None, 0),
    ),
}
HUB_V2_EXPECTED_COLUMNS = {
    **EXPECTED_COLUMNS,
    "tasks": (
        ("id", "TEXT", 0, None, 1),
        ("batch", "TEXT", 1, None, 0),
        ("worker", "TEXT", 1, None, 0),
        ("payload", "TEXT", 0, None, 0),
        ("state", "TEXT", 1, "queued", 0),
        ("revision", "INTEGER", 1, "1", 0),
        ("claim_token", "TEXT", 0, None, 0),
        ("claimed_at", "INTEGER", 0, None, 0),
        ("lease_until", "INTEGER", 0, None, 0),
        ("progress", "TEXT", 0, None, 0),
        ("result", "TEXT", 0, None, 0),
        ("terminal_at", "INTEGER", 0, None, 0),
        ("expired_at", "INTEGER", 0, None, 0),
    ),
    "event_subscriptions": (
        ("id", "TEXT", 0, None, 1),
        ("worker", "TEXT", 1, None, 0),
        ("url", "TEXT", 1, None, 0),
        ("secret", "TEXT", 1, None, 0),
        ("verified_at", "INTEGER", 1, None, 0),
        ("expires_at", "INTEGER", 1, None, 0),
        ("previous_secret", "TEXT", 0, None, 0),
        ("rotate_until", "INTEGER", 0, None, 0),
    ),
    "dispatcher_batches": (
        ("owner", "TEXT", 1, None, 1),
        ("local_id", "TEXT", 1, None, 2),
        ("ref", "TEXT", 1, None, 0),
    ),
    "hub_format": (
        ("singleton", "TEXT", 0, None, 1),
        ("format_version", "INTEGER", 1, None, 0),
        ("store_id", "TEXT", 1, None, 0),
        ("mac", "TEXT", 1, None, 0),
    ),
    "hub_tombstones": (
        ("kind", "TEXT", 1, None, 1),
        ("lookup", "TEXT", 1, None, 2),
        ("expired_at", "INTEGER", 1, None, 0),
    ),
}
HUB_V2_EXPECTED_TABLES = EXPECTED_TABLES | {
    "dispatcher_batches", "hub_format", "hub_tombstones",
}
HUB_EXPECTED_COLUMNS = {
    **HUB_V2_EXPECTED_COLUMNS,
    "hub_nodes": (
        ("id", "TEXT", 0, None, 1),
        ("record", "TEXT", 1, None, 0),
    ),
    "hub_node_credentials": (
        ("node_id", "TEXT", 0, None, 1),
        ("verifier", "TEXT", 1, None, 0),
        ("generation", "INTEGER", 1, None, 0),
        ("record", "TEXT", 1, None, 0),
    ),
    "hub_node_invites": (
        ("verifier", "TEXT", 0, None, 1),
        ("record", "TEXT", 1, None, 0),
    ),
}
HUB_EXPECTED_TABLES = HUB_V2_EXPECTED_TABLES | {
    "hub_nodes", "hub_node_credentials", "hub_node_invites",
}

# Non-primary unique constraint/index signatures.
EXPECTED_UNIQUE = {
    "notifications": frozenset({("event", "worker")}),
}
for _table in EXPECTED_TABLES:
    EXPECTED_UNIQUE.setdefault(_table, frozenset())
HUB_V2_EXPECTED_UNIQUE = {
    **{table: EXPECTED_UNIQUE.get(table, frozenset()) for table in HUB_V2_EXPECTED_TABLES},
    "dispatcher_batches": frozenset({("ref",)}),
}
HUB_EXPECTED_UNIQUE = {
    **HUB_V2_EXPECTED_UNIQUE,
    "hub_nodes": frozenset(),
    "hub_node_credentials": frozenset({("verifier",)}),
    "hub_node_invites": frozenset(),
}

# Explicit named indexes: name -> (table, ordered columns).
EXPECTED_INDEXES = {
    "worker_queue": ("tasks", ("worker", "state", "batch")),
    "event_subscriptions_worker": ("event_subscriptions", ("worker", "expires_at")),
    "event_verifications_owner": ("event_verifications", ("worker", "subscription_id")),
    "event_verifications_age": ("event_verifications", ("created_at",)),
}
HUB_V2_EXPECTED_INDEXES = {
    **EXPECTED_INDEXES,
    "tasks_terminal": ("tasks", ("state", "terminal_at")),
}
HUB_EXPECTED_INDEXES = HUB_V2_EXPECTED_INDEXES

# Foreign keys: table -> frozenset((from, table, to, on_update, on_delete, match)).
EXPECTED_FOREIGN_KEYS = {
    "batches": frozenset(),
    "changes": frozenset({("task", "tasks", "id", "NO ACTION", "NO ACTION", "NONE")}),
    "deliveries": frozenset({("notification", "notifications", "id", "NO ACTION", "NO ACTION", "NONE")}),
    "event_subscriptions": frozenset(),
    "event_verifications": frozenset(),
    "notifications": frozenset({
        ("batch", "batches", "id", "NO ACTION", "NO ACTION", "NONE"),
        ("task", "tasks", "id", "NO ACTION", "NO ACTION", "NONE"),
    }),
    "tasks": frozenset({("batch", "batches", "id", "NO ACTION", "NO ACTION", "NONE")}),
}
HUB_V2_EXPECTED_FOREIGN_KEYS = {
    **EXPECTED_FOREIGN_KEYS,
    "dispatcher_batches": frozenset({("ref", "batches", "id", "NO ACTION", "NO ACTION", "NONE")}),
    "hub_format": frozenset(),
    "hub_tombstones": frozenset(),
}
HUB_EXPECTED_FOREIGN_KEYS = {
    **HUB_V2_EXPECTED_FOREIGN_KEYS,
    "hub_nodes": frozenset(),
    "hub_node_credentials": frozenset({
        ("node_id", "hub_nodes", "id", "NO ACTION", "NO ACTION", "NONE"),
    }),
    "hub_node_invites": frozenset(),
}


def _normalize_sql(sql: str) -> str:
    return " ".join(sql.split())


def _expected_schema_sql(statements=SCHEMA_STATEMENTS) -> dict[tuple[str, str], str]:
    expected: dict[tuple[str, str], str] = {}
    for statement in statements:
        tokens = statement.split()
        kind = tokens[1].lower()
        name = tokens[5]
        canonical = statement.replace(" IF NOT EXISTS ", " ", 1)
        expected[(kind, name)] = _normalize_sql(canonical)
    return expected


EXPECTED_SCHEMA_SQL = _expected_schema_sql()
HUB_V2_EXPECTED_SCHEMA_SQL = _expected_schema_sql(HUB_V2_SCHEMA_STATEMENTS)
HUB_EXPECTED_SCHEMA_SQL = _expected_schema_sql(HUB_SCHEMA_STATEMENTS)


def _normalize_default(value):
    if value is None:
        return None
    text = str(value).strip()
    if len(text) >= 2 and text[0] == text[-1] and text[0] in ("'", '"'):
        return text[1:-1]
    return text


def _is_internal_schema_name(name: str) -> bool:
    return name.startswith("sqlite_")




class _Store:
    def __init__(
        self, database: str, *, mode: StoreMode | str = StoreMode.STANDALONE,
        key_source: Any = None,
        completed_retention: Any = DEFAULT_COMPLETED_RETENTION,
        clock: Any = time.time,
    ):
        if not isinstance(mode, StoreMode):
            try:
                mode = StoreMode(mode)
            except ValueError:
                raise ValueError("Unknown queue database mode; expected standalone or hub.") from None
        self._mode = mode
        self._database = database
        self._clock = time.time if clock is None else clock
        self._hub_keys = None
        self._store_id: str | None = None
        self._completed_retention: int | None = None
        if self.is_hub:
            retention = validate_retention(completed_retention)
            self._completed_retention = retention
            if key_source is None:
                raise HubStorageError("Hub encryption key is missing.")
            self._hub_keys = derive_keys(load_hub_key(key_source))
        Path(database).parent.mkdir(parents=True, exist_ok=True, mode=0o700)
        if not os.path.exists(database):
            try:
                descriptor = os.open(database, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
            except FileExistsError:
                pass
            else:
                os.close(descriptor)
        db = self._connect()
        try:
            self._initialize(db)
        except BaseException:
            db.close()
            raise
        db.close()
        if self.is_hub and self._completed_retention is not None:
            self.prune_completed(self._clock(), limit=100)

    @property
    def database(self) -> str:
        return self._database

    @property
    def mode(self) -> StoreMode:
        return self._mode

    @property
    def is_hub(self) -> bool:
        return self._mode is StoreMode.HUB

    @property
    def completed_retention(self) -> int | None:
        return self._completed_retention

    @property
    def store_id(self) -> str | None:
        return self._store_id

    def accessor(self, db: sqlite3.Connection) -> RecordAccessor:
        return RecordAccessor(self, db)

    def protected_tag(self, *parts: Any) -> str:
        if not self.is_hub or self._hub_keys is None or self._store_id is None:
            raise HubStorageError("Hub lookup tags require an opened Hub store.")
        from ._hub_storage import keyed_tag
        return keyed_tag(self._hub_keys, self._store_id, *parts)

    def subscription_id(self, worker: str, event: str, url: str) -> str:
        return RecordAccessor(self, None).subscription_id(worker, event, url)

    def event_tag(self, owner: str, namespace: str, key: str) -> str:
        return self.protected_tag("event", owner, namespace, key)

    def change_tag(self, owner: str, request_id: str) -> str:
        return self.protected_tag("change-request", owner, request_id)

    def prune_completed_in(self, db: sqlite3.Connection, now: int, limit: int = 100, *, priority: str | None = None) -> int:
        return _prune_completed_in(self, db, now, limit, priority)

    def forget_settled_notice(self, db: sqlite3.Connection, notification_id: str) -> None:
        _forget_settled_notice(self, db, notification_id)

    def prune_completed(self, now: int | float | None = None, limit: int = 100) -> int:
        if not self.is_hub or self._completed_retention is None:
            return 0
        if now is None:
            now = self._clock()
        if isinstance(now, bool) or not isinstance(now, (int, float)):
            raise ValueError("Prune time must be numeric.")
        if isinstance(limit, bool) or not isinstance(limit, int) or limit <= 0:
            raise ValueError("Prune limit must be a positive integer.")
        with self.transaction() as db:
            return self.prune_completed_in(db, int(now), limit)


    def _connect(self) -> sqlite3.Connection:
        db = sqlite3.connect(self._database, timeout=5)
        db.row_factory = sqlite3.Row
        try:
            db.execute("PRAGMA foreign_keys = ON")
            if self.is_hub:
                db.execute("PRAGMA temp_store = MEMORY")
        except BaseException:
            db.close()
            raise
        return db

    @staticmethod
    def _schema_objects(db: sqlite3.Connection) -> list[tuple[str, str, str]]:
        return [
            (row["type"], row["name"], row["tbl_name"])
            for row in db.execute("SELECT type, name, tbl_name FROM sqlite_schema ORDER BY type, name")
        ]

    def _validate_schema(
        self,
        db: sqlite3.Connection,
        objects: list[tuple[str, str, str]],
        *,
        label: str,
        expected_tables: frozenset[str],
        expected_columns: dict[str, tuple],
        expected_unique: dict[str, frozenset],
        expected_indexes: dict[str, tuple[str, tuple[str, ...]]],
        expected_foreign_keys: dict[str, frozenset],
        expected_schema_sql: dict[tuple[str, str], str],
    ) -> None:
        expected_objects = {
            ("table", table, table) for table in expected_tables
        } | {
            ("index", name, table) for name, (table, _columns) in expected_indexes.items()
        }
        actual_objects = {
            (kind, name, table)
            for kind, name, table in objects
            if not _is_internal_schema_name(name)
        }
        if actual_objects != expected_objects:
            raise ValueError(
                f"Unrecognized {label} database schema; refusing to use the existing database. "
                f"Start {label} on a fresh database path.",
            )
        for table in sorted(expected_tables):
            table_rows = list(db.execute(f'PRAGMA table_xinfo("{table}")'))
            if any(int(row["hidden"]) != 0 for row in table_rows):
                raise ValueError(
                    f"Unrecognized {label} database schema for table {table}; "
                    f"generated or hidden columns are not supported. Start {label} on a fresh database path.",
                )
            columns = tuple(
                (
                    row["name"],
                    str(row["type"]).upper(),
                    int(row["notnull"]),
                    _normalize_default(row["dflt_value"]),
                    int(row["pk"]),
                )
                for row in table_rows
            )
            if columns != expected_columns[table]:
                raise ValueError(
                    f"Unrecognized {label} database schema for table {table}; refusing to use the existing database. "
                    f"Start {label} on a fresh database path.",
                )
            ordered_pk = tuple(
                sorted(
                    ((row["pk"], row["name"]) for row in table_rows if row["pk"]),
                )
            )
            pk_columns = tuple(name for _, name in ordered_pk)
            indexes = list(db.execute(f'PRAGMA index_list("{table}")'))
            unique_constraints = []
            for index in indexes:
                if index["unique"]:
                    index_columns = tuple(
                        info["name"] for info in db.execute(f'PRAGMA index_info("{index["name"]}")')
                    )
                    unique_constraints.append(index_columns)
                    if any(
                        str(info["coll"]) != "BINARY" or int(info["desc"]) != 0
                        for info in db.execute(f'PRAGMA index_xinfo("{index["name"]}")')
                        if info["key"] == 1
                    ):
                        raise ValueError(
                            f"Unrecognized {label} database schema for table {table}; "
                            "uniqueness index collation or ordering is not canonical. "
                            f"Start {label} on a fresh database path.",
                        )
            expected_unique_for_table = list(expected_unique[table])
            if pk_columns:
                expected_unique_for_table.append(pk_columns)
            if sorted(unique_constraints) != sorted(expected_unique_for_table):
                raise ValueError(
                    f"Unrecognized {label} database schema for table {table}; "
                    "required uniqueness constraints are missing or changed. "
                    f"Start {label} on a fresh database path.",
                )
            foreign_keys = {
                (
                    row["from"], row["table"], row["to"],
                    row["on_update"], row["on_delete"], row["match"],
                )
                for row in db.execute(f'PRAGMA foreign_key_list("{table}")')
            }
            if foreign_keys != expected_foreign_keys[table]:
                raise ValueError(
                    f"Unrecognized {label} database schema for table {table}; "
                    "required foreign keys or actions are missing or changed. "
                    f"Start {label} on a fresh database path.",
                )
        for name, (table, expected_index_columns) in expected_indexes.items():
            rows = list(db.execute(f'PRAGMA index_list("{table}")'))
            match = next((row for row in rows if row["name"] == name), None)
            if match is None or match["unique"] != 0 or match["origin"] != "c" or match["partial"] != 0:
                raise ValueError(
                    f"Unrecognized {label} database schema; required index {name} is missing or incompatible. "
                    f"Start {label} on a fresh database path.",
                )
            columns = tuple(
                row["name"] for row in db.execute(f'PRAGMA index_info("{name}")')
            )
            if columns != expected_index_columns:
                raise ValueError(
                    f"Unrecognized {label} database schema; required index {name} is missing or incompatible. "
                    f"Start {label} on a fresh database path.",
                )
            xinfo = [
                row for row in db.execute(f'PRAGMA index_xinfo("{name}")') if row["key"] == 1
            ]
            if tuple(row["name"] for row in xinfo) != expected_index_columns or any(
                int(row["desc"]) != 0 or str(row["coll"]) != "BINARY" for row in xinfo
            ):
                raise ValueError(
                    f"Unrecognized {label} database schema; required index {name} has changed collation, ordering, or expressions. "
                    f"Start {label} on a fresh database path.",
                )
        schema_rows = {
            (row["type"], row["name"]): row["sql"]
            for row in db.execute("SELECT type, name, sql FROM sqlite_schema WHERE sql IS NOT NULL")
        }
        for key, expected_sql in expected_schema_sql.items():
            actual_sql = schema_rows.get(key)
            if actual_sql is None or _normalize_sql(actual_sql) != expected_sql:
                raise ValueError(
                    f"Unrecognized {label} database schema; canonical DDL for {key[0]} {key[1]} is missing or changed. "
                    f"Start {label} on a fresh database path.",
                )

    def _validate_v2_schema(self, db: sqlite3.Connection, objects: list[tuple[str, str, str]]) -> None:
        self._validate_schema(
            db, objects,
            label="v2 queue",
            expected_tables=EXPECTED_TABLES,
            expected_columns=EXPECTED_COLUMNS,
            expected_unique=EXPECTED_UNIQUE,
            expected_indexes=EXPECTED_INDEXES,
            expected_foreign_keys=EXPECTED_FOREIGN_KEYS,
            expected_schema_sql=EXPECTED_SCHEMA_SQL,
        )

    def _validate_hub_schema(self, db: sqlite3.Connection, objects: list[tuple[str, str, str]]) -> None:
        self._validate_schema(
            db, objects,
            label="Hub queue",
            expected_tables=HUB_EXPECTED_TABLES,
            expected_columns=HUB_EXPECTED_COLUMNS,
            expected_unique=HUB_EXPECTED_UNIQUE,
            expected_indexes=HUB_EXPECTED_INDEXES,
            expected_foreign_keys=HUB_EXPECTED_FOREIGN_KEYS,
            expected_schema_sql=HUB_EXPECTED_SCHEMA_SQL,
        )

    def _validate_hub_v2_schema(self, db: sqlite3.Connection, objects: list[tuple[str, str, str]]) -> None:
        self._validate_schema(
            db, objects,
            label="Hub queue",
            expected_tables=HUB_V2_EXPECTED_TABLES,
            expected_columns=HUB_V2_EXPECTED_COLUMNS,
            expected_unique=HUB_V2_EXPECTED_UNIQUE,
            expected_indexes=HUB_V2_EXPECTED_INDEXES,
            expected_foreign_keys=HUB_V2_EXPECTED_FOREIGN_KEYS,
            expected_schema_sql=HUB_V2_EXPECTED_SCHEMA_SQL,
        )

    def _authenticate_hub_format(self, db: sqlite3.Connection) -> None:
        from ._hub_storage import authenticate_records, format_mac
        rows = list(db.execute(
            "SELECT singleton, format_version, store_id, mac FROM hub_format",
        ))
        if len(rows) != 1 or rows[0]["singleton"] != "1":
            raise HubStorageError("Hub storage format record is missing or corrupt.")
        row = rows[0]
        store_id = row["store_id"]
        expected_mac = format_mac(self._hub_keys, store_id, row["format_version"])
        if row["format_version"] != FORMAT_VERSION or not isinstance(row["mac"], str) or not hmac.compare_digest(
            row["mac"].encode("utf-8"), expected_mac.encode("utf-8"),
        ):
            raise HubStorageError("Hub storage authentication failed; the key is missing or incorrect.")
        self._store_id = store_id
        return store_id

    def _initialize_hub(self, db: sqlite3.Connection) -> None:
        version = db.execute("PRAGMA user_version").fetchone()[0]
        application_id = db.execute("PRAGMA application_id").fetchone()[0]
        objects = self._schema_objects(db)
        if version == 0 and application_id == 0 and not objects:
            for statement in HUB_SCHEMA_STATEMENTS:
                db.execute(statement)
            store_id = secrets.token_hex(16)
            mac = format_mac(self._hub_keys, store_id, FORMAT_VERSION)
            db.execute(
                "INSERT INTO hub_format(singleton, format_version, store_id, mac) VALUES ('1', ?, ?, ?)",
                (FORMAT_VERSION, store_id, mac),
            )
            db.execute(f"PRAGMA user_version = {HUB_STORAGE_VERSION}")
            db.execute(f"PRAGMA application_id = {HUB_STORAGE_APPLICATION_ID}")
            self._store_id = store_id
            db.commit()
            return
        if application_id == STORAGE_APPLICATION_ID:
            raise ValueError(
                f"Foreign queue database application ID {application_id}; "
                "a standalone queue database cannot be opened as Hub. "
                "Start Hub on a fresh database path.",
            )
        if application_id not in (0, HUB_STORAGE_APPLICATION_ID):
            raise ValueError(
                f"Foreign queue database application ID {application_id}; refusing to use the existing database. "
                "Start Hub on a fresh BaboJUBus database path.",
            )
        table_names = {table for kind, _name, table in objects if kind == "table"}
        if (
            table_names >= (EXPECTED_TABLES | {"dispatcher_batches"})
            and "hub_format" not in table_names
            and not any(table == "hub_tombstones" for table in table_names)
        ):
            raise ValueError(
                "Pre-encryption plaintext Hub database is not supported; refusing to use the existing database unchanged. "
                "Start Hub on a fresh database path with a separate encryption key.",
            )
        if version in (0, 1):
            raise ValueError(
                "Legacy queue database format is not supported by v2. Archive the old store and start v2 "
                "on a fresh database path with fresh batch IDs.",
            )
        if version == HUB_V2_STORAGE_VERSION:
            self._validate_hub_v2_schema(db, objects)
            self._authenticate_hub_format(db)
            authenticate_records(self, db, version=2)
            for statement in HUB_NODE_SCHEMA_STATEMENTS:
                db.execute(statement)
            db.execute(f"PRAGMA user_version = {HUB_STORAGE_VERSION}")
            db.commit()
            return
        if version != HUB_STORAGE_VERSION:
            raise ValueError(
                f"Unsupported queue database version {version}; v2 requires a fresh database path.",
            )
        self._validate_hub_schema(db, objects)
        self._authenticate_hub_format(db)
        authenticate_records(self, db, version=3)
        db.rollback()

    def _initialize(self, db: sqlite3.Connection) -> None:
        # Acquire the write lock before classifying the database so two writers cannot race
        # between emptiness check and initialization.
        db.execute("BEGIN IMMEDIATE")
        try:
            if self.is_hub:
                self._initialize_hub(db)
                return
            version = db.execute("PRAGMA user_version").fetchone()[0]
            application_id = db.execute("PRAGMA application_id").fetchone()[0]
            if application_id == HUB_STORAGE_APPLICATION_ID:
                raise ValueError(
                    f"Foreign queue database application ID {application_id}; "
                    "a Hub queue database cannot be opened as standalone. "
                    "Start v2 on a fresh database path.",
                )
            if application_id not in (0, STORAGE_APPLICATION_ID):
                raise ValueError(
                    f"Foreign queue database application ID {application_id}; refusing to use the existing database. "
                    "Start v2 on a fresh BaboJUBus database path.",
                )
            objects = self._schema_objects(db)
            if version == 0 and not objects:
                for statement in SCHEMA_STATEMENTS:
                    db.execute(statement)
                db.execute(f"PRAGMA user_version = {STORAGE_VERSION}")
                db.execute(f"PRAGMA application_id = {STORAGE_APPLICATION_ID}")
                db.commit()
                return
            if version == STORAGE_VERSION:
                self._validate_v2_schema(db, objects)
                db.rollback()
                return
            if version == 0 or version == 1:
                raise ValueError(
                    "Legacy queue database format is not supported by v2. Archive the old store and start v2 "
                    "on a fresh database path with fresh batch IDs.",
                )
            raise ValueError(
                f"Unsupported queue database version {version}; v2 requires a fresh database path.",
            )
        except BaseException:
            if db.in_transaction:
                db.rollback()
            raise

    @contextmanager
    def transaction(self, *, read_only: bool = False) -> Iterator[sqlite3.Connection]:
        db = self._connect()
        try:
            if read_only:
                db.execute("PRAGMA query_only = ON")
                db.execute("BEGIN")
            else:
                db.execute("BEGIN IMMEDIATE")
            with db:
                if read_only:
                    # Acquire the read snapshot before callers sample lease or expiry time.
                    db.execute("SELECT 1 FROM sqlite_schema LIMIT 1").fetchone()
                yield db
        finally:
            db.close()



def _maintenance_hub_view(
    database: str | os.PathLike[str], *, key_source: Any, store_id: str | None = None,
    completed_retention: Any = DEFAULT_COMPLETED_RETENTION, clock: Any = time.time,
) -> _Store:
    """Build an existing-Hub view without initializing, evolving or pruning storage."""
    view = _Store.__new__(_Store)
    view._mode = StoreMode.HUB
    view._database = os.fspath(database)
    view._clock = time.time if clock is None else clock
    retention = validate_retention(completed_retention)
    view._completed_retention = retention
    if key_source is None:
        raise HubStorageError("Hub encryption key is missing.")
    view._hub_keys = derive_keys(load_hub_key(key_source))
    view._store_id = store_id
    return view


def _open_sqlite_readonly(
    database: str | os.PathLike[str], *, immutable: bool = True,
) -> sqlite3.Connection:
    path = os.path.abspath(os.fspath(database))
    for suffix in ("-wal", "-shm", "-journal"):
        sidecar = path + suffix
        try:
            info = os.lstat(sidecar)
        except FileNotFoundError:
            continue
        except OSError:
            raise ValueError("SQLite sidecar path is inaccessible.") from None
        if not stat.S_ISREG(info.st_mode):
            raise ValueError("SQLite sidecar path must be a regular file.")
        if info.st_nlink != 1:
            raise ValueError("SQLite sidecar path must not be a hardlink.")
    uri = "file:" + quote(path, safe="/") + "?mode=ro"
    if immutable:
        uri += "&immutable=1"
    db = sqlite3.connect(uri, uri=True)
    db.row_factory = sqlite3.Row
    try:
        db.execute("PRAGMA foreign_keys = ON")
        db.execute("PRAGMA temp_store = MEMORY")
    except BaseException:
        db.close()
        raise
    return db


def _check_integrity_and_keys(db: sqlite3.Connection, *, label: str) -> None:
    integrity = [str(row[0]) for row in db.execute("PRAGMA integrity_check")]
    if integrity != ["ok"]:
        raise ValueError(f"{label} database integrity check failed.")
    if list(db.execute("PRAGMA foreign_key_check")):
        raise ValueError(f"{label} database foreign key check failed.")


def _safe_hub_detail(state: str, detail: Any) -> bool:
    from . import _notifications
    if detail is None:
        return True
    if not isinstance(detail, str):
        return False
    return _notifications._safe_detail(state, detail) == detail


def _validate_hub_invariants(view: _Store, db: sqlite3.Connection) -> dict[str, Any]:
    """Validate Hub relational/state invariants and return redacted inventories."""
    from . import _notifications
    from .config import identifier
    from ._task_outcome import Result
    from .task_snapshot import parse_task_json

    accessor = view.accessor(db)
    task_states = {"queued", "claimed", "completed", "unverified", "blocked", "expired"}
    terminal_states = {"completed", "unverified", "blocked"}
    notice_kinds = {"new", "manual", "update", "new_assignment", "revoked"}
    channels = {"auto", "smtp", "events", "none"}
    delivery_transports = {"smtp", "mcp-events"}

    batches = {}
    for row in db.execute("SELECT * FROM batches ORDER BY rowid"):
        if not isinstance(row["id"], str) or not row["id"] or not isinstance(row["submission_hash"], str):
            raise ValueError("Hub batch record is invalid.")
        if isinstance(row["created_at"], bool) or not isinstance(row["created_at"], int):
            raise ValueError("Hub batch record is invalid.")
        batches[row["id"]] = row
    tasks: dict[str, sqlite3.Row] = {}
    for row in db.execute("SELECT * FROM tasks ORDER BY rowid"):
        task_id = row["id"]
        state = row["state"]
        if not isinstance(task_id, str) or not task_id or state not in task_states:
            raise ValueError("Hub task record is invalid.")
        if row["batch"] not in batches or not isinstance(row["worker"], str) or not row["worker"]:
            raise ValueError("Hub task record is invalid.")
        try:
            identifier(row["worker"])
        except ValueError:
            raise ValueError("Hub task record is invalid.") from None
        revision = row["revision"]
        if isinstance(revision, bool) or not isinstance(revision, int) or revision < 1:
            raise ValueError("Hub task record is invalid.")
        batch_ref, sep, ordinal_text = task_id.rpartition(":")
        if not sep or batch_ref != row["batch"] or not ordinal_text.isdigit():
            raise ValueError("Hub task record is invalid.")
        ordinal = int(ordinal_text)
        if ordinal < 1 or str(ordinal) != ordinal_text:
            raise ValueError("Hub task record is invalid.")
        if task_id in tasks:
            raise ValueError("Hub task record is invalid.")
        tasks[task_id] = row
        claim_token = row["claim_token"]
        claimed_at = row["claimed_at"]
        lease_until = row["lease_until"]
        if state == "claimed":
            if (
                not isinstance(claim_token, str) or not claim_token
                or isinstance(claimed_at, bool) or not isinstance(claimed_at, int)
                or isinstance(lease_until, bool) or not isinstance(lease_until, int)
            ):
                raise ValueError("Hub task record is invalid.")
        else:
            if lease_until is not None:
                raise ValueError("Hub task record is invalid.")
            if claim_token is not None and (not isinstance(claim_token, str) or not claim_token):
                raise ValueError("Hub task record is invalid.")
            if state in ("queued", "expired") and claim_token is not None:
                raise ValueError("Hub task record is invalid.")
            if state == "expired" and claimed_at is not None:
                raise ValueError("Hub task record is invalid.")
            if claimed_at is not None and (
                isinstance(claimed_at, bool) or not isinstance(claimed_at, int)
            ):
                raise ValueError("Hub task record is invalid.")
        if state != "expired":
            payload = accessor.open_task_payload(task_id, row["payload"])
            try:
                parsed_task = parse_task_json(payload)
            except (ValueError, UnicodeError, RecursionError):
                raise ValueError("Hub task payload is invalid.") from None
            if parsed_task.task_version != 2:
                raise ValueError("Hub task payload is invalid.")
        if row["progress"] is not None:
            accessor.open_task_progress(task_id, row["progress"])
        if state in terminal_states:
            raw_result = accessor.open_task_result(task_id, row["result"])
            try:
                parsed_result = json.loads(raw_result)
                result = Result.model_validate(parsed_result)
            except (TypeError, ValueError):
                raise ValueError("Hub task result is invalid.") from None
            if result.outcome != state:
                raise ValueError("Hub task result is invalid.")
        elif state == "expired":
            if row["expired_at"] is None:
                raise ValueError("Hub task record is invalid.")
        if (state == "expired" or state in terminal_states) != (row["terminal_at"] is not None):
            raise ValueError("Hub task record is invalid.")
    task_revisions: dict[str, list[int]] = {}
    for row in db.execute("SELECT * FROM changes ORDER BY rowid"):
        request_id = row["request_id"]
        if not isinstance(request_id, str) or not request_id or row["task"] not in tasks:
            raise ValueError("Hub change record is invalid.")
        if row["operation"] not in ("instruction", "reassign"):
            raise ValueError("Hub change record is invalid.")
        value = accessor.open_change_value(request_id, row["value"])
        if row["operation"] == "instruction":
            if not isinstance(value, str) or not value or len(value) > 16000 or value != value.strip():
                raise ValueError("Hub change record is invalid.")
        else:
            try:
                identifier(value)
            except ValueError:
                raise ValueError("Hub change record is invalid.") from None
        revision = row["revision"]
        if isinstance(revision, bool) or not isinstance(revision, int) or revision < 2:
            raise ValueError("Hub change record is invalid.")
        if isinstance(row["created_at"], bool) or not isinstance(row["created_at"], int):
            raise ValueError("Hub change record is invalid.")
        task_revisions.setdefault(row["task"], []).append(revision)
    for task_id, revisions in task_revisions.items():
        if len(revisions) != len(set(revisions)):
            raise ValueError("Hub change record is invalid.")
        if max(revisions) > tasks[task_id]["revision"]:
            raise ValueError("Hub change record is invalid.")
    notices: dict[str, sqlite3.Row] = {}
    for row in db.execute("SELECT * FROM notifications ORDER BY rowid"):
        notice_id = row["id"]
        kind = row["kind"]
        state = row["state"]
        channel = row["channel"]
        if (
            not isinstance(notice_id, str) or not notice_id
            or not isinstance(row["event"], str) or not row["event"]
            or row["batch"] not in batches
            or not isinstance(row["worker"], str) or not row["worker"]
            or kind not in notice_kinds or channel not in channels
            or state not in _notifications._NOTIFICATION_STATES
            or not _safe_hub_detail(state, row["detail"])
            or isinstance(row["updated_at"], bool) or not isinstance(row["updated_at"], int)
        ):
            raise ValueError("Hub notification record is invalid.")
        task_id = row["task"]
        if task_id is not None:
            if task_id not in tasks or tasks[task_id]["batch"] != row["batch"]:
                raise ValueError("Hub notification record is invalid.")
        if kind in ("new", "manual") and task_id is not None:
            raise ValueError("Hub notification record is invalid.")
        if kind in ("update", "new_assignment", "revoked") and task_id is None:
            raise ValueError("Hub notification record is invalid.")
        try:
            identifier(row["worker"])
        except ValueError:
            raise ValueError("Hub notification record is invalid.") from None
        notices[notice_id] = row
    unresolved_notices: set[str] = set()
    for row in db.execute("SELECT * FROM deliveries ORDER BY rowid"):
        if (
            row["notification"] not in notices
            or row["transport"] not in delivery_transports
            or row["state"] not in _notifications._DELIVERY_STATES
            or not _safe_hub_detail(row["state"], row["detail"])
        ):
            raise ValueError("Hub delivery record is invalid.")
        if isinstance(row["sequence"], bool) or not isinstance(row["sequence"], int) or row["sequence"] < 1:
            raise ValueError("Hub delivery record is invalid.")
        if isinstance(row["updated_at"], bool) or not isinstance(row["updated_at"], int):
            raise ValueError("Hub delivery record is invalid.")
        if row["state"] in ("sending", "uncertain"):
            unresolved_notices.add(row["notification"])
    if any(notices[notice_id]["state"] == "pending" for notice_id in unresolved_notices):
        raise ValueError("Hub notification record is invalid.")
    for row in db.execute("SELECT * FROM event_subscriptions"):
        sub_id = row["id"]
        if not isinstance(sub_id, str) or not sub_id or not isinstance(row["worker"], str) or not row["worker"]:
            raise ValueError("Hub subscription record is invalid.")
        url = accessor.open_subscription_url(sub_id, row["url"])
        secret = accessor.open_subscription_secret(sub_id, "secret", row["secret"])
        if not isinstance(url, str) or not url or not 24 <= len(secret) <= 64:
            raise ValueError("Hub subscription record is invalid.")
        if (row["previous_secret"] is not None) != (row["rotate_until"] is not None):
            raise ValueError("Hub subscription record is invalid.")
        if row["previous_secret"] is not None:
            previous = accessor.open_subscription_secret(sub_id, "previous_secret", row["previous_secret"])
            if not 24 <= len(previous) <= 64:
                raise ValueError("Hub subscription record is invalid.")
        for field in ("verified_at", "expires_at"):
            if isinstance(row[field], bool) or not isinstance(row[field], int):
                raise ValueError("Hub subscription record is invalid.")
        if row["rotate_until"] is not None and (
            isinstance(row["rotate_until"], bool) or not isinstance(row["rotate_until"], int)
        ):
            raise ValueError("Hub subscription record is invalid.")
    for row in db.execute("SELECT * FROM event_verifications"):
        if not isinstance(row["ticket"], str) or not row["ticket"]:
            raise ValueError("Hub verification record is invalid.")
        if isinstance(row["created_at"], bool) or not isinstance(row["created_at"], int):
            raise ValueError("Hub verification record is invalid.")
    owners = []
    for row in db.execute("SELECT * FROM dispatcher_batches ORDER BY rowid"):
        if (
            not isinstance(row["owner"], str) or not row["owner"]
            or not isinstance(row["local_id"], str) or not row["local_id"]
            or row["ref"] not in batches
        ):
            raise ValueError("Hub ownership record is invalid.")
        owners.append(row)
    for row in db.execute("SELECT * FROM hub_tombstones ORDER BY rowid"):
        if row["kind"] not in ("batch", "change", "ring") or not isinstance(row["lookup"], str) or not row["lookup"]:
            raise ValueError("Hub tombstone record is invalid.")
        if isinstance(row["expired_at"], bool) or not isinstance(row["expired_at"], int):
            raise ValueError("Hub tombstone record is invalid.")
    for row in db.execute("SELECT * FROM hub_nodes"):
        if not isinstance(row["id"], str) or not row["id"]:
            raise ValueError("Hub node record is invalid.")
    for row in db.execute("SELECT * FROM hub_node_credentials"):
        if not isinstance(row["node_id"], str) or not isinstance(row["verifier"], str):
            raise ValueError("Hub node credential record is invalid.")
    for row in db.execute("SELECT * FROM hub_node_invites"):
        if not isinstance(row["verifier"], str) or not row["verifier"]:
            raise ValueError("Hub node invitation record is invalid.")

    now = int(view._clock())
    retention = view._completed_retention
    task_state_counts = {state: 0 for state in sorted(task_states)}
    for row in tasks.values():
        task_state_counts[row["state"]] += 1
    notice_state_counts = {state: 0 for state in sorted(_notifications._NOTIFICATION_STATES)}
    for row in notices.values():
        notice_state_counts[row["state"]] += 1
    delivery_state_counts = {state: 0 for state in sorted(_notifications._DELIVERY_STATES)}
    for row in db.execute("SELECT state FROM deliveries"):
        delivery_state_counts[row["state"]] += 1
    node_state_rows = list(db.execute("SELECT id, record FROM hub_nodes ORDER BY id"))
    nodes_inventory = []
    for row in node_state_rows:
        data = json.loads(accessor.open_node(row["id"], row["record"]))
        nodes_inventory.append({
            "node_id": row["id"], "state": data["state"], "generation": data["generation"],
        })
    active_claims = []
    for row in db.execute(
        "SELECT id, batch, worker, revision, lease_until FROM tasks "
        "WHERE state = 'claimed' AND lease_until IS NOT NULL AND lease_until > ? ORDER BY rowid",
        (now,),
    ):
        active_claims.append({
            "task_id": row["id"], "batch": row["batch"], "worker": row["worker"],
            "revision": row["revision"], "lease_until": row["lease_until"],
        })
    uncertain = []
    for notice_id, row in notices.items():
        attempt_states = [
            attempt["state"] for attempt in db.execute(
                "SELECT state FROM deliveries WHERE notification = ? ORDER BY sequence", (notice_id,),
            )
        ]
        if row["state"] in ("sending", "uncertain") or any(
            state in ("sending", "uncertain") for state in attempt_states
        ):
            uncertain.append({
                "notification_id": notice_id, "batch": row["batch"], "worker": row["worker"],
                "kind": row["kind"], "channel": row["channel"], "state": row["state"],
                "attempt_states": attempt_states,
            })
    pending_notifications = int(db.execute(
        "SELECT COUNT(*) FROM notifications WHERE state = 'pending'",
    ).fetchone()[0])
    retention_due = []
    if retention is not None:
        cutoff = now - retention
        retention_due = [
            row["id"] for row in db.execute(
                "SELECT id FROM tasks WHERE state IN ('completed', 'unverified', 'blocked') "
                "AND terminal_at IS NOT NULL AND terminal_at <= ? ORDER BY rowid",
                (cutoff,),
            )
        ]
    counts = {
        "batches": len(batches),
        "dispatcher_batches": len(owners),
        "tasks": len(tasks),
        "tasks_by_state": task_state_counts,
        "changes": int(db.execute("SELECT COUNT(*) FROM changes").fetchone()[0]),
        "notifications": len(notices),
        "notifications_by_state": notice_state_counts,
        "deliveries": int(db.execute("SELECT COUNT(*) FROM deliveries").fetchone()[0]),
        "deliveries_by_state": delivery_state_counts,
        "event_subscriptions": int(db.execute("SELECT COUNT(*) FROM event_subscriptions").fetchone()[0]),
        "event_verifications": int(db.execute("SELECT COUNT(*) FROM event_verifications").fetchone()[0]),
        "hub_nodes": len(nodes_inventory),
        "nodes_active": sum(item["state"] == "active" for item in nodes_inventory),
        "nodes_revoked": sum(item["state"] == "revoked" for item in nodes_inventory),
        "hub_node_credentials": int(db.execute("SELECT COUNT(*) FROM hub_node_credentials").fetchone()[0]),
        "hub_node_invites": int(db.execute("SELECT COUNT(*) FROM hub_node_invites").fetchone()[0]),
        "hub_tombstones": int(db.execute("SELECT COUNT(*) FROM hub_tombstones").fetchone()[0]),
    }
    return {
        "hub_id": view.store_id,
        "format_version": FORMAT_VERSION,
        "storage_version": HUB_STORAGE_VERSION,
        "counts": counts,
        "nodes": nodes_inventory,
        "active_claims": active_claims,
        "uncertain_deliveries": uncertain,
        "pending_notifications": pending_notifications,
        "retention_due_tasks": len(retention_due),
        "retention_due_task_ids": retention_due,
    }


def inspect_hub_database(
    database: str | os.PathLike[str], *, key_source: Any, immutable: bool = True,
    expected_store_id: str | None = None,
    completed_retention: Any = DEFAULT_COMPLETED_RETENTION, clock: Any = time.time,
) -> dict[str, Any]:
    """Validate a Hub SQLite image read-only and return a redacted inventory."""
    path = os.fspath(database)
    db = _open_sqlite_readonly(path, immutable=immutable)
    try:
        _check_integrity_and_keys(db, label="Hub")
        version = db.execute("PRAGMA user_version").fetchone()[0]
        application_id = db.execute("PRAGMA application_id").fetchone()[0]
        if application_id in (STORAGE_APPLICATION_ID, 0):
            raise ValueError(
                "Incompatible queue database: expected an authenticated Hub database.",
            )
        if application_id != HUB_STORAGE_APPLICATION_ID:
            raise ValueError(
                "Incompatible queue database application ID; expected an authenticated Hub database.",
            )
        if version != HUB_STORAGE_VERSION:
            raise ValueError("Unsupported Hub database version; restore requires the current Hub format.")
        view = _maintenance_hub_view(
            path, key_source=key_source, store_id=None,
            completed_retention=completed_retention, clock=clock,
        )
        objects = _Store._schema_objects(db)
        _Store._validate_hub_schema(view, db, objects)
        store_id = _Store._authenticate_hub_format(view, db)
        if expected_store_id is not None:
            if not isinstance(expected_store_id, str) or not store_id or not hmac.compare_digest(
                store_id, expected_store_id,
            ):
                raise HubStorageError("Hub identity does not match the expected Hub ID.")
        authenticate_records(view, db, version=3)
        return _validate_hub_invariants(view, db)
    except HubStorageError:
        raise
    except ValueError:
        raise
    except Exception:
        raise ValueError("Hub database inspection failed.") from None
    finally:
        db.close()


def inspect_standalone_database(
    database: str | os.PathLike[str], *, immutable: bool = False, clock: Any = time.time,
) -> dict[str, Any]:
    """Validate a standalone v2 SQLite image read-only and return redacted counts."""
    path = os.fspath(database)
    db = _open_sqlite_readonly(path, immutable=immutable)
    try:
        _check_integrity_and_keys(db, label="Standalone")
        version = db.execute("PRAGMA user_version").fetchone()[0]
        application_id = db.execute("PRAGMA application_id").fetchone()[0]
        if application_id == HUB_STORAGE_APPLICATION_ID:
            raise ValueError("Incompatible queue database: a Hub database cannot be migrated as standalone.")
        if application_id not in (0, STORAGE_APPLICATION_ID):
            raise ValueError("Incompatible queue database application ID.")
        if version != STORAGE_VERSION:
            raise ValueError(
                "Unsupported standalone queue database version; migration requires standalone v2.",
            )
        view = _Store.__new__(_Store)
        view._mode = StoreMode.STANDALONE
        view._database = path
        view._clock = time.time if clock is None else clock
        view._hub_keys = None
        view._store_id = None
        view._completed_retention = None
        objects = _Store._schema_objects(db)
        _Store._validate_v2_schema(view, db, objects)
        task_states = ("queued", "claimed", "completed", "unverified", "blocked", "expired")
        counts_rows = {
            "batches": int(db.execute("SELECT COUNT(*) FROM batches").fetchone()[0]),
            "tasks": int(db.execute("SELECT COUNT(*) FROM tasks").fetchone()[0]),
            "changes": int(db.execute("SELECT COUNT(*) FROM changes").fetchone()[0]),
            "notifications": int(db.execute("SELECT COUNT(*) FROM notifications").fetchone()[0]),
            "deliveries": int(db.execute("SELECT COUNT(*) FROM deliveries").fetchone()[0]),
            "event_subscriptions": int(db.execute("SELECT COUNT(*) FROM event_subscriptions").fetchone()[0]),
            "event_verifications": int(db.execute("SELECT COUNT(*) FROM event_verifications").fetchone()[0]),
        }
        tasks_by_state = {state: int(db.execute(
            "SELECT COUNT(*) FROM tasks WHERE state = ?", (state,),
        ).fetchone()[0]) for state in task_states}
        notifications_by_state = {state: int(db.execute(
            "SELECT COUNT(*) FROM notifications WHERE state = ?", (state,),
        ).fetchone()[0]) for state in sorted(_notification_states())}
        deliveries_by_state = {state: int(db.execute(
            "SELECT COUNT(*) FROM deliveries WHERE state = ?", (state,),
        ).fetchone()[0]) for state in sorted(_delivery_states())}
        counts_rows["tasks_by_state"] = tasks_by_state
        counts_rows["notifications_by_state"] = notifications_by_state
        counts_rows["deliveries_by_state"] = deliveries_by_state
        now = int(view._clock())
        active_claims = [
            {
                "task_id": row["id"], "batch": row["batch"], "worker": row["worker"],
                "revision": row["revision"], "lease_until": row["lease_until"],
            }
            for row in db.execute(
                "SELECT id, batch, worker, revision, lease_until FROM tasks "
                "WHERE state = 'claimed' AND lease_until IS NOT NULL AND lease_until > ? ORDER BY rowid",
                (now,),
            )
        ]
        uncertain = []
        for row in db.execute("SELECT * FROM notifications ORDER BY rowid"):
            attempt_states = [
                attempt["state"] for attempt in db.execute(
                    "SELECT state FROM deliveries WHERE notification = ? ORDER BY sequence", (row["id"],),
                )
            ]
            if row["state"] in ("sending", "uncertain") or any(
                state in ("sending", "uncertain") for state in attempt_states
            ):
                uncertain.append({
                    "notification_id": row["id"], "batch": row["batch"], "worker": row["worker"],
                    "kind": row["kind"], "channel": row["channel"], "state": row["state"],
                    "attempt_states": attempt_states,
                })
        return {
            "storage_version": STORAGE_VERSION,
            "counts": counts_rows,
            "active_claims": active_claims,
            "uncertain_deliveries": uncertain,
            "pending_notifications": int(db.execute(
                "SELECT COUNT(*) FROM notifications WHERE state = 'pending'",
            ).fetchone()[0]),
        }
    except ValueError:
        raise
    except Exception:
        raise ValueError("Standalone database inspection failed.") from None
    finally:
        db.close()


def _notification_states():
    from . import _notifications
    return _notifications._NOTIFICATION_STATES


def _delivery_states():
    from . import _notifications
    return _notifications._DELIVERY_STATES

def open_hub(
    database: str, *, key_source: Any = None,
    completed_retention: Any = DEFAULT_COMPLETED_RETENTION,
    clock: Any = None,
) -> _Store:
    """Open or initialize an authenticated Hub store with a separately held key."""
    return _Store(
        database, mode=StoreMode.HUB, key_source=key_source,
        completed_retention=completed_retention, clock=clock,
    )
