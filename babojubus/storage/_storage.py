import hmac
import os
import secrets
import sqlite3
import stat
import time
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass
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
    keyed_tag,
    load_hub_key,
    prune_completed_in as _prune_completed_in,
    validate_retention,
)
from ._incident_audit import start_review_epoch_in, validate_review_image_in
from ..core._retention_policy import DEFAULT_COMPLETED_RETENTION
from ..core.errors import BridgeError


class StoreMode(str, Enum):
    STANDALONE = "standalone"
    HUB = "hub"


STANDALONE_V2_STORAGE_VERSION = 2
STORAGE_VERSION = 3
# "BJB2" application sentinel written to standalone databases. SQLite's default zero
# (untagged) is accepted for fresh initialization and for upgrading an exact v2 schema;
# any other foreign application_id is refused before writes.
STORAGE_APPLICATION_ID = 0x424A4232
# "BJBH" application sentinel for the explicit Hub format. Hub keeps the v2
# relational shape plus dedicated protection, retention and ownership tables, and is
# never opened implicitly by standalone code or vice versa.
HUB_V2_STORAGE_VERSION = 2
HUB_V3_STORAGE_VERSION = 3
HUB_V4_STORAGE_VERSION = 4
HUB_STORAGE_VERSION = 5
HUB_STORAGE_APPLICATION_ID = 0x424A4248

V2_SCHEMA_STATEMENTS = (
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

HUB_V2_SCHEMA_STATEMENTS = (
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
HUB_V3_SCHEMA_STATEMENTS = HUB_V2_SCHEMA_STATEMENTS + HUB_NODE_SCHEMA_STATEMENTS
# Sparse set of denied Worker IDs. A missing row means only "not suspended".
HUB_WORKER_SUSPENSIONS_STATEMENT = """CREATE TABLE IF NOT EXISTS hub_worker_suspensions (
    worker TEXT NOT NULL PRIMARY KEY
)"""
HUB_V4_SCHEMA_STATEMENTS = HUB_V3_SCHEMA_STATEMENTS + (HUB_WORKER_SUSPENSIONS_STATEMENT,)
# Review metadata. Fresh and upgraded databases both alter the same older tasks table.
TASK_REVIEW_COLUMNS = (
    "unknown_by INTEGER",
    """review_generation INTEGER NOT NULL DEFAULT 0
      CHECK(typeof(review_generation)='integer' AND review_generation BETWEEN 0 AND 9007199254740991)""",
)
TASK_ADDED_COLUMNS = ("terminal_at INTEGER", *TASK_REVIEW_COLUMNS)
REVIEW_SCHEMA_STATEMENTS = (
    "CREATE INDEX IF NOT EXISTS incident_result_time ON tasks(worker,terminal_at,id)",
    "CREATE INDEX IF NOT EXISTS incident_unknown ON tasks(worker,unknown_by)",
    """CREATE TABLE IF NOT EXISTS review_epoch (
      singleton TEXT NOT NULL PRIMARY KEY CHECK(singleton='1'),
      epoch TEXT NOT NULL CHECK(length(epoch)=32),
      started_at INTEGER NOT NULL CHECK(typeof(started_at)='integer' AND started_at>=0),
      restored_from INTEGER CHECK(restored_from IS NULL OR
        (typeof(restored_from)='integer' AND restored_from>=-1))
    )""",
)
HUB_REVIEW_SCHEMA_STATEMENTS = REVIEW_SCHEMA_STATEMENTS + (
    """CREATE TABLE IF NOT EXISTS hub_incident_events (
      seq INTEGER PRIMARY KEY AUTOINCREMENT,
      at INTEGER NOT NULL CHECK(typeof(at)='integer' AND at>=0),
      kind TEXT NOT NULL CHECK(kind IN ('claim_granted','subscription_added',
        'subscription_renewed','subscription_rotated','subscription_removed',
        'worker_suspended','worker_resumed')),
      worker TEXT NOT NULL,
      subject TEXT,
      expires_at INTEGER,
      CHECK ((kind IN ('worker_suspended','worker_resumed') AND subject IS NULL)
          OR (kind NOT IN ('worker_suspended','worker_resumed') AND subject IS NOT NULL)),
      CHECK ((kind IN ('subscription_added','subscription_renewed','subscription_rotated')
                AND typeof(expires_at)='integer' AND expires_at>at)
          OR (kind NOT IN ('subscription_added','subscription_renewed','subscription_rotated')
                AND expires_at IS NULL))
    )""",
    "CREATE INDEX IF NOT EXISTS incident_event_time ON hub_incident_events(at,seq)",
    """CREATE TABLE IF NOT EXISTS hub_incident_loss (
      singleton TEXT NOT NULL PRIMARY KEY CHECK(singleton='1'),
      lost_through INTEGER CHECK(lost_through IS NULL OR
        (typeof(lost_through)='integer' AND lost_through>=0))
    )""",
)
# INTEGER PRIMARY KEY names the rowid, so SQLite creates no index for it.
ROWID_KEY_TABLES = frozenset({"hub_incident_events"})
V2_EXPECTED_TABLES = frozenset((
    "batches", "tasks", "changes", "notifications", "deliveries",
    "event_subscriptions", "event_verifications",
))

# Exact metadata reported by PRAGMA table_info: (name, type, notnull, default, pk).
V2_EXPECTED_COLUMNS = {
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
    **V2_EXPECTED_COLUMNS,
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
HUB_V2_EXPECTED_TABLES = V2_EXPECTED_TABLES | {
    "dispatcher_batches", "hub_format", "hub_tombstones",
}
HUB_V3_EXPECTED_COLUMNS = {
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
HUB_V3_EXPECTED_TABLES = HUB_V2_EXPECTED_TABLES | {
    "hub_nodes", "hub_node_credentials", "hub_node_invites",
}
HUB_V4_EXPECTED_COLUMNS = {
    **HUB_V3_EXPECTED_COLUMNS,
    "hub_worker_suspensions": (("worker", "TEXT", 1, None, 1),),
}
HUB_V4_EXPECTED_TABLES = HUB_V3_EXPECTED_TABLES | {"hub_worker_suspensions"}

# Non-primary unique constraint/index signatures.
V2_EXPECTED_UNIQUE = {
    "notifications": frozenset({("event", "worker")}),
}
for _table in V2_EXPECTED_TABLES:
    V2_EXPECTED_UNIQUE.setdefault(_table, frozenset())
HUB_V2_EXPECTED_UNIQUE = {
    **{table: V2_EXPECTED_UNIQUE.get(table, frozenset()) for table in HUB_V2_EXPECTED_TABLES},
    "dispatcher_batches": frozenset({("ref",)}),
}
HUB_V3_EXPECTED_UNIQUE = {
    **HUB_V2_EXPECTED_UNIQUE,
    "hub_nodes": frozenset(),
    "hub_node_credentials": frozenset({("verifier",)}),
    "hub_node_invites": frozenset(),
}
HUB_V4_EXPECTED_UNIQUE = {**HUB_V3_EXPECTED_UNIQUE, "hub_worker_suspensions": frozenset()}

# Explicit named indexes: name -> (table, ordered columns).
V2_EXPECTED_INDEXES = {
    "worker_queue": ("tasks", ("worker", "state", "batch")),
    "event_subscriptions_worker": ("event_subscriptions", ("worker", "expires_at")),
    "event_verifications_owner": ("event_verifications", ("worker", "subscription_id")),
    "event_verifications_age": ("event_verifications", ("created_at",)),
}
HUB_V2_EXPECTED_INDEXES = {
    **V2_EXPECTED_INDEXES,
    "tasks_terminal": ("tasks", ("state", "terminal_at")),
}
HUB_V3_EXPECTED_INDEXES = HUB_V2_EXPECTED_INDEXES
HUB_V4_EXPECTED_INDEXES = HUB_V3_EXPECTED_INDEXES

# Foreign keys: table -> frozenset((from, table, to, on_update, on_delete, match)).
V2_EXPECTED_FOREIGN_KEYS = {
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
    **V2_EXPECTED_FOREIGN_KEYS,
    "dispatcher_batches": frozenset({("ref", "batches", "id", "NO ACTION", "NO ACTION", "NONE")}),
    "hub_format": frozenset(),
    "hub_tombstones": frozenset(),
}
HUB_V3_EXPECTED_FOREIGN_KEYS = {
    **HUB_V2_EXPECTED_FOREIGN_KEYS,
    "hub_nodes": frozenset(),
    "hub_node_credentials": frozenset({
        ("node_id", "hub_nodes", "id", "NO ACTION", "NO ACTION", "NONE"),
    }),
    "hub_node_invites": frozenset(),
}
HUB_V4_EXPECTED_FOREIGN_KEYS = {**HUB_V3_EXPECTED_FOREIGN_KEYS, "hub_worker_suspensions": frozenset()}


def _normalize_sql(sql: str) -> str:
    return " ".join(sql.split())


def _expected_schema_sql(statements: tuple[str, ...]) -> dict[tuple[str, str], str]:
    expected: dict[tuple[str, str], str] = {}
    for statement in statements:
        tokens = statement.split()
        kind = tokens[1].lower()
        name = tokens[5]
        canonical = statement.replace(" IF NOT EXISTS ", " ", 1)
        expected[(kind, name)] = _normalize_sql(canonical)
    return expected


def _with_added_columns(expected: dict[tuple[str, str], str], added: tuple[str, ...]) -> dict[tuple[str, str], str]:
    """Splice columns into the tasks table the way SQLite's ALTER TABLE rewrites its stored text."""
    tasks = expected["table", "tasks"]
    return {**expected, ("table", "tasks"): _normalize_sql(f"{tasks[:-1]}, {', '.join(added)})")}


@dataclass(frozen=True)
class _Schema:
    """Exact objects, column metadata, constraints and stored SQL of one database format."""

    label: str
    tables: frozenset[str]
    columns: dict[str, tuple]
    unique: dict[str, frozenset]
    indexes: dict[str, tuple[str, tuple[str, ...]]]
    foreign_keys: dict[str, frozenset]
    sql: dict[tuple[str, str], str]

    def reviewed(
        self, added_columns: tuple[str, ...], statements: tuple[str, ...], tables: dict[str, tuple],
        indexes: dict[str, tuple[str, tuple[str, ...]]],
    ) -> "_Schema":
        """Extend an older format with review metadata; none of its tables add constraints or references."""
        metadata = {
            "terminal_at INTEGER": ("terminal_at", "INTEGER", 0, None, 0),
            TASK_REVIEW_COLUMNS[0]: ("unknown_by", "INTEGER", 0, None, 0),
            TASK_REVIEW_COLUMNS[1]: ("review_generation", "INTEGER", 1, "0", 0),
        }
        return _Schema(
            label=self.label,
            tables=self.tables | set(tables),
            columns={
                **self.columns, **tables,
                "tasks": (*self.columns["tasks"], *(metadata[column] for column in added_columns)),
            },
            unique={**self.unique, **dict.fromkeys(tables, frozenset())},
            indexes={**self.indexes, **indexes},
            foreign_keys={**self.foreign_keys, **dict.fromkeys(tables, frozenset())},
            sql={**_with_added_columns(self.sql, added_columns), **_expected_schema_sql(statements)},
        )


_REVIEW_TABLES = {
    "review_epoch": (
        ("singleton", "TEXT", 1, None, 1),
        ("epoch", "TEXT", 1, None, 0),
        ("started_at", "INTEGER", 1, None, 0),
        ("restored_from", "INTEGER", 0, None, 0),
    ),
}
_HUB_REVIEW_TABLES = {
    **_REVIEW_TABLES,
    "hub_incident_events": (
        ("seq", "INTEGER", 0, None, 1),
        ("at", "INTEGER", 1, None, 0),
        ("kind", "TEXT", 1, None, 0),
        ("worker", "TEXT", 1, None, 0),
        ("subject", "TEXT", 0, None, 0),
        ("expires_at", "INTEGER", 0, None, 0),
    ),
    "hub_incident_loss": (
        ("singleton", "TEXT", 1, None, 1),
        ("lost_through", "INTEGER", 0, None, 0),
    ),
}
_REVIEW_INDEXES = {
    "incident_result_time": ("tasks", ("worker", "terminal_at", "id")),
    "incident_unknown": ("tasks", ("worker", "unknown_by")),
}
_HUB_REVIEW_INDEXES = {**_REVIEW_INDEXES, "incident_event_time": ("hub_incident_events", ("at", "seq"))}

_V2_SCHEMA = _Schema(
    "v2 queue", V2_EXPECTED_TABLES, V2_EXPECTED_COLUMNS, V2_EXPECTED_UNIQUE, V2_EXPECTED_INDEXES,
    V2_EXPECTED_FOREIGN_KEYS, _expected_schema_sql(V2_SCHEMA_STATEMENTS),
)
_HUB_V4_SCHEMA = _Schema(
    "Hub queue", HUB_V4_EXPECTED_TABLES, HUB_V4_EXPECTED_COLUMNS, HUB_V4_EXPECTED_UNIQUE,
    HUB_V4_EXPECTED_INDEXES, HUB_V4_EXPECTED_FOREIGN_KEYS, _expected_schema_sql(HUB_V4_SCHEMA_STATEMENTS),
)
_SCHEMAS = {
    (StoreMode.STANDALONE, STANDALONE_V2_STORAGE_VERSION): _V2_SCHEMA,
    (StoreMode.STANDALONE, STORAGE_VERSION): _V2_SCHEMA.reviewed(
        TASK_ADDED_COLUMNS, REVIEW_SCHEMA_STATEMENTS, _REVIEW_TABLES, _REVIEW_INDEXES,
    ),
    (StoreMode.HUB, HUB_V2_STORAGE_VERSION): _Schema(
        "Hub queue", HUB_V2_EXPECTED_TABLES, HUB_V2_EXPECTED_COLUMNS, HUB_V2_EXPECTED_UNIQUE,
        HUB_V2_EXPECTED_INDEXES, HUB_V2_EXPECTED_FOREIGN_KEYS, _expected_schema_sql(HUB_V2_SCHEMA_STATEMENTS),
    ),
    (StoreMode.HUB, HUB_V3_STORAGE_VERSION): _Schema(
        "Hub queue", HUB_V3_EXPECTED_TABLES, HUB_V3_EXPECTED_COLUMNS, HUB_V3_EXPECTED_UNIQUE,
        HUB_V3_EXPECTED_INDEXES, HUB_V3_EXPECTED_FOREIGN_KEYS, _expected_schema_sql(HUB_V3_SCHEMA_STATEMENTS),
    ),
    (StoreMode.HUB, HUB_V4_STORAGE_VERSION): _HUB_V4_SCHEMA,
    (StoreMode.HUB, HUB_STORAGE_VERSION): _HUB_V4_SCHEMA.reviewed(
        TASK_REVIEW_COLUMNS, HUB_REVIEW_SCHEMA_STATEMENTS, _HUB_REVIEW_TABLES, _HUB_REVIEW_INDEXES,
    ),
}


def _normalize_default(value):
    if value is None:
        return None
    text = str(value).strip()
    if len(text) >= 2 and text[0] == text[-1] and text[0] in ("'", '"'):
        return text[1:-1]
    return text


def _is_internal_schema_name(name: str) -> bool:
    return name.startswith("sqlite_")


def _upgrade_review_schema_in(db: sqlite3.Connection, *, hub: bool, now: int, legacy: bool) -> None:
    """Add review metadata to an older set of tables in the caller's transaction.

    Older terminal records carry no trustworthy submission time, including the times an operator may
    have supplied when importing them. Their bound is this second, which is late but never wrong.
    """
    for column in TASK_REVIEW_COLUMNS if hub else TASK_ADDED_COLUMNS:
        db.execute(f"ALTER TABLE tasks ADD COLUMN {column}")
    for statement in HUB_REVIEW_SCHEMA_STATEMENTS if hub else REVIEW_SCHEMA_STATEMENTS:
        db.execute(statement)
    start_review_epoch_in(db, now)
    if hub:
        db.execute("INSERT INTO hub_incident_loss(singleton, lost_through) VALUES ('1', NULL)")
    if legacy:
        db.execute(
            """UPDATE tasks SET unknown_by = ?
               WHERE state IN ('completed', 'blocked', 'unverified', 'expired')""",
            (now,),
        )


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
        self._configure(
            database, mode, key_source=key_source, completed_retention=completed_retention, clock=clock,
        )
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

    def _configure(
        self, database: str, mode: StoreMode, *, key_source: Any, completed_retention: Any,
        clock: Any, store_id: str | None = None,
    ) -> None:
        """Set every field from the arguments alone, without touching the database path."""
        self._mode = mode
        self._database = database
        self._clock = time.time if clock is None else clock
        self._hub_keys = None
        self._store_id = None
        self._completed_retention: int | None = None
        if self.is_hub:
            self._completed_retention = validate_retention(completed_retention)
            if key_source is None:
                raise HubStorageError("Hub encryption key is missing.")
            self._hub_keys = derive_keys(load_hub_key(key_source))
            self._store_id = store_id

    @classmethod
    def for_existing_image(
        cls, database: str | os.PathLike[str], *, mode: StoreMode, key_source: Any = None,
        store_id: str | None = None, completed_retention: Any = DEFAULT_COMPLETED_RETENTION,
        clock: Any = time.time,
    ) -> "_Store":
        """Describe a maintenance image without creating, initializing, upgrading or pruning it.

        This does not make the store read-only: maintenance also writes to its own staged copy
        through it. How the caller opens the image decides that. A store_id given here is
        trusted until verify_hub_image confirms it.
        """
        store = cls.__new__(cls)
        store._configure(
            os.fspath(database), mode, key_source=key_source, store_id=store_id,
            completed_retention=completed_retention, clock=clock,
        )
        return store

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

    def _validate_schema(self, db: sqlite3.Connection, *, version: int) -> None:
        schema = _SCHEMAS[self._mode, version]
        label = schema.label
        expected_objects = {
            ("table", table, table) for table in schema.tables
        } | {
            ("index", name, table) for name, (table, _columns) in schema.indexes.items()
        }
        actual_objects = {
            (kind, name, table)
            for kind, name, table in self._schema_objects(db)
            if not _is_internal_schema_name(name)
        }
        if actual_objects != expected_objects:
            raise ValueError(
                f"Unrecognized {label} database schema; refusing to use the existing database. "
                f"Start {label} on a fresh database path.",
            )
        for table in sorted(schema.tables):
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
            if columns != schema.columns[table]:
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
            expected_unique_for_table = list(schema.unique[table])
            if pk_columns and table not in ROWID_KEY_TABLES:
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
            if foreign_keys != schema.foreign_keys[table]:
                raise ValueError(
                    f"Unrecognized {label} database schema for table {table}; "
                    "required foreign keys or actions are missing or changed. "
                    f"Start {label} on a fresh database path.",
                )
        for name, (table, expected_index_columns) in schema.indexes.items():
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
        for key, expected_sql in schema.sql.items():
            actual_sql = schema_rows.get(key)
            if actual_sql is None or _normalize_sql(actual_sql) != expected_sql:
                raise ValueError(
                    f"Unrecognized {label} database schema; canonical DDL for {key[0]} {key[1]} is missing or changed. "
                    f"Start {label} on a fresh database path.",
                )

    def verify_hub_image(self, db: sqlite3.Connection, *, expected_store_id: str | None) -> None:
        """Check the schema, format MAC, identity and every sealed record on an open connection."""
        self._validate_schema(db, version=HUB_STORAGE_VERSION)
        store_id = self._authenticate_hub_format(db)
        if expected_store_id is not None:
            if not isinstance(expected_store_id, str) or not store_id or not hmac.compare_digest(
                store_id, expected_store_id,
            ):
                raise HubStorageError("Hub identity does not match the expected Hub ID.")
        authenticate_records(self, db, version=HUB_STORAGE_VERSION)
        validate_review_image_in(db, hub=True)

    def verify_standalone_schema(self, db: sqlite3.Connection, *, version: int) -> None:
        self._validate_schema(db, version=version)

    def _authenticate_hub_format(self, db: sqlite3.Connection) -> str:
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
            for statement in HUB_V4_SCHEMA_STATEMENTS:
                db.execute(statement)
            _upgrade_review_schema_in(db, hub=True, now=int(self._clock()), legacy=False)
            self._validate_schema(db, version=HUB_STORAGE_VERSION)
            validate_review_image_in(db, hub=True)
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
        foreign = ValueError(
            f"Foreign queue database application ID {application_id}; refusing to use the existing database. "
            "Start Hub on a fresh BaboJUBus database path.",
        )
        if application_id not in (0, HUB_STORAGE_APPLICATION_ID):
            raise foreign
        table_names = {table for kind, _name, table in objects if kind == "table"}
        if (
            table_names >= (V2_EXPECTED_TABLES | {"dispatcher_batches"})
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
        # Zero belongs only to the empty database initialized above.
        if application_id != HUB_STORAGE_APPLICATION_ID:
            raise foreign
        if version in (HUB_V2_STORAGE_VERSION, HUB_V3_STORAGE_VERSION, HUB_V4_STORAGE_VERSION):
            self._validate_schema(db, version=version)
            self._authenticate_hub_format(db)
            authenticate_records(self, db, version=version)
            if version == HUB_V2_STORAGE_VERSION:
                for statement in HUB_NODE_SCHEMA_STATEMENTS:
                    db.execute(statement)
            if version != HUB_V4_STORAGE_VERSION:
                db.execute(HUB_WORKER_SUSPENSIONS_STATEMENT)
            _upgrade_review_schema_in(db, hub=True, now=int(self._clock()), legacy=True)
            self._validate_schema(db, version=HUB_STORAGE_VERSION)
            validate_review_image_in(db, hub=True)
            db.execute(f"PRAGMA user_version = {HUB_STORAGE_VERSION}")
            db.commit()
            return
        if version != HUB_STORAGE_VERSION:
            raise ValueError(
                f"Unsupported queue database version {version}; v2 requires a fresh database path.",
            )
        self._validate_schema(db, version=HUB_STORAGE_VERSION)
        self._authenticate_hub_format(db)
        authenticate_records(self, db, version=HUB_STORAGE_VERSION)
        validate_review_image_in(db, hub=True)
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
                for statement in V2_SCHEMA_STATEMENTS:
                    db.execute(statement)
                _upgrade_review_schema_in(db, hub=False, now=int(self._clock()), legacy=False)
                self._validate_schema(db, version=STORAGE_VERSION)
                validate_review_image_in(db, hub=False)
                db.execute(f"PRAGMA user_version = {STORAGE_VERSION}")
                db.execute(f"PRAGMA application_id = {STORAGE_APPLICATION_ID}")
                db.commit()
                return
            if version == STANDALONE_V2_STORAGE_VERSION:
                self._validate_schema(db, version=version)
                _upgrade_review_schema_in(db, hub=False, now=int(self._clock()), legacy=True)
                self._validate_schema(db, version=STORAGE_VERSION)
                validate_review_image_in(db, hub=False)
                db.execute(f"PRAGMA user_version = {STORAGE_VERSION}")
                db.execute(f"PRAGMA application_id = {STORAGE_APPLICATION_ID}")
                db.commit()
                return
            if version == STORAGE_VERSION:
                if application_id != STORAGE_APPLICATION_ID:
                    raise ValueError(
                        f"Foreign queue database application ID {application_id}; refusing to use the existing "
                        "database. Start v2 on a fresh BaboJUBus database path.",
                    )
                self._validate_schema(db, version=version)
                validate_review_image_in(db, hub=False)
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


def _require_existing_files(path: str) -> None:
    invalid = BridgeError("HUB_DATABASE_INVALID", "Hub database files are unsuitable.")
    for suffix in ("", "-wal", "-shm", "-journal"):
        try:
            info = os.lstat(path + suffix)
        except FileNotFoundError:
            if not suffix:
                raise BridgeError("HUB_DATABASE_MISSING", "Hub database is missing.") from None
            continue
        except OSError:
            raise invalid from None
        # SQLite finds the journals by path, so an alias of a live database would miss its WAL.
        if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1:
            raise invalid


@contextmanager
def existing_hub_transaction(
    database: str, *, key_source: Any, read_only: bool,
) -> Iterator[sqlite3.Connection]:
    """Join the operator to an existing current Hub database, whether or not its service is running.

    Unlike opening a store, this never creates, upgrades or prunes the database. It checks the
    format and key once instead of authenticating every sealed record.
    """
    path = os.path.abspath(database)
    _require_existing_files(path)
    db = None
    try:
        try:
            view = _Store.for_existing_image(path, mode=StoreMode.HUB, key_source=key_source)
            uri = "file:" + quote(path, safe="/") + ("?mode=ro" if read_only else "?mode=rw")
            db = sqlite3.connect(uri, uri=True, timeout=5)
            db.row_factory = sqlite3.Row
            db.execute("PRAGMA foreign_keys = ON")
            db.execute("PRAGMA temp_store = MEMORY")
            if read_only:
                db.execute("PRAGMA query_only = ON")
            db.execute("BEGIN" if read_only else "BEGIN IMMEDIATE")
            application_id = db.execute("PRAGMA application_id").fetchone()[0]
            version = db.execute("PRAGMA user_version").fetchone()[0]
            if application_id != HUB_STORAGE_APPLICATION_ID:
                raise ValueError("Expected a Hub database.")
            if version in (HUB_V2_STORAGE_VERSION, HUB_V3_STORAGE_VERSION, HUB_V4_STORAGE_VERSION):
                raise BridgeError(
                    "HUB_SCHEMA_UPGRADE_REQUIRED",
                    "Hub database uses an older format. Upgrade the stopped Hub service first.",
                )
            if version != HUB_STORAGE_VERSION:
                raise ValueError("Unsupported Hub database version.")
            view._validate_schema(db, version=HUB_STORAGE_VERSION)
            view._authenticate_hub_format(db)
        except (BridgeError, sqlite3.OperationalError):
            raise
        except (ValueError, sqlite3.DatabaseError):
            raise BridgeError(
                "HUB_DATABASE_INVALID", "Hub database is incompatible, damaged or does not match its key.",
            ) from None
        with db:
            yield db
    finally:
        if db is not None:
            db.close()
