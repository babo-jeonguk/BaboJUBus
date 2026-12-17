import os
import sqlite3
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path


STORAGE_VERSION = 2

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

# Non-primary unique constraint/index signatures.
EXPECTED_UNIQUE = {
    "notifications": frozenset({("event", "worker")}),
}
for _table in EXPECTED_TABLES:
    EXPECTED_UNIQUE.setdefault(_table, frozenset())

# Explicit named indexes: name -> (table, ordered columns).
EXPECTED_INDEXES = {
    "worker_queue": ("tasks", ("worker", "state", "batch")),
    "event_subscriptions_worker": ("event_subscriptions", ("worker", "expires_at")),
    "event_verifications_owner": ("event_verifications", ("worker", "subscription_id")),
    "event_verifications_age": ("event_verifications", ("created_at",)),
}

# Foreign keys: table -> frozenset((from_column, referenced_table, to_column)).
EXPECTED_FOREIGN_KEYS = {
    "batches": frozenset(),
    "changes": frozenset({("task", "tasks", "id")}),
    "deliveries": frozenset({("notification", "notifications", "id")}),
    "event_subscriptions": frozenset(),
    "event_verifications": frozenset(),
    "notifications": frozenset({("batch", "batches", "id"), ("task", "tasks", "id")}),
    "tasks": frozenset({("batch", "batches", "id")}),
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


class _Store:
    def __init__(self, database: str):
        self._database = database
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

    @property
    def database(self) -> str:
        return self._database

    def _connect(self) -> sqlite3.Connection:
        db = sqlite3.connect(self._database, timeout=5)
        db.row_factory = sqlite3.Row
        try:
            db.execute("PRAGMA foreign_keys = ON")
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

    def _validate_v2_schema(self, db: sqlite3.Connection, objects: list[tuple[str, str, str]]) -> None:
        expected_objects = {
            ("table", table, table) for table in EXPECTED_TABLES
        } | {
            ("index", name, table) for name, (table, _columns) in EXPECTED_INDEXES.items()
        }
        actual_objects = {
            (kind, name, table)
            for kind, name, table in objects
            if not _is_internal_schema_name(name)
        }
        if actual_objects != expected_objects:
            raise ValueError(
                "Unrecognized v2 queue database schema; refusing to use the existing database. "
                "Start v2 on a fresh database path.",
            )
        for table in sorted(EXPECTED_TABLES):
            columns = tuple(
                (
                    row["name"],
                    str(row["type"]).upper(),
                    int(row["notnull"]),
                    _normalize_default(row["dflt_value"]),
                    int(row["pk"]),
                )
                for row in db.execute(f'PRAGMA table_info("{table}")')
            )
            if columns != EXPECTED_COLUMNS[table]:
                raise ValueError(
                    f"Unrecognized v2 queue database schema for table {table}; refusing to use the existing database. "
                    "Start v2 on a fresh database path.",
                )
            # Order primary-key columns by their declared pk sequence, matching index_info order.
            ordered_pk = tuple(
                sorted(
                    ((row["pk"], row["name"]) for row in db.execute(f'PRAGMA table_info("{table}")') if row["pk"]),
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
            expected_unique = list(EXPECTED_UNIQUE[table])
            if pk_columns:
                expected_unique.append(pk_columns)
            if sorted(unique_constraints) != sorted(expected_unique):
                raise ValueError(
                    f"Unrecognized v2 queue database schema for table {table}; "
                    "required uniqueness constraints are missing or changed. "
                    "Start v2 on a fresh database path.",
                )
            foreign_keys = {
                (row["from"], row["table"], row["to"])
                for row in db.execute(f'PRAGMA foreign_key_list("{table}")')
            }
            if foreign_keys != EXPECTED_FOREIGN_KEYS[table]:
                raise ValueError(
                    f"Unrecognized v2 queue database schema for table {table}; "
                    "required foreign keys are missing or changed. "
                    "Start v2 on a fresh database path.",
                )
        for name, (table, expected_columns) in EXPECTED_INDEXES.items():
            rows = list(db.execute(f'PRAGMA index_list("{table}")'))
            match = next((row for row in rows if row["name"] == name), None)
            if match is None or match["unique"] != 0 or match["origin"] != "c" or match["partial"] != 0:
                raise ValueError(
                    f"Unrecognized v2 queue database schema; required index {name} is missing or incompatible. "
                    "Start v2 on a fresh database path.",
                )
            columns = tuple(
                row["name"] for row in db.execute(f'PRAGMA index_info("{name}")')
            )
            if columns != expected_columns:
                raise ValueError(
                    f"Unrecognized v2 queue database schema; required index {name} is missing or incompatible. "
                    "Start v2 on a fresh database path.",
                )

    def _initialize(self, db: sqlite3.Connection) -> None:
        # Acquire the write lock before classifying the database so two writers cannot race
        # between emptiness check and initialization.
        db.execute("BEGIN IMMEDIATE")
        try:
            version = db.execute("PRAGMA user_version").fetchone()[0]
            objects = self._schema_objects(db)
            if version == 0 and not objects:
                for statement in SCHEMA_STATEMENTS:
                    db.execute(statement)
                db.execute(f"PRAGMA user_version = {STORAGE_VERSION}")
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
