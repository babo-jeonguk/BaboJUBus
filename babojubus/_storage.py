import os
import sqlite3
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path


SCHEMA = """
CREATE TABLE IF NOT EXISTS batches (
    id TEXT PRIMARY KEY, submission_hash TEXT NOT NULL, created_at INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS tasks (
    id TEXT PRIMARY KEY, batch TEXT NOT NULL REFERENCES batches(id), worker TEXT NOT NULL,
    payload TEXT NOT NULL, state TEXT NOT NULL DEFAULT 'queued', revision INTEGER NOT NULL DEFAULT 1,
    claim_token TEXT, claimed_at INTEGER, lease_until INTEGER, progress TEXT, result TEXT
);
CREATE INDEX IF NOT EXISTS worker_queue ON tasks(worker, state, batch);
CREATE TABLE IF NOT EXISTS changes (
    request_id TEXT PRIMARY KEY, task TEXT NOT NULL REFERENCES tasks(id), operation TEXT NOT NULL,
    value TEXT NOT NULL, revision INTEGER NOT NULL, created_at INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS notifications (
    id TEXT PRIMARY KEY, event TEXT NOT NULL, batch TEXT NOT NULL REFERENCES batches(id),
    worker TEXT NOT NULL, kind TEXT NOT NULL, channel TEXT NOT NULL, task TEXT REFERENCES tasks(id),
    state TEXT NOT NULL DEFAULT 'pending', detail TEXT, updated_at INTEGER NOT NULL,
    UNIQUE(event, worker)
);
CREATE TABLE IF NOT EXISTS deliveries (
    notification TEXT NOT NULL REFERENCES notifications(id), sequence INTEGER NOT NULL,
    transport TEXT NOT NULL, state TEXT NOT NULL, detail TEXT, updated_at INTEGER NOT NULL,
    PRIMARY KEY(notification, sequence)
);
CREATE TABLE IF NOT EXISTS event_subscriptions (
    id TEXT PRIMARY KEY, worker TEXT NOT NULL, url TEXT NOT NULL, secret BLOB NOT NULL,
    verified_at INTEGER NOT NULL, expires_at INTEGER NOT NULL,
    previous_secret BLOB, rotate_until INTEGER
);
CREATE INDEX IF NOT EXISTS event_subscriptions_worker ON event_subscriptions(worker, expires_at);
CREATE TABLE IF NOT EXISTS event_verifications (
    ticket TEXT PRIMARY KEY, worker TEXT NOT NULL,
    subscription_id TEXT NOT NULL, created_at INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS event_verifications_owner ON event_verifications(worker, subscription_id);
CREATE INDEX IF NOT EXISTS event_verifications_age ON event_verifications(created_at);
"""


class _Store:
    def __init__(self, database: str):
        self._database = database
        Path(database).parent.mkdir(parents=True, exist_ok=True, mode=0o700)
        os.close(os.open(database, os.O_CREAT | os.O_WRONLY, 0o600))
        db = self._connect()
        try:
            db.executescript(SCHEMA)
        finally:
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
