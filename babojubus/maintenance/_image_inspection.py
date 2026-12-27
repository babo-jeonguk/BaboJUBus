"""Inspect a stopped database image read-only and report a redacted inventory.

The online store never depends on this module. Checks run in a fixed order: SQLite
integrity, format version, then keys, schema and sealed records, then domain invariants.
"""

import json
import os
import sqlite3
import stat
import time
from typing import Any, get_args
from urllib.parse import quote

from ..core._delivery import CHANNELS, NOTICE_KINDS, TRANSPORTS, is_stored_detail
from ..storage._hub_storage import FORMAT_VERSION, HubStorageError, RESULT_STATES_SQL
from ..core._retention_policy import DEFAULT_COMPLETED_RETENTION, answer_due_through
from ..storage._incident_audit import audit_due_count_in, validate_review_image_in
from ..storage._notice_settlement import UNRESOLVED_TRANSPORT_STATES
from ..storage._storage import (
    HUB_STORAGE_APPLICATION_ID,
    HUB_STORAGE_VERSION,
    STANDALONE_V2_STORAGE_VERSION,
    STORAGE_APPLICATION_ID,
    STORAGE_VERSION,
    StoreMode,
    _Store,
)
from ..storage._worker_access import suspended_ids_in
from ..core._task_outcome import RESULT_STATES, Result, TASK_STATES, TerminalOutcome
from ..core._wire_rules import DELIVERY_STATES, NOTIFICATION_STATES
from ..core.config import identifier
from ..core.task_snapshot import parse_task_json


def open_sqlite_readonly(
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


# Suspension settles all of this in one commit, so none of it can accompany a suspended Worker.
_SUSPENDED_WORKER_AUTHORITY = (
    "SELECT worker FROM tasks WHERE state = 'claimed' OR claim_token IS NOT NULL",
    "SELECT worker FROM event_subscriptions",
    "SELECT worker FROM event_verifications",
    "SELECT worker FROM notifications WHERE state IN ('pending', 'sending')",
    """SELECT worker FROM notifications WHERE id IN (
           SELECT notification FROM deliveries WHERE state = 'sending')""",
)


def _validate_suspended_workers(db: sqlite3.Connection) -> list[str]:
    try:
        suspended = {identifier(worker) for worker in suspended_ids_in(db)}
    except (TypeError, ValueError):
        raise ValueError("Hub Worker suspension record is invalid.") from None
    if suspended and any(
        row["worker"] in suspended for query in _SUSPENDED_WORKER_AUTHORITY for row in db.execute(query)
    ):
        raise ValueError("Hub Worker suspension record is inconsistent.")
    return sorted(suspended)


def _review_counts(db: sqlite3.Connection) -> dict[str, int]:
    flagged, unknown = db.execute(
        "SELECT COALESCE(SUM(review_generation % 2), 0), COUNT(unknown_by) FROM tasks",
    ).fetchone()
    return {"review_flagged": flagged, "submission_time_unknown": unknown}


def _validate_hub_invariants(view: _Store, db: sqlite3.Connection) -> dict[str, Any]:
    """Validate Hub relational/state invariants and return redacted inventories."""
    accessor = view.accessor(db)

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
        if not isinstance(task_id, str) or not task_id or state not in TASK_STATES:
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
        if state in RESULT_STATES:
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
        if (state == "expired" or state in RESULT_STATES) != (row["terminal_at"] is not None):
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
            or kind not in NOTICE_KINDS or channel not in CHANNELS
            or state not in NOTIFICATION_STATES
            or not is_stored_detail(state, row["detail"])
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
            or row["transport"] not in TRANSPORTS
            or row["state"] not in DELIVERY_STATES
            or not is_stored_detail(row["state"], row["detail"])
        ):
            raise ValueError("Hub delivery record is invalid.")
        if isinstance(row["sequence"], bool) or not isinstance(row["sequence"], int) or row["sequence"] < 1:
            raise ValueError("Hub delivery record is invalid.")
        if isinstance(row["updated_at"], bool) or not isinstance(row["updated_at"], int):
            raise ValueError("Hub delivery record is invalid.")
        if row["state"] in UNRESOLVED_TRANSPORT_STATES:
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
    suspended_workers = _validate_suspended_workers(db)
    try:
        for row in db.execute("SELECT DISTINCT worker FROM hub_incident_events"):
            identifier(row["worker"])
    except (TypeError, ValueError):
        raise ValueError("Review history record is invalid.") from None

    now = int(view._clock())
    retention = view._completed_retention
    task_state_counts = {state: 0 for state in sorted(TASK_STATES)}
    for row in tasks.values():
        task_state_counts[row["state"]] += 1
    notice_state_counts = {state: 0 for state in sorted(NOTIFICATION_STATES)}
    for row in notices.values():
        notice_state_counts[row["state"]] += 1
    delivery_state_counts = {state: 0 for state in sorted(DELIVERY_STATES)}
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
        if row["state"] in UNRESOLVED_TRANSPORT_STATES or any(
            state in UNRESOLVED_TRANSPORT_STATES for state in attempt_states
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
    cutoff = answer_due_through(now, retention)
    if cutoff is not None:
        retention_due = [
            row["id"] for row in db.execute(
                f"SELECT id FROM tasks WHERE state IN ({RESULT_STATES_SQL}) "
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
        "hub_worker_suspensions": len(suspended_workers),
        **_review_counts(db),
        "incident_events": int(db.execute("SELECT COUNT(*) FROM hub_incident_events").fetchone()[0]),
        "incident_age_due": audit_due_count_in(db, now),
    }
    return {
        "hub_id": view.store_id,
        "format_version": FORMAT_VERSION,
        "storage_version": HUB_STORAGE_VERSION,
        "counts": counts,
        "nodes": nodes_inventory,
        "suspended_workers": suspended_workers,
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
    db = open_sqlite_readonly(path, immutable=immutable)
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
        view = _Store.for_existing_image(
            path, mode=StoreMode.HUB, key_source=key_source,
            completed_retention=completed_retention, clock=clock,
        )
        view.verify_hub_image(db, expected_store_id=expected_store_id)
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
    """Validate a standalone SQLite image read-only and return redacted counts."""
    path = os.fspath(database)
    db = open_sqlite_readonly(path, immutable=immutable)
    try:
        _check_integrity_and_keys(db, label="Standalone")
        version = db.execute("PRAGMA user_version").fetchone()[0]
        application_id = db.execute("PRAGMA application_id").fetchone()[0]
        if application_id == HUB_STORAGE_APPLICATION_ID:
            raise ValueError("Incompatible queue database: a Hub database cannot be migrated as standalone.")
        if application_id not in (0, STORAGE_APPLICATION_ID):
            raise ValueError("Incompatible queue database application ID.")
        if version not in (STANDALONE_V2_STORAGE_VERSION, STORAGE_VERSION):
            raise ValueError(
                "Unsupported standalone queue database version; migration requires storage version 2 or 3.",
            )
        reviewed = version == STORAGE_VERSION
        if reviewed and application_id == 0:
            raise ValueError("Incompatible queue database application ID.")
        view = _Store.for_existing_image(path, mode=StoreMode.STANDALONE, clock=clock)
        view.verify_standalone_schema(db, version=version)
        if reviewed:
            validate_review_image_in(db, hub=False)
        # Report order is part of the output; keep it explicit instead of iterating a set.
        task_states = ("queued", "claimed", *get_args(TerminalOutcome), "expired")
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
        ).fetchone()[0]) for state in sorted(NOTIFICATION_STATES)}
        deliveries_by_state = {state: int(db.execute(
            "SELECT COUNT(*) FROM deliveries WHERE state = ?", (state,),
        ).fetchone()[0]) for state in sorted(DELIVERY_STATES)}
        counts_rows["tasks_by_state"] = tasks_by_state
        counts_rows["notifications_by_state"] = notifications_by_state
        counts_rows["deliveries_by_state"] = deliveries_by_state
        if reviewed:
            counts_rows.update(_review_counts(db))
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
            if row["state"] in UNRESOLVED_TRANSPORT_STATES or any(
                state in UNRESOLVED_TRANSPORT_STATES for state in attempt_states
            ):
                uncertain.append({
                    "notification_id": row["id"], "batch": row["batch"], "worker": row["worker"],
                    "kind": row["kind"], "channel": row["channel"], "state": row["state"],
                    "attempt_states": attempt_states,
                })
        return {
            "storage_version": version,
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
