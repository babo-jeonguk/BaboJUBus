"""Offline standalone-to-Hub migration decisions and private staged-Hub import.

The caller owns input path checks, writer locks, backup/finalization, staged image
authentication, receipt signing and publication.  This module owns the ownership,
lifecycle, timestamp-policy, notification and mapping decisions made between an
authenticated standalone source and an authenticated private Hub copy.
"""

from __future__ import annotations

import hmac
import json
import secrets
import sqlite3
import uuid
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from pydantic import TypeAdapter

from ..core._batch_admission import MAX_BATCH_TASKS
from ..core._delivery import CHANNELS, NOTICE_KINDS, TRANSPORTS, is_stored_detail
from ..core._encoding import encoded
from ._image_inspection import open_sqlite_readonly
from ._maintenance_errors import MaintenanceError, _fail
from ..storage._incident_audit import record_history_loss_in
from ..storage._storage import STORAGE_VERSION, StoreMode, _Store
from ..storage._hub_storage import RESULT_STATES_SQL
from ..storage._worker_access import suspended_ids_in
from ..notify._subscriptions import EVENT as SUBSCRIPTION_EVENT, VERIFY_CACHE_SECONDS
from ..core._task_outcome import ACTIVE_TASK_STATES, Instruction, RESULT_STATES, Result
from ..notify._webhook import _callback_url
from ..core._wire_rules import DELIVERY_STATES, NOTIFICATION_STATES
from ..core.config import Config, identifier
from ..core.errors import BridgeRejection
from ..core.task_snapshot import parse_task_json, task_wire_payload


_instruction_adapter = TypeAdapter(Instruction)
# A standalone queue never expires work, so an expired source task is not importable.
_SOURCE_TASK_STATES = ACTIVE_TASK_STATES | RESULT_STATES


def _source_notification_event_plan(
    row: sqlite3.Row, *, changes_by_request: dict[str, sqlite3.Row],
) -> tuple[str, str | None, str]:
    """Return (event_namespace, request_id, task_id) after validating source event."""
    batch_id = row["batch"]
    event = row["event"]
    kind = row["kind"]
    if kind == "new":
        if event != f"batch:{batch_id}" or row["task"] is not None:
            raise _fail("MAINTENANCE_UNSUPPORTED", "A standalone notification event is unsupported.")
        return "batch", None, None  # type: ignore[return-value]
    if kind == "manual":
        if not isinstance(event, str) or not event.startswith("ring:") or row["task"] is not None:
            raise _fail("MAINTENANCE_UNSUPPORTED", "A standalone notification event is unsupported.")
        request_id = event[5:]
        try:
            identifier(request_id)
        except ValueError:
            raise _fail("MAINTENANCE_UNSUPPORTED", "A standalone notification event is unsupported.") from None
        return "ring", request_id, None  # type: ignore[return-value]
    if kind in ("update", "new_assignment", "revoked"):
        if not isinstance(event, str) or not event.startswith("change:") or row["task"] is None:
            raise _fail("MAINTENANCE_UNSUPPORTED", "A standalone notification event is unsupported.")
        request_id = event[7:]
        try:
            identifier(request_id)
        except ValueError:
            raise _fail("MAINTENANCE_UNSUPPORTED", "A standalone notification event is unsupported.") from None
        change = changes_by_request.get(request_id)
        if change is None or change["task"] != row["task"]:
            raise _fail("MAINTENANCE_UNSUPPORTED", "A standalone notification event is unsupported.")
        expected_operation = "instruction" if kind == "update" else "reassign"
        if change["operation"] != expected_operation:
            raise _fail("MAINTENANCE_UNSUPPORTED", "A standalone notification event is unsupported.")
        if kind == "new_assignment" and change["value"] != row["worker"]:
            raise _fail("MAINTENANCE_UNSUPPORTED", "A standalone reassignment notification is unsupported.")
        if kind == "revoked" and change["value"] == row["worker"]:
            raise _fail("MAINTENANCE_UNSUPPORTED", "A standalone reassignment notification is unsupported.")
        return "change", request_id, row["task"]  # type: ignore[return-value]
    raise _fail("MAINTENANCE_UNSUPPORTED", "A standalone notification kind is unsupported.")


def _read_source_rows(database: Path, now: int) -> dict[str, list[sqlite3.Row]]:
    connection = open_sqlite_readonly(database, immutable=False)
    try:
        tasks = "SELECT * FROM tasks ORDER BY rowid"
        if connection.execute("PRAGMA user_version").fetchone()[0] != STORAGE_VERSION:
            # An older queue never recorded a submission time, so this import is the only honest bound.
            tasks = f"""SELECT *, NULL AS terminal_at, 0 AS review_generation,
                               CASE WHEN state IN ({RESULT_STATES_SQL}) THEN {int(now)} END AS unknown_by
                        FROM tasks ORDER BY rowid"""
        return {
            "batches": list(connection.execute("SELECT * FROM batches ORDER BY rowid")),
            "tasks": list(connection.execute(tasks)),
            "changes": list(connection.execute("SELECT * FROM changes ORDER BY rowid")),
            "notifications": list(connection.execute("SELECT * FROM notifications ORDER BY rowid")),
            "deliveries": list(connection.execute("SELECT * FROM deliveries ORDER BY rowid")),
            "event_subscriptions": list(connection.execute("SELECT * FROM event_subscriptions ORDER BY rowid")),
            "event_verifications": list(connection.execute("SELECT * FROM event_verifications ORDER BY rowid")),
        }
    finally:
        connection.close()


def _refuse_suspended_workers(connection: sqlite3.Connection, workers: set[str]) -> None:
    """Importing a held Worker's work would bring back grants that suspension revoked."""
    if workers & suspended_ids_in(connection):
        raise _fail(
            "MAINTENANCE_WORKER_SUSPENDED",
            "Standalone work names a Worker that is suspended on the destination Hub.",
        )


class _PlanBuilder:
    def __init__(
        self, *, source_db: Path, target_db: Path, config: Config, key_path: Path,
        target_hub_id: str, owners: dict[str, str], policy: str,
        completed_at: dict[str, int], now: int, clock: Any,
    ):
        self.source_db = source_db
        self.target_db = target_db
        self.config = config
        self.key_path = key_path
        self.target_hub_id = target_hub_id
        self.owners = owners
        self.policy = policy
        self.completed_at = completed_at
        self.now = now
        self.clock = clock
        self.target_view = _Store.for_existing_image(
            target_db, mode=StoreMode.HUB, key_source=key_path, store_id=target_hub_id,
            completed_retention=config.completed_retention, clock=clock,
        )

    def build(self) -> dict[str, Any]:
        rows = _read_source_rows(self.source_db, self.now)
        batch_rows = rows["batches"]
        task_rows = rows["tasks"]
        change_rows = rows["changes"]
        notice_rows = rows["notifications"]
        delivery_rows = rows["deliveries"]
        subscription_rows = rows["event_subscriptions"]
        verification_rows = rows["event_verifications"]
        workers = {
            row["worker"] for row in (*task_rows, *notice_rows, *subscription_rows, *verification_rows)
        }
        batches_by_id = {row["id"]: row for row in batch_rows}
        if len(batches_by_id) != len(batch_rows):
            raise _fail("MAINTENANCE_SOURCE_INVALID", "Standalone batches are not uniquely identified.")
        if set(batches_by_id) != set(self.owners):
            raise _fail(
                "MAINTENANCE_OWNER_MAP_MISMATCH",
                "Owners map must contain exactly one entry for every standalone batch.",
            )
        tasks_by_id = {row["id"]: row for row in task_rows}
        if len(tasks_by_id) != len(task_rows):
            raise _fail("MAINTENANCE_SOURCE_INVALID", "Standalone task IDs are not unique.")
        tasks_by_batch: dict[str, list[sqlite3.Row]] = {}
        for row in task_rows:
            tasks_by_batch.setdefault(row["batch"], []).append(row)
        changes_by_request = {row["request_id"]: row for row in change_rows}
        if len(changes_by_request) != len(change_rows):
            raise _fail("MAINTENANCE_SOURCE_INVALID", "Standalone change request IDs are not unique.")
        notices_by_id = {row["id"]: row for row in notice_rows}
        if len(notices_by_id) != len(notice_rows):
            raise _fail("MAINTENANCE_SOURCE_INVALID", "Standalone notification IDs are not unique.")

        # Target existing state and authenticated node records.
        target_conn = open_sqlite_readonly(self.target_db, immutable=True)
        try:
            _refuse_suspended_workers(target_conn, workers)
            target_accessor = self.target_view.accessor(target_conn)
            target_batches = {row["id"] for row in target_conn.execute("SELECT id FROM batches")}
            target_pairs = {
                (row["owner"], row["local_id"])
                for row in target_conn.execute("SELECT owner, local_id FROM dispatcher_batches")
            }
            target_changes = {row["request_id"] for row in target_conn.execute("SELECT request_id FROM changes")}
            target_notice_ids = {row["id"] for row in target_conn.execute("SELECT id FROM notifications")}
            target_notice_events = {
                (row["event"], row["worker"])
                for row in target_conn.execute("SELECT event, worker FROM notifications")
            }
            target_subscriptions = {row["id"] for row in target_conn.execute("SELECT id FROM event_subscriptions")}
            target_tombstones = {
                (row["kind"], row["lookup"])
                for row in target_conn.execute("SELECT kind, lookup FROM hub_tombstones")
            }
            active_nodes: set[str] = set()
            credentials = {
                row["node_id"]: row["generation"]
                for row in target_conn.execute("SELECT node_id, generation FROM hub_node_credentials")
            }
            for row in target_conn.execute("SELECT id, record FROM hub_nodes"):
                node = json.loads(target_accessor.open_node(row["id"], row["record"]))
                if (
                    node["state"] == "active"
                    and credentials.get(node["id"]) == node["generation"]
                ):
                    active_nodes.add(node["id"])
            for owner in self.owners.values():
                try:
                    identifier(owner)
                except ValueError:
                    raise _fail("MAINTENANCE_OWNER_MAP_INVALID", "An owners map value is not a valid node ID.") from None
                if owner not in active_nodes:
                    raise _fail(
                        "MAINTENANCE_OWNER_MAP_INVALID",
                        "Every owners map value must be an active registered Hub node with a current credential.",
                    )
            target_commitments = {
                "batches": target_batches,
                "pairs": target_pairs,
                "changes": target_changes,
                "notification_ids": target_notice_ids,
                "notification_events": target_notice_events,
                "subscriptions": target_subscriptions,
                "tombstones": target_tombstones,
            }
        finally:
            target_conn.close()

        # Validate ordered source tasks, payloads and original submission reservation.
        source_view = _Store.for_existing_image(
            self.source_db, mode=StoreMode.STANDALONE, clock=self.clock,
        )
        accessor = source_view.accessor(None)
        hub_accessor = self.target_view.accessor(None)
        ordered_batches = []
        batch_plans_by_old: dict[str, dict[str, Any]] = {}
        task_plans_by_old: dict[str, dict[str, Any]] = {}
        for batch_row in batch_rows:
            batch_id = batch_row["id"]
            try:
                identifier(batch_id)
            except ValueError:
                raise _fail("MAINTENANCE_SOURCE_INVALID", "A standalone batch ID is unsupported.") from None
            if isinstance(batch_row["created_at"], bool) or not isinstance(batch_row["created_at"], int):
                raise _fail("MAINTENANCE_SOURCE_INVALID", "A standalone batch timestamp is unsupported.")
            batch_tasks = tasks_by_batch.get(batch_id, [])
            if not 1 <= len(batch_tasks) <= MAX_BATCH_TASKS:
                raise _fail("MAINTENANCE_SOURCE_INVALID", "A standalone batch has an unsupported task count.")
            parsed_tasks = []
            for row in batch_tasks:
                task_id = row["id"]
                prefix, sep, ordinal_text = str(task_id).rpartition(":")
                if not sep or prefix != batch_id or not ordinal_text.isdigit():
                    raise _fail("MAINTENANCE_SOURCE_INVALID", "A standalone task ID is unsupported.")
                ordinal = int(ordinal_text)
                if ordinal < 1 or str(ordinal) != ordinal_text:
                    raise _fail("MAINTENANCE_SOURCE_INVALID", "A standalone task ID is unsupported.")
                parsed_tasks.append((ordinal, row))
            parsed_tasks.sort(key=lambda item: item[0])
            if [ordinal for ordinal, _row in parsed_tasks] != list(range(1, len(parsed_tasks) + 1)):
                raise _fail("MAINTENANCE_SOURCE_INVALID", "Standalone task ordinals are not contiguous.")
            payloads = []
            for ordinal, row in parsed_tasks:
                if not isinstance(row["payload"], str):
                    raise _fail("MAINTENANCE_SOURCE_INVALID", "A standalone task payload is invalid.")
                try:
                    parsed = parse_task_json(row["payload"])
                except (ValueError, UnicodeError, RecursionError):
                    raise _fail("MAINTENANCE_SOURCE_INVALID", "A standalone task payload is invalid.") from None
                if parsed.task_version != 2 or encoded(task_wire_payload(parsed)) != row["payload"]:
                    raise _fail("MAINTENANCE_SOURCE_INVALID", "A standalone task payload is unsupported.")
                payloads.append(row["payload"])
            new_reservations = [
                row for row in notice_rows
                if row["batch"] == batch_id and row["kind"] == "new"
            ]
            if len(new_reservations) != 1:
                raise _fail(
                    "MAINTENANCE_UNSUPPORTED",
                    "Each standalone batch requires one unique original new-work reservation.",
                )
            reservation = new_reservations[0]
            if reservation["event"] != f"batch:{batch_id}" or reservation["task"] is not None:
                raise _fail("MAINTENANCE_UNSUPPORTED", "A standalone new-work reservation is invalid.")
            orig_worker = reservation["worker"]
            orig_channel = reservation["channel"]
            if not isinstance(orig_worker, str) or not isinstance(orig_channel, str) or orig_channel not in CHANNELS:
                raise _fail("MAINTENANCE_UNSUPPORTED", "A standalone new-work reservation is invalid.")
            try:
                identifier(orig_worker)
            except ValueError:
                raise _fail("MAINTENANCE_UNSUPPORTED", "A standalone worker ID is invalid.") from None
            fingerprint = accessor.admission_fingerprint(
                None, batch_id, orig_worker, payloads, orig_channel,
            )
            if not isinstance(batch_row["submission_hash"], str) or not hmac.compare_digest(
                batch_row["submission_hash"], fingerprint,
            ):
                raise _fail(
                    "MAINTENANCE_UNSUPPORTED",
                    "Standalone submission fingerprint does not match the original reservation.",
                )
            owner = self.owners[batch_id]
            new_ref = self._allocate_ref(target_commitments, ordered_batches)
            if (owner, batch_id) in target_commitments["pairs"]:
                raise _fail("MAINTENANCE_CONFLICT", "A migrated batch conflicts with an existing Hub ownership mapping.")
            batch_tomb = hub_accessor.tombstone_lookup("batch", owner, batch_id)
            if ("batch", batch_tomb) in target_commitments["tombstones"]:
                raise _fail("MAINTENANCE_CONFLICT", "A migrated batch ID conflicts with an expired Hub batch.")
            batch_plan = {
                "old_id": batch_id,
                "owner": owner,
                "new_ref": new_ref,
                "created_at": batch_row["created_at"],
                "original_worker": orig_worker,
                "channel": orig_channel,
                "payloads": payloads,
                "hub_submission_hash": hub_accessor.admission_fingerprint(
                    owner, batch_id, orig_worker, payloads, orig_channel,
                ),
                "tasks": [],
            }
            for ordinal, row in parsed_tasks:
                task_plan = self._task_plan(row, batch_plan, ordinal, owner, new_ref)
                batch_plan["tasks"].append(task_plan)
                task_plans_by_old[row["id"]] = task_plan
            ordered_batches.append(batch_plan)
            batch_plans_by_old[batch_id] = batch_plan

        # Completion timestamp map must only reference terminal standalone tasks.
        terminal_ids = {
            task_id for task_id, task in task_plans_by_old.items()
            if task["original_state"] in RESULT_STATES
        }
        if not set(self.completed_at) <= terminal_ids:
            raise _fail(
                "MAINTENANCE_MISSING_TIMESTAMP",
                "Completion timestamp map may only name terminal standalone tasks.",
            )
        for task_plan in task_plans_by_old.values():
            self._apply_timestamp_policy(task_plan)
        for batch_plan in ordered_batches:
            batch_plan["all_expired"] = all(
                task["state"] == "expired" for task in batch_plan["tasks"]
            )

        # Validate changes.
        changes_by_task: dict[str, list[dict[str, Any]]] = {}
        change_plans: list[dict[str, Any]] = []
        for row in change_rows:
            request_id = row["request_id"]
            task_id = row["task"]
            if not isinstance(request_id, str) or task_id not in task_plans_by_old:
                raise _fail("MAINTENANCE_SOURCE_INVALID", "A standalone change record is invalid.")
            try:
                identifier(request_id)
            except ValueError:
                raise _fail("MAINTENANCE_SOURCE_INVALID", "A standalone change record is invalid.") from None
            operation = row["operation"]
            value = row["value"]
            if operation == "instruction":
                if not isinstance(value, str):
                    raise _fail("MAINTENANCE_SOURCE_INVALID", "A standalone change record is invalid.")
                try:
                    if _instruction_adapter.validate_python(value) != value:
                        raise ValueError
                except Exception:
                    raise _fail("MAINTENANCE_SOURCE_INVALID", "A standalone change record is invalid.") from None
            elif operation == "reassign":
                if not isinstance(value, str):
                    raise _fail("MAINTENANCE_SOURCE_INVALID", "A standalone change record is invalid.")
                try:
                    identifier(value)
                except ValueError:
                    raise _fail("MAINTENANCE_SOURCE_INVALID", "A standalone change record is invalid.") from None
            else:
                raise _fail("MAINTENANCE_SOURCE_INVALID", "A standalone change operation is unsupported.")
            revision = row["revision"]
            created_at = row["created_at"]
            if (
                isinstance(revision, bool) or not isinstance(revision, int) or revision < 2
                or isinstance(created_at, bool) or not isinstance(created_at, int)
            ):
                raise _fail("MAINTENANCE_SOURCE_INVALID", "A standalone change record is invalid.")
            task_plan = task_plans_by_old[task_id]
            if revision > task_plan["revision"]:
                raise _fail("MAINTENANCE_SOURCE_INVALID", "A standalone change revision is inconsistent.")
            owner = task_plan["owner"]
            new_change_key = self.target_view.change_tag(owner, request_id)
            new_event_key = self.target_view.event_tag(owner, "change", request_id)
            if new_change_key in target_commitments["changes"]:
                raise _fail("MAINTENANCE_CONFLICT", "A migrated change request ID conflicts with existing Hub work.")
            change_tomb = hub_accessor.tombstone_lookup("change", owner, new_change_key)
            if ("change", change_tomb) in target_commitments["tombstones"]:
                raise _fail("MAINTENANCE_CONFLICT", "A migrated change request ID conflicts with expired Hub work.")
            include = task_plan["state"] != "expired"
            plan = {
                "old_request_id": request_id,
                "new_change_key": new_change_key,
                "new_event_key": new_event_key,
                "old_task_id": task_id,
                "new_task_id": task_plan["new_task_id"],
                "operation": operation,
                "value": value,
                "revision": revision,
                "created_at": created_at,
                "include": include,
                "tombstone": not include,
                "owner": owner,
            }
            changes_by_task.setdefault(task_id, []).append(plan)
            change_plans.append(plan)
        for task_id, plans in changes_by_task.items():
            revisions = [plan["revision"] for plan in plans]
            if len(revisions) != len(set(revisions)):
                raise _fail("MAINTENANCE_SOURCE_INVALID", "Standalone change revisions are inconsistent.")

        # Validate notifications.
        deliveries_by_notice: dict[str, list[sqlite3.Row]] = {}
        for row in delivery_rows:
            notice_id = row["notification"]
            if notice_id not in notices_by_id:
                raise _fail("MAINTENANCE_SOURCE_INVALID", "A standalone delivery record is invalid.")
            if (
                isinstance(row["sequence"], bool) or not isinstance(row["sequence"], int) or row["sequence"] < 1
                or row["transport"] not in TRANSPORTS
                or row["state"] not in DELIVERY_STATES
                or not is_stored_detail(row["state"], row["detail"])
                or isinstance(row["updated_at"], bool) or not isinstance(row["updated_at"], int)
            ):
                raise _fail("MAINTENANCE_UNSUPPORTED", "A standalone delivery record is unsupported.")
            deliveries_by_notice.setdefault(notice_id, []).append(row)
        for task_id, task_plan in task_plans_by_old.items():
            try:
                identifier(task_plan["worker"])
            except ValueError:
                raise _fail("MAINTENANCE_SOURCE_INVALID", "A standalone task worker is invalid.") from None
            if task_plan["worker"] not in self.config.workers:
                raise _fail(
                    "MAINTENANCE_UNSUPPORTED",
                    "Every migrated task worker must be registered in the destination Hub configuration.",
                )
        notice_plans: list[dict[str, Any]] = []
        notice_events_seen: set[tuple[str, str]] = set()
        batch_manual_events: dict[str, list[str]] = {}
        allocated_notice_ids = set(target_commitments["notification_ids"])
        for row in notice_rows:
            notice_id = row["id"]
            batch_id = row["batch"]
            if batch_id not in batch_plans_by_old or not isinstance(notice_id, str) or not notice_id:
                raise _fail("MAINTENANCE_SOURCE_INVALID", "A standalone notification record is invalid.")
            if (
                row["kind"] not in NOTICE_KINDS or row["channel"] not in CHANNELS
                or row["state"] not in NOTIFICATION_STATES
                or not isinstance(row["worker"], str) or not row["worker"]
                or not is_stored_detail(row["state"], row["detail"])
                or isinstance(row["updated_at"], bool) or not isinstance(row["updated_at"], int)
            ):
                raise _fail("MAINTENANCE_UNSUPPORTED", "A standalone notification record is unsupported.")
            try:
                identifier(row["worker"])
            except ValueError:
                raise _fail("MAINTENANCE_UNSUPPORTED", "A standalone notification worker is invalid.") from None
            task_id = row["task"]
            if task_id is not None:
                task_plan = task_plans_by_old.get(task_id)
                if task_plan is None or task_plan["old_batch"] != batch_id:
                    raise _fail("MAINTENANCE_SOURCE_INVALID", "A standalone notification task reference is invalid.")
            event_namespace, request_id, event_task = _source_notification_event_plan(
                row, changes_by_request=changes_by_request,
            )
            if event_task is not None and event_task != task_id:
                raise _fail("MAINTENANCE_SOURCE_INVALID", "A standalone notification task reference is invalid.")
            batch_plan = batch_plans_by_old[batch_id]
            owner = batch_plan["owner"]
            new_ref = batch_plan["new_ref"]
            if event_namespace == "batch":
                if row["kind"] != "new":
                    raise _fail("MAINTENANCE_UNSUPPORTED", "A standalone notification event is unsupported.")
                new_event = self.target_view.event_tag(owner, "batch", new_ref)
            elif event_namespace == "ring":
                new_event = self.target_view.event_tag(owner, "ring", request_id)
                batch_manual_events.setdefault(batch_id, []).append(new_event)
                ring_tomb = hub_accessor.tombstone_lookup("ring", owner, new_event)
                if ("ring", ring_tomb) in target_commitments["tombstones"]:
                    raise _fail("MAINTENANCE_CONFLICT", "A migrated reminder request ID conflicts with expired Hub work.")
            elif event_namespace == "change":
                new_event = self.target_view.event_tag(owner, "change", request_id)
            else:  # pragma: no cover - validated above
                raise _fail("MAINTENANCE_UNSUPPORTED", "A standalone notification event is unsupported.")
            if (new_event, row["worker"]) in target_commitments["notification_events"]:
                raise _fail("MAINTENANCE_CONFLICT", "A migrated notification conflicts with existing Hub notifications.")
            if (new_event, row["worker"]) in notice_events_seen:
                raise _fail("MAINTENANCE_SOURCE_INVALID", "Standalone notification events are not unique.")
            notice_events_seen.add((new_event, row["worker"]))
            deliveries = deliveries_by_notice.get(notice_id, [])
            unresolved_attempt = any(
                delivery["state"] in ("sending", "uncertain") for delivery in deliveries
            )
            unresolved = row["state"] in ("sending", "uncertain") or unresolved_attempt
            migrated_state = (
                "uncertain" if row["state"] == "pending" and unresolved_attempt else row["state"]
            )
            task_plan = task_plans_by_old.get(task_id) if task_id is not None else None
            if task_id is not None:
                preserve = not (task_plan is not None and task_plan["state"] == "expired" and not unresolved)
            else:
                preserve = not (batch_plan["all_expired"] and not unresolved)
            if not preserve:
                notice_plans.append({
                    "preserve": False, "old_id": notice_id, "new_id": None,
                    "batch": new_ref, "task": None, "deliveries": [],
                })
                continue
            if migrated_state == "pending" and row["worker"] not in self.config.workers:
                raise _fail(
                    "MAINTENANCE_UNSUPPORTED",
                    "Pending migrated notifications require a worker registered in the destination Hub configuration.",
                )
            if notice_id in allocated_notice_ids:
                new_notice_id = None
                for _attempt in range(10):
                    candidate = str(uuid.uuid4())
                    if candidate not in allocated_notice_ids:
                        new_notice_id = candidate
                        break
                if new_notice_id is None:
                    raise _fail("MAINTENANCE_CONFLICT", "Could not allocate a non-conflicting notification ID.")
                allocated_notice_ids.add(new_notice_id)
            else:
                new_notice_id = notice_id
                allocated_notice_ids.add(new_notice_id)
            new_task_id = None if task_id is None else task_plans_by_old[task_id]["new_task_id"]
            delivery_plans = [
                {
                    "sequence": delivery["sequence"], "transport": delivery["transport"],
                    "state": delivery["state"], "detail": delivery["detail"],
                    "updated_at": delivery["updated_at"],
                }
                for delivery in sorted(deliveries, key=lambda item: item["sequence"])
            ]
            notice_plans.append({
                "preserve": True,
                "old_id": notice_id,
                "new_id": new_notice_id,
                "event": new_event,
                "batch": new_ref,
                "task": new_task_id,
                "old_task": task_id,
                "worker": row["worker"],
                "kind": row["kind"],
                "channel": row["channel"],
                "state": migrated_state,
                "detail": row["detail"],
                "updated_at": row["updated_at"],
                "deliveries": delivery_plans,
                "owner": owner,
            })
        for batch_plan in ordered_batches:
            batch_plan["tombstone"] = batch_plan["all_expired"]
            batch_plan["ring_tombstones"] = (
                list(batch_manual_events.get(batch_plan["old_id"], []))
                if batch_plan["all_expired"] else []
            )

        # Validate subscriptions and reject live verification tickets.
        live_cutoff = self.now - VERIFY_CACHE_SECONDS
        for row in verification_rows:
            if (
                isinstance(row["created_at"], bool) or not isinstance(row["created_at"], int)
                or row["created_at"] > live_cutoff
            ):
                raise _fail(
                    "MAINTENANCE_UNSUPPORTED",
                    "Live subscription verification rows cannot be migrated; re-register after cutover.",
                )
        subscription_plans = []
        for row in subscription_rows:
            sub_id = row["id"]
            worker = row["worker"]
            url = row["url"]
            secret = row["secret"]
            previous = row["previous_secret"]
            rotate_until = row["rotate_until"]
            if (
                not isinstance(sub_id, str) or not sub_id
                or not isinstance(worker, str) or not worker
                or not isinstance(url, str)
                or not isinstance(secret, (bytes, bytearray))
                or not 24 <= len(secret) <= 64
                or isinstance(row["verified_at"], bool) or not isinstance(row["verified_at"], int)
                or isinstance(row["expires_at"], bool) or not isinstance(row["expires_at"], int)
            ):
                raise _fail("MAINTENANCE_UNSUPPORTED", "A standalone subscription record is unsupported.")
            try:
                identifier(worker)
                _callback_url(url)
            except (ValueError, BridgeRejection):
                raise _fail("MAINTENANCE_UNSUPPORTED", "A standalone subscription record is unsupported.") from None
            if (previous is None) != (rotate_until is None):
                raise _fail("MAINTENANCE_UNSUPPORTED", "A standalone subscription rotation record is unsupported.")
            if previous is not None:
                if (
                    not isinstance(previous, (bytes, bytearray)) or not 24 <= len(previous) <= 64
                    or isinstance(rotate_until, bool) or not isinstance(rotate_until, int)
                ):
                    raise _fail("MAINTENANCE_UNSUPPORTED", "A standalone subscription rotation record is unsupported.")
            if row["expires_at"] > self.now and worker not in self.config.workers:
                raise _fail(
                    "MAINTENANCE_UNSUPPORTED",
                    "Live migrated subscriptions require a worker registered in the destination Hub configuration.",
                )
            new_sub_id = self.target_view.subscription_id(worker, SUBSCRIPTION_EVENT, url)
            if new_sub_id in target_commitments["subscriptions"]:
                raise _fail("MAINTENANCE_CONFLICT", "A migrated subscription conflicts with an existing Hub subscription.")
            target_commitments["subscriptions"].add(new_sub_id)
            subscription_plans.append({
                "old_id": sub_id,
                "new_id": new_sub_id,
                "worker": worker,
                "url": url,
                "secret": bytes(secret),
                "previous_secret": None if previous is None else bytes(previous),
                "rotate_until": rotate_until,
                "verified_at": row["verified_at"],
                "expires_at": row["expires_at"],
            })

        return {
            "batches": ordered_batches,
            "tasks": task_plans_by_old,
            "changes": change_plans,
            "notifications": notice_plans,
            "subscriptions": subscription_plans,
            "workers": workers,
            "dropped_verifications": len(verification_rows),
        }

    def _allocate_ref(self, target_commitments: dict[str, Any], ordered_batches: list[dict[str, Any]]) -> str:
        existing = set(target_commitments["batches"])
        existing.update(batch["new_ref"] for batch in ordered_batches)
        for _attempt in range(20):
            candidate = f"batch-{secrets.token_hex(16)}"
            if candidate not in existing:
                target_commitments["batches"].add(candidate)
                return candidate
        raise _fail("MAINTENANCE_CONFLICT", "Could not allocate a non-conflicting Hub batch reference.")

    def _task_plan(
        self, row: sqlite3.Row, batch_plan: dict[str, Any], ordinal: int, owner: str,
        new_ref: str,
    ) -> dict[str, Any]:
        old_task_id = row["id"]
        new_task_id = f"{new_ref}:{ordinal}"
        worker = row["worker"]
        state = row["state"]
        revision = row["revision"]
        if (
            not isinstance(worker, str) or not worker
            or state not in _SOURCE_TASK_STATES
            or isinstance(revision, bool) or not isinstance(revision, int) or revision < 1
        ):
            raise _fail("MAINTENANCE_SOURCE_INVALID", "A standalone task record is unsupported.")
        payload = row["payload"]
        progress = row["progress"]
        result = row["result"]
        claim_token = row["claim_token"]
        claimed_at = row["claimed_at"]
        lease_until = row["lease_until"]
        for field_value in (claimed_at, lease_until):
            if field_value is not None and (isinstance(field_value, bool) or not isinstance(field_value, int)):
                raise _fail("MAINTENANCE_SOURCE_INVALID", "A standalone task lease record is unsupported.")
        if progress is not None and not isinstance(progress, str):
            raise _fail("MAINTENANCE_SOURCE_INVALID", "A standalone task progress record is unsupported.")
        task_plan: dict[str, Any] = {
            "old_task_id": old_task_id,
            "new_task_id": new_task_id,
            "old_batch": batch_plan["old_id"],
            "owner": owner,
            "ordinal": ordinal,
            "worker": worker,
            "original_state": state,
            "state": state,
            "payload": payload,
            "progress": progress,
            "result": result,
            "claim_verifier": None,
            "claimed_at": claimed_at,
            "lease_until": lease_until,
            "revision": revision,
            "terminal_at": row["terminal_at"],
            "expired_at": None,
            "unknown_by": row["unknown_by"],
            "review_generation": row["review_generation"],
        }
        if state == "claimed":
            if (
                not isinstance(claim_token, str) or not claim_token
                or claimed_at is None or lease_until is None
            ):
                raise _fail("MAINTENANCE_SOURCE_INVALID", "A standalone claimed task record is invalid.")
            if lease_until > self.now:
                raise _fail(
                    "MAINTENANCE_ACTIVE_LEASE",
                    "An active standalone claim lease must be drained before migration.",
                )
            task_plan.update({
                "state": "queued", "claim_verifier": None, "lease_until": None,
                "progress": None, "result": None,
            })
        elif state == "queued":
            if claim_token is not None or lease_until is not None or progress is not None or result is not None:
                raise _fail("MAINTENANCE_SOURCE_INVALID", "A standalone queued task record is invalid.")
        elif state in RESULT_STATES:
            if (
                not isinstance(result, str) or not result
                or lease_until is not None
            ):
                raise _fail("MAINTENANCE_SOURCE_INVALID", "A standalone terminal task record is invalid.")
            try:
                parsed_result = json.loads(result)
                validated = Result.model_validate(parsed_result)
            except (TypeError, ValueError):
                raise _fail("MAINTENANCE_SOURCE_INVALID", "A standalone task result is invalid.") from None
            if validated.outcome != state:
                raise _fail("MAINTENANCE_SOURCE_INVALID", "A standalone task result is invalid.")
            if claim_token is not None:
                if not isinstance(claim_token, str) or not 1 <= len(claim_token) <= 1024:
                    raise _fail("MAINTENANCE_SOURCE_INVALID", "A standalone terminal claim state is unsupported.")
                task_plan["claim_verifier"] = self.target_view.accessor(None).protect_claim(
                    new_task_id, worker, claim_token,
                )
        return task_plan

    def _apply_timestamp_policy(self, task_plan: dict[str, Any]) -> None:
        if task_plan["original_state"] not in RESULT_STATES:
            return
        provided = self.completed_at.get(task_plan["old_task_id"])
        observed = task_plan["terminal_at"]
        if observed is not None:
            if provided is not None and provided != observed:
                raise _fail(
                    "MAINTENANCE_CONFLICT",
                    "Completion timestamp map conflicts with a submission time the standalone queue recorded.",
                )
            if observed > self.now:
                raise _fail(
                    "MAINTENANCE_SOURCE_INVALID",
                    "A recorded submission time is in the future; synchronize the clocks and retry.",
                )
            provided = observed
        if provided is None:
            if self.policy == "block":
                raise _fail(
                    "MAINTENANCE_MISSING_TIMESTAMP",
                    "Terminal standalone tasks have no completion timestamp; supply completion timestamps "
                    "or choose the explicit expire policy.",
                )
            task_plan.update({
                "state": "expired",
                "payload": None,
                "progress": None,
                "result": None,
                "claim_verifier": None,
                "claimed_at": None,
                "lease_until": None,
                "terminal_at": self.now,
                "expired_at": self.now,
                "review_generation": 0,
            })
            return
        retention = self.config.completed_retention
        if retention is not None and provided <= self.now - retention:
            task_plan.update({
                "state": "expired",
                "payload": None,
                "progress": None,
                "result": None,
                "claim_verifier": None,
                "claimed_at": None,
                "lease_until": None,
                "terminal_at": provided,
                "expired_at": self.now,
                "review_generation": 0,
            })
            return
        task_plan["terminal_at"] = provided


@dataclass(frozen=True, slots=True)
class _BatchExpectation:
    owner: str
    old_id: str
    new_ref: str
    tasks: tuple["_TaskExpectation", ...]


@dataclass(frozen=True, slots=True)
class _TaskExpectation:
    new_id: str
    state: str
    worker: str
    terminal_at: int | None
    unknown_by: int | None
    review_generation: int


@dataclass(frozen=True, slots=True)
class _NoticeExpectation:
    new_id: str
    event: str
    batch: str


@dataclass(frozen=True, slots=True)
class VerifiedImport:
    mapping: dict[str, Any]
    summary: dict[str, Any]


class AppliedMigration:
    __slots__ = (
        "_stage_db",
        "_batch_expectations",
        "_notice_expectations",
        "_mapping",
        "_inserted",
        "_source_counts",
    )

    def __init__(
        self, *, stage_db: Path, batch_expectations: tuple[_BatchExpectation, ...],
        notice_expectations: tuple[_NoticeExpectation, ...], mapping: dict[str, Any],
        inserted: dict[str, int], source_counts: tuple[int, int, int, int],
    ):
        self._stage_db = stage_db
        self._batch_expectations = batch_expectations
        self._notice_expectations = notice_expectations
        self._mapping = mapping
        self._inserted = inserted
        self._source_counts = source_counts

    def verify(self) -> VerifiedImport:
        connection = open_sqlite_readonly(self._stage_db, immutable=True)
        try:
            for batch in self._batch_expectations:
                row = connection.execute(
                    "SELECT ref FROM dispatcher_batches WHERE owner = ? AND local_id = ?",
                    (batch.owner, batch.old_id),
                ).fetchone()
                if row is None or row["ref"] != batch.new_ref:
                    raise _fail("MAINTENANCE_IMPORT_FAILED", "Migrated ownership mapping did not verify.")
                for task in batch.tasks:
                    task_row = connection.execute(
                        """SELECT batch, state, worker, payload, result, terminal_at, unknown_by, review_generation
                           FROM tasks WHERE id = ?""",
                        (task.new_id,),
                    ).fetchone()
                    if task_row is None or task_row["batch"] != batch.new_ref:
                        raise _fail("MAINTENANCE_IMPORT_FAILED", "Migrated task mapping did not verify.")
                    if any(
                        task_row[field] != getattr(task, field)
                        for field in ("state", "worker", "terminal_at", "unknown_by", "review_generation")
                    ):
                        raise _fail("MAINTENANCE_IMPORT_FAILED", "Migrated task review record did not verify.")
                    if task_row["state"] == "expired":
                        if task_row["payload"] is not None or task_row["result"] is not None:
                            raise _fail("MAINTENANCE_IMPORT_FAILED", "Migrated expired task did not verify.")
                    elif task_row["payload"] is None:
                        raise _fail("MAINTENANCE_IMPORT_FAILED", "Migrated task payload did not verify.")
            for notice in self._notice_expectations:
                row = connection.execute(
                    "SELECT event, batch, task FROM notifications WHERE id = ?", (notice.new_id,),
                ).fetchone()
                if row is None or row["event"] != notice.event or row["batch"] != notice.batch:
                    raise _fail("MAINTENANCE_IMPORT_FAILED", "Migrated notification mapping did not verify.")
        finally:
            connection.close()
        source_batches, source_tasks, source_changes, source_notifications = self._source_counts
        summary = {
            **self._inserted,
            "source_batches": source_batches,
            "source_tasks": source_tasks,
            "source_changes": source_changes,
            "source_notifications": source_notifications,
        }
        return VerifiedImport(mapping=self._mapping, summary=summary)


class PreparedMigration:
    __slots__ = ("_staged_db", "_config", "_key_path", "_hub_id", "_clock", "_now", "_plan")

    def __init__(
        self, *, staged_db: Path, config: Config, key_path: Path, hub_id: str,
        now: int, clock: Any, plan: dict[str, Any],
    ):
        self._staged_db = staged_db
        self._config = config
        self._key_path = key_path
        self._hub_id = hub_id
        self._now = now
        self._clock = clock
        self._plan = plan

    def preview(self) -> dict[str, int]:
        plan = self._plan
        return {
            "batches": len(plan["batches"]),
            "tasks": len(plan["tasks"]),
            "changes": sum(1 for change in plan["changes"] if change["include"]),
            "notifications": sum(1 for notice in plan["notifications"] if notice["preserve"]),
            "dropped_notifications": sum(1 for notice in plan["notifications"] if not notice["preserve"]),
            "subscriptions": len(plan["subscriptions"]),
            "expired_tasks": sum(1 for task in plan["tasks"].values() if task["state"] == "expired"),
            "expired_batches": sum(1 for batch in plan["batches"] if batch["all_expired"]),
            "dropped_verifications": plan["dropped_verifications"],
        }

    def apply(self) -> AppliedMigration:
        return _apply_migration_plan(
            self._staged_db, plan=self._plan, config=self._config, key_path=self._key_path,
            hub_id=self._hub_id, clock=self._clock, now=self._now,
        )


def _apply_migration_plan(
    stage_db: Path, *, plan: dict[str, Any], config: Config, key_path: Path,
    hub_id: str, clock: Any, now: int,
) -> AppliedMigration:
    view = _Store.for_existing_image(
        stage_db, mode=StoreMode.HUB, key_source=key_path, store_id=hub_id,
        completed_retention=config.completed_retention, clock=clock,
    )
    connection = sqlite3.connect(str(stage_db))
    connection.row_factory = sqlite3.Row
    connection.execute("PRAGMA foreign_keys = ON")
    connection.execute("PRAGMA temp_store = MEMORY")
    mapping: dict[str, Any] = {
        "batches": {}, "tasks": {}, "notifications": {}, "changes": {}, "subscriptions": {},
    }
    inserted = {
        "batches": 0, "tasks": 0, "changes": 0, "notifications": 0, "deliveries": 0,
        "subscriptions": 0, "tombstones": 0, "expired_tasks": 0, "expired_batches": 0,
        "dropped_notifications": 0,
    }
    batch_expectations: list[_BatchExpectation] = []
    try:
        connection.execute("BEGIN IMMEDIATE")
        _refuse_suspended_workers(connection, plan["workers"])
        accessor = view.accessor(connection)
        # Batches, ownership mappings and tasks.
        for batch in plan["batches"]:
            owner = batch["owner"]
            old_id = batch["old_id"]
            ref = batch["new_ref"]
            connection.execute(
                "INSERT INTO batches(id, submission_hash, created_at) VALUES (?, ?, ?)",
                (ref, batch["hub_submission_hash"], batch["created_at"]),
            )
            connection.execute(
                "INSERT INTO dispatcher_batches(owner, local_id, ref) VALUES (?, ?, ?)",
                (owner, old_id, ref),
            )
            mapping["batches"][old_id] = {"owner": owner, "ref": ref}
            inserted["batches"] += 1
            batch_tasks = []
            for task in batch["tasks"]:
                task_id = task["new_task_id"]
                state = task["state"]
                payload = None if task["payload"] is None else accessor.seal_task_payload(task_id, task["payload"])
                progress = (
                    None if task["progress"] is None
                    else accessor.seal_task_progress(task_id, task["progress"])
                )
                result = None if task["result"] is None else accessor.seal_task_result(task_id, task["result"])
                connection.execute(
                    """INSERT INTO tasks(id, batch, worker, payload, state, revision, claim_token,
                           claimed_at, lease_until, progress, result, terminal_at, expired_at,
                           unknown_by, review_generation)
                       VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
                    (
                        task_id, ref, task["worker"], payload, state, task["revision"],
                        task["claim_verifier"], task["claimed_at"],
                        None if state != "claimed" else task["lease_until"],
                        progress, result, task["terminal_at"], task["expired_at"],
                        task["unknown_by"], task["review_generation"],
                    ),
                )
                mapping["tasks"][task["old_task_id"]] = task_id
                batch_tasks.append(_TaskExpectation(
                    task_id, state, task["worker"], task["terminal_at"], task["unknown_by"],
                    task["review_generation"],
                ))
                inserted["tasks"] += 1
                if state == "expired":
                    inserted["expired_tasks"] += 1
            batch_expectations.append(_BatchExpectation(
                owner=owner, old_id=old_id, new_ref=ref, tasks=tuple(batch_tasks),
            ))
        # Changes (skip content for expired tasks; tombstone their request IDs instead).
        for change in plan["changes"]:
            mapping["changes"][change["old_request_id"]] = change["new_change_key"]
            if not change["include"]:
                continue
            sealed = accessor.seal_change_value(change["new_change_key"], change["value"])
            connection.execute(
                "INSERT INTO changes(request_id, task, operation, value, revision, created_at) "
                "VALUES (?, ?, ?, ?, ?, ?)",
                (
                    change["new_change_key"], change["new_task_id"], change["operation"],
                    sealed, change["revision"], change["created_at"],
                ),
            )
            inserted["changes"] += 1
        # Notifications and deliveries.
        for notice in plan["notifications"]:
            if not notice["preserve"]:
                inserted["dropped_notifications"] += 1
                continue
            notice_id = notice["new_id"]
            connection.execute(
                """INSERT INTO notifications(id, event, batch, worker, kind, channel, task,
                       state, detail, updated_at)
                   VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
                (
                    notice_id, notice["event"], notice["batch"], notice["worker"],
                    notice["kind"], notice["channel"], notice["task"], notice["state"],
                    notice["detail"], notice["updated_at"],
                ),
            )
            mapping["notifications"][notice["old_id"]] = notice_id
            inserted["notifications"] += 1
            for delivery in notice["deliveries"]:
                connection.execute(
                    """INSERT INTO deliveries(notification, sequence, transport, state, detail, updated_at)
                       VALUES (?, ?, ?, ?, ?, ?)""",
                    (
                        notice_id, delivery["sequence"], delivery["transport"],
                        delivery["state"], delivery["detail"], delivery["updated_at"],
                    ),
                )
                inserted["deliveries"] += 1
        # Tombstones for expired tasks/batches and replay protection.
        for change in plan["changes"]:
            if not change["tombstone"]:
                continue
            lookup = accessor.tombstone_lookup("change", change["owner"], change["new_change_key"])
            if not accessor.is_tombstoned("change", lookup):
                accessor.mark_tombstone("change", lookup, now)
                inserted["tombstones"] += 1
        for batch in plan["batches"]:
            if not batch["tombstone"]:
                continue
            inserted["expired_batches"] += 1
            owner = batch["owner"]
            lookup = accessor.tombstone_lookup("batch", owner, batch["old_id"])
            if not accessor.is_tombstoned("batch", lookup):
                accessor.mark_tombstone("batch", lookup, now)
                inserted["tombstones"] += 1
            for new_event in batch["ring_tombstones"]:
                ring_lookup = accessor.tombstone_lookup("ring", owner, new_event)
                if not accessor.is_tombstoned("ring", ring_lookup):
                    accessor.mark_tombstone("ring", ring_lookup, now)
                    inserted["tombstones"] += 1
        # Subscriptions, preserving scopes (implicit work-available), timestamps and rotation.
        for subscription in plan["subscriptions"]:
            sub_id = subscription["new_id"]
            connection.execute(
                """INSERT INTO event_subscriptions(id, worker, url, secret, verified_at, expires_at,
                       previous_secret, rotate_until)
                   VALUES (?, ?, ?, ?, ?, ?, ?, ?)""",
                (
                    sub_id, subscription["worker"],
                    accessor.seal_subscription_url(sub_id, subscription["url"]),
                    accessor.seal_subscription_secret(sub_id, "secret", subscription["secret"]),
                    subscription["verified_at"], subscription["expires_at"],
                    None if subscription["previous_secret"] is None else accessor.seal_subscription_secret(
                        sub_id, "previous_secret", subscription["previous_secret"],
                    ),
                    subscription["rotate_until"],
                ),
            )
            mapping["subscriptions"][subscription["old_id"]] = sub_id
            inserted["subscriptions"] += 1
        # Grants made before this import were never recorded on this Hub.
        if plan["tasks"] or plan["subscriptions"]:
            record_history_loss_in(connection, now)
        connection.commit()
    except BaseException as error:
        try:
            connection.rollback()
        except sqlite3.Error:
            pass
        connection.close()
        if isinstance(error, MaintenanceError):
            raise
        raise _fail("MAINTENANCE_IMPORT_FAILED", "Migration import failed; no staged generation was published.") from None
    else:
        connection.close()
    notice_expectations = tuple(
        _NoticeExpectation(
            new_id=notice["new_id"], event=notice["event"], batch=notice["batch"],
        )
        for notice in plan["notifications"] if notice["preserve"]
    )
    return AppliedMigration(
        stage_db=stage_db,
        batch_expectations=tuple(batch_expectations),
        notice_expectations=notice_expectations,
        mapping=mapping,
        inserted=inserted,
        source_counts=(
            len(plan["batches"]), len(plan["tasks"]),
            len(plan["changes"]), len(plan["notifications"]),
        ),
    )


def prepare_migration(
    *, source_db: Path, staged_db: Path, config: Config, key_path: Path, hub_id: str,
    owners: dict[str, str], completed_at: dict[str, int], policy: str, now: int,
    clock: Any,
) -> PreparedMigration:
    plan = _PlanBuilder(
        source_db=source_db, target_db=staged_db, config=config, key_path=key_path,
        target_hub_id=hub_id, owners=owners, policy=policy,
        completed_at=completed_at, now=now, clock=clock,
    ).build()
    return PreparedMigration(
        staged_db=staged_db, config=config, key_path=key_path, hub_id=hub_id,
        now=now, clock=clock, plan=plan,
    )


__all__ = [
    "prepare_migration",
    "PreparedMigration",
    "AppliedMigration",
    "VerifiedImport",
]
