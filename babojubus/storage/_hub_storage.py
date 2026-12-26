"""Hub-only authenticated storage helpers.

Keys are supplied separately from the database.  The master key derives two
independent 256-bit keys with HKDF-SHA256: one for AES-256-GCM record sealing
and one for keyed lookup tags, fingerprints and token verifiers.  Every seal
uses a fresh random 192-bit nonce and an AAD binding the envelope version, store
ID, table, immutable record identity and field purpose.
"""

from __future__ import annotations

import base64
import hashlib
import hmac
import json
import os
import secrets
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from cryptography.exceptions import InvalidTag
from cryptography.hazmat.primitives import hashes
from cryptography.hazmat.primitives.ciphers.aead import AESGCM
from cryptography.hazmat.primitives.kdf.hkdf import HKDF

from ..core._retention_policy import answer_due_through, valid_completed_retention
from ..core._node_protocol import valid_node_credential_lease
from ..core._task_outcome import RESULT_STATES


HUB_KEY_BYTES = 32
NONCE_BYTES = 24
FORMAT_VERSION = 1
_ENVELOPE_PREFIX = "bjbhub1."
_MAX_RETENTION_DELETE = 1000
RESULT_STATES_SQL = ", ".join(f"'{state}'" for state in sorted(RESULT_STATES))


class HubStorageError(ValueError):
    """Safe, fixed storage failure without ciphertext, keys or content."""


@dataclass(frozen=True, slots=True, repr=False)
class _HubKeys:
    aead: AESGCM
    fingerprint_key: bytes


def generate_hub_key(path: str | os.PathLike[str] | None = None) -> bytes:
    """Generate a hub key and optionally write it exclusively to a private file."""
    key = secrets.token_bytes(HUB_KEY_BYTES)
    if path is None:
        return key
    target = Path(path)
    target.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    descriptor = os.open(target, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    try:
        with os.fdopen(descriptor, "wb") as handle:
            descriptor = -1
            handle.write(key)
            handle.flush()
            os.fsync(handle.fileno())
    finally:
        if descriptor >= 0:
            os.close(descriptor)
    return key




def _decode_key_bytes(data: bytes) -> bytes:
    if len(data) == HUB_KEY_BYTES:
        return data
    try:
        text = data.strip().decode("ascii")
    except UnicodeDecodeError:
        raise HubStorageError("Hub encryption key is invalid.") from None
    candidates = []
    if len(text) == HUB_KEY_BYTES * 2:
        try:
            candidates.append(bytes.fromhex(text))
        except ValueError:
            pass
    try:
        padded = text + "=" * (-len(text) % 4)
        candidates.append(base64.b64decode(padded, altchars=b"-_", validate=True))
    except ValueError:
        pass
    for candidate in candidates:
        if len(candidate) == HUB_KEY_BYTES:
            return candidate
    raise HubStorageError("Hub encryption key is invalid.")


def load_hub_key(key_source: Any) -> bytes:
    """Load 32 key bytes from bytes, a path, a file object or a callable."""
    try:
        if callable(key_source):
            key_source = key_source()
        if hasattr(key_source, "read"):
            data = key_source.read()
        elif isinstance(key_source, (bytes, bytearray, memoryview)):
            data = bytes(key_source)
        elif isinstance(key_source, (str, os.PathLike)):
            path = Path(key_source)
            try:
                data = path.read_bytes()
            except FileNotFoundError:
                raise HubStorageError("Hub encryption key is missing.") from None
            except OSError:
                raise HubStorageError("Hub encryption key is inaccessible.") from None
        else:
            raise HubStorageError("Hub encryption key is missing or invalid.")
    except HubStorageError:
        raise
    except Exception:
        raise HubStorageError("Hub encryption key is inaccessible.") from None
    if not isinstance(data, (bytes, bytearray, memoryview)):
        raise HubStorageError("Hub encryption key is invalid.")
    return _decode_key_bytes(bytes(data))


def derive_keys(master: bytes) -> _HubKeys:
    if not isinstance(master, bytes) or len(master) != HUB_KEY_BYTES:
        raise HubStorageError("Hub encryption key is invalid.")
    encryption_key = HKDF(
        algorithm=hashes.SHA256(), length=32, salt=b"babojubus-hub-kdf-v1",
        info=b"babojubus-hub-aead-v1",
    ).derive(master)
    fingerprint_key = HKDF(
        algorithm=hashes.SHA256(), length=32, salt=b"babojubus-hub-kdf-v1",
        info=b"babojubus-hub-fingerprint-v1",
    ).derive(master)
    return _HubKeys(AESGCM(encryption_key), fingerprint_key)


def _b64(data: bytes) -> str:
    return base64.urlsafe_b64encode(data).rstrip(b"=").decode("ascii")


def _unb64(text: str) -> bytes:
    try:
        decoded = base64.urlsafe_b64decode(text + "=" * (-len(text) % 4))
        if _b64(decoded) != text:
            raise ValueError
        return decoded
    except Exception:
        raise HubStorageError("Protected Hub record could not be authenticated.") from None


def _parts(*values: Any) -> bytes:
    chunks = []
    for value in values:
        if isinstance(value, bytes):
            part = value
        elif isinstance(value, str):
            part = value.encode("utf-8")
        else:
            part = str(value).encode("utf-8")
        chunks.append(len(part).to_bytes(4, "big") + part)
    return b"".join(chunks)


def _aad(store_id: str, table: str, record_id: str, field: str) -> bytes:
    return _parts(
        "babojubus-hub-record-v1", FORMAT_VERSION, store_id, table, record_id, field,
    )


def seal(
    keys: _HubKeys, store_id: str, *, table: str, record_id: str, field: str, plaintext: bytes,
) -> str:
    nonce = secrets.token_bytes(NONCE_BYTES)
    aad = _aad(store_id, table, record_id, field)
    ciphertext = keys.aead.encrypt(nonce, plaintext, aad)
    return _ENVELOPE_PREFIX + _b64(nonce) + "." + _b64(ciphertext)


def open_record(
    keys: _HubKeys, store_id: str, *, table: str, record_id: str, field: str, envelope: str,
) -> bytes:
    if not isinstance(envelope, str) or not envelope.startswith(_ENVELOPE_PREFIX):
        raise HubStorageError("Protected Hub record could not be authenticated.")
    body = envelope[len(_ENVELOPE_PREFIX):]
    nonce_text, dot, ciphertext_text = body.partition(".")
    if not dot or not nonce_text or not ciphertext_text:
        raise HubStorageError("Protected Hub record could not be authenticated.")
    nonce = _unb64(nonce_text)
    ciphertext = _unb64(ciphertext_text)
    if len(nonce) != NONCE_BYTES:
        raise HubStorageError("Protected Hub record could not be authenticated.")
    try:
        return keys.aead.decrypt(
            nonce, ciphertext, _aad(store_id, table, record_id, field),
        )
    except (InvalidTag, ValueError, TypeError):
        raise HubStorageError("Protected Hub record could not be authenticated.") from None


def keyed_tag(keys: _HubKeys, store_id: str, *parts: Any) -> str:
    return hmac.new(
        keys.fingerprint_key,
        _parts("babojubus-hub-tag-v1", store_id, *parts),
        hashlib.sha256,
    ).hexdigest()


def keyed_mac(keys: _HubKeys, store_id: str, *parts: Any) -> str:
    return "hmac1_" + hmac.new(
        keys.fingerprint_key,
        _parts("babojubus-hub-mac-v1", store_id, *parts),
        hashlib.sha256,
    ).hexdigest()


def format_mac(keys: _HubKeys, store_id: str, format_version: int) -> str:
    return keyed_mac(keys, store_id, "format", format_version)


def node_invite_verifier(keys: _HubKeys, store_id: str, secret: str) -> str:
    return keyed_mac(keys, store_id, "node-invite", secret)


def node_credential_verifier(keys: _HubKeys, store_id: str, secret: str) -> str:
    return keyed_mac(keys, store_id, "node-credential", secret)


def claim_verifier(
    keys: _HubKeys, store_id: str, task_id: str, worker: str, token: str,
) -> str:
    return keyed_mac(keys, store_id, "claim-token", task_id, worker, token)


def verification_verifier(
    keys: _HubKeys, store_id: str, worker: str, subscription_id: str, ticket: str,
) -> str:
    return keyed_mac(keys, store_id, "verification-ticket", worker, subscription_id, ticket)


def admission_fingerprint(
    keys: _HubKeys, store_id: str, owner: str, local_id: str, worker: str,
    payloads: list[str] | tuple[str, ...], channel: str,
) -> str:
    return keyed_mac(
        keys, store_id, "admission", owner, local_id, worker, len(payloads), *payloads, channel,
    )


def subscription_id(keys: _HubKeys, store_id: str, worker: str, event: str, url: str) -> str:
    return "sub_" + keyed_tag(keys, store_id, "subscription-url", worker, event, url)


def validate_retention(value: Any) -> int | None:
    if not valid_completed_retention(value):
        raise ValueError(
            "completed_retention must be a positive integer number of seconds or None to disable.",
        )
    return value


class RecordAccessor:
    """Transaction-bound semantic record access; callers never see raw crypto."""

    def __init__(self, store: Any, db: Any):
        self._store = store
        self._db = db
        self._hub = store.is_hub

    @property
    def is_hub(self) -> bool:
        return self._hub

    def _keys(self) -> _HubKeys:
        return self._store._hub_keys

    def _store_id(self) -> str:
        return self._store._store_id

    def _seal_text(self, table: str, record_id: str, field: str, value: str) -> str:
        if not self._hub:
            return value
        return seal(
            self._keys(), self._store_id(), table=table, record_id=record_id,
            field=field, plaintext=value.encode("utf-8"),
        )

    def _open_text(self, table: str, record_id: str, field: str, stored: str) -> str:
        if not self._hub:
            return stored
        plaintext = open_record(
            self._keys(), self._store_id(), table=table, record_id=record_id,
            field=field, envelope=stored,
        )
        try:
            return plaintext.decode("utf-8")
        except UnicodeDecodeError:
            raise HubStorageError("Protected Hub record could not be authenticated.") from None

    def _seal_bytes(self, table: str, record_id: str, field: str, value: bytes) -> str | bytes:
        if not self._hub:
            return value
        return seal(
            self._keys(), self._store_id(), table=table, record_id=record_id,
            field=field, plaintext=value,
        )

    def _open_bytes(self, table: str, record_id: str, field: str, stored: str | bytes) -> bytes:
        if not self._hub:
            return bytes(stored)
        return open_record(
            self._keys(), self._store_id(), table=table, record_id=record_id,
            field=field, envelope=stored,
        )

    def tag(self, *parts: Any) -> str:
        if not self._hub:
            raise HubStorageError("Hub lookup tags require a Hub store.")
        return keyed_tag(self._keys(), self._store_id(), *parts)

    def tombstone_lookup(self, kind: str, owner: str, value: str) -> str:
        return self.tag("expired", kind, owner, value)

    def mark_tombstone(self, kind: str, lookup: str, now: int) -> None:
        if not self._hub:
            return
        self._db.execute(
            "INSERT INTO hub_tombstones(kind, lookup, expired_at) VALUES (?, ?, ?) "
            "ON CONFLICT(kind, lookup) DO NOTHING",
            (kind, lookup, int(now)),
        )

    def is_tombstoned(self, kind: str, lookup: str) -> bool:
        if not self._hub:
            return False
        return self._db.execute(
            "SELECT 1 FROM hub_tombstones WHERE kind = ? AND lookup = ?",
            (kind, lookup),
        ).fetchone() is not None

    # Admission and lookups -------------------------------------------------
    def admission_fingerprint(
        self, owner: str | None, local_id: str, worker: str, payloads: list[str] | tuple[str, ...],
        channel: str,
    ) -> str:
        if not self._hub:
            payload_array = ",".join(payloads)
            submission_json = f"[{encoded_worker(worker)},[{payload_array}],{encoded_worker(channel)}]"
            return hashlib.sha256(submission_json.encode()).hexdigest()
        return admission_fingerprint(
            self._keys(), self._store_id(), owner or "", local_id, worker, payloads, channel,
        )

    def subscription_id(self, worker: str, event: str, url: str) -> str:
        if self._hub:
            return subscription_id(self._keys(), self._store_id(), worker, event, url)
        digest = hashlib.sha256(
            json.dumps([worker, event, url], ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode(),
        ).hexdigest()
        return "sub_" + digest

    # Task records ----------------------------------------------------------
    def seal_task_payload(self, task_id: str, payload: str) -> str:
        return self._seal_text("tasks", task_id, "payload", payload)

    def open_task_payload(self, task_id: str, stored: str) -> str:
        return self._open_text("tasks", task_id, "payload", stored)

    def seal_task_progress(self, task_id: str, progress: str) -> str:
        return self._seal_text("tasks", task_id, "progress", progress)

    def open_task_progress(self, task_id: str, stored: str) -> str:
        return self._open_text("tasks", task_id, "progress", stored)

    def seal_task_result(self, task_id: str, result: str) -> str:
        return self._seal_text("tasks", task_id, "result", result)

    def open_task_result(self, task_id: str, stored: str) -> str:
        return self._open_text("tasks", task_id, "result", stored)

    def seal_change_value(self, request_id: str, value: str) -> str:
        return self._seal_text("changes", request_id, "value", value)

    def open_change_value(self, request_id: str, stored: str) -> str:
        return self._open_text("changes", request_id, "value", stored)

    # Tokens ----------------------------------------------------------------
    def protect_claim(self, task_id: str, worker: str, token: str) -> str:
        if not self._hub:
            return token
        return claim_verifier(self._keys(), self._store_id(), task_id, worker, token)

    def verify_claim(self, task_id: str, worker: str, token: str, stored: str | None) -> bool:
        if not isinstance(stored, str):
            return False
        expected = self.protect_claim(task_id, worker, token)
        return hmac.compare_digest(expected.encode("utf-8"), stored.encode("utf-8"))

    def protect_verification_ticket(self, worker: str, subscription_id: str, ticket: str) -> str:
        if not self._hub:
            return ticket
        return verification_verifier(
            self._keys(), self._store_id(), worker, subscription_id, ticket,
        )

    # Subscriptions ---------------------------------------------------------
    def seal_subscription_url(self, subscription_id: str, url: str) -> str:
        return self._seal_text("event_subscriptions", subscription_id, "url", url)

    def open_subscription_url(self, subscription_id: str, stored: str) -> str:
        return self._open_text("event_subscriptions", subscription_id, "url", stored)

    def seal_subscription_secret(
        self, subscription_id: str, slot: str, secret: bytes,
    ) -> str | bytes:
        return self._seal_bytes("event_subscriptions", subscription_id, slot, secret)

    def open_subscription_secret(
        self, subscription_id: str, slot: str, stored: str | bytes,
    ) -> bytes:
        return self._open_bytes("event_subscriptions", subscription_id, slot, stored)

    # Hub node identity and invitation records ------------------------------
    def protect_node_invite(self, secret: str) -> str:
        if not self._hub:
            raise HubStorageError("Hub invitation verifiers require a Hub store.")
        return node_invite_verifier(self._keys(), self._store_id(), secret)

    def protect_node_credential(self, secret: str) -> str:
        if not self._hub:
            raise HubStorageError("Hub node verifiers require a Hub store.")
        return node_credential_verifier(self._keys(), self._store_id(), secret)

    def seal_node(self, node_id: str, value: str) -> str:
        return self._seal_text("hub_nodes", node_id, "record", value)

    def open_node(self, node_id: str, stored: str) -> str:
        return self._open_text("hub_nodes", node_id, "record", stored)

    def seal_node_credential(self, node_id: str, value: str) -> str:
        return self._seal_text("hub_node_credentials", node_id, "record", value)

    def open_node_credential(self, node_id: str, stored: str) -> str:
        return self._open_text("hub_node_credentials", node_id, "record", stored)

    def seal_node_invite(self, verifier: str, value: str) -> str:
        return self._seal_text("hub_node_invites", verifier, "record", value)

    def open_node_invite(self, verifier: str, stored: str) -> str:
        return self._open_text("hub_node_invites", verifier, "record", stored)


def encoded_worker(value: str) -> str:
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"))


def _authenticate_task(accessor: RecordAccessor, row: Any) -> None:
    task_id = row["id"]
    state = row["state"]
    terminal = state in RESULT_STATES
    if (
        (row["payload"] is None) != (state == "expired")
        or (row["result"] is not None) != terminal
        or (state == "expired" and row["progress"] is not None)
        or ((terminal or state == "expired") != (row["terminal_at"] is not None))
    ):
        raise HubStorageError("Protected Hub record could not be authenticated.")
    if state != "expired":
        accessor.open_task_payload(task_id, row["payload"])
    if row["progress"] is not None:
        accessor.open_task_progress(task_id, row["progress"])
    if terminal:
        accessor.open_task_result(task_id, row["result"])


def _node_record_json(accessor: RecordAccessor, kind: str, opener, record_id: str, field: str, stored: Any) -> dict[str, Any]:
    raw = opener(record_id, stored)
    try:
        data = json.loads(raw)
    except (TypeError, ValueError):
        raise HubStorageError("Protected Hub record could not be authenticated.") from None
    if not isinstance(data, dict) or data.get("kind") != kind or data.get("version") != 1:
        raise HubStorageError("Protected Hub record could not be authenticated.")
    return data


def _authenticate_node_records(accessor: RecordAccessor, db: Any) -> None:
    nodes: dict[str, dict[str, Any]] = {}
    for row in db.execute("SELECT id, record FROM hub_nodes"):
        node_id = row["id"]
        if not isinstance(node_id, str) or not node_id:
            raise HubStorageError("Protected Hub record could not be authenticated.")
        data = _node_record_json(accessor, "node", accessor.open_node, node_id, "record", row["record"])
        if (
            data.get("id") != node_id
            or not isinstance(data.get("owner"), str) or not data["owner"]
            or isinstance(data.get("generation"), bool)
            or not isinstance(data.get("generation"), int) or data["generation"] < 1
            or data.get("state") not in ("active", "revoked")
            or isinstance(data.get("created_at"), bool) or not isinstance(data.get("created_at"), int)
            or isinstance(data.get("updated_at"), bool) or not isinstance(data.get("updated_at"), int)
        ):
            raise HubStorageError("Protected Hub record could not be authenticated.")
        nodes[node_id] = data
    for row in db.execute(
        "SELECT node_id, verifier, generation, record FROM hub_node_credentials",
    ):
        node_id = row["node_id"]
        verifier = row["verifier"]
        generation = row["generation"]
        data = _node_record_json(
            accessor, "credential", accessor.open_node_credential, node_id, "record", row["record"],
        )
        if (
            data.get("node_id") != node_id or data.get("verifier") != verifier
            or isinstance(data.get("generation"), bool) or not isinstance(data.get("generation"), int)
            or data.get("generation") != generation
            or isinstance(data.get("issued_at"), bool) or not isinstance(data.get("issued_at"), int)
            or not valid_node_credential_lease(data)
            or node_id not in nodes
            or nodes[node_id]["state"] != "active"
            or nodes[node_id]["generation"] != generation
        ):
            raise HubStorageError("Protected Hub record could not be authenticated.")
    for row in db.execute("SELECT verifier, record FROM hub_node_invites"):
        verifier = row["verifier"]
        data = _node_record_json(
            accessor, "invite", accessor.open_node_invite, verifier, "record", row["record"],
        )
        mode = data.get("mode")
        target = data.get("target")
        expected = data.get("expected_generation")
        if (
            data.get("verifier") != verifier
            or not isinstance(data.get("invite_ref"), str) or not data["invite_ref"]
            or not isinstance(data.get("owner"), str) or not data["owner"]
            or mode not in ("enroll", "rotate")
            or data.get("state") not in ("unused", "used", "revoked")
            or isinstance(data.get("expires_at"), bool) or not isinstance(data.get("expires_at"), int)
            or isinstance(data.get("created_at"), bool) or not isinstance(data.get("created_at"), int)
            or (mode == "enroll" and (target is not None or expected is not None))
            or (
                mode == "rotate" and (
                    not isinstance(target, str) or target not in nodes
                    or isinstance(expected, bool) or not isinstance(expected, int) or expected < 1
                )
            )
        ):
            raise HubStorageError("Protected Hub record could not be authenticated.")
        if mode == "rotate" and data.get("state") == "unused":
            node = nodes[target]
            if node["state"] != "active" or node["generation"] != expected:
                raise HubStorageError("Protected Hub record could not be authenticated.")


def _authenticate_records(store: Any, db: Any, *, version: int) -> None:
    accessor = RecordAccessor(store, db)
    for row in db.execute("SELECT * FROM tasks"):
        _authenticate_task(accessor, row)
    for row in db.execute("SELECT request_id, value FROM changes"):
        accessor.open_change_value(row["request_id"], row["value"])
    for row in db.execute(
        "SELECT id, url, secret, previous_secret, rotate_until FROM event_subscriptions",
    ):
        sub_id = row["id"]
        accessor.open_subscription_url(sub_id, row["url"])
        accessor.open_subscription_secret(sub_id, "secret", row["secret"])
        has_previous = row["previous_secret"] is not None
        if has_previous != (row["rotate_until"] is not None):
            raise HubStorageError("Protected Hub record could not be authenticated.")
        if has_previous:
            accessor.open_subscription_secret(sub_id, "previous_secret", row["previous_secret"])
    if version >= 3:
        _authenticate_node_records(accessor, db)


def authenticate_records(store: Any, db: Any, *, version: int) -> None:
    try:
        _authenticate_records(store, db, version=version)
    except HubStorageError:
        raise
    except Exception:
        raise HubStorageError("Protected Hub record could not be authenticated.") from None


def _forget_notices(
    db: Any, batch: str, task: str | None = None, *, notification_id: str | None = None,
) -> None:
    # A sender may still need its receipt. The receipt never needs review content.
    rows = db.execute(
        """SELECT id FROM notifications WHERE batch = ? AND (? IS NULL OR task = ?)
           AND (? IS NULL OR id = ?) AND state NOT IN ('sending', 'uncertain') AND NOT EXISTS (
               SELECT 1 FROM deliveries
               WHERE notification = notifications.id AND state IN ('sending', 'uncertain')
           )""", (batch, task, task, notification_id, notification_id),
    ).fetchall()
    for row in rows:
        db.execute("DELETE FROM deliveries WHERE notification = ?", (row["id"],))
        db.execute("DELETE FROM notifications WHERE id = ?", (row["id"],))


def forget_settled_notice(store: Any, db: Any, notification_id: str) -> None:
    if not store.is_hub:
        return
    row = db.execute(
        "SELECT batch, task FROM notifications WHERE id = ?", (notification_id,),
    ).fetchone()
    if row is None:
        return
    task = row["task"]
    if task is not None:
        if db.execute(
            "SELECT 1 FROM tasks WHERE id = ? AND state = 'expired'", (task,),
        ).fetchone() is None:
            return
    elif db.execute(
        "SELECT 1 FROM tasks WHERE batch = ? AND state != 'expired' LIMIT 1",
        (row["batch"],),
    ).fetchone() is not None:
        return
    _forget_notices(db, row["batch"], task, notification_id=notification_id)


def prune_completed_in(store: Any, db: Any, now: int, limit: int, priority: str | None = None) -> int:
    retention = store.completed_retention
    if not store.is_hub or retention is None:
        return 0
    if isinstance(limit, bool) or not isinstance(limit, int) or limit <= 0:
        raise ValueError("Prune limit must be a positive integer.")
    limit = min(limit, _MAX_RETENTION_DELETE)
    now = int(now)
    cutoff = answer_due_through(now, retention)
    candidates = db.execute(
        f"""SELECT id, batch FROM tasks
           WHERE state IN ({RESULT_STATES_SQL})
             AND terminal_at IS NOT NULL AND terminal_at <= ?
           ORDER BY (batch = ?) DESC, terminal_at, rowid LIMIT ?""",
        (cutoff, priority, limit),
    ).fetchall()
    accessor = RecordAccessor(store, db)
    expired = 0
    for candidate in candidates:
        task_id = candidate["id"]
        batch_id = candidate["batch"]
        # Authenticate protected fields before pruning; a valid format record does
        # not prove later rows are intact.
        _authenticate_task(accessor, db.execute("SELECT * FROM tasks WHERE id = ?", (task_id,)).fetchone())
        owners = [
            row["owner"] for row in db.execute(
                "SELECT owner, local_id FROM dispatcher_batches WHERE ref = ?", (batch_id,),
            )
        ]
        change_rows = db.execute(
            "SELECT request_id, value FROM changes WHERE task = ?", (task_id,),
        ).fetchall()
        for change in change_rows:
            accessor.open_change_value(change["request_id"], change["value"])
            for owner in owners:
                lookup = accessor.tombstone_lookup("change", owner, change["request_id"])
                accessor.mark_tombstone("change", lookup, now)
        db.execute("DELETE FROM changes WHERE task = ?", (task_id,))
        _forget_notices(db, batch_id, task_id)
        db.execute(
            """UPDATE tasks SET state = 'expired', payload = NULL, progress = NULL, result = NULL,
                      claim_token = NULL, claimed_at = NULL, lease_until = NULL, expired_at = ?,
                      review_generation = 0
               WHERE id = ?""",
            (now, task_id),
        )
        expired += 1
        survivor = db.execute(
            "SELECT 1 FROM tasks WHERE batch = ? AND state != 'expired' LIMIT 1", (batch_id,),
        ).fetchone()
        if survivor is None:
            owners_rows = db.execute(
                "SELECT owner, local_id FROM dispatcher_batches WHERE ref = ?", (batch_id,),
            ).fetchall()
            batch_notices = db.execute(
                "SELECT id, event, kind FROM notifications WHERE batch = ?", (batch_id,),
            ).fetchall()
            for notice in batch_notices:
                if notice["kind"] == "manual":
                    for owner_row in owners_rows:
                        lookup = accessor.tombstone_lookup(
                            "ring", owner_row["owner"], notice["event"],
                        )
                        accessor.mark_tombstone("ring", lookup, now)
            _forget_notices(db, batch_id)
            for owner_row in owners_rows:
                lookup = accessor.tombstone_lookup(
                    "batch", owner_row["owner"], owner_row["local_id"],
                )
                accessor.mark_tombstone("batch", lookup, now)
    return expired
