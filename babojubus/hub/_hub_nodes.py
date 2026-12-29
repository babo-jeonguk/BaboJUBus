"""Hub-only Dispatcher node invitation, enrollment and identity lifecycle.

Raw invitation secrets and node credentials never enter storage, logs or
configuration. SQLite retains keyed verifiers and sealed records only.
"""

from __future__ import annotations

import json
import os
import secrets
import sqlite3
import stat
import time
from collections.abc import Callable
from dataclasses import dataclass, field
from typing import Any
from urllib.parse import quote

from ..storage._hub_storage import HubStorageError, RecordAccessor
from ..core import _certificate_dates, _expiry
from ..core._node_protocol import (
    CREDENTIAL_LIFETIME_DEFAULT_DAYS,
    CREDENTIAL_LIFETIME_MAX_DAYS,
    CREDENTIAL_LIFETIME_MIN_DAYS,
    CREDENTIAL_PATTERN,
    PROTOCOL_VERSION,
    valid_node_credential_lease,
)
from ..storage._storage import StoreMode, _Store
from ..configuration.settings import Config, canonical_https_origin
from ..core.errors import BridgeError, BridgeRejection


class NodeAuthenticationError(BridgeRejection):
    """Current node bearer, state, generation or lease is no longer authorized."""


class NodeRenewalError(BridgeRejection):
    """Node renewal was rejected without changing authority."""
    code = "RENEW_INVALID"
    message = "Node renewal request is invalid."

    def __init__(self, message: str | None = None):
        super().__init__(self.message if message is None else message)


class NodeDestinationMismatch(NodeRenewalError):
    code = "DESTINATION_MISMATCH"
    message = "Request destination does not match this authenticated Hub node."


class NodeRenewalConflict(NodeRenewalError):
    code = "RENEW_CONFLICT"
    message = "Node renewal conflicts with the current credential."


_MAX_SECRET_LENGTH = 1024
_INVITATION_STATES = frozenset({"unused", "used", "revoked"})
_PRINCIPAL_TOKEN = object()


def _operator_identity() -> str:
    if os.name == "posix":
        return f"posix-uid:{os.getuid()}"
    return f"user:{os.getlogin()}" if hasattr(os, "getlogin") else "local-operator"


def _json_text(value: dict[str, Any]) -> str:
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"))


def _valid_int(value: Any, *, minimum: int = 0) -> bool:
    return not isinstance(value, bool) and isinstance(value, int) and value >= minimum


@dataclass(frozen=True)
class Invitation:
    invitation: str = field(repr=False)
    invite_ref: str
    expires_at: int
    node_id: str | None
    mode: str

    def public(self) -> dict[str, Any]:
        return {
            "invitation": self.invitation,
            "invite_ref": self.invite_ref,
            "expires_at": self.expires_at,
            "node_id": self.node_id,
            "mode": self.mode,
        }


@dataclass(frozen=True)
class Enrollment:
    node_id: str
    credential: str = field(repr=False)
    hub_id: str
    origin: str
    protocol_version: int = PROTOCOL_VERSION

    def public(self) -> dict[str, Any]:
        return {
            "node_id": self.node_id,
            "hub_id": self.hub_id,
            "origin": self.origin,
            "protocol_version": self.protocol_version,
        }

    def response(self) -> dict[str, Any]:
        """One-time enrollment response; callers serve it with no-store headers."""
        return {**self.public(), "credential": self.credential}


@dataclass(frozen=True)
class NodePrincipal:
    hub_id: str
    origin: str
    node_id: str
    generation: int
    protocol_version: int = PROTOCOL_VERSION
    lease: str = field(default="legacy", repr=False, compare=False)
    server_time: int = field(default=0, repr=False, compare=False)
    expires_at: int | None = field(default=None, repr=False, compare=False)
    _token: object = field(default=None, repr=False, compare=False)

    def __post_init__(self) -> None:
        if self._token is not _PRINCIPAL_TOKEN:
            raise TypeError("NodePrincipal instances must come from HubNodes.authenticate().")

    def public(self) -> dict[str, Any]:
        return {
            "hub_id": self.hub_id,
            "origin": self.origin,
            "node_id": self.node_id,
            "protocol_version": self.protocol_version,
        }


class HubNodes:
    """Authenticated Hub node lifecycle backed only by the protected Hub store."""

    def __init__(
        self, store: _Store, *, origin: str, clock=time.time, operator: str | None = None,
        lifetime_days: int = CREDENTIAL_LIFETIME_DEFAULT_DAYS,
    ):
        if not store.is_hub or store.store_id is None:
            raise ValueError("Hub node identities require an opened Hub store.")
        if (
            isinstance(lifetime_days, bool) or not isinstance(lifetime_days, int)
            or not CREDENTIAL_LIFETIME_MIN_DAYS <= lifetime_days <= CREDENTIAL_LIFETIME_MAX_DAYS
        ):
            raise ValueError("Node credential lifetime must be an integer from 30 to 365 days.")
        self._store = store
        self._origin = canonical_https_origin(origin)
        self._clock = clock
        self._operator = operator or _operator_identity()
        self._lifetime_days = lifetime_days

    @property
    def origin(self) -> str:
        return self._origin

    @property
    def hub_id(self) -> str:
        assert self._store.store_id is not None
        return self._store.store_id

    def _open_json(self, accessor: RecordAccessor, table: str, record_id: str, stored: Any) -> dict[str, Any]:
        try:
            if table == "node":
                raw = accessor.open_node(record_id, stored)
            elif table == "credential":
                raw = accessor.open_node_credential(record_id, stored)
            elif table == "invite":
                raw = accessor.open_node_invite(record_id, stored)
            else:  # pragma: no cover - internal guard
                raise HubStorageError("Protected Hub record could not be authenticated.")
            data = json.loads(raw)
        except (HubStorageError, TypeError, ValueError):
            raise HubStorageError("Protected Hub record could not be authenticated.") from None
        if not isinstance(data, dict) or data.get("version") != 1:
            raise HubStorageError("Protected Hub record could not be authenticated.")
        expected_kind = {"node": "node", "credential": "credential", "invite": "invite"}[table]
        if data.get("kind") != expected_kind:
            raise HubStorageError("Protected Hub record could not be authenticated.")
        return data

    def _node_row(self, db, node_id: str):
        return db.execute("SELECT id, record FROM hub_nodes WHERE id = ?", (node_id,)).fetchone()

    def _open_node(self, accessor: RecordAccessor, row: Any) -> dict[str, Any]:
        data = self._open_json(accessor, "node", row["id"], row["record"])
        if (
            data.get("id") != row["id"]
            or not isinstance(data.get("owner"), str) or not data["owner"]
            or not _valid_int(data.get("generation"), minimum=1)
            or data.get("state") not in ("active", "revoked")
            or not _valid_int(data.get("created_at"))
            or not _valid_int(data.get("updated_at"))
        ):
            raise HubStorageError("Protected Hub record could not be authenticated.")
        return data

    def _open_credential(self, accessor: RecordAccessor, row: Any) -> dict[str, Any]:
        data = self._open_json(accessor, "credential", row["node_id"], row["record"])
        if (
            data.get("node_id") != row["node_id"]
            or data.get("verifier") != row["verifier"]
            or not _valid_int(data.get("generation"), minimum=1)
            or data.get("generation") != row["generation"]
            or not _valid_int(data.get("issued_at"))
            or not valid_node_credential_lease(data)
        ):
            raise HubStorageError("Protected Hub record could not be authenticated.")
        return data

    @staticmethod
    def _lease_state(credential: dict[str, Any], now: int) -> tuple[str, int | None]:
        if "expires_at" not in credential:
            return "legacy", None
        expires_at = credential["expires_at"]
        if now >= expires_at:
            return "expired", expires_at
        renew_at = expires_at - (expires_at - credential["issued_at"]) // 3
        return ("due" if now >= renew_at else "fresh"), expires_at

    def _live_credential(self, accessor: RecordAccessor, db, row: Any, now: int):
        credential = self._open_credential(accessor, row)
        node_row = self._node_row(db, row["node_id"])
        if node_row is None:
            raise HubStorageError("Protected Hub record could not be authenticated.")
        node = self._open_node(accessor, node_row)
        if (
            node["state"] != "active"
            or node["id"] != row["node_id"]
            or node["generation"] != credential["generation"]
            or row["generation"] != credential["generation"]
        ):
            raise NodeAuthenticationError("Node authentication required.")
        lease, expires_at = self._lease_state(credential, now)
        if lease == "expired":
            raise NodeAuthenticationError("Node authentication required.")
        return node, credential, lease, expires_at

    def _open_invite(self, accessor: RecordAccessor, row: Any) -> dict[str, Any]:
        data = self._open_json(accessor, "invite", row["verifier"], row["record"])
        mode = data.get("mode")
        target = data.get("target")
        expected = data.get("expected_generation")
        if (
            data.get("verifier") != row["verifier"]
            or not isinstance(data.get("invite_ref"), str) or not data["invite_ref"]
            or not isinstance(data.get("owner"), str) or not data["owner"]
            or mode not in ("enroll", "rotate")
            or data.get("state") not in _INVITATION_STATES
            or not _valid_int(data.get("expires_at"))
            or not _valid_int(data.get("created_at"))
            or (mode == "enroll" and (target is not None or expected is not None))
            or (
                mode == "rotate" and (
                    not isinstance(target, str) or not target
                    or not _valid_int(expected, minimum=1)
                )
            )
        ):
            raise HubStorageError("Protected Hub record could not be authenticated.")
        return data

    def _update_invite(self, accessor: RecordAccessor, db, row: Any, data: dict[str, Any]) -> None:
        stored = accessor.seal_node_invite(row["verifier"], _json_text(data))
        db.execute(
            "UPDATE hub_node_invites SET record = ? WHERE verifier = ?",
            (stored, row["verifier"]),
        )

    def _invalidate_rotation_invites(
        self, accessor: RecordAccessor, db, node_id: str, now: int, *, exclude: str | None = None,
    ) -> None:
        for row in db.execute("SELECT verifier, record FROM hub_node_invites").fetchall():
            if row["verifier"] == exclude:
                continue
            data = self._open_invite(accessor, row)
            if data["mode"] == "rotate" and data["target"] == node_id and data["state"] == "unused":
                data["state"] = "revoked"
                data["revoked_at"] = now
                self._update_invite(accessor, db, row, data)

    def _new_node_id(self, db) -> str:
        for _ in range(5):
            node_id = "node_" + secrets.token_hex(12)
            if self._node_row(db, node_id) is None:
                return node_id
        raise HubStorageError("Could not allocate a Hub node identity.")

    def _new_credential(
        self, accessor: RecordAccessor, db, node_id: str, generation: int, now: int,
        *, managed: bool = False,
    ) -> tuple[str, str]:
        for _ in range(5):
            secret = "cred_" + secrets.token_urlsafe(32)
            if not CREDENTIAL_PATTERN.fullmatch(secret):
                continue
            verifier = accessor.protect_node_credential(secret)
            if db.execute(
                "SELECT 1 FROM hub_node_credentials WHERE verifier = ?", (verifier,),
            ).fetchone() is None:
                record = {
                    "version": 1,
                    "kind": "credential",
                    "node_id": node_id,
                    "verifier": verifier,
                    "generation": generation,
                    "issued_at": now,
                }
                if managed:
                    record["expires_at"] = now + self._lifetime_days * 86400
                stored = accessor.seal_node_credential(node_id, _json_text(record))
                return secret, stored
        raise HubStorageError("Could not allocate a Hub node credential.")

    def issue_invite(
        self, target: str | None = None, ttl: int = 3600, *, now: int | None = None,
        publish: Callable[[Invitation], Any] | None = None,
    ) -> Invitation:
        if isinstance(ttl, bool) or not isinstance(ttl, int) or ttl <= 0:
            raise ValueError("Invitation TTL must be a positive integer number of seconds.")
        if target is not None and (not isinstance(target, str) or not target):
            raise ValueError("Expected a Hub node ID.")
        with self._store.transaction() as db:
            timestamp = int(self._clock() if now is None else now)
            accessor = self._store.accessor(db)
            mode = "enroll"
            expected_generation = None
            node_id = target
            owner = self._operator
            if target is not None:
                row = self._node_row(db, target)
                if row is None:
                    raise BridgeRejection("Unknown Hub node.")
                node_data = self._open_node(accessor, row)
                if node_data["state"] != "active":
                    raise BridgeRejection("Hub node is revoked.")
                mode = "rotate"
                expected_generation = node_data["generation"]
                owner = node_data["owner"]
            for _ in range(5):
                secret = "inv_" + secrets.token_urlsafe(32)
                verifier = accessor.protect_node_invite(secret)
                if db.execute(
                    "SELECT 1 FROM hub_node_invites WHERE verifier = ?", (verifier,),
                ).fetchone() is None:
                    break
            else:  # pragma: no cover - randomized collision guard
                raise HubStorageError("Could not allocate a Hub invitation.")
            invite_ref = "iref_" + secrets.token_hex(8)
            expires_at = timestamp + ttl
            record = {
                "version": 1,
                "kind": "invite",
                "verifier": verifier,
                "invite_ref": invite_ref,
                "mode": mode,
                "target": node_id,
                "expected_generation": expected_generation,
                "owner": owner,
                "state": "unused",
                "expires_at": expires_at,
                "created_at": timestamp,
                "used_at": None,
                "revoked_at": None,
            }
            stored = accessor.seal_node_invite(verifier, _json_text(record))
            db.execute(
                "INSERT INTO hub_node_invites(verifier, record) VALUES (?, ?)",
                (verifier, stored),
            )
            invitation = Invitation(secret, invite_ref, expires_at, node_id, mode)
            if publish is not None:
                publish(invitation)
        return invitation

    def rotate(
        self, node_id: str, ttl: int = 3600, *, now: int | None = None,
        publish: Callable[[Invitation], Any] | None = None,
    ) -> Invitation:
        if not isinstance(node_id, str) or not node_id:
            raise ValueError("Expected a Hub node ID.")
        return self.issue_invite(target=node_id, ttl=ttl, now=now, publish=publish)

    def redeem(self, secret: str, *, now: int | None = None) -> Enrollment:
        if not isinstance(secret, str) or not secret or len(secret) > _MAX_SECRET_LENGTH:
            raise BridgeRejection("Invitation is invalid or expired.")
        with self._store.transaction() as db:
            timestamp = int(self._clock() if now is None else now)
            accessor = self._store.accessor(db)
            verifier = accessor.protect_node_invite(secret)
            row = db.execute(
                "SELECT verifier, record FROM hub_node_invites WHERE verifier = ?", (verifier,),
            ).fetchone()
            if row is None:
                raise BridgeRejection("Invitation is invalid or expired.")
            try:
                invite = self._open_invite(accessor, row)
            except HubStorageError:
                raise BridgeRejection("Invitation is invalid or expired.") from None
            if invite["state"] != "unused" or timestamp >= invite["expires_at"]:
                raise BridgeRejection("Invitation is invalid or expired.")
            if invite["mode"] == "enroll":
                node_id = self._new_node_id(db)
                generation = 1
                owner = invite["owner"]
                created_at = timestamp
                credential, credential_stored = self._new_credential(
                    accessor, db, node_id, generation, timestamp,
                )
                node_record = {
                    "version": 1,
                    "kind": "node",
                    "id": node_id,
                    "owner": owner,
                    "generation": generation,
                    "state": "active",
                    "created_at": created_at,
                    "updated_at": timestamp,
                    "invite_ref": invite["invite_ref"],
                }
                db.execute(
                    "INSERT INTO hub_nodes(id, record) VALUES (?, ?)",
                    (node_id, accessor.seal_node(node_id, _json_text(node_record))),
                )
                db.execute(
                    "INSERT INTO hub_node_credentials(node_id, verifier, generation, record) "
                    "VALUES (?, ?, ?, ?)",
                    (node_id, accessor.protect_node_credential(credential), generation, credential_stored),
                )
            else:
                node_id = invite["target"]
                node_row = self._node_row(db, node_id)
                if node_row is None:
                    raise BridgeRejection("Invitation is invalid or expired.")
                try:
                    node_data = self._open_node(accessor, node_row)
                except HubStorageError:
                    raise BridgeRejection("Invitation is invalid or expired.") from None
                if (
                    node_data["state"] != "active"
                    or node_data["generation"] != invite["expected_generation"]
                ):
                    raise BridgeRejection("Invitation is invalid or expired.")
                credential_row = db.execute(
                    "SELECT node_id, verifier, generation, record FROM hub_node_credentials WHERE node_id = ?",
                    (node_id,),
                ).fetchone()
                if credential_row is None:
                    raise BridgeRejection("Invitation is invalid or expired.")
                try:
                    current_credential = self._open_credential(accessor, credential_row)
                except HubStorageError:
                    raise BridgeRejection("Invitation is invalid or expired.") from None
                if credential_row["generation"] != node_data["generation"]:
                    raise BridgeRejection("Invitation is invalid or expired.")
                managed = "expires_at" in current_credential
                generation = node_data["generation"] + 1
                credential, credential_stored = self._new_credential(
                    accessor, db, node_id, generation, timestamp, managed=managed,
                )
                db.execute("DELETE FROM hub_node_credentials WHERE node_id = ?", (node_id,))
                db.execute(
                    "INSERT INTO hub_node_credentials(node_id, verifier, generation, record) "
                    "VALUES (?, ?, ?, ?)",
                    (node_id, accessor.protect_node_credential(credential), generation, credential_stored),
                )
                node_data["generation"] = generation
                node_data["updated_at"] = timestamp
                node_data["invite_ref"] = invite["invite_ref"]
                db.execute(
                    "UPDATE hub_nodes SET record = ? WHERE id = ?",
                    (accessor.seal_node(node_id, _json_text(node_data)), node_id),
                )
                self._invalidate_rotation_invites(
                    accessor, db, node_id, timestamp, exclude=verifier,
                )
            invite["state"] = "used"
            invite["used_at"] = timestamp
            self._update_invite(accessor, db, row, invite)
        return Enrollment(
            node_id=node_id,
            credential=credential,
            hub_id=self.hub_id,
            origin=self._origin,
            protocol_version=PROTOCOL_VERSION,
        )

    def authenticate(self, bearer: str) -> NodePrincipal:
        if not isinstance(bearer, str) or not CREDENTIAL_PATTERN.fullmatch(bearer):
            raise NodeAuthenticationError("Node authentication required.")
        with self._store.transaction(read_only=True) as db:
            now = int(self._clock())
            accessor = self._store.accessor(db)
            verifier = accessor.protect_node_credential(bearer)
            row = db.execute(
                "SELECT node_id, verifier, generation, record FROM hub_node_credentials WHERE verifier = ?",
                (verifier,),
            ).fetchone()
            if row is None:
                raise NodeAuthenticationError("Node authentication required.")
            try:
                _node, credential, lease, expires_at = self._live_credential(accessor, db, row, now)
            except HubStorageError:
                raise NodeAuthenticationError("Node authentication required.") from None
            return NodePrincipal(
                hub_id=self.hub_id,
                origin=self._origin,
                node_id=row["node_id"],
                generation=credential["generation"],
                protocol_version=PROTOCOL_VERSION,
                lease=lease,
                server_time=now,
                expires_at=expires_at,
                _token=_PRINCIPAL_TOKEN,
            )

    def list_nodes(self, *, now: int | None = None) -> list[dict[str, Any]]:
        timestamp = int(self._clock() if now is None else now)
        with self._store.transaction(read_only=True) as db:
            accessor = self._store.accessor(db)
            pending: dict[str, int] = {}
            for row in db.execute("SELECT verifier, record FROM hub_node_invites"):
                invite = self._open_invite(accessor, row)
                if (
                    invite["mode"] == "rotate" and invite["state"] == "unused"
                    and timestamp < invite["expires_at"]
                ):
                    target = invite["target"]
                    expires = invite["expires_at"]
                    pending[target] = max(pending.get(target, 0), expires)
            nodes = []
            for row in db.execute("SELECT id, record FROM hub_nodes ORDER BY id"):
                node = self._open_node(accessor, row)
                nodes.append({
                    "node_id": node["id"],
                    "state": node["state"],
                    "generation": node["generation"],
                    "created_at": node["created_at"],
                    "updated_at": node["updated_at"],
                    "pending_invitation_expires_at": pending.get(node["id"]),
                })
            return nodes

    def revoke(self, node_id: str, *, now: int | None = None) -> dict[str, Any]:
        if not isinstance(node_id, str) or not node_id:
            raise ValueError("Expected a Hub node ID.")
        with self._store.transaction() as db:
            timestamp = int(self._clock() if now is None else now)
            accessor = self._store.accessor(db)
            row = self._node_row(db, node_id)
            if row is None:
                raise BridgeRejection("Unknown Hub node.")
            node = self._open_node(accessor, row)
            node["state"] = "revoked"
            node["updated_at"] = timestamp
            db.execute(
                "UPDATE hub_nodes SET record = ? WHERE id = ?",
                (accessor.seal_node(node_id, _json_text(node)), node_id),
            )
            db.execute("DELETE FROM hub_node_credentials WHERE node_id = ?", (node_id,))
            self._invalidate_rotation_invites(accessor, db, node_id, timestamp)
        return {"node_id": node_id, "state": "revoked", "generation": node["generation"]}

    def authorize_principal_in(self, db, principal: NodePrincipal) -> None:
        """Recheck the immutable principal, generation and live lease inside a work transaction."""
        if (
            not isinstance(principal, NodePrincipal) or principal._token is not _PRINCIPAL_TOKEN
            or principal.hub_id != self.hub_id or principal.origin != self._origin
            or principal.protocol_version != PROTOCOL_VERSION
        ):
            raise NodeAuthenticationError("Node authentication required.")
        now = int(self._clock())
        row = db.execute(
            "SELECT node_id, verifier, generation, record FROM hub_node_credentials WHERE node_id = ?",
            (principal.node_id,),
        ).fetchone()
        if row is None:
            raise NodeAuthenticationError("Node authentication required.")
        try:
            node, credential, _lease, _expires = self._live_credential(
                self._store.accessor(db), db, row, now,
            )
        except HubStorageError:
            raise NodeAuthenticationError("Node authentication required.") from None
        if node["generation"] != principal.generation or credential["generation"] != principal.generation:
            raise NodeAuthenticationError("Node authentication required.")

    def renew(
        self, current: str, expected_destination: dict[str, Any],
        expected_generation: int, candidate: str,
    ) -> NodePrincipal:
        """Replace the current credential once, only while legacy or due and unexpired."""
        if not isinstance(current, str) or not CREDENTIAL_PATTERN.fullmatch(current):
            raise NodeAuthenticationError("Node authentication required.")
        if (
            not isinstance(candidate, str) or not CREDENTIAL_PATTERN.fullmatch(candidate)
            or isinstance(expected_generation, bool) or not isinstance(expected_generation, int)
            or expected_generation < 1
        ):
            raise NodeRenewalError()
        with self._store.transaction() as db:
            now = int(self._clock())
            accessor = self._store.accessor(db)
            verifier = accessor.protect_node_credential(current)
            row = db.execute(
                "SELECT node_id, verifier, generation, record FROM hub_node_credentials WHERE verifier = ?",
                (verifier,),
            ).fetchone()
            if row is None:
                raise NodeAuthenticationError("Node authentication required.")
            try:
                node, credential, lease, _expires = self._live_credential(
                    accessor, db, row, now,
                )
            except HubStorageError:
                raise NodeAuthenticationError("Node authentication required.") from None
            expected = {
                "kind": "remote", "origin": self._origin, "hub_id": self.hub_id,
                "node_id": row["node_id"], "protocol_version": PROTOCOL_VERSION,
            }
            if (
                not isinstance(expected_destination, dict)
                or set(expected_destination) != set(expected)
                or any(
                    not isinstance(expected_destination.get(field), str)
                    for field in ("kind", "origin", "hub_id", "node_id")
                )
                or type(expected_destination.get("protocol_version")) is not int
                or expected_destination != expected
            ):
                raise NodeDestinationMismatch()
            if expected_generation != credential["generation"]:
                raise NodeRenewalConflict()
            if lease not in ("legacy", "due"):
                raise NodeRenewalConflict()
            if candidate == current:
                raise NodeRenewalConflict()
            new_verifier = accessor.protect_node_credential(candidate)
            if db.execute(
                "SELECT 1 FROM hub_node_credentials WHERE verifier = ?", (new_verifier,),
            ).fetchone() is not None:
                raise NodeRenewalConflict()
            generation = node["generation"] + 1
            expires_at = now + self._lifetime_days * 86400
            record = {
                "version": 1, "kind": "credential", "node_id": row["node_id"],
                "verifier": new_verifier, "generation": generation,
                "issued_at": now, "expires_at": expires_at,
            }
            stored = accessor.seal_node_credential(row["node_id"], _json_text(record))
            updated = db.execute(
                "UPDATE hub_node_credentials SET verifier = ?, generation = ?, record = ? "
                "WHERE node_id = ? AND generation = ? AND verifier = ?",
                (new_verifier, generation, stored,
                 row["node_id"], row["generation"], row["verifier"]),
            )
            if updated.rowcount != 1:
                raise NodeRenewalConflict()
            node["generation"] = generation
            node["updated_at"] = now
            node_updated = db.execute(
                "UPDATE hub_nodes SET record = ? WHERE id = ?",
                (accessor.seal_node(row["node_id"], _json_text(node)), row["node_id"]),
            )
            if node_updated.rowcount != 1:
                raise HubStorageError("Protected Hub record could not be authenticated.")
            self._invalidate_rotation_invites(accessor, db, row["node_id"], now)
            return NodePrincipal(
                hub_id=self.hub_id, origin=self._origin, node_id=row["node_id"],
                generation=generation, protocol_version=PROTOCOL_VERSION,
                lease="fresh", server_time=now, expires_at=expires_at,
                _token=_PRINCIPAL_TOKEN,
            )

    def queue_for(self, principal: NodePrincipal, *, clock=time.time):
        """Bind an owner-scoped Hub Dispatcher queue that rechecks the live principal."""
        if not isinstance(principal, NodePrincipal) or principal._token is not _PRINCIPAL_TOKEN:
            raise TypeError("A verified NodePrincipal is required.")
        if (
            principal.hub_id != self.hub_id or principal.origin != self._origin
            or principal.protocol_version != PROTOCOL_VERSION
        ):
            raise BridgeRejection("Node principal does not belong to this Hub.")
        from ..queue.queue import HubQueue
        return HubQueue(
            self._store, principal.node_id, clock=clock,
            authorize=lambda db: self.authorize_principal_in(db, principal),
        )


def _inventory_in_db(nodes: HubNodes, store: _Store, db, now: int) -> dict[str, Any]:
    accessor = store.accessor(db)
    credentials: dict[str, dict[str, Any]] = {}
    for row in db.execute("SELECT node_id, verifier, generation, record FROM hub_node_credentials"):
        credential = nodes._open_credential(accessor, row)
        if row["node_id"] in credentials:
            raise HubStorageError("Protected Hub record could not be authenticated.")
        credentials[row["node_id"]] = credential
    last_unused = None
    for row in db.execute("SELECT verifier, record FROM hub_node_invites"):
        invite = nodes._open_invite(accessor, row)
        if invite["state"] == "unused":
            expires_at = invite["expires_at"]
            last_unused = expires_at if last_unused is None else max(last_unused, expires_at)
    entries = []
    for row in db.execute("SELECT id, record FROM hub_nodes ORDER BY id"):
        node = nodes._open_node(accessor, row)
        entry = {
            "node_id": node["id"], "state": node["state"], "generation": node["generation"],
            "lease": "revoked", "expires_at": None,
        }
        if node["state"] == "active":
            credential = credentials.get(node["id"])
            if (
                credential is None or credential["generation"] != node["generation"]
            ):
                raise HubStorageError("Protected Hub record could not be authenticated.")
            lease, expires_at = nodes._lease_state(credential, now)
            entry["lease"] = lease
            entry["expires_at"] = expires_at
        entries.append(entry)
    return {"nodes": entries, "last_unused_invite_expires_at": last_unused}


def read_only_inventory(config: Config, *, clock=time.time) -> dict[str, Any]:
    """Open the existing Hub database read-only and return authenticated node/invite expiry data."""
    if config.mode != "hub" or config.hub is None:
        raise BridgeError("HUB_MODE_REQUIRED", "Hub mode configuration is required.")
    database = os.path.abspath(config.database)
    try:
        info = os.lstat(database)
    except FileNotFoundError:
        raise HubStorageError("Hub database is missing.") from None
    except OSError:
        raise HubStorageError("Hub database is inaccessible.") from None
    if not stat.S_ISREG(info.st_mode) or stat.S_ISLNK(info.st_mode):
        raise HubStorageError("Hub database is not a regular file.")
    for suffix in ("-wal", "-shm", "-journal"):
        sidecar = database + suffix
        try:
            sidecar_info = os.lstat(sidecar)
        except FileNotFoundError:
            continue
        except OSError:
            raise HubStorageError("Hub database sidecar is inaccessible.") from None
        if (
            not stat.S_ISREG(sidecar_info.st_mode) or stat.S_ISLNK(sidecar_info.st_mode)
            or sidecar_info.st_nlink != 1
        ):
            raise HubStorageError("Hub database sidecar is unsuitable.")
    if os.path.lexists(database + "-journal"):
        raise HubStorageError("Hub database has a rollback journal.")
    uri = "file:" + quote(database, safe="/") + "?mode=ro"
    try:
        db = sqlite3.connect(uri, uri=True, timeout=5)
    except sqlite3.Error:
        raise HubStorageError("Hub database is unsuitable.") from None
    db.row_factory = sqlite3.Row
    try:
        try:
            db.execute("PRAGMA foreign_keys = ON")
            db.execute("PRAGMA temp_store = MEMORY")
            db.execute("PRAGMA query_only = ON")
            db.execute("BEGIN")
        except sqlite3.Error:
            raise HubStorageError("Hub database is unsuitable.") from None
        store = _Store.for_existing_image(
            database, mode=StoreMode.HUB, key_source=config.hub.key_file,
            completed_retention=config.completed_retention, clock=clock,
        )
        try:
            store.verify_hub_image(db, expected_store_id=None)
        except HubStorageError:
            raise
        except Exception:
            raise HubStorageError("Hub database could not be verified.") from None
        nodes = HubNodes(
            store, origin=config.hub.origin, clock=clock,
            lifetime_days=config.hub.node_credential_lifetime_days,
        )
        try:
            return _inventory_in_db(nodes, store, db, int(clock()))
        except HubStorageError:
            raise
        except sqlite3.Error:
            raise HubStorageError("Hub database could not be read.") from None
    finally:
        try:
            if db.in_transaction:
                db.rollback()
        except sqlite3.Error:
            pass
        db.close()


def hub_credential_health(
    config: Config, *, public_cert: str | os.PathLike[str] | None = None, clock=time.time,
) -> dict[str, Any]:
    """Build the local operator Hub report from read-only storage and public certs only."""
    if config.mode != "hub" or config.hub is None:
        raise BridgeError("HUB_MODE_REQUIRED", "Hub mode configuration is required.")
    now = int(clock())
    checks: list[dict[str, Any]] = []
    last_unused = None
    try:
        inventory = read_only_inventory(config, clock=clock)
    except (HubStorageError, ValueError, OSError, sqlite3.Error):
        checks.append(_expiry.make_check("node", "HUB_STORAGE_UNVERIFIED", "unverified"))
    else:
        last_unused = inventory["last_unused_invite_expires_at"]
        for entry in inventory["nodes"]:
            if entry["state"] == "revoked":
                checks.append(_expiry.node_check(
                    "revoked", None,
                    node_id=entry["node_id"], generation=entry["generation"],
                ))
                continue
            expires_at = entry["expires_at"]
            remaining = None if expires_at is None else expires_at - now
            checks.append(_expiry.node_check(
                entry["lease"], remaining,
                node_id=entry["node_id"], generation=entry["generation"],
            ))

    def certificate_check(subject: str, path: str | os.PathLike[str]) -> dict[str, Any]:
        try:
            expires_at = _certificate_dates.public_certificate_expiry(path)
        except _certificate_dates.CertificateError:
            return _expiry.make_check(subject, "TLS_UNVERIFIED", "unverified")
        return _expiry.tls_check(subject, expires_at, now)

    listen = config.hub.listen
    if listen.mode == "direct-tls" and listen.tls is not None:
        checks.append(certificate_check("hub_tls", listen.tls.cert_file))
    if public_cert is not None:
        checks.append(certificate_check("public_tls", public_cert))
    elif listen.mode == "ingress":
        checks.append(_expiry.tls_check("public_tls", None, now))
    return _expiry.build_report("hub", checks, last_unused)
