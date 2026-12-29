"""Confirm the enrolled node identity before work, renewing its credential when the lease is due."""

from __future__ import annotations

import hashlib
import json
import os
import secrets
import ssl
from dataclasses import dataclass, field
from pathlib import Path

import httpx

from . import _node_credential, _node_https, _renewal_state
from ._destination import Remote as RemoteDestination
from ._node_credential import NodeCredential
from ._node_https import NodeLease
from ._renewal_state import RenewalIntent, RenewalReady
from ..core._node_protocol import CREDENTIAL_PATTERN, RENEW_PATH
from ..configuration.settings import Config
from ..core.errors import BridgeError, PublicBridgeError


_NODE_TIMEOUT = httpx.Timeout(15.0, connect=5.0)


@dataclass(frozen=True)
class RemoteIdentity:
    destination: RemoteDestination
    credential: str = field(repr=False)
    generation: int | None
    lease: str
    server_time: int | None
    expires_at: int | None
    renewed: bool
    context: ssl.SSLContext = field(repr=False, compare=False)
    blocked_secrets: tuple[str, ...] = field(default=(), repr=False)


class CredentialBusyError(PublicBridgeError):
    """The local credential lock was busy when bounded waiting expired."""


def _pending_error(message: str | None = None) -> PublicBridgeError:
    return PublicBridgeError(
        "REMOTE_RENEWAL_PENDING",
        message or "Renewal is incomplete or uncertain; credential files were kept and no work was sent.",
    )


def _conflict_error(message: str) -> PublicBridgeError:
    return PublicBridgeError("REMOTE_RENEWAL_CONFLICT", message + " no work was sent.")


def _new_candidate(current: str) -> str:
    for _ in range(5):
        candidate = "cred_" + secrets.token_urlsafe(32)
        if CREDENTIAL_PATTERN.fullmatch(candidate) and candidate != current:
            return candidate
    raise _pending_error()


def _probe_bearer(
    client: httpx.Client, origin: str, expected: RemoteDestination, credential: str,
    *, peer_dates: list[int | None] | None = None,
) -> tuple[str, NodeLease | None]:
    try:
        _identity, lease = _node_https.whoami_with_lease(
            client, origin, credential,
            hub_id=expected.hub_id, node_id=expected.node_id, peer_dates=peer_dates,
        )
    except _node_https.CredentialRejected:
        return "rejected", None
    except BridgeError:
        return "uncertain", None
    return "ok", lease


def _valid_candidate_lease(lease: NodeLease | None, intent: RenewalIntent) -> bool:
    return (
        lease is not None and lease.lease in ("fresh", "due")
        and lease.generation == intent.from_generation + 1
        and lease.expires_at is not None
    )


def _promote_candidate_locked(
    config: Config, config_path: str | os.PathLike[str], target: Path,
    primary: NodeCredential, intent: RenewalIntent, lease: NodeLease,
    context: ssl.SSLContext,
) -> RemoteIdentity:
    remote = _node_credential.require_remote(config)
    if primary.credential == intent.candidate:
        current = _node_credential.read_credential(config, config_path)
        if current is None or current.credential != intent.candidate:
            raise _pending_error()
    else:
        _node_credential.persist_credential(
            config, config_path, origin=primary.origin, hub_id=primary.hub_id,
            node_id=primary.node_id, credential=intent.candidate, replacing=True,
        )
    _renewal_state.write_renewal_state(
        target,
        RenewalReady(
            config=_node_credential.bound_config_path(config_path), origin=remote.origin,
            hub_id=primary.hub_id, node_id=primary.node_id,
            generation=lease.generation, expires_at=lease.expires_at,
        ),
    )
    return RemoteIdentity(
        destination=primary.destination, credential=intent.candidate, generation=lease.generation,
        lease=lease.lease, server_time=lease.server_time, expires_at=lease.expires_at,
        renewed=True, context=context,
        blocked_secrets=(primary.credential, intent.candidate),
    )


def _resolve_intent_locked(
    config: Config, config_path: str | os.PathLike[str], target: Path,
    expected: RemoteDestination, primary: NodeCredential, intent: RenewalIntent,
    context: ssl.SSLContext, client: httpx.Client,
    peer_dates: list[int | None] | None = None,
) -> RemoteIdentity:
    remote = _node_credential.require_remote(config)
    _node_credential.validate_state_binding(intent, primary, config, config_path)
    primary_is_candidate = primary.credential == intent.candidate
    if not primary_is_candidate:
        old_tag = hashlib.sha256(primary.credential.encode("utf-8")).hexdigest()
        if old_tag != intent.old_tag:
            raise _conflict_error(
                "Local credential does not match the pending renewal;",
            )
    kind, lease = _probe_bearer(
        client, remote.origin, expected, intent.candidate, peer_dates=peer_dates,
    )
    if kind == "ok":
        if not _valid_candidate_lease(lease, intent):
            raise _pending_error()
        return _promote_candidate_locked(
            config, config_path, target, primary, intent, lease, context,
        )
    if kind != "rejected" or primary_is_candidate:
        raise _pending_error()
    kind_old, old_lease = _probe_bearer(
        client, remote.origin, expected, primary.credential, peer_dates=peer_dates,
    )
    if kind_old != "ok" or old_lease is None:
        raise _pending_error()
    if (
        old_lease.generation != intent.from_generation
        or old_lease.lease not in ("legacy", "due")
    ):
        raise _pending_error()
    body = {
        "destination": expected.public(),
        "generation": intent.from_generation,
        "next_credential": intent.candidate,
    }
    try:
        payload = json.dumps(
            body, ensure_ascii=False, sort_keys=True, separators=(",", ":"),
        ).encode("utf-8")
        _node_https.exchange(
            client, "POST", remote.origin, RENEW_PATH, primary.credential,
            enroll=False, content=payload,
        )
    except (BridgeError, UnicodeError, ValueError, TypeError):
        pass
    kind, lease = _probe_bearer(
        client, remote.origin, expected, intent.candidate, peer_dates=peer_dates,
    )
    if kind == "ok" and _valid_candidate_lease(lease, intent):
        return _promote_candidate_locked(
            config, config_path, target, primary, intent, lease, context,
        )
    raise _pending_error()


def _begin_renewal_locked(
    config: Config, config_path: str | os.PathLike[str], target: Path,
    expected: RemoteDestination, primary: NodeCredential, lease: NodeLease,
    state: RenewalReady | RenewalIntent | None, context: ssl.SSLContext,
    client: httpx.Client, peer_dates: list[int | None] | None = None,
) -> RemoteIdentity:
    remote = _node_credential.require_remote(config)
    if isinstance(state, RenewalIntent):
        raise _pending_error()
    candidate = _new_candidate(primary.credential)
    old_tag = hashlib.sha256(primary.credential.encode("utf-8")).hexdigest()
    intent = RenewalIntent(
        config=_node_credential.bound_config_path(config_path), origin=remote.origin,
        hub_id=primary.hub_id, node_id=primary.node_id,
        from_generation=lease.generation, old_tag=old_tag, candidate=candidate,
    )
    _renewal_state.write_renewal_state(target, intent)
    return _resolve_intent_locked(
        config, config_path, target, expected, primary, intent, context, client,
        peer_dates=peer_dates,
    )


def renew_restored_locked(
    config: Config, config_path: str | os.PathLike[str], target: Path,
    primary: NodeCredential, lease: NodeLease, context: ssl.SSLContext,
) -> None:
    """Renew a restored legacy credential. The caller holds the credential lock and has saved the credential."""
    with httpx.Client(
        verify=context, follow_redirects=False, trust_env=False, timeout=_NODE_TIMEOUT,
    ) as client:
        _begin_renewal_locked(
            config, config_path, target, primary.destination, primary, lease, None, context, client,
        )


def _check_release_binding(
    config: Config, config_path: str | os.PathLike[str], target: Path,
    expected: RemoteDestination, result: RemoteIdentity, *, maintain: bool,
    ca_fingerprint: tuple[int, int, int, int] | None,
) -> None:
    try:
        current = Config.load_verified(Path(config_path))
    except BridgeError:
        raise _conflict_error("Remote configuration changed during the identity check;") from None
    if current != config:
        raise _conflict_error("Remote configuration changed during the identity check;")
    current_target = _node_credential.credential_target(current, config_path, suffix="no work was sent")
    if current_target != target:
        raise _conflict_error("Remote credential path changed during the identity check;")
    remote = _node_credential.require_remote(current)
    if _node_https.ca_fingerprint(remote.ca_file) != ca_fingerprint:
        raise PublicBridgeError(
            "REMOTE_TLS_CONFIG",
            "Configured Hub CA trust changed during the identity check; no work was sent.",
        )
    try:
        primary = _node_credential.read_credential(current, config_path)
    except _renewal_state._LocalCredentialError:
        raise _conflict_error("Local credential changed during the identity check;") from None
    if (
        primary is None or primary.credential != result.credential
        or primary.origin != expected.origin or primary.hub_id != expected.hub_id
        or primary.node_id != expected.node_id
    ):
        raise _conflict_error("Local credential changed during the identity check;")
    try:
        state = _renewal_state.read_renewal_state(
            target, config=_node_credential.bound_config_path(config_path), origin=remote.origin,
        )
    except _renewal_state._LocalCredentialError:
        raise _conflict_error("Local renewal state changed during the identity check;") from None
    if isinstance(state, RenewalIntent):
        raise _pending_error()
    if state is not None:
        _node_credential.validate_state_binding(state, primary, current, config_path)
        if (
            result.generation is None or result.expires_at is None
            or state.generation != result.generation or state.expires_at != result.expires_at
        ):
            raise _conflict_error("Local renewal state does not match the selected credential;")
    elif maintain and result.generation is not None and result.lease in ("fresh", "due"):
        raise _conflict_error("Managed renewal state is missing after confirmation;")


def _normal_identity_flow(
    config: Config, config_path: str | os.PathLike[str], target: Path,
    expected: RemoteDestination, primary: NodeCredential,
    state: RenewalReady | RenewalIntent | None, context: ssl.SSLContext,
    client: httpx.Client, *, maintain: bool,
    peer_dates: list[int | None] | None = None,
) -> RemoteIdentity:
    remote = _node_credential.require_remote(config)
    try:
        identity, lease = _node_https.whoami_with_lease(
            client, remote.origin, primary.credential,
            hub_id=expected.hub_id, node_id=expected.node_id, peer_dates=peer_dates,
        )
    except BridgeError as error:
        raise PublicBridgeError(error.code, str(error) + " No work was sent.") from None
    if (
        identity["origin"], identity["hub_id"], identity["node_id"],
        identity["protocol_version"],
    ) != (
        expected.origin, expected.hub_id, expected.node_id, expected.protocol_version,
    ):
        raise PublicBridgeError(
            "REMOTE_IDENTITY_MISMATCH",
            "Hub identity does not match the expected destination; no work was sent.",
        )
    blocked = (primary.credential,)
    if lease is None:
        if isinstance(state, RenewalReady):
            raise _conflict_error(
                "Hub omitted lease capability for a managed node; refusing a downgrade;",
            )
        return RemoteIdentity(
            destination=expected, credential=primary.credential, generation=None,
            lease="legacy", server_time=None, expires_at=None, renewed=False,
            context=context, blocked_secrets=blocked,
        )
    if lease.lease == "legacy":
        if isinstance(state, RenewalReady):
            raise _conflict_error(
                "Hub returned a legacy lease for a managed node; refusing a downgrade;",
            )
        if not maintain:
            return RemoteIdentity(
                destination=expected, credential=primary.credential,
                generation=lease.generation, lease="legacy",
                server_time=lease.server_time, expires_at=None, renewed=False,
                context=context, blocked_secrets=blocked,
            )
        return _begin_renewal_locked(
            config, config_path, target, expected, primary, lease, state, context, client,
            peer_dates=peer_dates,
        )
    if isinstance(state, RenewalReady):
        if lease.generation < state.generation:
            raise _conflict_error("Hub node generation regressed below the local renewal state;")
        if lease.generation > state.generation:
            raise _conflict_error(
                "Hub node generation advanced without a matching local renewal;",
            )
    elif maintain and lease.lease == "fresh":
        _renewal_state.write_renewal_state(
            target,
            RenewalReady(
                config=_node_credential.bound_config_path(config_path), origin=remote.origin,
                hub_id=primary.hub_id, node_id=primary.node_id,
                generation=lease.generation, expires_at=lease.expires_at,
            ),
        )
    if lease.lease == "due" and maintain:
        return _begin_renewal_locked(
            config, config_path, target, expected, primary, lease, state, context, client,
            peer_dates=peer_dates,
        )
    return RemoteIdentity(
        destination=expected, credential=primary.credential,
        generation=lease.generation, lease=lease.lease,
        server_time=lease.server_time, expires_at=lease.expires_at, renewed=False,
        context=context, blocked_secrets=blocked,
    )


def ensure_remote_identity(
    config_path: str | os.PathLike[str], expected_destination: RemoteDestination, *,
    maintain: bool, peer_dates: list[int | None] | None = None,
) -> RemoteIdentity:
    """Verify or durably renew one node identity under the credential lock."""
    if not isinstance(expected_destination, RemoteDestination):
        raise PublicBridgeError("REMOTE_DESTINATION_REQUIRED", "A verified remote destination is required.")
    path = Path(config_path)
    config = Config.load_verified(path)
    remote = _node_credential.require_remote(config)
    target = _node_credential.credential_target(config, path, suffix="no work was sent")
    destination, primary = _node_credential.bound_credential(
        config, path, expected=expected_destination, pinned=False,
    )
    try:
        if not maintain:
            context, _fingerprint = _node_https.checked_tls_context(remote.ca_file)
            state = _renewal_state.read_renewal_state(
                target, config=_node_credential.bound_config_path(path), origin=remote.origin,
            )
            if state is not None:
                _node_credential.validate_state_binding(state, primary, config, path)
            if isinstance(state, RenewalIntent):
                raise _pending_error()
            with httpx.Client(
                verify=context, follow_redirects=False, trust_env=False, timeout=_NODE_TIMEOUT,
            ) as client:
                return _normal_identity_flow(
                    config, path, target, destination, primary, state, context, client,
                    maintain=False, peer_dates=peer_dates,
                )
        with _renewal_state._credential_lock(target):
            current = Config.load_verified(path)
            if current != config:
                raise _conflict_error("Remote configuration changed during the identity check;")
            config = current
            remote = _node_credential.require_remote(config)
            target = _node_credential.credential_target(config, path, suffix="no work was sent")
            destination, primary = _node_credential.bound_credential(
                config, path, expected=expected_destination, pinned=False,
            )
            state = _renewal_state.read_renewal_state(
                target, config=_node_credential.bound_config_path(path), origin=remote.origin,
            )
            if state is not None:
                _node_credential.validate_state_binding(state, primary, config, path)
            context, fingerprint = _node_https.checked_tls_context(remote.ca_file)
            with httpx.Client(
                verify=context, follow_redirects=False, trust_env=False, timeout=_NODE_TIMEOUT,
            ) as client:
                if isinstance(state, RenewalIntent):
                    result = _resolve_intent_locked(
                        config, path, target, destination, primary, state, context, client,
                        peer_dates=peer_dates,
                    )
                else:
                    result = _normal_identity_flow(
                        config, path, target, destination, primary, state, context, client,
                        maintain=True, peer_dates=peer_dates,
                    )
            _check_release_binding(
                config, path, target, destination, result, maintain=True,
                ca_fingerprint=fingerprint,
            )
            return result
    except _renewal_state._LocalCredentialError as error:
        error_type = CredentialBusyError if isinstance(error, _renewal_state._CredentialLockBusy) else PublicBridgeError
        raise error_type(
            "REMOTE_CREDENTIAL_PROTECTION", str(error) + " No work was sent.",
        ) from None
