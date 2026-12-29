"""Dispatcher node enrollment, connection status and work delivery to a Hub over verified HTTPS."""

from __future__ import annotations

import json
import os
import time
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import httpx

from . import _node_credential, _node_https, _remote_identity, _renewal_state
from ._destination import Remote as RemoteDestination
from ._node_credential import NodeCredential
from ._renewal_state import RenewalIntent, RenewalReady
from ..core import _expiry, _work_protocol
from ..core._encoding import MAX_WORK_REQUEST_BYTES
from ..core._node_protocol import CREDENTIAL_PATTERN, ENROLL_PATH, IDENTITY_PATTERN, PROTOCOL_VERSION
from ..configuration.settings import Config, canonical_https_origin
from ..core.errors import BridgeError, PublicBridgeError


# Compatibility alias; the shared v1 contract owns the path table.
WORK_PATHS = _work_protocol.WORK_PATHS
_MAX_INVITATION_CHARS = 1024
_REDIRECTED_READ_LIMIT = _MAX_INVITATION_CHARS + 2 + 1


@dataclass(frozen=True)
class _EnrollmentResponse:
    node_id: str
    credential: str = field(repr=False)
    hub_id: str
    origin: str
    protocol_version: int


def trust_notice(origin: str) -> str:
    return (
        f"Hub destination: {origin}\n"
        "Trust boundary: the Hub stores task content and worker credentials in its protected store. "
        "Continue only for the intended self-hosted Hub whose HTTPS certificate and hostname verify. "
        "The invitation grants one Dispatcher node identity and is sent only in a request header; "
        "it is never saved in configuration, logs or command-line arguments.\n"
        "Enter the one-time invitation through hidden input:"
    )


def read_invitation(stdin, *, prompt_input=None) -> str:
    if stdin is not None and stdin.isatty():
        import getpass
        import sys
        import warnings
        try:
            with warnings.catch_warnings():
                warnings.simplefilter("error", getpass.GetPassWarning)
                value = getpass.getpass("Hub invitation: ", stream=sys.stderr)
        except getpass.GetPassWarning:
            raise BridgeError(
                "REMOTE_SECURE_INPUT_UNAVAILABLE",
                "Cannot disable terminal echo for the Hub invitation; use protected stdin redirection instead.",
            ) from None
    else:
        if stdin is None:
            value = ""
        else:
            raw = stdin.readline(_REDIRECTED_READ_LIMIT)
            if not isinstance(raw, str):
                raw = ""
            if len(raw) > _REDIRECTED_READ_LIMIT:
                raise BridgeError("INVITATION_REQUIRED", "The Hub invitation input is too long.")
            if raw.endswith("\r\n"):
                content = raw[:-2]
            elif raw.endswith(("\n", "\r")):
                content = raw[:-1]
            else:
                content = raw
            if len(content) > _MAX_INVITATION_CHARS:
                raise BridgeError("INVITATION_REQUIRED", "The Hub invitation input is too long.")
            value = content.strip()
    value = value.strip() if isinstance(value, str) else ""
    if not value:
        raise BridgeError("INVITATION_REQUIRED", "A Hub invitation is required on hidden input.")
    if len(value) > _MAX_INVITATION_CHARS:
        raise BridgeError("INVITATION_REQUIRED", "The Hub invitation input is too long.")
    return value




def _parse_enrollment(document: dict[str, Any], expected_origin: str) -> _EnrollmentResponse:
    node_id = document.get("node_id")
    credential = document.get("credential")
    hub_id = document.get("hub_id")
    origin = document.get("origin")
    protocol_version = document.get("protocol_version")
    if (
        not isinstance(node_id, str) or not IDENTITY_PATTERN.fullmatch(node_id)
        or not isinstance(credential, str) or not CREDENTIAL_PATTERN.fullmatch(credential)
        or not isinstance(hub_id, str) or not IDENTITY_PATTERN.fullmatch(hub_id)
        or not isinstance(origin, str)
        or isinstance(protocol_version, bool) or protocol_version != PROTOCOL_VERSION
    ):
        raise _node_https.IncompleteEnrollment()
    try:
        canonical = canonical_https_origin(origin)
    except ValueError:
        raise _node_https.IncompleteEnrollment() from None
    if canonical != expected_origin:
        raise _node_https.IncompleteEnrollment()
    return _EnrollmentResponse(node_id, credential, hub_id, canonical, protocol_version)


class _RemoteBodyError(Exception):
    pass


def _latest_peer_expiry(peer_dates: list[int | None]) -> int | None:
    for value in reversed(peer_dates):
        if value is not None:
            return value
    return None


def _diagnostic_node_check(
    error: BridgeError, config: Config, config_path: str | os.PathLike[str], now: int,
) -> dict[str, Any]:
    code = error.code
    if code == "REMOTE_AUTH_REJECTED":
        remote = _node_credential.require_remote(config)
        ready = None
        try:
            state = _renewal_state.read_renewal_state(
                Path(remote.credential_file),
                config=_node_credential.bound_config_path(config_path), origin=remote.origin,
            )
            if isinstance(state, RenewalReady):
                ready = state
        except (_renewal_state._LocalCredentialError, OSError):
            ready = None
        if ready is not None and ready.expires_at <= now:
            return _expiry.make_check("node", "NODE_EXPIRED", "failed", 0)
        return _expiry.make_check("node", "NODE_AUTH_REQUIRED", "failed")
    if code == "REMOTE_RENEWAL_PENDING":
        return _expiry.make_check("node", "RENEWAL_PENDING", "unverified")
    if code == "REMOTE_RENEWAL_CONFLICT":
        return _expiry.make_check("node", "GENERATION_CONFLICT", "failed")
    if code == "REMOTE_IDENTITY_MISMATCH":
        return _expiry.make_check("node", "DESTINATION_CHANGED", "failed")
    if code == "REMOTE_DISPATCH_UNAVAILABLE":
        target = Path(_node_credential.require_remote(config).credential_file)
        try:
            os.lstat(target)
        except FileNotFoundError:
            return _expiry.make_check("node", "NODE_CREDENTIAL_MISSING", "failed")
        except OSError:
            pass
        return _expiry.make_check("node", "NODE_STATE_UNVERIFIED", "unverified")
    if code == "REMOTE_CREDENTIAL_PROTECTION":
        if isinstance(error, _remote_identity.CredentialBusyError):
            return _expiry.make_check("node", "HUB_BUSY", "unverified")
        return _expiry.make_check("node", "NODE_STATE_UNVERIFIED", "unverified")
    if code == "REMOTE_CREDENTIAL_CONFLICT":
        return _expiry.make_check("node", "NODE_STATE_UNVERIFIED", "unverified")
    if code == "REMOTE_DESTINATION_MISMATCH":
        return _expiry.make_check("node", "DESTINATION_CHANGED", "failed")
    if code in ("REMOTE_TLS_UNVERIFIED", "REMOTE_TLS_CONFIG"):
        return _expiry.make_check("node", "TLS_UNVERIFIED", "unverified")
    if code == "REMOTE_UNREACHABLE":
        return _expiry.make_check("node", "HUB_UNREACHABLE", "unverified")
    return _expiry.make_check("node", "HUB_RESPONSE_INVALID", "unverified")


def _diagnostic_peer_check(
    error: BridgeError | None, peer_dates: list[int | None], now: int,
) -> dict[str, Any]:
    if error is not None and error.code in ("REMOTE_TLS_UNVERIFIED", "REMOTE_TLS_CONFIG"):
        return _expiry.make_check("peer_tls", "TLS_UNVERIFIED", "unverified")
    return _expiry.tls_check("peer_tls", _latest_peer_expiry(peer_dates), now)


def _connection_report(
    config: Config, config_path: str | os.PathLike[str], *, maintain: bool, clock=time.time,
) -> tuple[dict[str, Any], int | None]:
    peer_dates: list[int | None] = []
    failure: BridgeError | None = None
    identity: _remote_identity.RemoteIdentity | None = None
    try:
        destination = _node_credential.bound_destination(config, config_path)
        identity = _remote_identity.ensure_remote_identity(
            config_path, destination, maintain=maintain, peer_dates=peer_dates,
        )
    except BridgeError as error:
        failure = error
    now = int(clock())
    checks: list[dict[str, Any]] = []
    renewed_generation = None
    if identity is not None:
        remaining = None
        if (
            identity.lease != "legacy" and identity.expires_at is not None
            and identity.server_time is not None
        ):
            remaining = identity.expires_at - identity.server_time
        checks.append(_expiry.node_check(
            identity.lease, remaining,
            node_id=identity.destination.node_id, generation=identity.generation,
        ))
        checks.append(_diagnostic_peer_check(None, peer_dates, now))
        if identity.renewed:
            renewed_generation = identity.generation
    else:
        assert failure is not None
        checks.append(_diagnostic_node_check(failure, config, config_path, now))
        checks.append(_diagnostic_peer_check(failure, peer_dates, now))
    return _expiry.build_report("dispatcher", checks, None), renewed_generation


def maintain_report(
    config: Config, config_path: str | os.PathLike[str], *, clock=time.time,
) -> tuple[dict[str, Any], int | None]:
    """Renew as needed and return the report plus the renewed generation, if any."""
    return _connection_report(config, config_path, maintain=True, clock=clock)


def credential_health(
    config: Config, config_path: str | os.PathLike[str], *, clock=time.time,
) -> dict[str, Any]:
    """Return the same expiry report read-only, without locks, writes or renewal."""
    report, _renewed = _connection_report(config, config_path, maintain=False, clock=clock)
    return report


def _bounded_work_body(response: httpx.Response, limit: int) -> bytes:
    chunks: list[bytes] = []
    total = 0
    for chunk in response.iter_bytes():
        total += len(chunk)
        if total > limit:
            raise _RemoteBodyError()
        chunks.append(chunk)
    return b"".join(chunks)


def work_call(
    config: Config, config_path: str | os.PathLike[str],
    expected_destination: RemoteDestination, operation: str, body: dict[str, Any], *, pinned: bool = False,
) -> dict[str, Any]:
    """Send one bounded Dispatcher work request after local binding and live identity checks."""
    remote = _node_credential.require_remote(config, public=pinned)
    path, protocol_headers = _work_protocol.request_metadata(operation)
    try:
        _work_protocol.check_fields(operation, body, enveloped=False)
    except ValueError:
        raise PublicBridgeError("REMOTE_BODY_INVALID", "Remote work request body is invalid.") from None
    if not isinstance(expected_destination, RemoteDestination):
        raise PublicBridgeError("REMOTE_DESTINATION_REQUIRED", "A verified remote destination is required.")
    request_document = {"destination": expected_destination.public(), **body}
    try:
        payload_text = json.dumps(
            request_document, ensure_ascii=False, sort_keys=True, separators=(",", ":"),
        )
        payload = payload_text.encode("utf-8")
    except (TypeError, ValueError, UnicodeError):
        raise PublicBridgeError("REMOTE_BODY_INVALID", "Remote work request body is invalid.") from None
    if len(payload) > MAX_WORK_REQUEST_BYTES:
        raise PublicBridgeError("REMOTE_BODY_INVALID", "Remote work request body is too large.")
    _, current_credential = _node_credential.bound_credential(
        config, config_path, expected=expected_destination, pinned=pinned,
    )
    if current_credential.credential in payload_text:
        raise PublicBridgeError("REMOTE_BODY_INVALID", "Remote work request body must not contain credentials.")
    try:
        identity_context = _remote_identity.ensure_remote_identity(
            config_path, expected_destination, maintain=True,
        )
    except BridgeError as error:
        raise PublicBridgeError(error.code, str(error)) from None
    if any(secret in payload_text for secret in identity_context.blocked_secrets):
        raise PublicBridgeError("REMOTE_BODY_INVALID", "Remote work request body must not contain credentials.")
    credential_secret = identity_context.credential
    context = identity_context.context
    origin = identity_context.destination.origin
    try:
        with httpx.Client(
            verify=context, follow_redirects=False, trust_env=False,
            timeout=httpx.Timeout(30.0, connect=5.0),
        ) as client:
            headers = {
                "Authorization": f"Bearer {credential_secret}",
                "Content-Type": "application/json",
                "Accept": "application/json",
                "Cache-Control": "no-store",
                **protocol_headers,
            }
            try:
                with client.stream("POST", origin + path, content=payload, headers=headers) as response:
                    return _work_protocol.read_http_document(
                        operation, body, response.status_code,
                        lambda limit: _bounded_work_body(response, limit), response.headers.get_list,
                    )
            except (BridgeError, PublicBridgeError):
                raise
            except (httpx.HTTPError, _RemoteBodyError, OSError, UnicodeError, ValueError, TypeError):
                raise _work_protocol.missing_reply_error(operation, body) from None
    except PublicBridgeError:
        raise
    except BridgeError as error:
        raise PublicBridgeError(error.code, str(error)) from None
    except httpx.HTTPError as error:
        if _node_https.is_tls_failure(error):
            raise PublicBridgeError(
                "REMOTE_TLS_UNVERIFIED", "Hub HTTPS certificate or hostname could not be verified.",
            ) from None
        raise PublicBridgeError("REMOTE_UNREACHABLE", "Could not reach the Hub over verified HTTPS.") from None
    except (OSError, UnicodeError, ValueError, TypeError):
        raise PublicBridgeError("REMOTE_UNREACHABLE", "Could not complete the request to the Hub.") from None


@contextmanager
def public_config_errors() -> Iterator[None]:
    """Report a config that became unusable without the local path its original error names."""
    try:
        yield
    except BridgeError as error:
        if error.code != "CONFIG_INVALID":
            raise
        raise PublicBridgeError(
            error.code, "The Dispatcher configuration is missing or invalid; no work was sent.",
        ) from error


class PinnedWorkCall:
    """Work calls bound to one configuration path and destination, rechecked on every call."""

    def __init__(self, config_path: str | os.PathLike[str], destination: RemoteDestination) -> None:
        self._config_path = config_path
        self._destination = destination

    def __call__(self, operation: str, body: dict[str, Any]) -> dict[str, Any]:
        # The config is read again until the identity is confirmed, always before the request is sent.
        with public_config_errors():
            current = Config.load_verified(Path(self._config_path))
            return work_call(
                current, self._config_path, self._destination, operation, body, pinned=True,
            )


def _preflight_connect(
    config: Config, config_path: str | os.PathLike[str], target: Path, *,
    restore_node: str | None = None, expect_hub_id: str | None = None,
) -> tuple[bool, NodeCredential | None, RenewalReady | RenewalIntent | None]:
    remote = _node_credential.require_remote(config)
    existing = None
    if os.path.lexists(target):
        try:
            existing = _node_credential.read_credential(config, config_path)
        except _renewal_state._LocalCredentialError:
            existing = None
        if existing is None:
            raise PublicBridgeError(
                "REMOTE_CREDENTIAL_CONFLICT",
                "Existing remote credential path is not a valid credential bound to this configuration; "
                "refusing to overwrite it and no invitation was redeemed.",
            )
    replacing = existing is not None
    try:
        state = _renewal_state.read_renewal_state(
            target, config=_node_credential.bound_config_path(config_path), origin=remote.origin,
        ) if target.parent.exists() else None
    except _renewal_state._LocalCredentialError:
        raise PublicBridgeError(
            "REMOTE_CREDENTIAL_CONFLICT",
            "Existing local renewal state is invalid; refusing to overwrite it and no invitation was redeemed.",
        ) from None
    if restore_node is not None:
        if existing is not None and (
            existing.hub_id != expect_hub_id or existing.node_id != restore_node
        ):
            raise PublicBridgeError(
                "REMOTE_CREDENTIAL_CONFLICT",
                "Existing local credential binding does not match the expected restore identity; "
                "refusing to overwrite it and no invitation was redeemed.",
            )
        if state is not None and (
            state.hub_id != expect_hub_id or state.node_id != restore_node
            or state.origin != remote.origin
        ):
            raise PublicBridgeError(
                "REMOTE_CREDENTIAL_CONFLICT",
                "Existing local renewal state binding does not match the expected restore identity; "
                "refusing to overwrite it and no invitation was redeemed.",
            )
    elif existing is not None and state is not None:
        try:
            _node_credential.validate_state_binding(state, existing, config, config_path)
        except PublicBridgeError:
            raise PublicBridgeError(
                "REMOTE_CREDENTIAL_CONFLICT",
                "Existing local renewal state does not match the enrolled credential; "
                "refusing to overwrite it and no invitation was redeemed.",
            ) from None
    elif existing is None and state is not None:
        raise PublicBridgeError(
            "REMOTE_CREDENTIAL_CONFLICT",
            "Existing local renewal state has no matching credential; "
            "refusing to overwrite it and no invitation was redeemed.",
        )
    return replacing, existing, state


def connect(
    config: Config, config_path: str | os.PathLike[str], invitation: str, *,
    restore_node: str | None = None, expect_hub_id: str | None = None,
) -> dict[str, Any]:
    remote = _node_credential.require_remote(config)
    origin = remote.origin
    if (restore_node is None) != (expect_hub_id is None):
        raise PublicBridgeError(
            "INVALID_ARGUMENTS", "--restore-node and --expect-hub-id must be used together.",
        )
    if restore_node is not None and (
        not isinstance(restore_node, str) or not IDENTITY_PATTERN.fullmatch(restore_node)
        or not isinstance(expect_hub_id, str) or not IDENTITY_PATTERN.fullmatch(expect_hub_id)
    ):
        raise PublicBridgeError("INVALID_ARGUMENTS", "Restore node and Hub IDs are invalid.")
    if not isinstance(invitation, str) or not invitation.strip() or len(invitation) > 1024:
        raise PublicBridgeError("INVITATION_REQUIRED", "A Hub invitation is required on hidden input.")
    target = _node_credential.credential_target(config, config_path)
    try:
        _renewal_state._private_parent(target)
    except _renewal_state._LocalCredentialError:
        raise PublicBridgeError(
            "REMOTE_CREDENTIAL_PROTECTION",
            "Local credential protection cannot be assured; no invitation was redeemed.",
        ) from None
    try:
        with _renewal_state._credential_lock(target):
            replacing, existing, stored_state = _preflight_connect(
                config, config_path, target,
                restore_node=restore_node, expect_hub_id=expect_hub_id,
            )
            context, _fingerprint = _node_https.checked_tls_context(remote.ca_file)
            try:
                with httpx.Client(
                    verify=context, follow_redirects=False, trust_env=False,
                    timeout=httpx.Timeout(10.0, connect=5.0),
                ) as client:
                    try:
                        status, document, _headers = _node_https.exchange(
                            client, "POST", origin, ENROLL_PATH, invitation, enroll=True,
                        )
                        if status in (401, 403):
                            raise PublicBridgeError(
                                "REMOTE_INVITE_REJECTED",
                                "Hub rejected the invitation; it may be expired or already used. No credential was saved.",
                            )
                        if status != 200 or document is None:
                            raise _node_https.IncompleteEnrollment()
                        enrollment = _parse_enrollment(document, origin)
                        if restore_node is not None and (
                            enrollment.node_id != restore_node
                            or enrollment.hub_id != expect_hub_id
                        ):
                            raise _node_https.IncompleteEnrollment()
                        # Confirm the freshly issued credential and identity before persisting it locally.
                        try:
                            whoami_expected_hub = (
                                expect_hub_id if restore_node is not None else enrollment.hub_id
                            )
                            whoami_expected_node = (
                                restore_node if restore_node is not None else enrollment.node_id
                            )
                            verified, lease = _node_https.whoami_with_lease(
                                client, origin, enrollment.credential,
                                hub_id=whoami_expected_hub, node_id=whoami_expected_node,
                            )
                        except (BridgeError, _renewal_state._LocalCredentialError):
                            raise _node_https.IncompleteEnrollment() from None
                    except _node_https.IncompleteEnrollment as error:
                        raise PublicBridgeError("ENROLLMENT_INCOMPLETE", _incomplete_message(error.node_id)) from None
            except BridgeError:
                raise
            except _renewal_state._LocalCredentialError:
                raise PublicBridgeError("ENROLLMENT_INCOMPLETE", _incomplete_message(None)) from None
            if (
                existing is not None and restore_node is None
                and (
                    existing.hub_id != verified["hub_id"]
                    or existing.node_id != verified["node_id"]
                    or existing.origin != origin
                )
            ):
                raise PublicBridgeError(
                    "REMOTE_CREDENTIAL_CONFLICT",
                    "Existing local credential is bound to a different node; refusing to overwrite it.",
                )
            if restore_node is not None and lease is None:
                raise PublicBridgeError(
                    "REMOTE_RENEWAL_PENDING",
                    _replacement_refused_message(
                        enrollment.node_id, "this Hub does not offer verified node renewal",
                    ),
                )
            if (
                restore_node is None
                and isinstance(stored_state, (RenewalReady, RenewalIntent))
                and (
                    lease is None
                    or (isinstance(stored_state, RenewalReady) and lease.lease == "legacy")
                )
            ):
                raise PublicBridgeError(
                    "REMOTE_RENEWAL_CONFLICT",
                    _replacement_refused_message(
                        enrollment.node_id,
                        "this Hub cannot confirm the managed lease of this node",
                    ),
                )
            if restore_node is None and isinstance(stored_state, (RenewalReady, RenewalIntent)):
                floor = (
                    stored_state.generation if isinstance(stored_state, RenewalReady)
                    else stored_state.from_generation
                )
                if lease is not None and lease.generation <= floor:
                    raise PublicBridgeError(
                        "REMOTE_RENEWAL_CONFLICT",
                        _replacement_refused_message(
                            enrollment.node_id,
                            "this Hub returned a node credential generation that does not advance "
                            "the recorded state",
                        ),
                    )
            try:
                _node_credential.persist_credential(
                    config, config_path, origin=origin, hub_id=enrollment.hub_id,
                    node_id=enrollment.node_id, credential=enrollment.credential,
                    replacing=replacing,
                )
                if lease is not None and lease.lease in ("fresh", "due"):
                    _renewal_state.write_renewal_state(
                        target,
                        RenewalReady(
                            config=_node_credential.bound_config_path(config_path), origin=origin,
                            hub_id=enrollment.hub_id, node_id=enrollment.node_id,
                            generation=lease.generation, expires_at=lease.expires_at,
                        ),
                    )
                elif restore_node is not None:
                    if lease is None or lease.lease != "legacy":
                        raise _renewal_state._LocalCredentialError("Local renewal state is invalid.")
                    _renewal_state.remove_renewal_state(target)
                    restored_primary = NodeCredential(
                        config=_node_credential.bound_config_path(config_path), origin=origin,
                        hub_id=enrollment.hub_id, node_id=enrollment.node_id,
                        credential=enrollment.credential,
                    )
                    _remote_identity.renew_restored_locked(
                        config, config_path, target, restored_primary, lease, context,
                    )
                else:
                    _renewal_state.remove_renewal_state(target)
            except _renewal_state._LocalCredentialError:
                raise PublicBridgeError("ENROLLMENT_INCOMPLETE", _incomplete_message(enrollment.node_id)) from None
    except _renewal_state._LocalCredentialError:
        raise PublicBridgeError(
            "REMOTE_CREDENTIAL_PROTECTION",
            "Local credential protection or lock could not be established; no invitation was redeemed.",
        ) from None
    return {
        "connected": True,
        "origin": origin,
        "hub_id": verified["hub_id"],
        "node_id": verified["node_id"],
        "protocol_version": verified["protocol_version"],
        "local_credential": "saved",
        "server_confirmed": True,
    }


def _replacement_refused_message(node_id: str | None, reason: str) -> str:
    target = node_id if isinstance(node_id, str) and IDENTITY_PATTERN.fullmatch(node_id) else "NODE_ID"
    return (
        f"The invitation was used, but the issued node credential was not saved because {reason}. "
        "Do not reuse the invitation. On the Hub host run "
        f"'babojubus hub rotate {target} --output FILE' to issue a replacement invitation, or revoke the node."
    )


def _incomplete_message(node_id: str | None) -> str:
    if isinstance(node_id, str) and IDENTITY_PATTERN.fullmatch(node_id):
        return (
            "Enrollment is incomplete: the Hub may have issued a node credential that was not saved or "
            f"confirmed for node {node_id}. Do not reuse the invitation. On the Hub host run "
            f"'babojubus hub rotate {node_id} --output FILE' to issue a replacement invitation, or revoke the node."
        )
    return (
        "Enrollment is incomplete: no local credential was saved and the invitation may have been consumed. "
        "Do not reuse the invitation. On the Hub host inspect 'babojubus hub nodes' and issue a replacement "
        "invitation with 'babojubus hub rotate NODE_ID --output FILE' or revoke the node."
    )


def status(config: Config, config_path: str | os.PathLike[str]) -> dict[str, Any]:
    remote = _node_credential.require_remote(config)
    report: dict[str, Any] = {
        "origin": remote.origin,
        "local_credential": "missing",
        "hub_id": None,
        "node_id": None,
        "protocol_version": None,
        "server_confirmed": False,
        "error": None,
    }
    try:
        credential = _node_credential.read_credential(config, config_path)
    except _renewal_state._LocalCredentialError:
        report["local_credential"] = "invalid"
        report["error"] = "REMOTE_CREDENTIAL_INVALID"
        return report
    if credential is None:
        report["error"] = "REMOTE_DISCONNECTED"
        return report
    report["local_credential"] = "valid"
    report["hub_id"] = credential.hub_id
    report["node_id"] = credential.node_id
    try:
        context = _node_https.tls_context(remote.ca_file)
        with httpx.Client(
            verify=context, follow_redirects=False, trust_env=False,
            timeout=httpx.Timeout(10.0, connect=5.0),
        ) as client:
            identity = _node_https.whoami(
                client, remote.origin, credential.credential,
                hub_id=credential.hub_id, node_id=credential.node_id,
            )
    except BridgeError as error:
        report["error"] = error.code
        return report
    report["server_confirmed"] = True
    report["hub_id"] = identity["hub_id"]
    report["node_id"] = identity["node_id"]
    report["protocol_version"] = identity["protocol_version"]
    return report


def disconnect(config: Config, config_path: str | os.PathLike[str]) -> dict[str, Any]:
    remote = _node_credential.require_remote(config)
    target = Path(remote.credential_file)
    if _node_credential.same_path(target, config_path):
        raise PublicBridgeError(
            "REMOTE_DISCONNECT_REFUSED",
            "Remote credential_file must not be the configuration file; refusing to remove it.",
        )
    if remote.ca_file is not None and _node_credential.same_path(target, remote.ca_file):
        raise PublicBridgeError(
            "REMOTE_DISCONNECT_REFUSED",
            "Remote credential_file must not be the configured CA file; refusing to remove it.",
        )
    try:
        _node_credential.credential_target(config, config_path, suffix="refusing to remove it")
    except PublicBridgeError:
        raise PublicBridgeError(
            "REMOTE_DISCONNECT_REFUSED",
            "Remote credential path collides with another local file; refusing to remove it.",
        ) from None
    if not os.path.lexists(target) and not target.parent.exists():
        return {
            "disconnected": True, "credential_removed": False, "origin": remote.origin,
        }
    try:
        _renewal_state._private_parent(target)
    except _renewal_state._LocalCredentialError:
        if not os.path.lexists(target):
            return {
                "disconnected": True, "credential_removed": False, "origin": remote.origin,
            }
        raise PublicBridgeError(
            "REMOTE_DISCONNECT_REFUSED",
            "Local credential path protection cannot be verified; refusing to remove it.",
        ) from None
    try:
        with _renewal_state._credential_lock(target):
            try:
                target.lstat()
                target_exists = True
            except FileNotFoundError:
                target_exists = False
            except OSError:
                raise PublicBridgeError("REMOTE_DISCONNECT_FAILED", "Could not inspect the local remote credential file.") from None
            try:
                state_path = _renewal_state._renewal_state_path(target)
            except FileNotFoundError:
                state_path = None
            if state_path is not None and os.path.lexists(state_path):
                try:
                    _renewal_state._private_file(state_path)
                except _renewal_state._LocalCredentialError:
                    raise PublicBridgeError(
                        "REMOTE_DISCONNECT_REFUSED",
                        "Local renewal state protection cannot be verified; refusing to remove credentials.",
                    ) from None
            if not target_exists:
                try:
                    _renewal_state.remove_renewal_state(target)
                except _renewal_state._LocalCredentialError:
                    raise PublicBridgeError(
                        "REMOTE_DISCONNECT_FAILED", "Could not remove local renewal state.",
                    ) from None
                return {
                    "disconnected": True, "credential_removed": False, "origin": remote.origin,
                }
            try:
                existing = _node_credential.read_credential(config, config_path)
            except _renewal_state._LocalCredentialError:
                existing = None
            if existing is None:
                raise PublicBridgeError(
                    "REMOTE_DISCONNECT_REFUSED",
                    "Local credential path is not a valid credential bound to this configuration; refusing to remove it.",
                )
            try:
                removed = _renewal_state._remove_private_file(target)
            except _renewal_state._LocalCredentialError:
                raise PublicBridgeError(
                    "REMOTE_DISCONNECT_FAILED", "Could not remove the local remote credential file.",
                ) from None
            try:
                _renewal_state.remove_renewal_state(target)
            except _renewal_state._LocalCredentialError:
                raise PublicBridgeError(
                    "REMOTE_DISCONNECT_FAILED", "Could not remove local renewal state.",
                ) from None
            return {
                "disconnected": True, "credential_removed": removed, "origin": remote.origin,
            }
    except _renewal_state._LocalCredentialError:
        raise PublicBridgeError(
            "REMOTE_DISCONNECT_FAILED", "Local credential lock could not be established.",
        ) from None
