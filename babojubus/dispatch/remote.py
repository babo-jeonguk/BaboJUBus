"""Verified HTTPS client for Dispatcher node enrollment and identity status."""

from __future__ import annotations

import hashlib
import json
import os
import re
import secrets
import ssl
import time
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import httpx

from ..core import _expiry, _work_protocol
from ._destination import Remote as RemoteDestination
from ..core._encoding import (
    MAX_WORK_ERROR_BYTES,
    MAX_WORK_REQUEST_BYTES,
    MAX_WORK_RESPONSE_BYTES,
    load_unique_json,
)
from ..core._incident_review import INCIDENT_ERRORS, REVIEW_UNAVAILABLE, incident_error
from ..core._node_protocol import (
    CREDENTIAL_PATTERN,
    ENROLL_PATH,
    EXPIRES_AT_HEADER,
    GENERATION_HEADER,
    LEASE_HEADER,
    PROTOCOL_VERSION,
    RENEWAL_HEADER,
    RENEW_PATH,
    SERVER_TIME_HEADER,
    WHOAMI_PATH,
)
from ..core._profile_contract import MAX_PROFILES_BYTES
from ..core.config import Config, canonical_https_origin
from ..core.errors import BridgeError, PublicBridgeError
from ._renewal_state import (
    RenewalIntent,
    RenewalReady,
    _CredentialLockBusy,
    _LocalCredentialError,
    _credential_lock,
    _credential_lock_path,
    _credential_sibling_paths,
    _private_file,
    _private_parent,
    _read_private_bytes,
    _remove_private_file,
    _renewal_state_path,
    _reserved_credential_name,
    _write_credential_file,
    read_renewal_state,
    remove_renewal_state,
    write_renewal_state,
)


# Compatibility alias; the shared v1 contract owns the path table.
WORK_PATHS = _work_protocol.WORK_PATHS
_WORK_BODY_KEYS = _work_protocol.WORK_BODY_KEYS
_CLIENT_REJECTIONS = {
    "BATCH_CONFLICT": "This batch ID was already used for a different submission.",
    "BATCH_EXPIRED": "This batch has expired.",
    "UNKNOWN_BATCH": "Unknown batch.",
    "UNKNOWN_WORKER": "Unknown worker.",
    "WORKER_SUSPENDED": "Worker access is suspended.",
    "WORKER_REQUIRED": "Several Workers are registered on the Hub; pass the exact ID of one or set remote.default_worker.",
    "REQUEST_CONFLICT": "This request ID was already used for a different request.",
    "REQUEST_EXPIRED": "This request has expired.",
    "TASK_UNAVAILABLE": "Expected an active task.",
    "NO_ACTIVE_TASKS": "No active tasks in this batch for the specified worker.",
    "REQUEST_REJECTED": "Hub rejected the request.",
    "INVALID_TASK": "Hub rejected an invalid task payload.",
    **{code: message for code, (_status, message) in INCIDENT_ERRORS.items()},
}
# These lookups change nothing, so a lost answer never leaves an uncertain write.
_READ_ONLY_OPERATIONS = frozenset({"profiles", "resolve_worker", "list_workers", "find_results"})
_REVIEW_OPERATIONS = frozenset({"find_results", "set_result_review"})
_MAX_RESPONSE_BYTES = 16 * 1024
_MAX_INVITATION_CHARS = 1024
_REDIRECTED_READ_LIMIT = _MAX_INVITATION_CHARS + 2 + 1
_CREDENTIAL_KEYS = frozenset({"version", "config", "origin", "hub_id", "node_id", "credential"})
_WHOAMI_KEYS = frozenset({"hub_id", "origin", "node_id", "protocol_version"})
_ID_PATTERN = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,127}\Z")
_HEADER_DECIMALS = re.compile(r"(?:0|[1-9][0-9]{0,18})\Z")
_HEADER_POSITIVE = re.compile(r"[1-9][0-9]{0,18}\Z")
_MAX_HEADER_INT = 10**19 - 1
_NODE_TIMEOUT = httpx.Timeout(15.0, connect=5.0)


class _IncompleteEnrollment(Exception):
    def __init__(self, node_id: str | None = None):
        self.node_id = node_id


@dataclass(frozen=True)
class _RemoteCredential:
    config: str
    origin: str
    hub_id: str
    node_id: str
    credential: str = field(repr=False)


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
        "Trust boundary: the Hub stores review content and worker credentials in its protected store. "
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


def _require_remote(config: Config, *, public: bool = False):
    if config.mode != "remote" or config.remote is None:
        error_type = PublicBridgeError if public else BridgeError
        raise error_type("REMOTE_MODE_REQUIRED", "Remote mode configuration is required.")
    return config.remote


def _bound_config_path(config_path: str | os.PathLike[str]) -> str:
    return os.path.normpath(os.path.abspath(os.fspath(config_path)))


def _tls_context(ca_file: str | None) -> ssl.SSLContext:
    try:
        if ca_file is not None:
            context = ssl.create_default_context(cafile=ca_file)
        else:
            context = ssl.create_default_context()
    except (OSError, ssl.SSLError, ValueError):
        raise BridgeError(
            "REMOTE_TLS_CONFIG", "Could not load the configured Hub CA trust for HTTPS verification.",
        ) from None
    context.check_hostname = True
    context.verify_mode = ssl.CERT_REQUIRED
    return context


def _checked_tls_context(config: Config) -> tuple[ssl.SSLContext, tuple[int, int, int, int] | None]:
    remote = _require_remote(config)
    fingerprint = _ca_fingerprint(config)
    context = _tls_context(remote.ca_file)
    if _ca_fingerprint(config) != fingerprint:
        raise PublicBridgeError(
            "REMOTE_TLS_CONFIG",
            "Configured Hub CA trust changed during the identity check; no work was sent.",
        )
    return context, fingerprint


def _is_tls_failure(error: BaseException) -> bool:
    seen: set[int] = set()
    current: BaseException | None = error
    while current is not None and id(current) not in seen:
        seen.add(id(current))
        if isinstance(current, ssl.SSLError):
            return True
        current = current.__cause__ or current.__context__
    return False


def _bounded_body(response: httpx.Response) -> bytes:
    chunks: list[bytes] = []
    total = 0
    for chunk in response.iter_bytes():
        total += len(chunk)
        if total > _MAX_RESPONSE_BYTES:
            raise _LocalCredentialError("Remote response too large")
        chunks.append(chunk)
    return b"".join(chunks)


_LEASE_HEADER_NAMES = {
    RENEWAL_HEADER.lower(): "renewal",
    GENERATION_HEADER.lower(): "generation",
    LEASE_HEADER.lower(): "lease",
    SERVER_TIME_HEADER.lower(): "server_time",
    EXPIRES_AT_HEADER.lower(): "expires_at",
}


@dataclass(frozen=True)
class _NodeLease:
    generation: int
    lease: str
    server_time: int
    expires_at: int | None = None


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


def _response_peer_expiry(response: httpx.Response) -> int | None:
    try:
        network_stream = response.extensions.get("network_stream")
        if network_stream is None:
            return None
        ssl_object = network_stream.get_extra_info("ssl_object")
        if ssl_object is None:
            return None
        return _expiry.der_certificate_expiry(ssl_object.getpeercert(True))
    except Exception:
        return None


def _http_call(
    client: httpx.Client, method: str, origin: str, path: str, bearer: str, *, enroll: bool,
    content: bytes | None = None, peer_dates: list[int | None] | None = None,
) -> tuple[int, dict[str, Any] | None, tuple[tuple[str, str], ...]]:
    url = origin + path
    try:
        headers = {
            "Authorization": f"Bearer {bearer}",
            "Accept": "application/json",
            "Cache-Control": "no-store",
        }
        if content is not None:
            headers["Content-Type"] = "application/json"
        with client.stream(method, url, headers=headers, content=content) as response:
            if peer_dates is not None:
                peer_dates.append(_response_peer_expiry(response))
            status = response.status_code
            response_headers = tuple(response.headers.multi_items())
            if 300 <= status < 400:
                raise BridgeError("REMOTE_REDIRECTED", "Hub redirects are not accepted; use the canonical HTTPS origin.")
            if status != 200:
                return status, None, response_headers
            try:
                body = _bounded_body(response)
            except (httpx.HTTPError, _LocalCredentialError):
                if enroll:
                    raise _IncompleteEnrollment() from None
                raise BridgeError("REMOTE_UNREACHABLE", "Could not read a response from the Hub.") from None
    except BridgeError:
        raise
    except _IncompleteEnrollment:
        raise
    except (httpx.ConnectError, httpx.ConnectTimeout, httpx.UnsupportedProtocol, httpx.InvalidURL) as error:
        if _is_tls_failure(error):
            raise BridgeError(
                "REMOTE_TLS_UNVERIFIED", "Hub HTTPS certificate or hostname could not be verified.",
            ) from None
        raise BridgeError("REMOTE_UNREACHABLE", "Could not reach the Hub over verified HTTPS.") from None
    except httpx.HTTPError as error:
        if _is_tls_failure(error):
            raise BridgeError(
                "REMOTE_TLS_UNVERIFIED", "Hub HTTPS certificate or hostname could not be verified.",
            ) from None
        if enroll:
            raise _IncompleteEnrollment() from None
        raise BridgeError("REMOTE_UNREACHABLE", "Could not complete the request to the Hub.") from None
    except (UnicodeError, ValueError, TypeError):
        if enroll:
            raise _IncompleteEnrollment() from None
        raise BridgeError("REMOTE_UNREACHABLE", "Could not complete the request to the Hub.") from None
    try:
        document = load_unique_json(body.decode("utf-8"), document="Hub response")
    except (UnicodeError, ValueError):
        if enroll:
            raise _IncompleteEnrollment() from None
        raise BridgeError("REMOTE_HUB_ERROR", "Hub returned an invalid response.") from None
    if not isinstance(document, dict):
        if enroll:
            raise _IncompleteEnrollment() from None
        raise BridgeError("REMOTE_HUB_ERROR", "Hub returned an invalid response.")
    return status, document, response_headers


def _parse_enrollment(document: dict[str, Any], expected_origin: str) -> _EnrollmentResponse:
    node_id = document.get("node_id")
    credential = document.get("credential")
    hub_id = document.get("hub_id")
    origin = document.get("origin")
    protocol_version = document.get("protocol_version")
    if (
        not isinstance(node_id, str) or not _ID_PATTERN.fullmatch(node_id)
        or not isinstance(credential, str) or not CREDENTIAL_PATTERN.fullmatch(credential)
        or not isinstance(hub_id, str) or not _ID_PATTERN.fullmatch(hub_id)
        or not isinstance(origin, str)
        or isinstance(protocol_version, bool) or protocol_version != PROTOCOL_VERSION
    ):
        raise _IncompleteEnrollment()
    try:
        canonical = canonical_https_origin(origin)
    except ValueError:
        raise _IncompleteEnrollment() from None
    if canonical != expected_origin:
        raise _IncompleteEnrollment()
    return _EnrollmentResponse(node_id, credential, hub_id, canonical, protocol_version)


def _verify_whoami(
    document: dict[str, Any], *, origin: str, hub_id: str | None = None,
    node_id: str | None = None,
) -> dict[str, Any]:
    if set(document) != _WHOAMI_KEYS:
        raise BridgeError("REMOTE_HUB_ERROR", "Hub returned an invalid identity response.")
    returned_hub = document.get("hub_id")
    returned_node = document.get("node_id")
    returned_origin = document.get("origin")
    protocol_version = document.get("protocol_version")
    if (
        not isinstance(returned_hub, str) or not _ID_PATTERN.fullmatch(returned_hub)
        or not isinstance(returned_node, str) or not _ID_PATTERN.fullmatch(returned_node)
        or not isinstance(returned_origin, str)
        or isinstance(protocol_version, bool) or protocol_version != PROTOCOL_VERSION
    ):
        raise BridgeError("REMOTE_HUB_ERROR", "Hub returned an invalid identity response.")
    try:
        canonical = canonical_https_origin(returned_origin)
    except ValueError:
        raise BridgeError("REMOTE_HUB_ERROR", "Hub returned an invalid identity response.") from None
    if (
        canonical != origin
        or (hub_id is not None and returned_hub != hub_id)
        or (node_id is not None and returned_node != node_id)
    ):
        raise BridgeError(
            "REMOTE_IDENTITY_MISMATCH",
            "Hub identity does not match this remote connection's origin, Hub ID or node ID.",
        )
    return {
        "hub_id": returned_hub,
        "origin": canonical,
        "node_id": returned_node,
        "protocol_version": protocol_version,
    }


def _whoami(client: httpx.Client, origin: str, credential: str) -> dict[str, Any]:
    status, document, _headers = _http_call(client, "GET", origin, WHOAMI_PATH, credential, enroll=False)
    if status in (401, 403):
        raise BridgeError("REMOTE_AUTH_REJECTED", "Hub rejected this node credential.")
    if status != 200 or document is None:
        raise BridgeError("REMOTE_HUB_ERROR", "Hub identity request failed.")
    return _verify_whoami(document, origin=origin)


def _parse_lease_headers(headers: tuple[tuple[str, str], ...]) -> _NodeLease | None:
    found: dict[str, list[str]] = {name: [] for name in _LEASE_HEADER_NAMES.values()}
    observed = False
    for raw_name, value in headers:
        name = raw_name.lower()
        if not name.startswith("bb-"):
            continue
        key = _LEASE_HEADER_NAMES.get(name)
        if key is None:
            continue
        observed = True
        found[key].append(value)
    if not observed:
        return None
    if any(
        len(found[name]) != 1
        for name in ("renewal", "generation", "lease", "server_time")
    ) or len(found["expires_at"]) > 1:
        raise BridgeError("REMOTE_HUB_ERROR", "Hub returned invalid lease metadata.")
    renewal = found["renewal"][0]
    generation_text = found["generation"][0]
    lease = found["lease"][0]
    server_text = found["server_time"][0]
    expires_values = found["expires_at"]
    if (
        renewal != "1" or not _HEADER_POSITIVE.fullmatch(generation_text)
        or lease not in ("legacy", "fresh", "due")
        or not _HEADER_DECIMALS.fullmatch(server_text)
    ):
        raise BridgeError("REMOTE_HUB_ERROR", "Hub returned invalid lease metadata.")
    generation = int(generation_text)
    server_time = int(server_text)
    if lease == "legacy":
        if expires_values:
            raise BridgeError("REMOTE_HUB_ERROR", "Hub returned invalid lease metadata.")
        return _NodeLease(generation, lease, server_time)
    if len(expires_values) != 1 or not _HEADER_DECIMALS.fullmatch(expires_values[0]):
        raise BridgeError("REMOTE_HUB_ERROR", "Hub returned invalid lease metadata.")
    expires_at = int(expires_values[0])
    if expires_at <= server_time or expires_at > _MAX_HEADER_INT:
        raise BridgeError("REMOTE_HUB_ERROR", "Hub returned invalid lease metadata.")
    return _NodeLease(generation, lease, server_time, expires_at)


def _whoami_with_lease(
    client: httpx.Client, origin: str, credential: str, *,
    hub_id: str | None = None, node_id: str | None = None,
    peer_dates: list[int | None] | None = None,
) -> tuple[dict[str, Any], _NodeLease | None]:
    status, document, headers = _http_call(
        client, "GET", origin, WHOAMI_PATH, credential, enroll=False, peer_dates=peer_dates,
    )
    if status in (401, 403):
        raise BridgeError("REMOTE_AUTH_REJECTED", "Hub rejected this node credential.")
    if status != 200 or document is None:
        raise BridgeError("REMOTE_HUB_ERROR", "Hub identity request failed.")
    identity = _verify_whoami(
        document, origin=origin, hub_id=hub_id, node_id=node_id,
    )
    return identity, _parse_lease_headers(headers)


def _persist_credential(
    config: Config, config_path: str | os.PathLike[str], *, origin: str, hub_id: str,
    node_id: str, credential: str, replacing: bool = True,
) -> None:
    remote = _require_remote(config)
    target = Path(remote.credential_file)
    _private_parent(target)
    if not isinstance(credential, str) or not CREDENTIAL_PATTERN.fullmatch(credential):
        raise _LocalCredentialError("Local credential is invalid.")
    document = {
        "version": 1,
        "config": _bound_config_path(config_path),
        "origin": origin,
        "hub_id": hub_id,
        "node_id": node_id,
        "credential": credential,
    }
    payload = json.dumps(document, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode("utf-8")
    if replacing:
        try:
            existing = _read_credential(config, config_path)
        except _LocalCredentialError:
            existing = None
        if existing is None:
            raise _LocalCredentialError(
                "Existing local credential binding changed before replacement; refusing to overwrite it.",
            )
    _write_credential_file(target, payload, replacing=replacing)
    _private_file(target)


def _read_credential(config: Config, config_path: str | os.PathLike[str]) -> _RemoteCredential | None:
    remote = _require_remote(config)
    target = Path(remote.credential_file)
    try:
        os.lstat(target)
    except FileNotFoundError:
        return None
    except OSError:
        raise _LocalCredentialError("Local credential file is inaccessible.") from None
    _private_parent(target)
    raw = _read_private_bytes(target, max_bytes=16 * 1024)
    if raw is None:
        return None
    try:
        document = load_unique_json(raw.decode("utf-8"), document="Local remote credential")
    except (UnicodeError, ValueError):
        raise _LocalCredentialError("Local credential file is invalid.") from None
    if (
        not isinstance(document, dict) or set(document) != _CREDENTIAL_KEYS
        or document.get("version") != 1
        or document.get("config") != _bound_config_path(config_path)
        or document.get("origin") != remote.origin
        or not isinstance(document.get("hub_id"), str) or not _ID_PATTERN.fullmatch(document["hub_id"])
        or not isinstance(document.get("node_id"), str) or not _ID_PATTERN.fullmatch(document["node_id"])
        or not isinstance(document.get("credential"), str)
        or not CREDENTIAL_PATTERN.fullmatch(document["credential"])
    ):
        raise _LocalCredentialError("Local credential does not match this remote configuration.")
    return _RemoteCredential(
        config=document["config"], origin=document["origin"], hub_id=document["hub_id"],
        node_id=document["node_id"], credential=document["credential"],
    )


class RemoteOutcomeUnknown(PublicBridgeError):
    """The Hub may have committed the operation, but no valid response arrived.

    A submission also carries the Worker it was sent to, which an identical retry must name.
    """

    def __init__(self, message: str, *, worker: str | None = None):
        self.worker = worker
        super().__init__("REMOTE_OUTCOME_UNKNOWN", message)


class _RemoteBodyError(Exception):
    pass


def _bound_credential(
    config: Config, config_path: str | os.PathLike[str], *,
    expected: RemoteDestination | None = None, pinned: bool = False,
) -> tuple[RemoteDestination, _RemoteCredential]:
    remote = _require_remote(config)
    try:
        credential = _read_credential(config, config_path)
    except _LocalCredentialError:
        credential = None
    if credential is None:
        raise PublicBridgeError(
            "REMOTE_DISPATCH_UNAVAILABLE",
            "Remote Hub Dispatcher work operations are unavailable; connect this node and keep its credential protected. No work was sent.",
        )
    if (expected is None or pinned) and credential.origin != remote.origin:
        raise PublicBridgeError(
            "REMOTE_CREDENTIAL_PROTECTION",
            "Local credential does not match this remote configuration; no work was sent.",
        )
    destination = RemoteDestination(credential.origin, credential.hub_id, credential.node_id, PROTOCOL_VERSION)
    if expected is not None and destination != expected:
        label = "pinned" if pinned else "approved"
        raise PublicBridgeError(
            "REMOTE_DESTINATION_MISMATCH",
            f"The current enrolled node identity does not match the {label} destination; no work was sent.",
        )
    if credential.origin != remote.origin:
        raise PublicBridgeError(
            "REMOTE_DESTINATION_MISMATCH",
            "The local credential binding does not match this remote configuration; no work was sent.",
        )
    return destination, credential


def bound_destination(config: Config, config_path: str | os.PathLike[str]) -> RemoteDestination:
    """Resolve the enrolled destination offline from the path-bound local credential."""
    destination, _ = _bound_credential(config, config_path)
    return destination


def _path_forms(path: str | os.PathLike[str]) -> set[str]:
    value = os.path.normpath(os.path.abspath(os.fspath(path)))
    forms = {value}
    try:
        forms.add(os.path.realpath(value))
    except OSError:
        pass
    return forms


def _same_file(first: Path, second: Path) -> bool:
    try:
        return os.stat(first).st_ino == os.stat(second).st_ino \
            and os.stat(first).st_dev == os.stat(second).st_dev
    except OSError:
        return False


def _credential_target(
    config: Config, config_path: str | os.PathLike[str], *, suffix: str = "no invitation was redeemed",
) -> Path:
    remote = _require_remote(config)
    target = Path(remote.credential_file)
    config_abs = Path(_bound_config_path(config_path))
    if _same_path(target, config_abs):
        raise PublicBridgeError(
            "REMOTE_CREDENTIAL_CONFLICT",
            f"Remote credential_file must not be the configuration file; {suffix}.",
        )
    if remote.ca_file is not None and _same_path(target, remote.ca_file):
        raise PublicBridgeError(
            "REMOTE_CREDENTIAL_CONFLICT",
            f"Remote credential_file must not be the configured CA file; {suffix}.",
        )
    lock_path, state_path = _credential_sibling_paths(target)
    if not target.name or _reserved_credential_name(target.name):
        raise PublicBridgeError(
            "REMOTE_CREDENTIAL_CONFLICT",
            f"Remote credential_file uses a reserved local name; {suffix}.",
        )
    candidates: list[tuple[str, Path]] = [
        ("credential", target), ("lock", lock_path), ("renewal state", state_path),
        ("configuration", config_abs),
    ]
    if remote.ca_file is not None:
        candidates.append(("CA file", Path(remote.ca_file)))
    candidates.append(("profiles file", config_abs.parent / "profiles.json"))
    for index, (first_label, first) in enumerate(candidates):
        first_forms = _path_forms(first)
        for second_label, second in candidates[index + 1:]:
            if first_forms & _path_forms(second) or _same_file(first, second):
                raise PublicBridgeError(
                    "REMOTE_CREDENTIAL_CONFLICT",
                    f"Remote credential paths collide ({first_label} and {second_label}); {suffix}.",
                )
    return target


def _ca_fingerprint(config: Config) -> tuple[int, int, int, int] | None:
    remote = _require_remote(config)
    if remote.ca_file is None:
        return None
    try:
        info = os.stat(remote.ca_file)
    except OSError:
        raise BridgeError(
            "REMOTE_TLS_CONFIG", "Could not load the configured Hub CA trust for HTTPS verification.",
        ) from None
    if not os.path.isfile(remote.ca_file):
        raise BridgeError(
            "REMOTE_TLS_CONFIG", "Could not load the configured Hub CA trust for HTTPS verification.",
        )
    return info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns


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


def _validate_state_binding(
    state: RenewalReady | RenewalIntent, primary: _RemoteCredential,
    config: Config, config_path: str | os.PathLike[str],
) -> None:
    remote = _require_remote(config)
    if (
        state.config != _bound_config_path(config_path)
        or state.origin != remote.origin or state.origin != primary.origin
        or state.hub_id != primary.hub_id or state.node_id != primary.node_id
    ):
        raise _conflict_error("Local renewal state does not match the enrolled node binding;")


def _probe_bearer(
    client: httpx.Client, origin: str, expected: RemoteDestination, credential: str,
    *, peer_dates: list[int | None] | None = None,
) -> tuple[str, _NodeLease | None]:
    try:
        status, document, headers = _http_call(
            client, "GET", origin, WHOAMI_PATH, credential, enroll=False, peer_dates=peer_dates,
        )
    except BridgeError:
        return "uncertain", None
    if status == 401:
        return "rejected", None
    if status == 403:
        return "denied", None
    if status != 200 or document is None:
        return "uncertain", None
    try:
        _verify_whoami(
            document, origin=origin, hub_id=expected.hub_id, node_id=expected.node_id,
        )
        lease = _parse_lease_headers(headers)
    except BridgeError:
        return "uncertain", None
    return "ok", lease


def _valid_candidate_lease(lease: _NodeLease | None, intent: RenewalIntent) -> bool:
    return (
        lease is not None and lease.lease in ("fresh", "due")
        and lease.generation == intent.from_generation + 1
        and lease.expires_at is not None
    )


def _promote_candidate_locked(
    config: Config, config_path: str | os.PathLike[str], target: Path,
    primary: _RemoteCredential, intent: RenewalIntent, lease: _NodeLease,
    context: ssl.SSLContext,
) -> RemoteIdentity:
    remote = _require_remote(config)
    if primary.credential == intent.candidate:
        current = _read_credential(config, config_path)
        if current is None or current.credential != intent.candidate:
            raise _pending_error()
    else:
        _persist_credential(
            config, config_path, origin=primary.origin, hub_id=primary.hub_id,
            node_id=primary.node_id, credential=intent.candidate, replacing=True,
        )
    write_renewal_state(
        target,
        RenewalReady(
            config=_bound_config_path(config_path), origin=remote.origin,
            hub_id=primary.hub_id, node_id=primary.node_id,
            generation=lease.generation, expires_at=lease.expires_at,
        ),
    )
    destination = RemoteDestination(
        primary.origin, primary.hub_id, primary.node_id, PROTOCOL_VERSION,
    )
    return RemoteIdentity(
        destination=destination, credential=intent.candidate, generation=lease.generation,
        lease=lease.lease, server_time=lease.server_time, expires_at=lease.expires_at,
        renewed=True, context=context,
        blocked_secrets=(primary.credential, intent.candidate),
    )


def _resolve_intent_locked(
    config: Config, config_path: str | os.PathLike[str], target: Path,
    expected: RemoteDestination, primary: _RemoteCredential, intent: RenewalIntent,
    context: ssl.SSLContext, client: httpx.Client,
    peer_dates: list[int | None] | None = None,
) -> RemoteIdentity:
    remote = _require_remote(config)
    _validate_state_binding(intent, primary, config, config_path)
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
        _http_call(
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
    expected: RemoteDestination, primary: _RemoteCredential, lease: _NodeLease,
    state: RenewalReady | RenewalIntent | None, context: ssl.SSLContext,
    client: httpx.Client, peer_dates: list[int | None] | None = None,
) -> RemoteIdentity:
    remote = _require_remote(config)
    if isinstance(state, RenewalIntent):
        raise _pending_error()
    candidate = _new_candidate(primary.credential)
    old_tag = hashlib.sha256(primary.credential.encode("utf-8")).hexdigest()
    intent = RenewalIntent(
        config=_bound_config_path(config_path), origin=remote.origin,
        hub_id=primary.hub_id, node_id=primary.node_id,
        from_generation=lease.generation, old_tag=old_tag, candidate=candidate,
    )
    write_renewal_state(target, intent)
    return _resolve_intent_locked(
        config, config_path, target, expected, primary, intent, context, client,
        peer_dates=peer_dates,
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
    current_target = _credential_target(current, config_path, suffix="no work was sent")
    if current_target != target:
        raise _conflict_error("Remote credential path changed during the identity check;")
    if _ca_fingerprint(current) != ca_fingerprint:
        raise PublicBridgeError(
            "REMOTE_TLS_CONFIG",
            "Configured Hub CA trust changed during the identity check; no work was sent.",
        )
    remote = _require_remote(current)
    try:
        primary = _read_credential(current, config_path)
    except _LocalCredentialError:
        raise _conflict_error("Local credential changed during the identity check;") from None
    if (
        primary is None or primary.credential != result.credential
        or primary.origin != expected.origin or primary.hub_id != expected.hub_id
        or primary.node_id != expected.node_id
    ):
        raise _conflict_error("Local credential changed during the identity check;")
    try:
        state = read_renewal_state(
            target, config=_bound_config_path(config_path), origin=remote.origin,
        )
    except _LocalCredentialError:
        raise _conflict_error("Local renewal state changed during the identity check;") from None
    if isinstance(state, RenewalIntent):
        raise _pending_error()
    if state is not None:
        _validate_state_binding(state, primary, current, config_path)
        if (
            result.generation is None or result.expires_at is None
            or state.generation != result.generation or state.expires_at != result.expires_at
        ):
            raise _conflict_error("Local renewal state does not match the selected credential;")
    elif maintain and result.generation is not None and result.lease in ("fresh", "due"):
        raise _conflict_error("Managed renewal state is missing after confirmation;")


def _normal_identity_flow(
    config: Config, config_path: str | os.PathLike[str], target: Path,
    expected: RemoteDestination, primary: _RemoteCredential,
    state: RenewalReady | RenewalIntent | None, context: ssl.SSLContext,
    client: httpx.Client, *, maintain: bool,
    peer_dates: list[int | None] | None = None,
) -> RemoteIdentity:
    remote = _require_remote(config)
    try:
        identity, lease = _whoami_with_lease(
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
        write_renewal_state(
            target,
            RenewalReady(
                config=_bound_config_path(config_path), origin=remote.origin,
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
    remote = _require_remote(config)
    target = _credential_target(config, path, suffix="no work was sent")
    destination, primary = _bound_credential(
        config, path, expected=expected_destination, pinned=False,
    )
    try:
        if not maintain:
            context, _fingerprint = _checked_tls_context(config)
            state = read_renewal_state(
                target, config=_bound_config_path(path), origin=remote.origin,
            )
            if state is not None:
                _validate_state_binding(state, primary, config, path)
            if isinstance(state, RenewalIntent):
                raise _pending_error()
            with httpx.Client(
                verify=context, follow_redirects=False, trust_env=False, timeout=_NODE_TIMEOUT,
            ) as client:
                return _normal_identity_flow(
                    config, path, target, destination, primary, state, context, client,
                    maintain=False, peer_dates=peer_dates,
                )
        with _credential_lock(target):
            current = Config.load_verified(path)
            if current != config:
                raise _conflict_error("Remote configuration changed during the identity check;")
            config = current
            remote = _require_remote(config)
            target = _credential_target(config, path, suffix="no work was sent")
            destination, primary = _bound_credential(
                config, path, expected=expected_destination, pinned=False,
            )
            state = read_renewal_state(
                target, config=_bound_config_path(path), origin=remote.origin,
            )
            if state is not None:
                _validate_state_binding(state, primary, config, path)
            context, fingerprint = _checked_tls_context(config)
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
    except _LocalCredentialError as error:
        error_type = _CredentialBusyError if isinstance(error, _CredentialLockBusy) else PublicBridgeError
        raise error_type(
            "REMOTE_CREDENTIAL_PROTECTION", str(error) + " No work was sent.",
        ) from None


class _CredentialBusyError(PublicBridgeError):
    """The local credential lock was busy when bounded waiting expired."""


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
        remote = _require_remote(config)
        ready = None
        try:
            state = read_renewal_state(
                Path(remote.credential_file),
                config=_bound_config_path(config_path), origin=remote.origin,
            )
            if isinstance(state, RenewalReady):
                ready = state
        except (_LocalCredentialError, OSError):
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
        target = Path(_require_remote(config).credential_file)
        try:
            os.lstat(target)
        except FileNotFoundError:
            return _expiry.make_check("node", "NODE_CREDENTIAL_MISSING", "failed")
        except OSError:
            pass
        return _expiry.make_check("node", "NODE_STATE_UNVERIFIED", "unverified")
    if code == "REMOTE_CREDENTIAL_PROTECTION":
        if isinstance(error, _CredentialBusyError):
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
    identity: RemoteIdentity | None = None
    try:
        destination = bound_destination(config, config_path)
        identity = ensure_remote_identity(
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


def _safe_label(value: Any) -> str:
    if (
        isinstance(value, str) and 1 <= len(value) <= 128
        and not any(ord(char) < 32 or ord(char) == 127 for char in value)
    ):
        return value
    return "the original request"


def _guidance_for(operation: str, body: dict[str, Any]) -> str:
    if operation == "profiles":
        return "Could not read Hub profiles. Retry the profile lookup."
    if operation == "resolve_worker":
        return "Could not read the Worker selection from the Hub. Retry the lookup or pass an explicit Worker ID."
    if operation == "list_workers":
        return "Could not read the Worker directory from the Hub. Retry the lookup."
    if operation == "find_results":
        return "Could not read results from the Hub. Retry the same lookup."
    if operation == "set_result_review":
        return (
            "Outcome is unknown for this result review. Read status at the same destination. "
            "Retry only the same task, desired state, epoch and generation."
        )
    if operation == "submit":
        return (
            f"Outcome is unknown for batch {_safe_label(body.get('batch_id'))} "
            f"to Worker {_safe_label(body.get('worker'))}: the Hub may have accepted it. "
            "Check status for this batch first. To retry, repeat the identical submission with the same batch ID "
            "and this explicit Worker ID; do not create a new batch ID."
        )
    if operation == "ring":
        return (
            f"Outcome is unknown for reminder request {_safe_label(body.get('request_id'))}: "
            "check batch status or retry the identical ring request with the same request_id."
        )
    if operation in ("instruction", "reassign"):
        return (
            f"Outcome is unknown for change request {_safe_label(body.get('request_id'))}: "
            "check batch status or retry the identical request with the same request_id."
        )
    return "Status outcome is unknown; retry status, which does not change work."


def unknown_work_outcome(operation: str, body: dict[str, Any]) -> RemoteOutcomeUnknown:
    """Describe a request the Hub may have committed, with the safe way to retry it."""
    return RemoteOutcomeUnknown(
        _guidance_for(operation, body), worker=body["worker"] if operation == "submit" else None,
    )


def _raise_work_rejection(operation: str, status: int, code: Any) -> None:
    if isinstance(code, str) and code in _CLIENT_REJECTIONS:
        raise PublicBridgeError(code, _CLIENT_REJECTIONS[code])
    if code == "DESTINATION_MISMATCH":
        raise PublicBridgeError(
            "REMOTE_DESTINATION_MISMATCH", "The Hub reports that this node does not match the request destination.",
        )
    if operation in _REVIEW_OPERATIONS and status in (404, 405):
        raise incident_error(REVIEW_UNAVAILABLE)
    if operation == "resolve_worker" and status in (404, 405):
        raise PublicBridgeError(
            "WORKER_RESOLUTION_UNSUPPORTED",
            "This Hub cannot select a Worker; pass an explicit Worker ID or upgrade the Hub.",
        )
    if operation == "list_workers" and status in (404, 405):
        raise PublicBridgeError(
            "WORKER_DISCOVERY_UNSUPPORTED",
            "This Hub cannot list its Workers; ask its operator for the exact Worker ID or upgrade the Hub.",
        )
    raise PublicBridgeError("REMOTE_REJECTED", "Hub rejected the request.")


def work_call(
    config: Config, config_path: str | os.PathLike[str],
    expected_destination: RemoteDestination, operation: str, body: dict[str, Any], *, pinned: bool = False,
) -> dict[str, Any]:
    """Send one bounded Dispatcher work request after local binding and live identity checks."""
    remote = _require_remote(config, public=pinned)
    if operation not in _work_protocol.WORK_PATHS:
        raise PublicBridgeError("REMOTE_BODY_INVALID", "Remote work operation is invalid.")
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
    _, current_credential = _bound_credential(
        config, config_path, expected=expected_destination, pinned=pinned,
    )
    if current_credential.credential in payload_text:
        raise PublicBridgeError("REMOTE_BODY_INVALID", "Remote work request body must not contain credentials.")
    try:
        identity_context = ensure_remote_identity(
            config_path, expected_destination, maintain=True,
        )
    except BridgeError as error:
        raise PublicBridgeError(error.code, str(error)) from None
    if any(secret in payload_text for secret in identity_context.blocked_secrets):
        raise PublicBridgeError("REMOTE_BODY_INVALID", "Remote work request body must not contain credentials.")
    credential_secret = identity_context.credential
    context = identity_context.context
    origin = identity_context.destination.origin
    guidance = _guidance_for(operation, body)
    try:
        with httpx.Client(
            verify=context, follow_redirects=False, trust_env=False,
            timeout=httpx.Timeout(30.0, connect=5.0),
        ) as client:
            url = origin + _work_protocol.WORK_PATHS[operation]
            headers = {
                "Authorization": f"Bearer {credential_secret}",
                "Content-Type": "application/json",
                "Accept": "application/json",
                "Cache-Control": "no-store",
            }
            if operation == "status":
                headers[_work_protocol.REVIEW_HEADER] = _work_protocol.REVIEW_VERSION
            try:
                with client.stream("POST", url, content=payload, headers=headers) as response:
                    status = response.status_code
                    if 300 <= status < 400:
                        raise PublicBridgeError(
                            "REMOTE_REDIRECTED",
                            "Hub redirects are not accepted; use the canonical HTTPS origin.",
                        )
                    if status == 200:
                        try:
                            limit = MAX_PROFILES_BYTES if operation == "profiles" else MAX_WORK_RESPONSE_BYTES
                            raw = _bounded_work_body(response, limit)
                        except (httpx.HTTPError, _RemoteBodyError, OSError, ValueError, TypeError):
                            raise unknown_work_outcome(operation, body) from None
                        try:
                            document = load_unique_json(
                                raw.decode("utf-8"), document="Hub response",
                            )
                        except (UnicodeError, ValueError, RecursionError):
                            raise unknown_work_outcome(operation, body) from None
                        if not isinstance(document, dict):
                            if operation == "profiles":
                                raise PublicBridgeError("REMOTE_HUB_ERROR", "Invalid Hub profiles response.")
                            raise unknown_work_outcome(operation, body)
                        if operation == "status":
                            # A Hub that announces review must send it, and only such a Hub may.
                            announced = _work_protocol.announced_status_representation(
                                response.headers.get_list(_work_protocol.REVIEW_HEADER),
                            )
                            if announced != _work_protocol.document_status_representation(document):
                                raise PublicBridgeError(
                                    "REMOTE_HUB_ERROR", "Hub returned an invalid status response.",
                                )
                        return document
                    if 400 <= status < 500 or (operation == "profiles" and status == 503):
                        if status in (401, 403):
                            raise PublicBridgeError(
                                "REMOTE_AUTH_REJECTED", "Hub rejected this node credential.",
                            )
                        code = None
                        try:
                            raw = _bounded_work_body(response, MAX_WORK_ERROR_BYTES)
                            error_document = load_unique_json(
                                raw.decode("utf-8"), document="Hub error response",
                            )
                            if isinstance(error_document, dict):
                                error = error_document.get("error")
                                if isinstance(error, dict):
                                    code = error.get("code")
                        except Exception:
                            code = None
                        if status == 503:
                            if code == "PROFILES_UNAVAILABLE":
                                raise PublicBridgeError(
                                    code, "Hub shared profiles are unavailable. Check the Hub catalog.",
                                )
                            raise PublicBridgeError("REMOTE_UNAVAILABLE", guidance)
                        _raise_work_rejection(operation, status, code)
                    raise unknown_work_outcome(operation, body)
            except (BridgeError, PublicBridgeError):
                raise
            except (httpx.HTTPError, OSError, UnicodeError, ValueError, TypeError):
                raise unknown_work_outcome(operation, body) from None
    except RemoteOutcomeUnknown:
        if operation in _READ_ONLY_OPERATIONS:
            raise PublicBridgeError("REMOTE_UNAVAILABLE", guidance) from None
        raise
    except PublicBridgeError:
        raise
    except BridgeError as error:
        raise PublicBridgeError(error.code, str(error)) from None
    except httpx.HTTPError as error:
        if _is_tls_failure(error):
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


def _same_path(first: str | os.PathLike[str], second: str | os.PathLike[str]) -> bool:
    return _bound_config_path(first) == _bound_config_path(second)


def _preflight_connect(
    config: Config, config_path: str | os.PathLike[str], target: Path, *,
    restore_node: str | None = None, expect_hub_id: str | None = None,
) -> tuple[bool, _RemoteCredential | None, RenewalReady | RenewalIntent | None]:
    remote = _require_remote(config)
    existing = None
    if os.path.lexists(target):
        try:
            existing = _read_credential(config, config_path)
        except _LocalCredentialError:
            existing = None
        if existing is None:
            raise PublicBridgeError(
                "REMOTE_CREDENTIAL_CONFLICT",
                "Existing remote credential path is not a valid credential bound to this configuration; "
                "refusing to overwrite it and no invitation was redeemed.",
            )
    replacing = existing is not None
    try:
        state = read_renewal_state(
            target, config=_bound_config_path(config_path), origin=remote.origin,
        ) if target.parent.exists() else None
    except _LocalCredentialError:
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
            _validate_state_binding(state, existing, config, config_path)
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
    remote = _require_remote(config)
    origin = remote.origin
    if (restore_node is None) != (expect_hub_id is None):
        raise PublicBridgeError(
            "INVALID_ARGUMENTS", "--restore-node and --expect-hub-id must be used together.",
        )
    if restore_node is not None and (
        not isinstance(restore_node, str) or not _ID_PATTERN.fullmatch(restore_node)
        or not isinstance(expect_hub_id, str) or not _ID_PATTERN.fullmatch(expect_hub_id)
    ):
        raise PublicBridgeError("INVALID_ARGUMENTS", "Restore node and Hub IDs are invalid.")
    if not isinstance(invitation, str) or not invitation.strip() or len(invitation) > 1024:
        raise PublicBridgeError("INVITATION_REQUIRED", "A Hub invitation is required on hidden input.")
    target = _credential_target(config, config_path)
    try:
        _private_parent(target)
    except _LocalCredentialError:
        raise PublicBridgeError(
            "REMOTE_CREDENTIAL_PROTECTION",
            "Local credential protection cannot be assured; no invitation was redeemed.",
        ) from None
    try:
        with _credential_lock(target):
            replacing, existing, stored_state = _preflight_connect(
                config, config_path, target,
                restore_node=restore_node, expect_hub_id=expect_hub_id,
            )
            context, _fingerprint = _checked_tls_context(config)
            try:
                with httpx.Client(
                    verify=context, follow_redirects=False, trust_env=False,
                    timeout=httpx.Timeout(10.0, connect=5.0),
                ) as client:
                    try:
                        status, document, _headers = _http_call(
                            client, "POST", origin, ENROLL_PATH, invitation, enroll=True,
                        )
                        if status in (401, 403):
                            raise PublicBridgeError(
                                "REMOTE_INVITE_REJECTED",
                                "Hub rejected the invitation; it may be expired or already used. No credential was saved.",
                            )
                        if status != 200 or document is None:
                            raise _IncompleteEnrollment()
                        enrollment = _parse_enrollment(document, origin)
                        if restore_node is not None and (
                            enrollment.node_id != restore_node
                            or enrollment.hub_id != expect_hub_id
                        ):
                            raise _IncompleteEnrollment()
                        # Confirm the freshly issued credential and identity before persisting it locally.
                        try:
                            whoami_expected_hub = (
                                expect_hub_id if restore_node is not None else enrollment.hub_id
                            )
                            whoami_expected_node = (
                                restore_node if restore_node is not None else enrollment.node_id
                            )
                            verified, lease = _whoami_with_lease(
                                client, origin, enrollment.credential,
                                hub_id=whoami_expected_hub, node_id=whoami_expected_node,
                            )
                        except (BridgeError, _LocalCredentialError):
                            raise _IncompleteEnrollment() from None
                    except _IncompleteEnrollment as error:
                        raise PublicBridgeError("ENROLLMENT_INCOMPLETE", _incomplete_message(error.node_id)) from None
            except BridgeError:
                raise
            except _LocalCredentialError:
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
                _persist_credential(
                    config, config_path, origin=origin, hub_id=enrollment.hub_id,
                    node_id=enrollment.node_id, credential=enrollment.credential,
                    replacing=replacing,
                )
                if lease is not None and lease.lease in ("fresh", "due"):
                    write_renewal_state(
                        target,
                        RenewalReady(
                            config=_bound_config_path(config_path), origin=origin,
                            hub_id=enrollment.hub_id, node_id=enrollment.node_id,
                            generation=lease.generation, expires_at=lease.expires_at,
                        ),
                    )
                elif restore_node is not None:
                    if lease is None or lease.lease != "legacy":
                        raise _LocalCredentialError("Local renewal state is invalid.")
                    remove_renewal_state(target)
                    restored_primary = _RemoteCredential(
                        config=_bound_config_path(config_path), origin=origin,
                        hub_id=enrollment.hub_id, node_id=enrollment.node_id,
                        credential=enrollment.credential,
                    )
                    destination = RemoteDestination(
                        origin, enrollment.hub_id, enrollment.node_id, PROTOCOL_VERSION,
                    )
                    with httpx.Client(
                        verify=context, follow_redirects=False, trust_env=False,
                        timeout=_NODE_TIMEOUT,
                    ) as exchange_client:
                        _begin_renewal_locked(
                            config, config_path, target, destination, restored_primary,
                            lease, None, context, exchange_client,
                        )
                else:
                    remove_renewal_state(target)
            except _LocalCredentialError:
                raise PublicBridgeError("ENROLLMENT_INCOMPLETE", _incomplete_message(enrollment.node_id)) from None
    except _LocalCredentialError:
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
    target = node_id if isinstance(node_id, str) and _ID_PATTERN.fullmatch(node_id) else "NODE_ID"
    return (
        f"The invitation was used, but the issued node credential was not saved because {reason}. "
        "Do not reuse the invitation. On the Hub host run "
        f"'babojubus hub rotate {target} --output FILE' to issue a replacement invitation, or revoke the node."
    )


def _incomplete_message(node_id: str | None) -> str:
    if isinstance(node_id, str) and _ID_PATTERN.fullmatch(node_id):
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
    remote = _require_remote(config)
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
        credential = _read_credential(config, config_path)
    except _LocalCredentialError:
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
        context = _tls_context(remote.ca_file)
        with httpx.Client(
            verify=context, follow_redirects=False, trust_env=False,
            timeout=httpx.Timeout(10.0, connect=5.0),
        ) as client:
            identity = _whoami(client, remote.origin, credential.credential)
            identity = _verify_whoami(
                identity, origin=remote.origin, hub_id=credential.hub_id, node_id=credential.node_id,
            )
    except BridgeError as error:
        report["error"] = error.code
        return report
    report["server_confirmed"] = True
    report["hub_id"] = identity["hub_id"]
    report["node_id"] = identity["node_id"]
    report["protocol_version"] = identity["protocol_version"]
    return report


_STATUS_WARNINGS = {
    "REMOTE_AUTH_REJECTED": "NODE_AUTH_REQUIRED",
    "REMOTE_TLS_UNVERIFIED": "TLS_UNVERIFIED",
    "REMOTE_TLS_CONFIG": "TLS_UNVERIFIED",
    "REMOTE_UNREACHABLE": "HUB_UNREACHABLE",
    "REMOTE_HUB_ERROR": "HUB_RESPONSE_INVALID",
    "REMOTE_REDIRECTED": "HUB_RESPONSE_INVALID",
    "REMOTE_IDENTITY_MISMATCH": "DESTINATION_CHANGED",
    "REMOTE_CREDENTIAL_INVALID": "NODE_CREDENTIAL_MISSING",
    "REMOTE_DISCONNECTED": "NODE_CREDENTIAL_MISSING",
}


def status_warning(report: dict[str, Any]) -> str | None:
    """Return one fixed redacted warning for a known status error, if any."""
    code = _STATUS_WARNINGS.get(report.get("error"))
    return None if code is None else _expiry.MESSAGES[code]


def disconnect(config: Config, config_path: str | os.PathLike[str]) -> dict[str, Any]:
    remote = _require_remote(config)
    target = Path(remote.credential_file)
    if _same_path(target, config_path):
        raise PublicBridgeError(
            "REMOTE_DISCONNECT_REFUSED",
            "Remote credential_file must not be the configuration file; refusing to remove it.",
        )
    if remote.ca_file is not None and _same_path(target, remote.ca_file):
        raise PublicBridgeError(
            "REMOTE_DISCONNECT_REFUSED",
            "Remote credential_file must not be the configured CA file; refusing to remove it.",
        )
    try:
        _credential_target(config, config_path, suffix="refusing to remove it")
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
        _private_parent(target)
    except _LocalCredentialError:
        if not os.path.lexists(target):
            return {
                "disconnected": True, "credential_removed": False, "origin": remote.origin,
            }
        raise PublicBridgeError(
            "REMOTE_DISCONNECT_REFUSED",
            "Local credential path protection cannot be verified; refusing to remove it.",
        ) from None
    try:
        with _credential_lock(target):
            try:
                target.lstat()
                target_exists = True
            except FileNotFoundError:
                target_exists = False
            except OSError:
                raise PublicBridgeError("REMOTE_DISCONNECT_FAILED", "Could not inspect the local remote credential file.") from None
            try:
                state_path = _renewal_state_path(target)
            except FileNotFoundError:
                state_path = None
            if state_path is not None and os.path.lexists(state_path):
                try:
                    _private_file(state_path)
                except _LocalCredentialError:
                    raise PublicBridgeError(
                        "REMOTE_DISCONNECT_REFUSED",
                        "Local renewal state protection cannot be verified; refusing to remove credentials.",
                    ) from None
            if not target_exists:
                try:
                    remove_renewal_state(target)
                except _LocalCredentialError:
                    raise PublicBridgeError(
                        "REMOTE_DISCONNECT_FAILED", "Could not remove local renewal state.",
                    ) from None
                return {
                    "disconnected": True, "credential_removed": False, "origin": remote.origin,
                }
            try:
                existing = _read_credential(config, config_path)
            except _LocalCredentialError:
                existing = None
            if existing is None:
                raise PublicBridgeError(
                    "REMOTE_DISCONNECT_REFUSED",
                    "Local credential path is not a valid credential bound to this configuration; refusing to remove it.",
                )
            try:
                removed = _remove_private_file(target)
            except _LocalCredentialError:
                raise PublicBridgeError(
                    "REMOTE_DISCONNECT_FAILED", "Could not remove the local remote credential file.",
                ) from None
            try:
                remove_renewal_state(target)
            except _LocalCredentialError:
                raise PublicBridgeError(
                    "REMOTE_DISCONNECT_FAILED", "Could not remove local renewal state.",
                ) from None
            return {
                "disconnected": True, "credential_removed": removed, "origin": remote.origin,
            }
    except _LocalCredentialError:
        raise PublicBridgeError(
            "REMOTE_DISCONNECT_FAILED", "Local credential lock could not be established.",
        ) from None
