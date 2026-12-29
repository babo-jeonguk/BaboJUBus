"""Verified HTTPS exchanges with a Hub's node routes, including identity and lease confirmation."""

from __future__ import annotations

import os
import re
import ssl
from dataclasses import dataclass
from typing import Any

import httpx

from ..core import _certificate_dates
from ..core._encoding import load_unique_json
from ..core._node_protocol import (
    EXPIRES_AT_HEADER,
    GENERATION_HEADER,
    IDENTITY_PATTERN,
    LEASE_HEADER,
    PROTOCOL_VERSION,
    RENEWAL_HEADER,
    SERVER_TIME_HEADER,
    WHOAMI_PATH,
)
from ..configuration.settings import canonical_https_origin
from ..core.errors import BridgeError, PublicBridgeError


_MAX_RESPONSE_BYTES = 16 * 1024
_WHOAMI_KEYS = frozenset({"hub_id", "origin", "node_id", "protocol_version"})
_HEADER_DECIMALS = re.compile(r"(?:0|[1-9][0-9]{0,18})\Z")
_HEADER_POSITIVE = re.compile(r"[1-9][0-9]{0,18}\Z")
_MAX_HEADER_INT = 10**19 - 1
_LEASE_HEADER_NAMES = {
    RENEWAL_HEADER.lower(): "renewal",
    GENERATION_HEADER.lower(): "generation",
    LEASE_HEADER.lower(): "lease",
    SERVER_TIME_HEADER.lower(): "server_time",
    EXPIRES_AT_HEADER.lower(): "expires_at",
}


class IncompleteEnrollment(Exception):
    def __init__(self, node_id: str | None = None):
        self.node_id = node_id


class CredentialRejected(BridgeError):
    """The Hub answered 401, so it does not recognize this node credential."""


class _ResponseTooLarge(Exception):
    pass


@dataclass(frozen=True)
class NodeLease:
    generation: int
    lease: str
    server_time: int
    expires_at: int | None = None


def ca_fingerprint(ca_file: str | None) -> tuple[int, int, int, int] | None:
    if ca_file is None:
        return None
    try:
        info = os.stat(ca_file)
    except OSError:
        raise BridgeError(
            "REMOTE_TLS_CONFIG", "Could not load the configured Hub CA trust for HTTPS verification.",
        ) from None
    if not os.path.isfile(ca_file):
        raise BridgeError(
            "REMOTE_TLS_CONFIG", "Could not load the configured Hub CA trust for HTTPS verification.",
        )
    return info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns


def tls_context(ca_file: str | None) -> ssl.SSLContext:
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


def checked_tls_context(ca_file: str | None) -> tuple[ssl.SSLContext, tuple[int, int, int, int] | None]:
    """Load the CA trust and its file metadata, refusing a file whose metadata changed during the load."""
    fingerprint = ca_fingerprint(ca_file)
    context = tls_context(ca_file)
    if ca_fingerprint(ca_file) != fingerprint:
        raise PublicBridgeError(
            "REMOTE_TLS_CONFIG",
            "Configured Hub CA trust changed during the identity check; no work was sent.",
        )
    return context, fingerprint


def open_client(context: ssl.SSLContext, *, timeout: httpx.Timeout) -> httpx.Client:
    """Open a client that verifies the Hub with this context and ignores redirects and proxy settings."""
    return httpx.Client(verify=context, follow_redirects=False, trust_env=False, timeout=timeout)


def is_tls_failure(error: BaseException) -> bool:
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
            raise _ResponseTooLarge
        chunks.append(chunk)
    return b"".join(chunks)


def _response_peer_expiry(response: httpx.Response) -> int | None:
    try:
        network_stream = response.extensions.get("network_stream")
        if network_stream is None:
            return None
        ssl_object = network_stream.get_extra_info("ssl_object")
        if ssl_object is None:
            return None
        return _certificate_dates.der_certificate_expiry(ssl_object.getpeercert(True))
    except Exception:
        return None


def exchange(
    client: httpx.Client, method: str, origin: str, path: str, bearer: str, *, enroll: bool,
    content: bytes | None = None, peer_dates: list[int | None] | None = None,
) -> tuple[int, dict[str, Any] | None, tuple[tuple[str, str], ...]]:
    """Send one bounded request and return (status, document or None, headers); only a 200 has a document.

    With enroll, a failure after which the Hub may have used the invitation raises IncompleteEnrollment.
    """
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
            except (httpx.HTTPError, _ResponseTooLarge):
                if enroll:
                    raise IncompleteEnrollment() from None
                raise BridgeError("REMOTE_UNREACHABLE", "Could not read a response from the Hub.") from None
    except BridgeError:
        raise
    except IncompleteEnrollment:
        raise
    except (httpx.ConnectError, httpx.ConnectTimeout, httpx.UnsupportedProtocol, httpx.InvalidURL) as error:
        if is_tls_failure(error):
            raise BridgeError(
                "REMOTE_TLS_UNVERIFIED", "Hub HTTPS certificate or hostname could not be verified.",
            ) from None
        raise BridgeError("REMOTE_UNREACHABLE", "Could not reach the Hub over verified HTTPS.") from None
    except httpx.HTTPError as error:
        if is_tls_failure(error):
            raise BridgeError(
                "REMOTE_TLS_UNVERIFIED", "Hub HTTPS certificate or hostname could not be verified.",
            ) from None
        if enroll:
            raise IncompleteEnrollment() from None
        raise BridgeError("REMOTE_UNREACHABLE", "Could not complete the request to the Hub.") from None
    except (UnicodeError, ValueError, TypeError):
        if enroll:
            raise IncompleteEnrollment() from None
        raise BridgeError("REMOTE_UNREACHABLE", "Could not complete the request to the Hub.") from None
    try:
        document = load_unique_json(body.decode("utf-8"), document="Hub response")
    except (UnicodeError, ValueError):
        if enroll:
            raise IncompleteEnrollment() from None
        raise BridgeError("REMOTE_HUB_ERROR", "Hub returned an invalid response.") from None
    if not isinstance(document, dict):
        if enroll:
            raise IncompleteEnrollment() from None
        raise BridgeError("REMOTE_HUB_ERROR", "Hub returned an invalid response.")
    return status, document, response_headers


def _verify_whoami(
    document: dict[str, Any], *, origin: str, hub_id: str, node_id: str,
) -> dict[str, Any]:
    if set(document) != _WHOAMI_KEYS:
        raise BridgeError("REMOTE_HUB_ERROR", "Hub returned an invalid identity response.")
    returned_hub = document.get("hub_id")
    returned_node = document.get("node_id")
    returned_origin = document.get("origin")
    protocol_version = document.get("protocol_version")
    if (
        not isinstance(returned_hub, str) or not IDENTITY_PATTERN.fullmatch(returned_hub)
        or not isinstance(returned_node, str) or not IDENTITY_PATTERN.fullmatch(returned_node)
        or not isinstance(returned_origin, str)
        or isinstance(protocol_version, bool) or protocol_version != PROTOCOL_VERSION
    ):
        raise BridgeError("REMOTE_HUB_ERROR", "Hub returned an invalid identity response.")
    try:
        canonical = canonical_https_origin(returned_origin)
    except ValueError:
        raise BridgeError("REMOTE_HUB_ERROR", "Hub returned an invalid identity response.") from None
    if canonical != origin or returned_hub != hub_id or returned_node != node_id:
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


def _parse_lease_headers(headers: tuple[tuple[str, str], ...]) -> NodeLease | None:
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
        return NodeLease(generation, lease, server_time)
    if len(expires_values) != 1 or not _HEADER_DECIMALS.fullmatch(expires_values[0]):
        raise BridgeError("REMOTE_HUB_ERROR", "Hub returned invalid lease metadata.")
    expires_at = int(expires_values[0])
    if expires_at <= server_time or expires_at > _MAX_HEADER_INT:
        raise BridgeError("REMOTE_HUB_ERROR", "Hub returned invalid lease metadata.")
    return NodeLease(generation, lease, server_time, expires_at)


def _request_whoami(
    client: httpx.Client, origin: str, credential: str, *, hub_id: str, node_id: str,
    peer_dates: list[int | None] | None = None,
) -> tuple[dict[str, Any], tuple[tuple[str, str], ...]]:
    status, document, headers = exchange(
        client, "GET", origin, WHOAMI_PATH, credential, enroll=False, peer_dates=peer_dates,
    )
    if status in (401, 403):
        error_type = CredentialRejected if status == 401 else BridgeError
        raise error_type("REMOTE_AUTH_REJECTED", "Hub rejected this node credential.")
    if status != 200 or document is None:
        raise BridgeError("REMOTE_HUB_ERROR", "Hub identity request failed.")
    return _verify_whoami(document, origin=origin, hub_id=hub_id, node_id=node_id), headers


def whoami(
    client: httpx.Client, origin: str, credential: str, *, hub_id: str, node_id: str,
) -> dict[str, Any]:
    """Confirm the node identity and ignore any lease metadata."""
    identity, _headers = _request_whoami(client, origin, credential, hub_id=hub_id, node_id=node_id)
    return identity


def whoami_with_lease(
    client: httpx.Client, origin: str, credential: str, *, hub_id: str, node_id: str,
    peer_dates: list[int | None] | None = None,
) -> tuple[dict[str, Any], NodeLease | None]:
    """Confirm the node identity and its lease, which is None when the Hub offers no renewal."""
    identity, headers = _request_whoami(
        client, origin, credential, hub_id=hub_id, node_id=node_id, peer_dates=peer_dates,
    )
    return identity, _parse_lease_headers(headers)
