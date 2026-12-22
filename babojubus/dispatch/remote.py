"""Verified HTTPS client for Dispatcher node enrollment and identity status."""

from __future__ import annotations

import json
import os
import re
import ssl
import stat
from contextlib import contextmanager
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import httpx

from ..core import _work_protocol
from ._destination import Remote as RemoteDestination
from ..core._encoding import (
    MAX_WORK_ERROR_BYTES,
    MAX_WORK_REQUEST_BYTES,
    MAX_WORK_RESPONSE_BYTES,
    load_unique_json,
)
from ..core._node_protocol import CREDENTIAL_PATTERN, ENROLL_PATH, PROTOCOL_VERSION, WHOAMI_PATH
from ..core._profile_contract import MAX_PROFILES_BYTES
from ..core.config import Config, canonical_https_origin
from ..core.errors import BridgeError, PublicBridgeError

try:
    import fcntl
except ImportError:  # pragma: no cover - non-POSIX
    fcntl = None


# Compatibility alias; the shared v1 contract owns the path table.
WORK_PATHS = _work_protocol.WORK_PATHS
_WORK_BODY_KEYS = _work_protocol.WORK_BODY_KEYS
_CLIENT_REJECTIONS = {
    "BATCH_CONFLICT": "This batch ID was already used for a different submission.",
    "BATCH_EXPIRED": "This batch has expired.",
    "UNKNOWN_BATCH": "Unknown batch.",
    "UNKNOWN_WORKER": "Unknown worker.",
    "REQUEST_CONFLICT": "This request ID was already used for a different request.",
    "REQUEST_EXPIRED": "This request has expired.",
    "TASK_UNAVAILABLE": "Expected an active task.",
    "NO_ACTIVE_TASKS": "No active tasks in this batch for the specified worker.",
    "REQUEST_REJECTED": "Hub rejected the request.",
    "INVALID_TASK": "Hub rejected an invalid task payload.",
}
_MAX_RESPONSE_BYTES = 16 * 1024
_MAX_INVITATION_CHARS = 1024
_REDIRECTED_READ_LIMIT = _MAX_INVITATION_CHARS + 2 + 1
_CREDENTIAL_KEYS = frozenset({"version", "config", "origin", "hub_id", "node_id", "credential"})
_WHOAMI_KEYS = frozenset({"hub_id", "origin", "node_id", "protocol_version"})
_ID_PATTERN = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,127}\Z")


class _IncompleteEnrollment(Exception):
    def __init__(self, node_id: str | None = None):
        self.node_id = node_id


class _LocalCredentialError(ValueError):
    pass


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


def _http_call(
    client: httpx.Client, method: str, origin: str, path: str, bearer: str, *, enroll: bool,
) -> tuple[int, dict[str, Any] | None]:
    url = origin + path
    try:
        headers = {
            "Authorization": f"Bearer {bearer}",
            "Accept": "application/json",
            "Cache-Control": "no-store",
        }
        with client.stream(method, url, headers=headers) as response:
            status = response.status_code
            if 300 <= status < 400:
                raise BridgeError("REMOTE_REDIRECTED", "Hub redirects are not accepted; use the canonical HTTPS origin.")
            if status != 200:
                return status, None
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
    return status, document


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
    status, document = _http_call(client, "GET", origin, WHOAMI_PATH, credential, enroll=False)
    if status in (401, 403):
        raise BridgeError("REMOTE_AUTH_REJECTED", "Hub rejected this node credential.")
    if status != 200 or document is None:
        raise BridgeError("REMOTE_HUB_ERROR", "Hub identity request failed.")
    return _verify_whoami(document, origin=origin)


def _private_parent(path: Path) -> None:
    if os.name != "posix":
        raise _LocalCredentialError("Local credential protection cannot be verified on this platform.")
    parent = path.parent
    try:
        parent.mkdir(mode=0o700, parents=True, exist_ok=True)
        info = parent.lstat()
    except OSError:
        raise _LocalCredentialError("Local credential directory is unavailable.") from None
    if (
        not stat.S_ISDIR(info.st_mode) or stat.S_ISLNK(info.st_mode)
        or info.st_uid != os.geteuid() or stat.S_IMODE(info.st_mode) != 0o700
    ):
        raise _LocalCredentialError(
            "Local credential directory must be an owner-only private directory (0700).",
        )


def _private_file(path: Path) -> None:
    if os.name != "posix":
        raise _LocalCredentialError("Local credential protection cannot be verified on this platform.")
    try:
        info = path.lstat()
    except FileNotFoundError:
        raise _LocalCredentialError("Local credential file is missing.") from None
    except OSError:
        raise _LocalCredentialError("Local credential file is inaccessible.") from None
    if (
        not stat.S_ISREG(info.st_mode) or stat.S_ISLNK(info.st_mode)
        or info.st_uid != os.geteuid() or stat.S_IMODE(info.st_mode) != 0o600
    ):
        raise _LocalCredentialError(
            "Local credential file must be an owner-only private regular file (0600).",
        )


def _credential_lock_path(target: Path) -> Path:
    return target.parent.resolve(strict=True) / ".babojubus-credential.lock"


def _open_credential_lock(path: Path, *, create: bool) -> int | None:
    if os.name != "posix" or fcntl is None:
        raise _LocalCredentialError("Local credential locking requires POSIX flock.")
    flags = os.O_RDWR | getattr(os, "O_NOFOLLOW", 0)
    try:
        if create:
            try:
                descriptor = os.open(path, flags | os.O_CREAT | os.O_EXCL, 0o600)
                try:
                    os.fchmod(descriptor, 0o600)
                except OSError:
                    os.close(descriptor)
                    raise
            except FileExistsError:
                descriptor = os.open(path, flags)
        else:
            descriptor = os.open(path, flags)
    except FileNotFoundError:
        if not create:
            return None
        raise _LocalCredentialError("Local credential lock file is unavailable.") from None
    except OSError:
        raise _LocalCredentialError("Local credential lock file is unavailable or not private.") from None
    try:
        info = os.fstat(descriptor)
        if (
            not stat.S_ISREG(info.st_mode) or info.st_uid != os.geteuid()
            or stat.S_IMODE(info.st_mode) != 0o600
        ):
            raise _LocalCredentialError(
                "Local credential lock file must be an owner-only private regular file (0600).",
            )
    except BaseException:
        os.close(descriptor)
        raise
    return descriptor


@contextmanager
def _credential_lock(target: Path):
    """Serialize connect/disconnect operations that share one credential path."""
    _private_parent(target)
    lock_path = _credential_lock_path(target)
    descriptor = _open_credential_lock(lock_path, create=True)
    if descriptor is None:  # pragma: no cover - create=True returns a descriptor or raises
        raise _LocalCredentialError("Local credential lock file is unavailable.")
    try:
        try:
            fcntl.flock(descriptor, fcntl.LOCK_EX)
        except OSError:
            raise _LocalCredentialError("Local credential lock could not be acquired.") from None
        yield
    finally:
        try:
            fcntl.flock(descriptor, fcntl.LOCK_UN)
        except OSError:
            pass
        os.close(descriptor)


def _write_credential_file(target: Path, payload: bytes, *, replacing: bool) -> None:
    temp = target.with_name(f".{target.name}.{os.getpid()}.{os.urandom(6).hex()}.tmp")
    descriptor = -1
    temp_exists = False
    try:
        descriptor = os.open(temp, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        temp_exists = True
        os.fchmod(descriptor, 0o600)
        info = os.fstat(descriptor)
        if info.st_uid != os.geteuid() or stat.S_IMODE(info.st_mode) != 0o600:
            raise _LocalCredentialError("Local credential protection could not be established.")
        with os.fdopen(descriptor, "wb") as handle:
            descriptor = -1
            handle.write(payload)
            handle.flush()
            os.fsync(handle.fileno())
        if replacing:
            os.replace(temp, target)
            temp_exists = False
        else:
            try:
                os.link(temp, target)
            except FileExistsError:
                raise _LocalCredentialError(
                    "Local credential path appeared before first save; refusing to overwrite it.",
                ) from None
        try:
            directory_fd = os.open(target.parent, os.O_RDONLY | getattr(os, "O_DIRECTORY", 0))
        except OSError:
            directory_fd = -1
        if directory_fd >= 0:
            try:
                os.fsync(directory_fd)
            finally:
                os.close(directory_fd)
    except _LocalCredentialError:
        raise
    except OSError:
        message = (
            "Local credential could not be saved atomically."
            if replacing else "Local credential could not be created atomically."
        )
        raise _LocalCredentialError(message) from None
    finally:
        if descriptor >= 0:
            os.close(descriptor)
        if temp_exists:
            try:
                temp.unlink()
            except OSError:
                pass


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
    _private_file(target)
    try:
        if target.stat().st_size > 16 * 1024:
            raise _LocalCredentialError("Local credential file is invalid.")
        text = target.read_text(encoding="utf-8")
        document = load_unique_json(text, document="Local remote credential")
    except _LocalCredentialError:
        raise
    except (OSError, UnicodeError, ValueError):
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
    """The Hub may have committed the operation, but no valid response arrived."""

    def __init__(self, message: str):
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
            "Remote Hub Dispatcher work operations are unavailable; connect this node and keep its credential protected.",
        )
    if (expected is None or pinned) and credential.origin != remote.origin:
        raise PublicBridgeError(
            "REMOTE_CREDENTIAL_PROTECTION",
            "Local credential does not match this remote configuration.",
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
    if operation == "submit":
        return (
            f"Outcome is unknown for batch {_safe_label(body.get('batch_id'))}: the Hub may have accepted it. "
            "Check status for this batch or retry the identical submission with the same batch ID; "
            "do not create a new batch ID."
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
    return RemoteOutcomeUnknown(_guidance_for(operation, body))


def _raise_work_rejection(code: Any) -> None:
    if isinstance(code, str) and code in _CLIENT_REJECTIONS:
        raise PublicBridgeError(code, _CLIENT_REJECTIONS[code])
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
    _, credential = _bound_credential(
        config, config_path, expected=expected_destination, pinned=pinned,
    )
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
    if credential.credential in payload_text:
        raise PublicBridgeError("REMOTE_BODY_INVALID", "Remote work request body must not contain credentials.")
    try:
        context = _tls_context(remote.ca_file)
    except BridgeError as error:
        raise PublicBridgeError(error.code, str(error)) from None
    guidance = _guidance_for(operation, body)
    try:
        with httpx.Client(
            verify=context, follow_redirects=False, trust_env=False,
            timeout=httpx.Timeout(30.0, connect=5.0),
        ) as client:
            # Confirm the destination and current bearer before sending any review content.
            try:
                identity = _whoami(client, remote.origin, credential.credential)
                identity = _verify_whoami(
                    identity, origin=remote.origin,
                    hub_id=expected_destination.hub_id, node_id=expected_destination.node_id,
                )
            except BridgeError as error:
                raise PublicBridgeError(error.code, str(error)) from None
            except Exception:
                raise PublicBridgeError(
                    "REMOTE_UNREACHABLE", "Could not confirm the Hub node identity before sending work.",
                ) from None
            if (
                identity["origin"] != expected_destination.origin
                or identity["hub_id"] != expected_destination.hub_id
                or identity["node_id"] != expected_destination.node_id
                or identity["protocol_version"] != expected_destination.protocol_version
            ):
                raise PublicBridgeError(
                    "REMOTE_IDENTITY_MISMATCH",
                    "Hub identity does not match the expected destination; no work was sent.",
                )
            url = remote.origin + _work_protocol.WORK_PATHS[operation]
            headers = {
                "Authorization": f"Bearer {credential.credential}",
                "Content-Type": "application/json",
                "Accept": "application/json",
                "Cache-Control": "no-store",
            }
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
                            raise RemoteOutcomeUnknown(guidance) from None
                        try:
                            document = load_unique_json(
                                raw.decode("utf-8"), document="Hub response",
                            )
                        except (UnicodeError, ValueError, RecursionError):
                            raise RemoteOutcomeUnknown(guidance) from None
                        if not isinstance(document, dict):
                            if operation == "profiles":
                                raise PublicBridgeError("REMOTE_HUB_ERROR", "Invalid Hub profiles response.")
                            raise RemoteOutcomeUnknown(guidance)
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
                        _raise_work_rejection(code)
                    raise RemoteOutcomeUnknown(guidance)
            except (BridgeError, PublicBridgeError):
                raise
            except (httpx.HTTPError, OSError, UnicodeError, ValueError, TypeError):
                raise RemoteOutcomeUnknown(guidance) from None
    except RemoteOutcomeUnknown:
        if operation == "profiles":
            # A read-only catalog lookup can never leave a pending write.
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


class PinnedWorkCall:
    """Work calls bound to one configuration path and destination, rechecked on every call."""

    def __init__(self, config_path: str | os.PathLike[str], destination: RemoteDestination) -> None:
        self._config_path = config_path
        self._destination = destination

    def __call__(self, operation: str, body: dict[str, Any]) -> dict[str, Any]:
        current = Config.load_verified(Path(self._config_path))
        return work_call(
            current, self._config_path, self._destination, operation, body, pinned=True,
        )


def _same_path(first: str | os.PathLike[str], second: str | os.PathLike[str]) -> bool:
    return _bound_config_path(first) == _bound_config_path(second)


def _credential_target(config: Config, config_path: str | os.PathLike[str]) -> Path:
    remote = _require_remote(config)
    target = Path(remote.credential_file)
    if _same_path(target, config_path):
        raise PublicBridgeError(
            "REMOTE_CREDENTIAL_CONFLICT",
            "Remote credential_file must not be the configuration file; no invitation was redeemed.",
        )
    if remote.ca_file is not None and _same_path(target, remote.ca_file):
        raise PublicBridgeError(
            "REMOTE_CREDENTIAL_CONFLICT",
            "Remote credential_file must not be the configured CA file; no invitation was redeemed.",
        )
    return target


def _preflight_connect(config: Config, config_path: str | os.PathLike[str], target: Path) -> bool:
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
        return True
    return False


def connect(config: Config, config_path: str | os.PathLike[str], invitation: str) -> dict[str, Any]:
    remote = _require_remote(config)
    origin = remote.origin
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
    context = _tls_context(remote.ca_file)
    try:
        with _credential_lock(target):
            replacing = _preflight_connect(config, config_path, target)
            try:
                with httpx.Client(
                    verify=context, follow_redirects=False, trust_env=False,
                    timeout=httpx.Timeout(10.0, connect=5.0),
                ) as client:
                    try:
                        status, document = _http_call(client, "POST", origin, ENROLL_PATH, invitation, enroll=True)
                        if status in (401, 403):
                            raise PublicBridgeError(
                                "REMOTE_INVITE_REJECTED",
                                "Hub rejected the invitation; it may be expired or already used. No credential was saved.",
                            )
                        if status != 200 or document is None:
                            raise _IncompleteEnrollment()
                        enrollment = _parse_enrollment(document, origin)
                        # Confirm the freshly issued credential and identity before persisting it locally.
                        try:
                            whoami_document = _whoami(client, origin, enrollment.credential)
                            verified = _verify_whoami(
                                whoami_document, origin=origin, hub_id=enrollment.hub_id,
                                node_id=enrollment.node_id,
                            )
                        except (BridgeError, _LocalCredentialError):
                            raise _IncompleteEnrollment() from None
                    except _IncompleteEnrollment as error:
                        raise PublicBridgeError("ENROLLMENT_INCOMPLETE", _incomplete_message(error.node_id)) from None
            except BridgeError:
                raise
            except _LocalCredentialError:
                raise PublicBridgeError("ENROLLMENT_INCOMPLETE", _incomplete_message(None)) from None
            try:
                _persist_credential(
                    config, config_path, origin=origin, hub_id=enrollment.hub_id,
                    node_id=enrollment.node_id, credential=enrollment.credential,
                    replacing=replacing,
                )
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
            except FileNotFoundError:
                return {
                    "disconnected": True, "credential_removed": False, "origin": remote.origin,
                }
            except OSError:
                raise PublicBridgeError("REMOTE_DISCONNECT_FAILED", "Could not inspect the local remote credential file.") from None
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
                target.unlink()
            except FileNotFoundError:
                return {
                    "disconnected": True, "credential_removed": False, "origin": remote.origin,
                }
            except OSError:
                raise PublicBridgeError("REMOTE_DISCONNECT_FAILED", "Could not remove the local remote credential file.") from None
            return {"disconnected": True, "credential_removed": True, "origin": remote.origin}
    except _LocalCredentialError:
        raise PublicBridgeError(
            "REMOTE_DISCONNECT_FAILED", "Local credential lock could not be established.",
        ) from None
