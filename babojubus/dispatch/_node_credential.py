"""The node credential bound to one configuration: its file, its paths and the destination it names."""

from __future__ import annotations

import json
import os
from dataclasses import dataclass, field
from pathlib import Path

from . import _renewal_state
from ._destination import Remote as RemoteDestination
from ._renewal_state import RenewalIntent, RenewalReady
from ..core._encoding import load_unique_json
from ..core._node_protocol import CREDENTIAL_PATTERN, IDENTITY_PATTERN, PROTOCOL_VERSION
from ..configuration.settings import Config
from ..core.errors import BridgeError, PublicBridgeError


_CREDENTIAL_KEYS = frozenset({"version", "config", "origin", "hub_id", "node_id", "credential"})


@dataclass(frozen=True)
class NodeCredential:
    config: str
    origin: str
    hub_id: str
    node_id: str
    credential: str = field(repr=False)

    @property
    def destination(self) -> RemoteDestination:
        return RemoteDestination(self.origin, self.hub_id, self.node_id, PROTOCOL_VERSION)


def require_remote(config: Config, *, public: bool = False):
    if config.mode != "remote" or config.remote is None:
        error_type = PublicBridgeError if public else BridgeError
        raise error_type("REMOTE_MODE_REQUIRED", "Remote mode configuration is required.")
    return config.remote


def bound_config_path(config_path: str | os.PathLike[str]) -> str:
    return os.path.normpath(os.path.abspath(os.fspath(config_path)))


def same_path(first: str | os.PathLike[str], second: str | os.PathLike[str]) -> bool:
    return bound_config_path(first) == bound_config_path(second)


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


def credential_target(
    config: Config, config_path: str | os.PathLike[str], *, suffix: str = "no invitation was redeemed",
) -> Path:
    """Return the credential path after checking that it and its siblings collide with no other local file."""
    remote = require_remote(config)
    target = Path(remote.credential_file)
    config_abs = Path(bound_config_path(config_path))
    if same_path(target, config_abs):
        raise PublicBridgeError(
            "REMOTE_CREDENTIAL_CONFLICT",
            f"Remote credential_file must not be the configuration file; {suffix}.",
        )
    if remote.ca_file is not None and same_path(target, remote.ca_file):
        raise PublicBridgeError(
            "REMOTE_CREDENTIAL_CONFLICT",
            f"Remote credential_file must not be the configured CA file; {suffix}.",
        )
    lock_path, state_path = _renewal_state._credential_sibling_paths(target)
    if not target.name or _renewal_state._reserved_credential_name(target.name):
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


def read_credential(config: Config, config_path: str | os.PathLike[str]) -> NodeCredential | None:
    remote = require_remote(config)
    target = Path(remote.credential_file)
    try:
        os.lstat(target)
    except FileNotFoundError:
        return None
    except OSError:
        raise _renewal_state._LocalCredentialError("Local credential file is inaccessible.") from None
    _renewal_state._private_parent(target)
    raw = _renewal_state._read_private_bytes(target, max_bytes=16 * 1024)
    if raw is None:
        return None
    try:
        document = load_unique_json(raw.decode("utf-8"), document="Local remote credential")
    except (UnicodeError, ValueError):
        raise _renewal_state._LocalCredentialError("Local credential file is invalid.") from None
    if (
        not isinstance(document, dict) or set(document) != _CREDENTIAL_KEYS
        or document.get("version") != 1
        or document.get("config") != bound_config_path(config_path)
        or document.get("origin") != remote.origin
        or not isinstance(document.get("hub_id"), str) or not IDENTITY_PATTERN.fullmatch(document["hub_id"])
        or not isinstance(document.get("node_id"), str) or not IDENTITY_PATTERN.fullmatch(document["node_id"])
        or not isinstance(document.get("credential"), str)
        or not CREDENTIAL_PATTERN.fullmatch(document["credential"])
    ):
        raise _renewal_state._LocalCredentialError("Local credential does not match this remote configuration.")
    return NodeCredential(
        config=document["config"], origin=document["origin"], hub_id=document["hub_id"],
        node_id=document["node_id"], credential=document["credential"],
    )


def persist_credential(
    config: Config, config_path: str | os.PathLike[str], *, origin: str, hub_id: str,
    node_id: str, credential: str, replacing: bool = True,
) -> None:
    """Save the credential atomically. Replacing needs a readable credential already bound to this configuration."""
    remote = require_remote(config)
    target = Path(remote.credential_file)
    _renewal_state._private_parent(target)
    if not isinstance(credential, str) or not CREDENTIAL_PATTERN.fullmatch(credential):
        raise _renewal_state._LocalCredentialError("Local credential is invalid.")
    document = {
        "version": 1,
        "config": bound_config_path(config_path),
        "origin": origin,
        "hub_id": hub_id,
        "node_id": node_id,
        "credential": credential,
    }
    payload = json.dumps(document, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode("utf-8")
    if replacing:
        try:
            existing = read_credential(config, config_path)
        except _renewal_state._LocalCredentialError:
            existing = None
        if existing is None:
            raise _renewal_state._LocalCredentialError(
                "Existing local credential binding changed before replacement; refusing to overwrite it.",
            )
    _renewal_state._write_credential_file(target, payload, replacing=replacing)
    _renewal_state._private_file(target)


def bound_credential(
    config: Config, config_path: str | os.PathLike[str], *,
    expected: RemoteDestination | None = None, pinned: bool = False,
) -> tuple[RemoteDestination, NodeCredential]:
    """Read the credential with the destination it names, refusing one that differs from the expected destination."""
    remote = require_remote(config)
    try:
        credential = read_credential(config, config_path)
    except _renewal_state._LocalCredentialError:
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
    destination = credential.destination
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
    destination, _ = bound_credential(config, config_path)
    return destination


def validate_state_binding(
    state: RenewalReady | RenewalIntent, primary: NodeCredential,
    config: Config, config_path: str | os.PathLike[str],
) -> None:
    remote = require_remote(config)
    if (
        state.config != bound_config_path(config_path)
        or state.origin != remote.origin or state.origin != primary.origin
        or state.hub_id != primary.hub_id or state.node_id != primary.node_id
    ):
        raise PublicBridgeError(
            "REMOTE_RENEWAL_CONFLICT",
            "Local renewal state does not match the enrolled node binding; no work was sent.",
        )
