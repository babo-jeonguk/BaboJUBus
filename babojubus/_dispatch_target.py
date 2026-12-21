"""Bind approved and selected Dispatcher destinations before opening work resources."""

import hashlib
import json
import os
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Literal

from ._hub_nodes import PROTOCOL_VERSION
from .config import Config
from .errors import BridgeError, PublicBridgeError


@dataclass(frozen=True)
class Standalone:
    """Approval destination for one local standalone Dispatcher queue/config identity."""

    identity: str | None = None
    kind: Literal["standalone"] = field(init=False, default="standalone")

    def public(self) -> dict[str, Any]:
        document: dict[str, Any] = {"kind": "standalone"}
        if self.identity is not None:
            document["identity"] = self.identity
        return document


@dataclass(frozen=True)
class Remote:
    """Approval destination bound to one enrolled Hub node identity."""

    origin: str
    hub_id: str
    node_id: str
    protocol_version: int = PROTOCOL_VERSION
    kind: Literal["remote"] = field(init=False, default="remote")

    def public(self) -> dict[str, Any]:
        return {
            "kind": "remote",
            "origin": self.origin,
            "hub_id": self.hub_id,
            "node_id": self.node_id,
            "protocol_version": self.protocol_version,
        }


Destination = Standalone | Remote


@dataclass(frozen=True)
class LocalTarget:
    destination: Standalone
    database: str


def resolve_standalone_database(config: Config) -> str:
    """Resolve a standalone database path once for queue identity and store binding."""
    return str(Path(config.database).resolve(strict=False))


def standalone_destination(
    config_path: str, config: Config, *, resolved_database: str | None = None,
) -> Standalone:
    """Derive a stable local queue/config identity without exposing either path."""
    canonical_config = str(Path(config_path).resolve(strict=False))
    if resolved_database is None:
        resolved_database = resolve_standalone_database(config)
    payload = json.dumps(
        [canonical_config, resolved_database], ensure_ascii=False, separators=(",", ":"),
    ).encode("utf-8")
    identity = hashlib.sha256(b"babojubus-standalone-destination-v1\x00" + payload).hexdigest()
    return Standalone(identity)


def _current_remote(config: Config, config_path: str | os.PathLike[str]) -> Remote:
    from .remote import bound_destination
    return bound_destination(config, config_path)


def _confirm_remote(
    config: Config, config_path: str | os.PathLike[str], expected: Remote, mismatch: ValueError,
) -> Remote:
    current = _current_remote(config, config_path)
    if current != expected:
        raise mismatch
    return current


def destination_for_manifest(config: Config, config_path: str) -> Destination:
    if config.mode == "remote":
        return _current_remote(config, config_path)
    if config.mode != "standalone":
        raise ValueError("Hub mode configuration cannot approve a local Dispatcher manifest.")
    return Standalone()


def bind_approval(config: Config, config_path: str, expected: Destination | None) -> Destination:
    """Resolve an offline approval. A missing destination denotes a legacy manifest."""
    if isinstance(expected, Remote):
        if config.mode != "remote":
            raise ValueError("Approved remote destination does not match this configuration.")
        return _confirm_remote(
            config, config_path, expected,
            ValueError("Approved destination does not match the currently enrolled remote identity."),
        )
    if config.mode == "remote":
        if expected is None:
            raise ValueError(
                "Remote submission requires a fresh destination-bound manifest; recreate and approve it offline.",
            )
        raise ValueError("Approved standalone destination does not match a remote configuration.")
    if config.mode != "standalone":
        raise ValueError("Hub mode configuration cannot dispatch a local submission.")
    current = standalone_destination(config_path, config)
    if expected is not None and expected.identity is not None and expected != current:
        raise ValueError("Approved standalone destination does not match this configuration.")
    return current


def require_standalone(config: Config, operation: str) -> None:
    if config.mode == "remote":
        raise BridgeError(
            "REMOTE_DISPATCH_UNAVAILABLE",
            "Remote Hub Dispatcher work operations are unavailable; no local queue was opened.",
        )
    if config.mode == "hub":
        raise BridgeError(
            "HUB_LOCAL_UNAVAILABLE",
            f"{operation} is not a local {config.mode} operation; no standalone queue was opened.",
        )


def cli_expected_destination(
    config: Config, config_path: Path, expected: Destination | None,
) -> Destination | None:
    """Pin CLI selection before reading raw dispatch tasks."""
    if config.mode == "hub":
        raise BridgeError(
            "HUB_LOCAL_UNAVAILABLE",
            "Hub configurations do not open a local Dispatcher queue; use hub start.",
        )
    if config.mode == "remote":
        if expected is None:
            return _current_remote(config, config_path)
        if not isinstance(expected, Remote):
            raise BridgeError(
                "REMOTE_DESTINATION_REQUIRED",
                "Remote submission requires a fresh destination-bound approval; no work was sent.",
            )
    elif isinstance(expected, Remote):
        raise BridgeError(
            "REMOTE_DESTINATION_MISMATCH",
            "Approved destination requires a remote configuration; no work was sent.",
        )
    return expected


def bind_dispatch_target(
    config: Config, config_path: str | os.PathLike[str] | None, expected_destination: Destination | None,
) -> LocalTarget | Remote:
    """Recheck the expected destination and resolve the exact path for a local store."""
    if config.mode == "remote":
        if not isinstance(expected_destination, Remote):
            raise BridgeError(
                "REMOTE_DESTINATION_REQUIRED",
                "A verified remote destination is required; no local queue was opened.",
            )
        if config_path is None:
            raise BridgeError(
                "REMOTE_CONFIG_REQUIRED",
                "Select a remote Dispatcher with its configuration path; no local queue was opened.",
            )
        return _confirm_remote(
            config, config_path, expected_destination,
            BridgeError(
                "REMOTE_DESTINATION_MISMATCH",
                "The enrolled node identity does not match the expected destination; no work was sent.",
            ),
        )
    if isinstance(expected_destination, Remote):
        raise BridgeError(
            "REMOTE_DESTINATION_MISMATCH",
            "A remote destination cannot be used with a non-remote configuration.",
        )
    require_standalone(config, "Dispatcher work")
    if config_path is None:
        raise BridgeError(
            "CONFIG_REQUIRED",
            "Select a standalone Dispatcher with its configuration path; no local queue was opened.",
        )
    resolved_database = resolve_standalone_database(config)
    current_standalone = standalone_destination(
        os.fspath(config_path), config, resolved_database=resolved_database,
    )
    if isinstance(expected_destination, Standalone) and expected_destination != current_standalone:
        raise BridgeError(
            "STANDALONE_DESTINATION_MISMATCH",
            "The selected standalone queue does not match the approved destination; no local queue was opened.",
        )
    return LocalTarget(current_standalone, resolved_database)


def require_supplied_destination(expected: Destination, supplied: Destination | None) -> None:
    """Validate a tool caller's destination against the selected adapter."""
    if supplied is None or supplied == expected:
        return
    if isinstance(expected, Remote):
        raise PublicBridgeError(
            "REMOTE_DESTINATION_MISMATCH",
            "The supplied destination does not match the pinned remote destination; no work was sent.",
        )
    raise PublicBridgeError(
        "STANDALONE_DESTINATION_MISMATCH",
        "The supplied destination does not match the standalone Dispatcher; no work was sent.",
    )
