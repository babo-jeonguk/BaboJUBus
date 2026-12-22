"""The Dispatcher destination that an approval names and an adapter must match."""

from dataclasses import dataclass, field
from typing import Any, Literal

from ..core._node_protocol import PROTOCOL_VERSION
from ..core.errors import PublicBridgeError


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
