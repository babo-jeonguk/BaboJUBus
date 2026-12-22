"""Shared private maintenance refusal type for Hub maintenance modules."""

from __future__ import annotations

from ..core.errors import BridgeError


class MaintenanceError(BridgeError):
    """Stable maintenance refusal with a fixed, redacted message."""


def _fail(code: str, message: str) -> MaintenanceError:
    return MaintenanceError(code, message)
