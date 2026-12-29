"""Pure wire value rules shared by Hub status and the work protocol.

This module handles strings and state values only; storage, configuration and
transport remain in their own modules.
"""

from __future__ import annotations

import re
import unicodedata
from typing import Any, Final

from ._encoding import bounded_utf8
from .errors import BridgeRejection


IDENTIFIER: Final = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,79}")
_ID_LIMIT = 256
_DETAIL_LIMIT = 1024
_DISPLAY_NAME_LIMIT = 80
# Controls, invisible formatting, surrogates, private use and every separator except the plain space.
# Unassigned characters pass, because a peer with other Unicode tables may already know them.
_HIDDEN_CATEGORIES: Final = frozenset({"Cc", "Cf", "Cs", "Co", "Zl", "Zp", "Zs"})

NOTIFICATION_STATES: Final[frozenset[str]] = frozenset({
    "pending", "sending", "accepted", "failed", "uncertain", "disabled",
})
DELIVERY_STATES: Final[frozenset[str]] = frozenset({
    "sending", "accepted", "failed", "uncertain", "disabled",
})


def identifier(value: str) -> str:
    if not IDENTIFIER.fullmatch(value):
        raise BridgeRejection("Use 1–80 letters, digits, dots, underscores or hyphens for IDs.")
    return value


def valid_text(value: Any, *, limit: int = _ID_LIMIT, allow_empty: bool = False) -> bool:
    return (
        bounded_utf8(value) and (allow_empty or bool(value))
        and len(value) <= limit and not any(ord(char) < 32 or ord(char) == 127 for char in value)
    )


def valid_notice_detail(value: Any) -> bool:
    """Validate a present detail field in a receipt, notification, or delivery attempt."""
    return value is None or valid_text(value, limit=_DETAIL_LIMIT, allow_empty=True)


def valid_display_name(value: Any) -> bool:
    """Accept null or a short label that cannot break its line, reorder text or hold an email address."""
    return value is None or (
        isinstance(value, str) and 1 <= len(value) <= _DISPLAY_NAME_LIMIT and value == value.strip(" ")
        and not any(
            char == "@" or char != " " and unicodedata.category(char) in _HIDDEN_CATEGORIES for char in value
        )
    )
