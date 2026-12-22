"""How long a Hub keeps completed work, and which values can express it."""

from typing import Final


DEFAULT_COMPLETED_RETENTION: Final[int] = 7 * 24 * 60 * 60
DISABLED_COMPLETED_RETENTION: Final = None


def valid_completed_retention(value: object) -> bool:
    """Accept a positive number of seconds, or None to disable. Zero and False mean neither."""
    return value is None or (isinstance(value, int) and not isinstance(value, bool) and value > 0)
