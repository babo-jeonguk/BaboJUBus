"""Completed-answer retention settings and their inclusive time cutoff."""

from typing import Final


DEFAULT_COMPLETED_RETENTION: Final[int] = 7 * 24 * 60 * 60
DISABLED_COMPLETED_RETENTION: Final = None


def valid_completed_retention(value: object) -> bool:
    """Accept a positive number of seconds, or None to disable. Zero and False mean neither."""
    return value is None or (isinstance(value, int) and not isinstance(value, bool) and value > 0)


def answer_due_through(now: int, retention: int | None) -> int | None:
    """Return the last terminal second due by age, or None when retention is disabled."""
    return None if retention is None else now - retention
