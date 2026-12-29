"""Wait for a batch's results by reading its status again until every task is terminal or time runs out."""

import time
from collections.abc import Callable

from ..core._hub_status import BatchStatus
from ..core._task_outcome import TERMINAL_STATES


def poll_batch_status(read: Callable[[], BatchStatus], *, wait: int) -> BatchStatus:
    """Return the last status read. The deadline never interrupts a read, and a read error ends the wait."""
    deadline = time.monotonic() + wait
    while True:
        status = read()
        if wait == 0 or all(task["state"] in TERMINAL_STATES for task in status["tasks"]):
            return status
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            return status
        time.sleep(min(2, remaining))
