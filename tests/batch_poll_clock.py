"""Control the time that batch status polling reads."""

from unittest.mock import patch

from babojubus.dispatch import _batch_poll


class PollClock:
    """Stand in for the polling module's time during one test; on_wake runs after each virtual sleep."""

    def __init__(self, test):
        self.now, self.wakes, self.on_wake = 0, [], lambda: None
        test.enterContext(patch.object(_batch_poll, "time", self))

    def monotonic(self):
        return self.now

    def sleep(self, seconds):
        self.now += seconds
        self.wakes.append(self.now)
        self.on_wake()
