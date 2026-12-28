"""Run the ordinary unittest suite with a process-level stall guard.

The last printed case is context, not always the one that stalled. The exit
skips cleanup, so a Hub started by a test can keep running.
"""

import faulthandler
import sys
import unittest
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
STALL_SECONDS = 240


def arm():
    faulthandler.dump_traceback_later(
        STALL_SECONDS, file=sys.__stderr__, exit=True,
    )


class WatchedResult(unittest.TextTestResult):
    def startTest(self, test):
        arm()
        # The verbose result already writes and flushes the case before running it.
        if not self.showAll:
            print(f"RUN {test.id()}", file=sys.__stderr__, flush=True)
        super().startTest(test)

    def stopTest(self, test):
        try:
            super().stopTest(test)
        finally:
            arm()


class WatchedRunner(unittest.TextTestRunner):
    resultclass = WatchedResult


def main():
    sys.path[:0] = [str(ROOT / "tests"), str(ROOT)]
    arm()
    try:
        unittest.main(module=None, testRunner=WatchedRunner, verbosity=2)
    finally:
        faulthandler.cancel_dump_traceback_later()


if __name__ == "__main__":
    main()
