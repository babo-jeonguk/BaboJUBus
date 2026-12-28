import subprocess
import sys
import tempfile
import textwrap
import unittest
from pathlib import Path


class UnittestWatchdogTests(unittest.TestCase):
    def test_stalled_case_is_named_dumped_and_terminated(self):
        script = Path(__file__).resolve().parents[1] / "scripts" / "run_unittests.py"
        with tempfile.TemporaryDirectory() as directory:
            probe = Path(directory) / "test_stall_probe.py"
            probe.write_text(textwrap.dedent("""\
                import faulthandler
                import sys
                import threading
                import unittest
                from unittest.mock import patch

                native_dump = faulthandler.dump_traceback_later

                class StallProbe(unittest.TestCase):
                    @classmethod
                    def setUpClass(cls):
                        sys.modules["__main__"].STALL_SECONDS = 1
                        cls.arm_request = cls.enterClassContext(
                            patch.object(faulthandler, "dump_traceback_later")
                        )

                    def test_parked(self):
                        call = self.arm_request.call_args
                        self.assertIsNotNone(call, "startTest did not arm the watchdog")
                        print("entered synthetic stall", flush=True)
                        native_dump(*call.args, **call.kwargs)
                        threading.Event().wait()
                """), encoding="utf-8")
            result = subprocess.run(
                [sys.executable, "-B", str(script), "discover", "-s", directory,
                 "-p", probe.name, "-q"],
                cwd=directory, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                text=True, errors="replace", timeout=60,
            )
        out = result.stdout
        self.assertNotEqual(result.returncode, 0, out)
        self.assertIn("entered synthetic stall", out)
        self.assertIn("RUN test_stall_probe.StallProbe.test_parked", out)
        self.assertIn("Timeout (", out)
        self.assertRegex(out, r'File "[^"]*test_stall_probe\.py", line \d+ in test_parked')
