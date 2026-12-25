import importlib.util
import json
import sys
import tempfile
import unittest
from contextlib import redirect_stdout
from io import StringIO
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock, patch

SCRIPTS = Path(__file__).resolve().parents[1] / "scripts"
with patch.object(sys, "path", [str(SCRIPTS), *sys.path]):
    import bench_incident


def program(name):
    """Load one benchmark program, whose file name is not a module name."""
    spec = importlib.util.spec_from_file_location(name.replace("-", "_"), SCRIPTS / f"{name}.py")
    module = importlib.util.module_from_spec(spec)
    with patch.dict(sys.modules, {"bench_incident": bench_incident}):
        spec.loader.exec_module(module)
    return module


class IncidentBenchmarkTests(unittest.TestCase):
    def setUp(self):
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory()))

    def results(self, name, changes):
        """Save ten pairs of each kind, with the named runs altered or, for None, left out."""
        directory = self.root / name
        directory.mkdir()
        for kind in ("aa", "ab"):
            for index in range(10):
                for side in ("before", "after"):
                    run = f"{kind}-{index:02d}-{side}"
                    change = changes.get(run, {})
                    if change is None:
                        continue
                    versions = {"revision": "new" if (kind, side) == ("ab", "after") else "old",
                                "python": "3.12.3", "sqlite": "3.45.1", "mcp": "2.3.0", "machine": "x86_64",
                                "cpus": 8, "load": [index, 0, 0]}
                    document = {
                        "benchmark": "worker-1-empty", "seconds": 35, "workload_failed": False,
                        "metrics": {"claim.p50_ms": 10.0 + index}, **change,
                    }
                    document["environment"] = {**versions, **change.get("environment", {})}
                    (directory / f"{run}.json").write_text(json.dumps(document), encoding="utf-8")
        return directory

    def test_only_matching_and_complete_runs_are_compared(self):
        # A run that was slow but finished stays in the comparison.
        slow = bench_incident.compare(self.results("slow", {"ab-03-after": {"metrics": {"claim.p50_ms": 900.0}}}))
        self.assertEqual((slow["pairs"], slow["control_pairs"]), (10, 10))
        self.assertTrue(slow["metrics"]["claim.p50_ms"]["accepted"])
        for name, changes, message in (
            ("failed", {"ab-03-after": {"workload_failed": True, "metrics": {}}},
             r"^The comparison is inconclusive\. The workload failed in: ab-03-after\.$"),
            ("benchmark", {"ab-03-after": {"benchmark": "worker-2-empty"}}, "benchmark"),
            ("seconds", {"aa-03-after": {"seconds": 5}}, "duration"),
            ("metrics", {"ab-03-before": {"metrics": {"submit.p50_ms": 1.0}}}, "metrics"),
            *((field, {"aa-00-before": {"environment": {field: "other"}}}, "architecture, CPU count and set of")
              for field in ("python", "sqlite", "mcp", "machine", "cpus")),
            ("missing", {"ab-03-after": {"environment": {"machine": None, "cpus": None}}},
             r"^ab-03-after\.json does not record its machine, cpus\.$"),
            ("unknown-revision", {"ab-03-after": {"environment": {"revision": None}}}, "does not record its revision"),
            ("control", {"aa-03-after": {"environment": {"revision": "new"}}}, "earlier revision"),
            ("before", {"ab-03-before": {"environment": {"revision": "new"}}}, "earlier revision"),
            ("after", {"ab-03-after": {"environment": {"revision": "newer"}}}, "later revision"),
            ("same", {f"ab-{index:02d}-after": {"environment": {"revision": "old"}} for index in range(10)},
             "two revisions"),
            ("unpaired-before", {"ab-03-after": None}, "both of its files"),
            ("unpaired-after", {"ab-03-before": None}, "both of its files"),
        ):
            with self.subTest(name=name), self.assertRaisesRegex(SystemExit, message) as caught:
                bench_incident.compare(self.results(name, changes))
            self.assertNotIn("repeat", str(caught.exception))

    def test_failed_workload_is_saved_as_a_failed_run(self):
        worker, dispatch = program("bench-incident-worker"), program("bench-incident-dispatch")
        failure = RuntimeError("A benchmark call failed.")
        for module, target in ((worker, "worker_client"), (dispatch, "drive_cli")):
            with self.subTest(program=module.__name__):
                out = self.root / f"{module.__name__}.json"
                hub = MagicMock()
                hub.__enter__.return_value = hub
                hub.environment.return_value = {"revision": "old"}
                hub.prime_audit.return_value = 0
                hub.enroll.side_effect = lambda name: (Path(name), name)
                with patch.object(module, "BenchHub", return_value=hub), \
                        patch.object(module, target, side_effect=failure), \
                        patch.object(sys, "argv", [module.__name__, "--impl", "checkout", "--out", str(out)]), \
                        redirect_stdout(StringIO()), self.assertRaises(SystemExit) as caught:
                    module.main()
                self.assertTrue(caught.exception.code)
                self.assertTrue(json.loads(out.read_text(encoding="utf-8"))["workload_failed"])

    def test_dispatch_run_fails_only_when_manifests_run_out_early(self):
        dispatch = program("bench-incident-dispatch")
        budget = 10 * dispatch.CLI_SHARE
        for submitted, spent, failed in (
            (dispatch.MANIFESTS, budget - 0.01, True), (dispatch.MANIFESTS, budget, False),
            (dispatch.MANIFESTS, budget + 1, False), (dispatch.MANIFESTS - 1, budget, False),
        ):
            with self.subTest(submitted=submitted, spent=spent):
                hub = MagicMock()
                hub.__enter__.return_value = hub
                hub.enroll.side_effect = lambda name: (Path(name), name)

                def drive_cli(_hub, _config, _seconds, durations):
                    durations["cli_submit"].extend([1] * submitted)
                    return 2 * submitted, spent

                with patch.object(dispatch, "BenchHub", return_value=hub), \
                        patch.object(dispatch, "drive_cli", drive_cli), \
                        patch.object(dispatch, "drive_stdio", AsyncMock(return_value=1.0)), \
                        patch.object(dispatch, "report") as report, \
                        patch.object(sys, "argv", ["bench", "--impl", "checkout", "--seconds", "10"]), \
                        self.assertRaises(SystemExit) as caught:
                    dispatch.main()
                self.assertIs(caught.exception.code, failed)
                self.assertIs(report.call_args.args[0]["workload_failed"], failed)


if __name__ == "__main__":
    unittest.main()
