"""Shared fixture and comparison for the incident review benchmarks. Synthetic data only.

Every measured process runs from the checkout named by --impl, so one driver can time an older
and a newer revision under the same conditions.
"""

from __future__ import annotations

import json
import math
import os
import platform
import random
import shutil
import sqlite3
import statistics
import subprocess
import sys
import tempfile
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT), str(ROOT / "tests")]

from babojubus.storage._hub_storage import generate_hub_key  # noqa: E402
from test_hub_nodes import _certificates, _free_port, _write_config, _write_private  # noqa: E402


WORKERS = {"worker-w": "BENCH_TOKEN_W", "worker-x": "BENCH_TOKEN_X"}
AUDIT_ROWS = 10_000
# What every compared run has to record. Load differs between runs and is only informative.
_ENVIRONMENT = ("revision", "python", "sqlite", "mcp", "machine", "cpus")

# Runs in the measured checkout, so both revisions seed through their own storage code.
_SEED = """
import json, sys
from inspect import signature
from babojubus.storage._storage import open_hub
from babojubus.queue.queue import HubQueue, Queue
from babojubus.core._task_outcome import Result
from babojubus.core.task_snapshot import Task
spec = json.loads(sys.stdin.read())
store = open_hub(spec["database"], key_source=spec["key"])
text = "".join(f"line {n:05d} synthetic benchmark content\\n" for n in range(spec["lines"]))
task = Task(task_version=2, project="Benchmark", instruction="Review the synthetic file.",
            model="gpt-6.3-astra", effort="high", allowed_paths=["main.txt"],
            artifacts={"main.txt": text}, indexed=True)
result = Result(outcome="unverified", body="Synthetic finding. " * 100)
worker_queue = Queue(store, 1800)
# An older revision still takes a lease before the owner.
lease = (1800,) if "lease_seconds" in signature(HubQueue).parameters else ()
for item in spec["batches"]:
    queue = HubQueue(store, *lease, item["owner"])
    queue.enqueue(item["batch"], item["worker"], [task] * item["tasks"], "none")
    ref = queue.status(item["batch"])["tasks"][0]["task_id"].rpartition(":")[0]
    for claim in worker_queue.claim(item["worker"], item["finish"], ref) if item["finish"] else ():
        worker_queue.submit(item["worker"], claim["task_id"], claim["claim_token"], 1, result)
"""


class BenchHub:
    """A real TLS Hub process from the measured checkout, with a private temporary directory."""

    def __init__(self, impl: Path):
        self.impl = impl.resolve()
        python = self.impl / ".venv" / "bin" / "python"
        self.python = str(python if python.exists() else sys.executable)
        self.root = Path(tempfile.mkdtemp(prefix="babojubus-bench-")).resolve()
        self.env = {**os.environ, "PYTHONPATH": str(self.impl)}
        self.tokens = {worker: f"synthetic-{worker}-{'0' * 40}" for worker in WORKERS}
        self.env.update({name: self.tokens[worker] for worker, name in WORKERS.items()})
        self.database = self.root / "hub.sqlite3"
        self.config = self.root / "hub.json"
        self.process: subprocess.Popen | None = None
        self.port = _free_port()
        self.origin = f"https://127.0.0.1:{self.port}"
        generate_hub_key(self.root / "hub.key")
        _certificates(self.root)
        _write_config(self.config, {
            "mode": "hub", "database": self.database.name,
            "workers": {worker: {"token_env": name} for worker, name in WORKERS.items()},
            "hub": {"origin": self.origin, "key_file": "hub.key", "listen": {
                "mode": "direct-tls", "host": "127.0.0.1", "port": self.port,
                "tls": {"cert_file": "tls.crt", "key_file": "tls.key"},
            }},
        })

    def __enter__(self) -> BenchHub:
        return self

    def __exit__(self, *_exc) -> None:
        self.stop()
        shutil.rmtree(self.root, ignore_errors=True)

    def run(self, *args: str, stdin: str = "") -> str:
        done = subprocess.run(
            [self.python, *args], cwd=self.impl, env=self.env, input=stdin, capture_output=True, text=True, timeout=120,
        )
        if done.returncode:
            raise RuntimeError(f"Benchmark setup command failed: {done.stderr[-2000:]}")
        return done.stdout

    def cli(self, config: Path, *args: str, stdin: str = "") -> str:
        return self.run("-m", "babojubus", "--config", str(config), *args, stdin=stdin)

    def seed(self, batches: list[dict], *, lines: int = 2000) -> None:
        self.run("-c", _SEED, stdin=json.dumps({
            "database": str(self.database), "key": str(self.root / "hub.key"), "batches": batches, "lines": lines,
        }))

    def prime_audit(self, state: str) -> int:
        """Fill the access history before timing starts. An older revision has none to fill."""
        if state == "empty":
            return 0
        at = int(time.time()) - 60
        db = sqlite3.connect(self.database)
        try:
            if not db.execute("SELECT 1 FROM sqlite_schema WHERE name = 'hub_incident_events'").fetchone():
                return 0
            task, worker = db.execute("SELECT id, worker FROM tasks LIMIT 1").fetchone()
            with db:
                db.executemany(
                    "INSERT INTO hub_incident_events(at, kind, worker, subject) VALUES (?, 'claim_granted', ?, ?)",
                    [(at, worker, task)] * AUDIT_ROWS,
                )
        finally:
            db.close()
        return AUDIT_ROWS

    def start(self) -> None:
        self.process = subprocess.Popen(
            [self.python, "-m", "babojubus", "--config", str(self.config), "hub", "start"],
            cwd=self.impl, env=self.env, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
        )
        deadline = time.monotonic() + 30
        while time.monotonic() < deadline:
            if self.process.poll() is not None:
                break
            if json.loads(self.cli(self.config, "hub", "status"))["ready"]:
                return
            time.sleep(0.1)
        raise RuntimeError("Benchmark Hub did not become ready.")

    def stop(self) -> None:
        process, self.process = self.process, None
        if process is not None and process.poll() is None:
            process.terminate()
            try:
                process.wait(timeout=10)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait()

    def enroll(self, name: str) -> tuple[Path, str]:
        """Connect one Dispatcher node and return its configuration and owner identity."""
        directory = self.root / name
        directory.mkdir(mode=0o700)
        config = directory / "config.json"
        _write_config(config, {"mode": "remote", "remote": {
            "origin": self.origin, "ca_file": "../ca.crt", "credential_file": "credential.json",
        }})
        invitation = self.root / f"{name}.invite"
        self.cli(self.config, "hub", "invite", "--ttl", "120", "--output", str(invitation))
        node = json.loads(self.cli(config, "remote", "connect", stdin=invitation.read_text(encoding="utf-8")))
        return config, node["node_id"]

    def environment(self) -> dict:
        versions = json.loads(self.run("-c", (
            "import json, sqlite3, sys; from importlib.metadata import version; "
            "print(json.dumps({'python': sys.version.split()[0], 'sqlite': sqlite3.sqlite_version, "
            "'mcp': version('mcp')}))"
        )))
        revision = subprocess.run(
            ["git", "-C", str(self.impl), "rev-parse", "HEAD"], capture_output=True, text=True,
        ).stdout.strip()
        return {
            **versions, "revision": revision or None, "machine": platform.machine(), "cpus": os.cpu_count(),
            "load": os.getloadavg(),
        }


def percentile(values: list[float], fraction: float) -> float:
    ordered = sorted(values)
    return ordered[min(len(ordered) - 1, math.ceil(fraction * len(ordered)) - 1)]


def summarize(durations: dict[str, list[int]], throughput: dict[str, float]) -> dict[str, float]:
    """Name each compared metric. A higher latency is worse; a lower rate is worse."""
    metrics = {f"{name}.per_second": round(rate, 4) for name, rate in throughput.items()}
    for name, values in durations.items():
        if values:
            metrics[f"{name}.p50_ms"] = round(statistics.median(values) / 1e6, 3)
            metrics[f"{name}.p95_ms"] = round(percentile(values, 0.95) / 1e6, 3)
    return metrics


def report(document: dict, out: Path | None) -> None:
    text = json.dumps(document, indent=2, sort_keys=True)
    if out is not None:
        out.write_text(text + "\n", encoding="utf-8")
    shown = {key: value for key, value in document.items() if key != "durations_ns"}
    print(json.dumps(shown, indent=2, sort_keys=True))


def _slowdowns(pairs: list[tuple[dict, dict]], metric: str) -> list[float]:
    changes = []
    for before, after in pairs:
        old, new = before["metrics"][metric], after["metrics"][metric]
        changes.append((old / new if metric.endswith("per_second") else new / old) * 100 - 100)
    return changes


def compare(directory: Path) -> dict:
    """Judge pairs saved as ab-NN-{before,after}.json against the a/a-NN control pairs.

    Positive percentages are slowdowns. The interval resamples whole pairs, never single calls.
    """
    runs = {
        path.name.removesuffix(".json"): json.loads(path.read_text(encoding="utf-8"))
        for kind in ("ab", "aa") for side in ("before", "after")
        for path in sorted(directory.glob(f"{kind}-*-{side}.json"))
    }
    failed = [name for name, run in runs.items() if run["workload_failed"]]
    if failed:
        raise SystemExit(f"The comparison is inconclusive. The workload failed in: {', '.join(failed)}.")

    def one(what: str, values: list) -> object:
        if any(value != values[0] for value in values):
            raise SystemExit(f"Compared runs must share one {what}.")
        return values[0] if values else None

    for name, run in runs.items():
        missing = [field for field in _ENVIRONMENT if not run["environment"].get(field)]
        if missing:
            raise SystemExit(f"{name}.json does not record its {', '.join(missing)}.")
    one("benchmark and duration", [(run["benchmark"], run["seconds"]) for run in runs.values()])
    one("set of metrics", [set(run["metrics"]) for run in runs.values()])
    one("machine architecture, CPU count and set of Python, SQLite and MCP versions", [
        [run["environment"][field] for field in _ENVIRONMENT if field != "revision"] for run in runs.values()
    ])
    changed = {name for name in runs if name.startswith("ab-") and name.endswith("-after")}
    older = one("earlier revision", [run["environment"]["revision"] for name, run in runs.items() if name not in changed])
    newer = one("later revision", [runs[name]["environment"]["revision"] for name in changed])
    if older == newer:
        raise SystemExit("The ab pairs must compare two revisions.")

    def load(kind: str) -> list[tuple[dict, dict]]:
        names = {name.rpartition("-")[0] for name in runs if name.startswith(f"{kind}-")}
        if any(f"{name}-{side}" not in runs for name in names for side in ("before", "after")):
            raise SystemExit("Every pair needs both of its files.")
        return [(runs[f"{name}-before"], runs[f"{name}-after"]) for name in sorted(names)]

    pairs, control = load("ab"), load("aa")
    if min(len(pairs), len(control)) < 10:
        raise SystemExit("At least 10 A/B pairs and 10 A/A pairs are required.")
    rng = random.Random(0)
    verdicts = {}
    for metric in sorted(pairs[0][0]["metrics"]):
        changes = _slowdowns(pairs, metric)
        medians = sorted(
            statistics.median(rng.choices(changes, k=len(changes))) for _ in range(5000)
        )
        low, high = medians[124], medians[4874]
        noise = percentile([abs(change) for change in _slowdowns(control, metric)], 0.95)
        median = statistics.median(changes)
        margin = 10 if metric.endswith("p95_ms") else 5
        verdicts[metric] = {
            "median_slowdown_percent": round(median, 2), "interval_95": [round(low, 2), round(high, 2)],
            "noise_percent": round(noise, 2), "margin_percent": margin,
            "accepted": high < margin, "investigate": abs(median) > noise or median > margin,
        }
    return {"pairs": len(pairs), "control_pairs": len(control), "metrics": verdicts}


if __name__ == "__main__":
    if len(sys.argv) != 2:
        raise SystemExit("usage: bench_incident.py RESULTS_DIRECTORY")
    print(json.dumps(compare(Path(sys.argv[1])), indent=2))
