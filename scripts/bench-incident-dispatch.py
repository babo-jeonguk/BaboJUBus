"""Time submit and status through the CLI and the Dispatcher's stdio MCP server against a TLS Hub."""

from __future__ import annotations

import argparse
import asyncio
import json
import time
from pathlib import Path

from bench_incident import BenchHub, report, summarize
from mcp import Client, StdioServerParameters


# Shares of the time budget: serial CLI, one stdio session, two owners' sessions together.
CLI_SHARE, STDIO_SHARE = 0.6, 0.2
MANIFESTS = 40
STALL_SECONDS = 60

_MANIFESTS = """
import json, os, sys
from pathlib import Path
from babojubus.prepare.manifest import create_manifest
spec = json.loads(sys.stdin.read())
approved = []
for index in range(spec["count"]):
    work = Path(spec["root"]) / f"work-{index}"
    work.mkdir(mode=0o700)
    task = work / "task-1.json"
    task.touch(mode=0o600)
    task.write_text(json.dumps(spec["task"]))
    manifest = create_manifest(work, cli=sys.executable, config=spec["config"], batch_id=f"bench-{index}",
                               worker="worker-w", channel="none", tasks=[task])
    approved.append([f"bench-{index}", str(work), manifest["sha256"]])
print(json.dumps([sys.executable, approved]))
"""
_TASK = {
    "task_version": 2, "project": "Benchmark", "instruction": "Review the synthetic file.",
    "model": "gpt-6.3-astra", "effort": "high", "allowed_paths": ["main.txt"],
    "artifacts": {"main.txt": "synthetic benchmark content\n" * 200},
}

# Four owners and two Workers share the rows. The queried owner has no expired answer, so the coverage
# check has to look at the whole window. No row holds an answer, so opening one would fail.
_PROBE = """
import json, sqlite3, sys, time
from babojubus.core._incident_review import encode_cursor, format_utc
from babojubus.queue.queue import HubQueue
from babojubus.storage._storage import open_hub
spec = json.loads(sys.stdin.read())
rows, start = spec["rows"], 1_000_000
clock = lambda: start + 10 * rows
open_hub(spec["database"], key_source=spec["key"], clock=lambda: start, completed_retention=None)
db = sqlite3.connect(spec["database"])
batches = [(f"batch-{n:032x}", f"local-{n}", f"owner-{n % 4}") for n in range(rows)]
db.executemany("INSERT INTO batches VALUES (?, 'synthetic', 0)", [(ref,) for ref, _local, _owner in batches])
db.executemany("INSERT INTO dispatcher_batches(ref, local_id, owner) VALUES (?, ?, ?)", batches)
db.executemany(
    "INSERT INTO tasks(id, batch, worker, state, terminal_at) VALUES (?, ?, ?, ?, ?)",
    [(f"{ref}:1", ref, "worker-" + "wx"[n // 4 % 2], "expired" if n % 10 == 9 else "completed", start + n)
     for n, (ref, _local, _owner) in enumerate(batches)],
)
db.commit()
epoch = db.execute("SELECT epoch FROM review_epoch").fetchone()[0]
db.close()
# A plain image view skips the full check that opening a Hub makes of every sealed record.
from babojubus.storage._storage import StoreMode, _Store
store = _Store.for_existing_image(spec["database"], mode=StoreMode.HUB, key_source=spec["key"],
                                  completed_retention=None, clock=clock)
statements = []
connect = store._connect
def traced():
    connection = connect()
    connection.set_trace_callback(statements.append)
    return connection
store._connect = traced
queue = HubQueue(store, 1800, "owner-0", clock=clock)
lo, hi = start, start + rows
deep = rows - rows % 40 - 40
cursor = encode_cursor(1, epoch, "worker-w", lo, hi, start + deep, f"batch-{deep:032x}:1")
probes = {
    "first_page": ("worker-w", lo, hi, None), "deep_cursor": ("worker-w", lo, hi, cursor),
    "no_hits": ("worker-w", hi, hi + 1, None), "unknown_worker": ("worker-z", lo, hi, None),
}
found, plans = {}, []
for name, (worker, begin, end, token) in probes.items():
    durations = []
    for _ in range(20):
        statements.clear()
        begun = time.perf_counter_ns()
        page = queue.find_results(worker, format_utc(begin), format_utc(end), cursor=token)
        durations.append(time.perf_counter_ns() - begun)
    found[name] = {"results": len(page["results"]), "reasons": page["coverage"]["reasons"], "durations_ns": durations}
    plans += [sql for sql in statements if "FROM tasks" in sql]
db = sqlite3.connect(spec["database"])
steps = sorted({row[3] for sql in plans for row in db.execute("EXPLAIN QUERY PLAN " + sql)})
print(json.dumps({"probes": found, "plan": steps, "reads_answers": any("t.result" in sql or "t.payload" in sql for sql in plans)}))
"""


def probe_find(impl: Path, rows: int) -> dict:
    """Describe the candidate's new lookup over many mixed-owner rows. There is no older operation to compare."""
    with BenchHub(impl) as hub:
        probe = json.loads(hub.run("-c", _PROBE, stdin=json.dumps({
            "database": str(hub.root / "probe.sqlite3"), "key": str(hub.root / "hub.key"), "rows": rows,
        })))
        durations = {name: found.pop("durations_ns") for name, found in probe["probes"].items()}
        return {"benchmark": "probe-find", "rows": rows, "environment": hub.environment(), **probe,
                "metrics": summarize(durations, {}), "durations_ns": durations}


def timed(durations: list[int], call):
    begun = time.perf_counter_ns()
    value = call()
    durations.append(time.perf_counter_ns() - begun)
    return value


def drive_cli(hub: BenchHub, config: Path, seconds: float, durations: dict) -> tuple[int, float]:
    """Alternate an approved submission with a status read, each in its own process."""
    executable, approved = json.loads(hub.run("-c", _MANIFESTS, stdin=json.dumps({
        "root": str(config.parent), "config": str(config), "count": MANIFESTS, "task": _TASK,
    })))
    timed(durations["cli_first"], lambda: hub.cli(config, "status", "mixed"))
    begun = time.monotonic()
    calls = 0
    for batch, work, digest in approved:
        if time.monotonic() - begun >= seconds:
            break
        timed(durations["cli_submit"], lambda: hub.cli(
            config, "submit", batch, "--worker", "worker-w", "--channel", "none", "--cli", executable,
            "--work", work, "--approved-sha256", digest,
        ))
        timed(durations["cli_status"], lambda: hub.cli(config, "status", "mixed"))
        calls += 2
    return calls, time.monotonic() - begun


async def drive_stdio(hub: BenchHub, configs: list[Path], seconds: float, durations: dict, name: str) -> float:
    """Read the same retained batch repeatedly over persistent sessions and return calls per second."""
    ready = asyncio.Barrier(len(configs))

    async def session(config: Path) -> float:
        begun = time.perf_counter_ns()
        async with Client(StdioServerParameters(
            command=hub.python, args=["-m", "babojubus", "--config", str(config), "dispatcher"],
            cwd=str(hub.impl), env=hub.env,
        ), mode="legacy") as client:
            async def status() -> None:
                if (await client.call_tool("bridge_batch_status", {"batch_id": "mixed"})).is_error:
                    raise RuntimeError("A benchmark call failed.")

            await status()
            durations["stdio_first"].append(time.perf_counter_ns() - begun)
            await ready.wait()
            started, calls = time.monotonic(), 0
            while time.monotonic() - started < seconds:
                begun = time.perf_counter_ns()
                await status()
                durations[name].append(time.perf_counter_ns() - begun)
                calls += 1
            return calls / (time.monotonic() - started)

    async with asyncio.timeout(seconds + STALL_SECONDS):
        return sum(await asyncio.gather(*(session(config) for config in configs)))


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--impl", type=Path, required=True, metavar="ROOT", help="Checkout to measure")
    parser.add_argument("--seconds", type=int, default=35)
    parser.add_argument("--out", type=Path, metavar="FILE", help="Save raw durations and metrics as JSON")
    parser.add_argument(
        "--probe-find", action="store_true", help="Instead, inspect the new result lookup over 100,000 synthetic rows",
    )
    args = parser.parse_args()
    if args.probe_find:
        probe = probe_find(args.impl, 100_000)
        report(probe, args.out)
        raise SystemExit(probe["reads_answers"] or any(step.startswith("SCAN t") for step in probe["plan"]))
    durations: dict[str, list[int]] = {
        name: [] for name in ("cli_first", "cli_submit", "cli_status", "stdio_first", "stdio_status", "two_owner_status")
    }
    with BenchHub(args.impl) as hub:
        hub.start()
        nodes = [hub.enroll(name) for name in ("node-a", "node-b")]
        # Each owner reads a batch with three retained answers and three queued tasks.
        hub.seed([
            {"owner": owner, "batch": "mixed", "worker": worker, "tasks": 6, "finish": 3}
            for (_config, owner), worker in zip(nodes, ("worker-w", "worker-x"))
        ], lines=200)
        configs = [config for config, _owner in nodes]
        throughput: dict[str, float] = {}
        budget, share = args.seconds * CLI_SHARE, args.seconds * STDIO_SHARE
        try:
            calls, spent = drive_cli(hub, configs[0], budget, durations)
            throughput["cli"] = calls / spent
            throughput["stdio_status"] = asyncio.run(drive_stdio(hub, configs[:1], share, durations, "stdio_status"))
            throughput["two_owner_status"] = asyncio.run(
                drive_stdio(hub, configs, share, durations, "two_owner_status"),
            )
            submitted = len(durations["cli_submit"])
            # Using the last manifest is fine, unless time was left that it should have filled.
            workload_failed = not submitted or submitted >= MANIFESTS and spent < budget
        except Exception:
            # The run is still saved, so a revision that fails calls cannot lose its worst runs.
            workload_failed = True
        environment = hub.environment()
    report({
        "benchmark": "dispatch", "seconds": args.seconds, "environment": environment,
        "workload_failed": workload_failed, "metrics": summarize(durations, throughput), "durations_ns": durations,
    }, args.out)
    raise SystemExit(workload_failed)


if __name__ == "__main__":
    main()
