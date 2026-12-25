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

    return sum(await asyncio.gather(*(session(config) for config in configs)))


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--impl", type=Path, required=True, metavar="ROOT", help="Checkout to measure")
    parser.add_argument("--seconds", type=int, default=35)
    parser.add_argument("--out", type=Path, metavar="FILE", help="Save raw durations and metrics as JSON")
    args = parser.parse_args()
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
        calls, spent = drive_cli(hub, configs[0], args.seconds * CLI_SHARE, durations)
        throughput = {"cli": calls / spent}
        share = args.seconds * STDIO_SHARE
        throughput["stdio_status"] = asyncio.run(drive_stdio(hub, configs[:1], share, durations, "stdio_status"))
        throughput["two_owner_status"] = asyncio.run(drive_stdio(hub, configs, share, durations, "two_owner_status"))
        environment = hub.environment()
    disqualified = not durations["cli_submit"] or len(durations["cli_submit"]) >= MANIFESTS
    report({
        "benchmark": "dispatch", "seconds": args.seconds, "environment": environment,
        "disqualified": disqualified, "metrics": summarize(durations, throughput), "durations_ns": durations,
    }, args.out)
    raise SystemExit(disqualified)


if __name__ == "__main__":
    main()
