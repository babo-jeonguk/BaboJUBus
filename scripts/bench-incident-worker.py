"""Time claim, read, progress and submit through the Worker MCP endpoint over loopback TLS."""

from __future__ import annotations

import argparse
import asyncio
import ssl
import time
from contextlib import asynccontextmanager
from pathlib import Path

import httpx2
from bench_incident import WORKERS, BenchHub, report, summarize
from mcp import Client
from mcp.client.streamable_http import streamable_http_client


WARMUP_SECONDS = 3
DRAIN_SECONDS = 10
CHUNK_BYTES = 16384
BATCHES = 60
OPERATIONS = ("claim", "get_task", "chunk", "progress", "submit")


@asynccontextmanager
async def worker_client(hub: BenchHub, token: str):
    @asynccontextmanager
    async def transport():
        async with httpx2.AsyncClient(
            base_url=hub.origin, verify=ssl.create_default_context(cafile=str(hub.root / "ca.crt")),
            trust_env=False, headers={"Authorization": f"Bearer {token}"}, timeout=15,
        ) as http, streamable_http_client(hub.origin + "/mcp", http_client=http) as streams:
            yield streams

    async with Client(transport(), mode="legacy") as client:
        yield client


async def drive(client: Client, start: float, stop: float, run: dict) -> None:
    """Repeat whole review cycles; only cycles that start and end while timing count."""
    async def call(name: str, tool: str, **arguments):
        begun = time.perf_counter_ns()
        reply = await client.call_tool(tool, arguments)
        if reply.is_error:
            raise RuntimeError("A benchmark call failed.")
        spent[name].append(time.perf_counter_ns() - begun)
        return reply.structured_content

    while (began := time.monotonic()) < stop:
        spent: dict[str, list[int]] = {name: [] for name in OPERATIONS}
        claims = (await call("claim", "bridge_claim_tasks", limit=1))["tasks"]
        if not claims:
            run["empty_claims"] += 1
            return
        held = {key: claims[0][key] for key in ("task_id", "claim_token")}
        await call("get_task", "bridge_get_task", **held)
        for offset in (0, CHUNK_BYTES):
            await call(
                "chunk", "bridge_read_artifact", **held, revision=1, path="main.txt", offset=offset, limit=CHUNK_BYTES,
            )
        await call("progress", "bridge_report_progress", **held, progress="Reviewing the synthetic file.")
        await call("submit", "bridge_submit_result", **held, revision=1, result={
            "outcome": "unverified", "body": "Synthetic finding. " * 100,
        })
        if began >= start and time.monotonic() <= stop:
            run["cycles"] += 1
            for name, values in spent.items():
                run["durations"][name].extend(values)


async def measure(hub: BenchHub, workers: int, seconds: int) -> dict:
    run = {"cycles": 0, "empty_claims": 0, "failures": 0, "durations": {name: [] for name in OPERATIONS}}
    start = time.monotonic() + WARMUP_SECONDS
    stop = start + seconds

    async def one(worker: str) -> None:
        try:
            async with worker_client(hub, hub.tokens[worker]) as client:
                await drive(client, start, stop, run)
        except Exception:
            # The run is still saved, so a revision that fails calls cannot lose its worst runs.
            run["failures"] += 1

    try:
        async with asyncio.timeout(WARMUP_SECONDS + seconds + DRAIN_SECONDS):
            await asyncio.gather(*(one(worker) for worker in list(WORKERS)[:workers]))
        run["timed_out"] = False
    except TimeoutError:
        run["timed_out"] = True
    return run


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--impl", type=Path, required=True, metavar="ROOT", help="Checkout to measure")
    parser.add_argument("--workers", type=int, choices=(1, 2), default=1)
    parser.add_argument("--seconds", type=int, default=35)
    parser.add_argument(
        "--audit", choices=("empty", "full"), default="empty",
        help="Access history before timing: none, or at its row limit",
    )
    parser.add_argument("--out", type=Path, metavar="FILE", help="Save raw durations and metrics as JSON")
    args = parser.parse_args()
    with BenchHub(args.impl) as hub:
        # Two owners share each Worker, and every task is distinct work seeded before timing.
        hub.seed([
            {"owner": f"owner-{index % 2}", "batch": f"{worker}-{index}", "worker": worker, "tasks": 6, "finish": 0}
            for index in range(BATCHES) for worker in list(WORKERS)[:args.workers]
        ], lines=1000)
        primed = hub.prime_audit(args.audit)
        hub.start()
        run = asyncio.run(measure(hub, args.workers, args.seconds))
        environment = hub.environment()
    durations = run.pop("durations")
    workload_failed = run["timed_out"] or run["empty_claims"] > 0 or run["failures"] > 0 or not run["cycles"]
    report({
        "benchmark": f"worker-{args.workers}-{args.audit}", "seconds": args.seconds, "audit_rows": primed,
        "environment": environment, **run, "workload_failed": workload_failed,
        "metrics": summarize(durations, {"cycles": run["cycles"] / args.seconds}), "durations_ns": durations,
    }, args.out)
    raise SystemExit(workload_failed)


if __name__ == "__main__":
    main()
