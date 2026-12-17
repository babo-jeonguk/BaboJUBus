# Batch status and results

For a confirmed dispatcher use MCP directly. For CLI status, resolve the trusted launcher and config using [bindings](bindings.md).

Note: `status` and `bridge_batch_status` are write operations (`readOnlyHint=False`) that expire stale claims globally and clear their `progress`.

- With `channel="none"`, ask Dot directly to claim the batch before polling.
- **CLI:** Run `"$cli" --json-errors --config "$config" status "$batch_id" --wait 180` up to a bounded total wait (for example, at most 3 rounds / 9 minutes unless the user sets another deadline).
- **MCP:** Poll `bridge_batch_status(batch_id)` with bounded backoff up to a total deadline or max poll count (never poll indefinitely).
- **Structured reporting:** Even if the wait bound expires before every task finishes, read `result.body` for every already-terminal task first, then report separately: (1) batch submission and channel/delivery state, (2) each task's state, run start, answer/findings, sources used (supplied snapshot, read-only GitHub read of `committed_paths`, or both), conflicts/limits, and execution-evidence status, (3) pending (`queued`/`claimed`) task states and latest `progress`, and (4) why waiting stopped. Treat reported external-access claims and execution metadata (`model`, `effort`, `run_reference`) as unverified worker claims.

**Done when** every task has reached `completed`, `unverified`, or `blocked`, or the wait bound expired and all finished `result.body` outputs plus pending states were reported. Read `result.body` for all three outcomes. `completed` reports an answer with matching execution evidence (still worker-claimed, not locally verified), `unverified` reports a substantive answer with missing, partial, or mismatched evidence (not an answer failure), and `blocked` reports an inability to answer and any partial findings. Legacy `blocked` results may contain full findings.
