# Read a batch

Use the [original queue](bindings.md). Status expires stale claims globally and clears their progress. With `none`, ask Dot directly to claim before waiting. In remote mode, first fetch status with the node-local batch ID. Give Dot the Hub batch reference from `tasks[0].task_id` (strip the final `:number`). Keep using the local ID for Dispatcher calls.

- CLI — `"$cli" --json-errors --config "$config" status "$batch_id" --wait 180`
- MCP — `bridge_batch_status(batch_id)` with backoff

For a single lookup omit the wait. When waiting use the user's deadline or a bounded window such as three minutes per round for three rounds.

Read `result.body` for every terminal task, including partial batches.

| State | Worker report |
| --- | --- |
| `completed` | Answer with matching execution evidence |
| `unverified` | Answer with missing, partial or mismatched evidence |
| `blocked` | Unable to answer. Include the blocker and partial findings. Legacy results may contain full findings. |

Report delivery separately from each task's start, findings, sources (snapshot or supplementary GitHub reads of `committed_paths`), conflicts and limitations. Treat reported access and execution metadata (`model`, `effort`, `run_reference`) as worker claims.

Finish when all tasks are terminal or the wait ends. Include remaining `queued` or `claimed` tasks, latest progress and why waiting stopped.
