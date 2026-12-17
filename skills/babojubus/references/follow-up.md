# Active tasks over MCP

Confirm the dispatcher targets the original queue using [bindings](bindings.md). Screen updates for secrets before sending. Report returned revision and notice state separately.

Operate only on `queued` or `claimed` tasks via `dot-bridge-dispatcher` (after confirming the server targets the exact same queue). Supply a fresh `request_id` per distinct action and reuse it only for an identical retry with identical arguments:

- `bridge_add_instruction(task_id, request_id, instruction)` — appends in-scope guidance, increments `revision`, and notifies the assigned worker via `auto` regardless of the batch's original channel. It cannot broaden artifacts, `allowed_paths`, `committed_paths`, or read scope; updates cannot expand access or authorize a repository, commit, or path, and expanded scope requires a new task or batch.
- `bridge_reassign_task(task_id, request_id, worker)` — moves an active task to another registered worker. Choose a destination covered by the original user delegation (a specifically named worker or explicitly authorized pool); if the original delegation did not cover another worker, ask the user. Reassignment exposes the original task materials, updates, and read scope, and revocation cannot recall prior disclosures. It revokes the active claim, increments `revision`, requeues under the destination worker, and notifies affected workers via `auto` regardless of the batch's original channel.
- `bridge_ring_doorbell(batch_id, worker, request_id, channel="auto")` — reminds a worker with active tasks. Ring unclaimed tasks after a notice failure once status confirms they remain queued; no separate approval prompt is needed. Avoid repeated ringing when the worker already holds 6 active leases, and inspect status or delivery logs before ringing with a new `request_id` when a prior notification is `sending`.

On post-commit `Unknown worker.`, report the required environment fix for setup/operator action (restore the original worker binding and reload the dispatcher), then replay the exact same `request_id` and arguments to recover stored receipts and route pending notices.
