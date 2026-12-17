# Active tasks over MCP

Confirm the dispatcher targets the original queue using [bindings](bindings.md). Screen updates for secrets before sending. Report returned revision and notice state separately.

Operate only on `queued` or `claimed` tasks via `dot-bridge-dispatcher` (after confirming the server targets the exact same queue). Supply a fresh `request_id` per distinct action and reuse it only for an identical retry with identical arguments:

- `bridge_add_instruction(task_id, request_id, instruction)` — appends in-scope guidance, increments `revision`, and notifies the assigned worker via `auto` regardless of the batch's original channel. It cannot broaden artifacts, `allowed_paths`, or approved external-access scope; updates cannot grant access or approve a repository, commit, or path, and expanded scope requires a new task or batch.
- `bridge_reassign_task(task_id, request_id, worker)` — requires separate user approval for the destination worker to read the original task materials, updates, and any separately approved external-access scope because revocation cannot recall prior disclosures; revokes the active claim, increments `revision`, requeues under another registered worker, and notifies affected workers via `auto` regardless of the batch's original channel.
- `bridge_ring_doorbell(batch_id, worker, request_id, channel="auto")` — reminds a worker with active tasks (obtain user approval before ringing after a notice failure). Avoid repeated ringing when the worker already holds 6 active leases, and inspect status or delivery logs before ringing with a new `request_id` when a prior notification is `sending`.

On post-commit `Unknown worker.`, report the required environment fix for setup/operator action (restore the original worker binding and reload the dispatcher), then replay the exact same `request_id` and arguments to recover stored receipts and route pending notices.
