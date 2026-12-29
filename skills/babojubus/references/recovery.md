# Identify the failed operation

| Evidence | Next action |
| --- | --- |
| Submission response interrupted or explicitly uncertain | Check [status](status.md) on the original queue. If the batch is missing, retry once using the identical [submission](dispatch.md), original interface, queue, batch ID, worker, channel, ordered files and digest. |
| Conflict, unknown batch, missing originals, validation or unclear error | Stop and preserve originals. Check [bindings](bindings.md) and report the error. |
| Task or manifest definitively rejected | Preserve originals. Prepare and inspect a [new manifest](dispatch.md) with a fresh batch ID. |
| `UNKNOWN_WORKER` or `WORKER_SUSPENDED` for a new submission or reassignment | Nothing was queued or moved. Report it and wait for the operator. Use another Worker only if the user authorizes one, with a fresh batch ID for a submission. |
| Unsupported database | Stop and hand off to the operator with the database and sidecars unchanged. |
| `Unknown worker.` from a standalone Dispatcher after an update or reassignment committed | Have the operator restore the original worker binding and reload the Dispatcher. Replay the same request ID and arguments. |

## Registered batch

A notice failure never requires resubmission. Check [task status](status.md) before a [reminder](follow-up.md).

| Notice | Action |
| --- | --- |
| `pending` | Wait for delivery. |
| `sending` | Check delivery records first to avoid duplicate notices. |
| `accepted` | Transport acknowledged the notice. Check task progress. |
| `uncertain` | Check whether the task was claimed before reminding. |
| `failed` | Resolve the transport error, then remind only if still queued. Check missing SMTP variables in the standalone Dispatcher or Hub process. |
| `disabled` | For `none`, ask Dot directly to claim. Otherwise read the detail. It names missing SMTP configuration, a missing MCP Events subscription or a suspended Worker, which only the operator can resume. |

If work stays queued, check worker and tunnel availability and the limit of 6 active leases per worker. Terminal tasks are ineligible for follow-ups. Repeating a task requires a new authorized batch.

## Set-aside marks

| Evidence | Next action |
| --- | --- |
| Response interrupted or outcome unknown | Read [status](status.md) on the same queue. If the mark is missing, repeat the identical request with the same task, state, generation and epoch. |
| `REVIEW_CONFLICT` | The mark or the database changed. Read status again and ask the user before overriding a newer decision. |
| Any other error | Report it and treat the suspect answers as untrusted. |
