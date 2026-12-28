# Identify the failed operation

| Evidence | Next action |
| --- | --- |
| Submission response interrupted or explicitly uncertain | Check [status](status.md) on the original queue. Never switch queues for replay. If reconciliation requires replay, retry once using the identical [submission](dispatch.md), original interface, queue, batch ID, worker, channel, ordered files and digest. Pass the `worker` from the manifest, the receipt or the uncertain error. Status shows the current Worker, which differs after a reassignment. Never omit or resolve the Worker again for a retry. A status lookup alone cannot confirm payload agreement. |
| Conflict, unknown batch, missing originals, validation or unclear error | Stop and preserve originals. Check [bindings](bindings.md) and report the error. |
| Legacy task or manifest definitively rejected | Preserve originals. Prepare a fresh batch ID and approve the [new manifest](dispatch.md). Never edit or downgrade approved files. |
| `UNKNOWN_WORKER` for a new submission | The approved Worker is not registered and nothing was queued. Ask the user whether to restore it, correct a stale default or approve another Worker with a fresh batch ID. |
| Listing Workers failed | Nothing was sent. `WORKER_DISCOVERY_UNSUPPORTED` needs an [exact ID](bindings.md#choose-a-worker) from the user or operator. Repeat the lookup after `REMOTE_UNAVAILABLE`. Report `REMOTE_HUB_ERROR` to the operator. Fix credential or destination errors on the same queue. |
| `WORKER_SUSPENDED` for a new submission | The Hub operator suspended the approved Worker and nothing was queued. Report it. Wait for the operator, or approve another Worker with a fresh batch ID if the user asks for one. |
| `WORKER_SUSPENDED` for a new reassignment | The Hub operator suspended the named Worker. The task stays with its current Worker and the request ID is unused. Report it. Wait for the operator, or [reassign](follow-up.md) to another Worker if the user authorizes one. |
| Unsupported database | Stop and hand off to the operator. Preserve the database and sidecars. Do not initialize or select another queue on the operator’s behalf. |
| `Unknown worker.` after a reminder, update or reassignment committed | The standalone Dispatcher kept the notice pending. Have the operator restore the original worker binding and reload the Dispatcher. Replay the same request ID and arguments. A Hub marks such a notice `failed` instead. Restoring the Worker does not send it again, so use the `failed` row below. |

## Registered batch

A notice failure never requires resubmission. Check [task status](status.md) before a [reminder](follow-up.md).

| Notice | Action |
| --- | --- |
| `pending` | Wait for delivery. |
| `sending` | Check delivery records first to avoid duplicate notices. If delivery was interrupted, a Hub settles the notice at its next start. A standalone Dispatcher leaves it as it is. |
| `accepted` | Transport acknowledged the notice. Check task progress. |
| `uncertain` | Check whether the task was claimed before reminding. |
| `failed` | Resolve the transport error, then remind only if still queued. Check missing SMTP variables in the standalone Dispatcher or Hub process. |
| `disabled` | Read its detail. If the work expired or a reminder was canceled, do nothing. If Worker access was suspended, asking Dot cannot help. Report it and wait for the operator, or [reassign](follow-up.md) to another Worker if the user authorizes one. Resuming the Worker does not send the notice again, so remind if the task is still queued. For `none`, ask Dot directly to claim. Otherwise check the SMTP configuration or the MCP Events subscription that the detail names. |

If work stays queued, check worker and tunnel availability and the limit of 6 active leases per worker. Terminal tasks are ineligible for follow-ups. Repeating a task requires a new authorized batch.

## Set-aside marks

| Evidence | Next action |
| --- | --- |
| Response interrupted or outcome unknown | Read [status](status.md) on the same queue. If the mark is missing, repeat the identical request with the same task, state, generation and epoch. Never submit new work instead. |
| `REVIEW_CONFLICT` | The mark or the database changed. Read status again and ask the user before overriding a newer decision. |
| `UNKNOWN_RESULT` | Check the task ID and the [original queue](bindings.md). The task may belong to another node. |
| `RESULT_EXPIRED` | Report that the answer is gone. This is not a finding about its quality. |
| `REVIEW_UNAVAILABLE` | The Hub needs an upgrade. Treat the suspect answers as untrusted and record them privately until then. |
| `Hub rejected the request.` for a status that worked before | This node may be older than the Hub and unable to show a set-aside answer. Upgrade it before reading the batch. |
