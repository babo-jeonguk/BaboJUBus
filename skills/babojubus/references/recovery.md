# Recovery

- **Idempotent identity & strict retry discipline:** The server fingerprints `batch_id` against `(worker, tasks, channel)` via `submission_hash`. Only an identical `dispatch` / `bridge_batch_send` replay proves payload agreement (`status` existence does not). Replay boundedly **only** on explicitly identified uncertain or interrupted transport responses using the exact same interface, queue, `batch_id`, worker, channel, and ordered payloads; stop immediately and preserve originals on conflicts, deterministic errors, or unclassified failures. Never resubmit after a notification-only failure (inspect task states first, then ring separately after checking status). `request_id` deduplicates retries on `ring`, `add_instruction`, and `reassign` (`add_instruction` and `reassign` share one `request_id` namespace).

Use the global `--json-errors` flag before CLI subcommands. Stop on reported errors, including `UNKNOWN_BATCH` (Unknown batch.) and `BATCH_CONFLICT` (This batch ID was already used for a different submission.). Keep originals. For local configuration errors use `doctor --json` against the intended config. SMTP environment checks apply only to that process. Refer repairs to setup.

Replay CLI submissions using the original `submit` command and digest. Keep the original channel, including `events` for older batches that used that default. If the queue identity or originals are lost, stop. Never regenerate tasks under the same batch ID.

For independent GitHub reads, use only `committed_paths` with an independent trusted basis and fall back to the supplied snapshot whenever `committed_paths` is absent or empty, or repository identity, pinned SHAs, or access cannot be verified. Report conflicts or limits without mixing sources. Expanded scope needs a new task or batch; never use an instruction update, reassignment, or uncertain retry to widen scope.

## Delivery states and error recovery

| Symptom / State | Meaning & Safe Action |
| --- | --- |
| `notification.state == "pending"` | Notice is reserved in the queue and validates its worker before moving to `sending`. Wait briefly or inspect status rather than resubmitting. |
| `notification.state == "accepted"` | Transport acknowledged the notice (receipt only—does not prove task start, answer, verified evidence, or every subscriber succeeded). The answer is reported separately. Poll task `state` until `completed`, `unverified`, or `blocked`, within the wait bound. |
| `notification.state == "sending"` | Delivery was claimed and may still be in flight or interrupted (carries duplicate-delivery risk). Inspect status or delivery/webhook/mail logs before calling `bridge_ring_doorbell` with a new `request_id`. |
| `notification.state == "uncertain"` | Transport timed out or returned an ambiguous result. Submission was not canceled—never resubmit, and do not assume tasks are still `queued`. Inspect actual task states via `status`; ring unclaimed tasks with a fresh `request_id` after confirming they remain queued. |
| `notification.state == "failed"` | Transport attempt failed (e.g., missing SMTP credential or webhook error). Submission was not canceled—never resubmit, and do not assume tasks are still `queued`. Inspect task states, report the required transport/config fix for setup or operator action, and ring unclaimed tasks with a fresh `request_id` once repaired and confirmed queued. |
| `notification.state == "disabled"` | Zero transport attempts (`channel="none"`, or neither SMTP nor an active MCP Events subscription exists). Submission was not canceled—inspect actual task states rather than assuming they remain `queued`. For `channel="none"`, ask Dot directly to claim—do not ring implicitly or poll indefinitely (note follow-ups and reassignments still notify via `auto`). |
| Task `state == "completed"` | Worker reports an answer with verified matching execution evidence. Read `result.body` for findings and note metadata remains worker-claimed rather than locally verified. |
| Task `state == "unverified"` | Worker produced an answer with missing, partial, or mismatched execution evidence. Not an answer failure—read `result.body` for both the answer and the evidence gaps. |
| Task `state == "blocked"` | Worker could not produce the requested answer. Read `result.body` for the blocker and any partial findings. Legacy `blocked` results may contain full findings. |
| `Unknown worker.` after `add_instruction` / `reassign_task` | Task change and notice IDs already committed, but the worker entry was removed. Report the required environment repair (operator restores the original worker binding and reloads the dispatcher), then replay the identical `request_id` and arguments. Note both follow-up tools notify via `auto` regardless of the batch's original channel. |
| Tasks stay `queued` while Dot is active | Check whether the worker already holds 6 active unexpired leases across all batches (do not repeatedly ring while saturated), or report that the worker service or HTTPS tunnel may be offline for setup/operator recovery. |
| `No SMTP credential is configured` | Do not edit configs or persistent env vars from the operational skill. Report that the operator/setup workflow must set the env var named in `smtp.password_env_by_sender` to a non-empty value in the process running `dispatch` or `dispatcher` (MCP client `env` block), then inspect task states and ring unclaimed tasks after confirming they remain queued. |

Terminal tasks are ineligible for follow-ups, reassignment, and automatic retries. A fresh review requires a new authorized batch.
