# Architecture and security

## Who handles a review?

```text
Local coding agent / shell
   │ (MCP stdio or CLI)
   ▼
Dispatcher ──► SQLite queue ◄───────────── Worker (Streamable HTTP, loopback by default)
   │                                       ▲
   │ (Dot Mail SMTP / MCP Events webhook)  │ (HTTPS reverse proxy or tunnel + OAuth 2.1)
   ▼                                       │
ChatGPT Dot ───────────────────────────────┘
```

The local CLI and MCP dispatcher submit work to the same private queue the worker serves. Point them at the same configuration and database. Dot connects to the worker over authenticated HTTPS.

## Data boundaries

| Stage | Who can see the data? |
| --- | --- |
| Prepare | The local operator can inspect the instruction, committed files, scoped patch and attachments. Nothing is sent. |
| Submit | The queue stores the task for the assigned worker. A manifest binds local files and settings to the approved digest. The operator confirms the actual queue and permission to share. |
| Notify | Mail and event recipients receive routing metadata such as the batch ID, notice kind and optional task ID. Keep IDs nonsensitive. |
| Claim | The authenticated assignee uses a live claim token to retrieve materials through the worker. Reassignment shares the original materials and updates with another worker. Prior access cannot be recalled. |
| Report | The local operator can read progress, answers and reported evidence through status. Treat results and logs as potentially sensitive. |

Protect the config, database, backups and workspaces. The database contains task contents and webhook signing secrets. Keep SMTP credentials on the submitting side and worker credentials on the worker side.

## Multiple Dispatcher nodes

A Hub Dispatcher is bound once to one trusted node identity, separate from the assigned Worker. Callers submit and poll using node-local batch IDs; the queue maps each owner and local ID to a stable Hub-wide batch reference used for task IDs, notices and targeted Worker claims. Status, reminders, instructions and reassignment are authorized against that owner before any replay or change, so another node's work is indistinguishable from an unknown identifier. Retries and notification deduplication are owner-scoped across restarts. Reassignment changes the Worker but preserves node ownership. Node authentication, transport, encryption and standalone-to-Hub migration are separate concerns.

## Review authority

Snapshots are primary. `allowed_paths` limits payload keys. `committed_paths` identifies candidates for supplementary read-only GitHub checks under the [review access rules](reference.md#review-access). Neither field grants permissions. The bridge cannot enforce or audit independent Git, connector or filesystem access.

A profile selects requested settings. Instructions define the work within the approved scope. Neither repository text nor follow-ups can expand access.

## Task lifetime

1. Submission queues work before any notification. A failed notice leaves the task available.
2. A claim reserves a task until the lease expires. Progress renews the lease. Expired work can be claimed again.
3. An instruction changes the revision. Reassignment also revokes the current claim. A worker must review the latest revision before submitting.
4. A terminal answer releases capacity and remains immutable. The bridge checks reported evidence for consistency. Only independent runtime records can confirm the actual execution.

See [task states](reference.md#task-states-and-notification-channels) and [retries](reference.md#retries) for recovery decisions.
