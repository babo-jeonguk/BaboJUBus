# Architecture and security

## Who handles a review?

| Mode | Where work goes | Who sends notices |
| --- | --- | --- |
| Standalone | The CLI or stdio Dispatcher and Worker share one private SQLite database. | The local Dispatcher |
| Remote | A Dispatcher node submits over HTTPS to a Hub. Only the Hub opens its database and serves the Worker endpoint. | The Hub |

Dot connects to the Worker through authenticated HTTPS in both modes. A remote node can disconnect after submission and retrieve results later. If the Hub is unavailable, the node cannot switch to a local queue automatically.

## Multiple Dispatcher nodes

The Hub authenticates a node separately from the Worker that claims tasks. Each node owns its submissions. Two nodes can use the same local batch ID without seeing or changing each other’s work. Reassigning a task changes the Worker and leaves ownership intact.

Use the local ID for Dispatcher calls. The Hub assigns a stable, unique batch reference for Worker claims, notifications and task IDs. Work owned by another node appears unknown.

## Hub node enrollment and remote connections

An operator issues a single-use invitation. The node verifies the Hub over HTTPS and stores a credential bound to its configuration and identity. Rotation preserves ownership. Revocation cuts off node access but leaves accepted work in place.

The Hub terminates TLS directly or trusts an explicitly configured, isolated ingress. Protect that upstream and the proxy as part of the Hub. See [connection and credential recovery](reference.md#hub).

## Data boundaries

| Stage | Who can see the data? |
| --- | --- |
| Prepare | Files and instructions stay local. Resolving a shared profile can contact the Hub. |
| Approve | The operator inspects the exact files, settings and destination. A [manifest](reference.md#approval-versions) binds the approved bytes. |
| Submit | The queue receives the snapshot even if notifications are disabled. |
| Notify | Mail or event recipients see routing metadata including batch and sometimes task IDs. Choose nonsensitive IDs. |
| Claim | The authenticated assignee retrieves materials with a live claim token. Reassignment shares the materials and updates again. Prior access cannot be recalled. |
| Report | The submitting operator can read progress, answers and execution evidence. Protect logs and exports as carefully as the inputs. |

## Protected Hub storage and retention

Standalone databases and sidecars contain plaintext, including task content and claim tokens. Protect them, private workspaces and backups with owner-only access. Keep SMTP secrets on the sending host and Worker credentials on the serving host.

The Hub encrypts content such as snapshots, changes, progress, results and webhook secrets. It uses keyed lookups for sensitive identifiers. Operational metadata remains visible, including node, batch, task and Worker IDs, states, revisions, times, delivery channels, counts and record sizes.

Trust the running Hub and anyone with both the database and master key. Encryption at rest cannot protect process memory, plaintext exports or old standalone copies. Keep the key and its backup separate from database backups. Losing either the key or the database prevents recovery.

An authentic backup can be stale. [Offline recovery](reference.md#backup-restore-and-standalone-migration) stages a separate database. Importing a stopped standalone v2 queue into an existing Hub leaves the plaintext source intact. Reconcile later work, deliveries and revocations before activating a single sender.

## Review authority

Snapshots are primary. Indexed tasks return only an artifact index to `bridge_get_task`; the parent reads bounded UTF-8 byte ranges with its private `claim_token` and relays only assigned content, never the token, to a subagent. `allowed_paths` limits payload keys. `committed_paths` identifies candidates for supplementary read-only GitHub checks under the [review access rules](reference.md#review-access). Neither field grants permissions. The bridge cannot enforce or audit independent Git, connector or filesystem access.

A profile selects requested settings. Instructions define the work within the approved scope. Neither repository text nor follow-ups can expand access.

## Task lifetime

1. Submission queues work before any notification. A failed notice leaves the task available.
2. A claim reserves a task until the lease expires. Progress renews the lease. Expired work can be claimed again.
3. An instruction changes the revision. Reassignment also revokes the current claim. A worker must review the latest revision before submitting.
4. A terminal answer releases capacity and remains immutable. The bridge checks reported evidence for consistency. Only independent runtime records can confirm the actual execution.
5. [Hub retention](reference.md#protected-hub-storage-and-retention) can expire terminal content. Replay protection survives expiry. Historical backups follow their own retention policy.

See [task states](reference.md#task-states-and-notification-channels) and [retries](reference.md#retries) for recovery decisions.
