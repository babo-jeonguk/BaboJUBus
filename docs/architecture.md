# Architecture and security

<a name="who-handles-a-review"></a>

## Who handles a task?

| Mode | Where work goes | Who sends notices |
| --- | --- | --- |
| Standalone | The CLI or stdio Dispatcher and Worker share one private SQLite database. | The local Dispatcher |
| Remote | A Dispatcher node submits over HTTPS to a Hub. Only the Hub opens its database and serves the Worker endpoint. | The Hub |

Standalone mode:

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

Dot connects to the Worker through authenticated HTTPS in both modes. A remote node can disconnect after submission and retrieve results later. If the Hub is unavailable, the node cannot switch to a local queue automatically.

## Multiple Dispatcher nodes

The Hub authenticates a node separately from the Worker that claims tasks. Each node owns its submissions. Two nodes can use the same local batch ID without seeing or changing each other’s work. Reassigning a task changes the Worker and leaves ownership intact.

New work can omit the Worker. The [selection rule](reference.md#worker-selection) then applies to the registry of the queue that receives the work. The approved manifest records the ID, so later changes to the registry, a label or a default cannot move the work.

A node can also ask for the [list of Workers](reference.md#list-workers) to help its user choose. Every enrolled node gets the same list. It leaves out contacts, sign-in subjects, credentials and work.

Use the local ID for Dispatcher calls. The Hub assigns a stable, unique batch reference for Worker claims, notifications and task IDs. Work owned by another node appears unknown.

Each owner can find its own answers by the Worker that submitted them and [set them aside](reference.md#results). Another owner's answers, marks and gaps in history stay hidden. Only the operator can read the [access history](reference.md#audit-a-workers-access) across owners.

## Hub node enrollment and remote connections

An operator issues a single-use invitation. The node verifies the Hub over HTTPS and stores a credential bound to its configuration and identity. Rotation preserves ownership. Revocation cuts off node access but leaves accepted work in place.

Managed credentials expire and renew through the node's original Hub. An offline managed node that has expired needs operator recovery. A compromised node is revoked instead of rotated.

The Hub terminates TLS directly or trusts an explicitly configured, isolated ingress. The [hardened deployment profile](../skills/setup-babojubus-hub/references/deploy.md#hardened-deployment-profile) exposes only Worker and discovery routes publicly. Protect the upstream and the proxy as part of the Hub. See [connection and credential recovery](reference.md#hub).

## Authority boundaries

| Action | Who may do it |
| --- | --- |
| Approve a release | An independent offline custodian |
| Install, switch or roll back a release | A trusted host administrator |
| Issue an invitation, rotate a node manually or revoke a node | Hub operator with the Hub key and local operator access |
| Suspend or resume a Worker | Hub operator with the Hub key and local operator access |
| Read when a Worker was given access | Hub operator with the Hub key and local operator access |
| Approve restored or migrated Hub state and reopen access | Hub operator |
| Change public ingress, tunnel authorization or recovery material | Hub and network operator |
| Renew a node credential | The enrolled Dispatcher, for its own credential |
| Submit or read work | An enrolled node, for its own work |
| Claim work and submit results | The assigned Worker |
| Set an answer aside or remove the mark | The node that owns the task, or the standalone Dispatcher |

## Compromise impact

Administer the Hub and mirror from an account or device separate from the Dispatcher.

| Loss | Exposed or possible | Stays protected |
| --- | --- | --- |
| Dispatcher host or user | Local repositories, credentials available to that user, this node's work and future approvals | Other nodes' work, the Hub and recovery keys |
| Tunnel key | The permitted network path to the Hub | Shell, filesystem and other destinations |
| Node credential | Acting as that node until expiry, revocation or renewal | Other nodes' work and Worker sign-in |
| Hub service or host | Submitted content, the database and live key, delivery secrets and TLS material. It can fabricate results or snapshots. A compromised host also controls the proxy and SSH server. | Unsubmitted files, repository write access and offline recovery keys |
| Public proxy | Worker tokens and content. It can deny or alter Worker traffic. | The Hub store key and recovery keys |
| Worker or connected account | Assigned snapshots, results and content already received. [Suspending the Worker](reference.md#suspend-a-worker) ends further access. | Node and SSH access and the local repository |
| Backup transfer account | Encrypted backups and their metadata | Plaintext, keys, the live database and write access |
| Mirror host or archive copy | Encrypted backups and their metadata. A mirror can delete or replace its history. | Plaintext and recovery keys |
| Repository write access or build artifact | Unsafe future code, workflows or guides | Activation on managed hosts, approval keys and deployment secrets |
| Recovery key | With a copy of the archive, the backup it protects. Task content in a Hub backup also needs the matching live key. | The other environment, when its keys are held separately |

## Data boundaries

| Stage | Who can see the data? |
| --- | --- |
| Prepare | Files and instructions stay local. Resolving a shared profile can contact the Hub. |
| Approve | The operator inspects the exact files, settings and destination. A [manifest](reference.md#approval-versions) binds the approved bytes. |
| Submit | The queue receives the snapshot even if notifications are disabled. |
| Notify | Mail or event recipients see routing metadata including batch and sometimes task IDs. Choose nonsensitive IDs. Event webhooks go only to [allowed public addresses](reference.md#webhook-destinations). |
| Claim | The authenticated assignee retrieves materials with a live claim token. Reassignment shares the materials and updates again. Prior access cannot be recalled. |
| Report | The submitting operator can read progress, answers and execution evidence. Protect logs and exports as carefully as the inputs. |

## Protected Hub storage and retention

Standalone databases and sidecars contain plaintext, including task content and claim tokens. Protect them, private workspaces and backups with owner-only access. Keep SMTP secrets on the sending host and Worker credentials on the serving host.

The Hub encrypts content such as snapshots, changes, progress, results and webhook secrets. Operational metadata remains visible, including node, batch, task and Worker IDs, which Workers are suspended, when Workers were given access, set-aside marks, states, revisions, times, delivery channels, counts and record sizes.

Trust the running Hub and anyone with both the database and master key. Encryption at rest cannot protect process memory, plaintext exports or old standalone copies. Keep the key and its backup separate from database backups. Losing either the key or the database prevents recovery.

An authentic backup can be stale. [Offline recovery](reference.md#backup-restore-and-standalone-migration) stages a separate database. Importing a stopped standalone queue into an existing Hub leaves the plaintext source intact. Reconcile later work, deliveries, revocations, invitations and renewals before activating a single sender.

<a name="review-authority"></a>

## Task scope and permissions

Snapshots are primary. When a subagent does the work, the parent keeps the `claim_token` private and relays only assigned content. `allowed_paths` limits payload keys. `committed_paths` identifies candidates for supplementary read-only GitHub checks under the [task access rules](reference.md#task-access). Neither field grants permissions. The bridge cannot enforce or audit independent Git, connector or filesystem access.

A returned answer is information, not permission.

A profile selects requested settings. Instructions define the work within the approved scope. Neither repository text nor follow-ups can expand access.

## Task lifetime

1. Submission queues work before any notification. A failed notice leaves the task available.
2. A claim reserves a task until the lease expires. Progress renews the lease. Expired work can be claimed again.
3. An instruction changes the revision. Reassignment also revokes the current claim. A worker must review the latest revision before submitting.
4. A terminal answer releases capacity and remains immutable. The bridge checks reported evidence for consistency. Only independent runtime records can confirm the actual execution.
5. [Hub retention](reference.md#protected-hub-storage-and-retention) can expire terminal content. Replay protection survives expiry. Historical backups follow their own retention policy.

### Records for an incident

An accepted answer and its evidence stay as submitted. The owner's mark is stored separately and disappears when the answer expires.

A Hub also records each claim, subscription change and suspension with IDs and times only. An entry shows that access was given, not that content was read. The history is limited in age and size, and it can be missing after an upgrade, import or restore. Standalone queues keep no access history.

A Hub administrator can change the database, so these records support an investigation but are not tamper-proof.

### Worker suspension

A Hub operator can [suspend a Worker](reference.md#suspend-a-worker). This revokes its claims and subscriptions, closes its open notices and refuses new work for it.

A read, webhook check or send that was admitted before the suspension can still finish. Suspension does not secure the Worker's account, stop its independent connectors or show that earlier answers are trustworthy. The owner keeps the tasks, their last progress and every accepted answer.

Resuming only lifts the hold. The Worker needs a new claim and a new subscription, and closed notices stay closed.

See [task states](reference.md#task-states-and-notification-channels) and [retries](reference.md#retries) for recovery decisions.
