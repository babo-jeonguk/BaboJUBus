# Architecture and security

<a name="who-handles-a-review"></a>

## Who handles a task?

| Mode | Where work goes | Who sends notices |
| --- | --- | --- |
| Standalone | The CLI or stdio Dispatcher and Worker share one private SQLite database. | The local Dispatcher |
| Remote | A Dispatcher node submits over HTTPS to a Hub. Only the Hub opens its database and serves the Worker endpoint. | The Hub |

Dot connects to the Worker through authenticated HTTPS in both modes. A remote node can disconnect after submission and retrieve results later. If the Hub is unavailable, the node cannot switch to a local queue automatically.

## Multiple Dispatcher nodes

The Hub authenticates a node separately from the Worker that claims tasks. Each node owns its submissions. Two nodes can use the same local batch ID without seeing or changing each other’s work. Reassigning a task changes the Worker and leaves ownership intact.

New work can omit the Worker. The [selection rule](reference.md#worker-selection) then applies to the registry of the queue that receives the work. A node asks its enrolled Hub for the only registered Worker. The Hub answers with that ID or reports that a choice is needed. The approved manifest records the ID, so later changes to the registry, a label or a default cannot move the work. A Dispatcher refuses an approved destination that arrives without its Worker instead of choosing one.

A node can also ask for the [list of Workers](reference.md#list-workers) to help its user choose. The Hub returns the ID, label and suspension of each Worker in its running configuration. Every enrolled node gets the same list. It leaves out contacts, sign-in subjects, credentials, work and Workers that only the operator's records still name. The default stays in each Dispatcher's own configuration, and the Hub neither stores nor sees it.

Use the local ID for Dispatcher calls. The Hub assigns a stable, unique batch reference for Worker claims, notifications and task IDs. Work owned by another node appears unknown.

Each owner can find its own answers by the Worker that submitted them and [set them aside](reference.md#results). Another owner's answers, marks and gaps in history stay hidden. Only the operator can read the [access history](reference.md#audit-a-workers-access) across owners.

## Hub node enrollment and remote connections

An operator issues a single-use, expiring invitation. The node verifies the Hub over HTTPS. It stores a credential bound to its configuration path, origin, Hub ID and node ID.

For managed operation each node has one valid credential at a time. It is controlled by a finite Hub-authored lease. While an exchange is permitted, the Dispatcher prepares a replacement candidate. The Hub replaces the old verifier and increments the node generation in one transaction. The old credential is invalid at expiry, revocation or a finished exchange. Ownership, node ID and accepted work stay the same.

An interrupted exchange keeps a durable local pending record. It recovers through the node's original Hub. It never creates a second node or moves work to another Hub. Legacy records without an expiry remain usable until their first successful capable exchange. An offline managed node that has expired needs operator recovery. A compromised node is revoked instead of rotated.

The Hub terminates TLS directly or trusts an explicitly configured, isolated ingress. The [hardened deployment profile](../skills/setup-babojubus-hub/references/deploy.md#hardened-deployment-profile) keeps one loopback backend, exposes only Worker and discovery routes publicly and keeps node routes on verified private HTTPS. Protect the upstream and the proxy as part of the Hub. See [connection and credential recovery](reference.md#hub).

## Authority boundaries

| Action | Who may do it |
| --- | --- |
| Approve exact release bytes, target, sequence and compatibility epoch | An independent offline custodian, separate from repository writers, CI and host service identities. |
| Verify, install and switch a release, or roll back to an explicitly approved compatible predecessor | A trusted host administrator using the root-owned verifier and switch procedure and receipt/high-water state. Repository writers and normal Dispatcher/Worker requests cannot authorize or replace these controls. |
| Issue an invitation, rotate a node manually or revoke a node | Hub operator with the Hub key and local operator access. |
| Suspend or resume a Worker | Hub operator with the Hub key and local operator access. No node, Worker or network route can do this. |
| Read when a Worker was given access | Hub operator with the Hub key and local operator access. Nodes, Workers and network routes cannot read it. |
| Set an answer aside or remove the mark | The node that owns the task, or the private standalone Dispatcher. Neither action verifies the answer or permits acting on it. |
| Approve restored or migrated Hub state and reopen access | Operator after independent identity, revocation, inventory and recovery checks; restoring a backup alone grants no authority. |
| Allow routine node credential exchange | Hub records the lease and accepts one conditional replacement; the enrolled Dispatcher may exchange its own credential while unexpired, legacy or due. No operator action is needed. |
| Submit or read work | An enrolled node with a current credential for its own owner; Worker OAuth or assigned Worker credentials separately gate claims and results. |
| Change public ingress, tunnel authorization or retained recovery material | Hub and network operator; never the Dispatcher node credential. |

Identity status such as `remote status` or a `whoami` response confirms the current request, not that the credential will keep working later. A managed credential can be refused at expiry, revocation or generation change; use [credential health and renewal](reference.md#credential-and-certificate-health) and the node's operator recovery path.

## Compromise impact

Treat a compromised host or root differently from a stolen constrained identity. The table records what each loss exposes and what authority remains outside it. A compromised developer host also exposes its own personal push credentials; administer the Hub and mirror from a separate principal or device, not another file in that user's home.

| Loss | Exposed or possible | Does not by itself confer |
| --- | --- | --- |
| Dispatcher OS or user | Local repositories and workspaces, credentials available to that user, approved or pending content, this node's queue and further sends; local compromise can change future approvals. | Other nodes' work, Hub shell, database or administration, mirror history or either recovery key. |
| Tunnel key or node credential | Tunnel key alone: the permitted network path, including the TLS endpoint. A copied current node credential while reachable: impersonation of that node, its permitted operations and results, and racing or performing routine renewal until expiry, revocation or exchange; there is no cryptographic distinction between two holders of one bearer. Revoke the node and tunnel promptly and inspect its generation with the operator. | Shell, filesystem, arbitrary server-side destinations, other owners or Worker OAuth. Expired, revoked or superseded credentials are denied. |
| Running Hub service or Hub OS | Service: submitted plaintext, database and live key, operational metadata, configured delivery secrets and live TLS material; it can modify queue or Hub-local operator state and fabricate results or snapshots. OS root additionally controls proxy, SSH server and runtime or export. | Unsubmitted Dispatcher files, forwarded agents, repository write or production deployment keys, or offline recovery keys. No end-to-end encryption claim; a Worker bearer is exposed to trusted TLS termination while used. |
| Public proxy | Worker bearer and content, discovery traffic; it can deny or alter Worker traffic and, when on the Hub host, reach the loopback listener. | Node credentials merely from legitimate Worker traffic, the Hub store key under the proxy UID or independent recovery material. The proxy, root and approved local users are in the trusted private perimeter. |
| Worker or connected account | Assigned snapshots and results, prior content already received and current Worker authority. [Suspending the Worker](reference.md#suspend-a-worker) ends that authority on the Hub. It cannot recall content already received. | Node or SSH authority or the local repository by virtue of BaboJUBus; independent connectors keep their own permissions. |
| Source SFTP account | Designated source ciphertext, timestamps, sizes, hashes or sequence; it may copy all retained export objects in that jail. | Live database, key or config, plaintext, writes, shell, the other environment or mirror deletion. |
| Mirror OS or archive copy | Mirror: both ciphertext streams, fetch keys and metadata; it can discard or replace local history and pretend to be current. One archive: that stream's ciphertext, size, timing and public integrity metadata; an old unwrapped Hub snapshot leaks structural metadata. | Recovery identities or plaintext from ciphertext alone, or the other environment's archive with the first identity. Independent offline media and receipts are needed against mirror destruction or malicious replacement. |
| Repository write or build artifact | Planting unsafe future code, workflows or guides within platform settings. It does not authorize activation on a host: managed hosts verify an independently approved signed manifest, exact render maps and host-bound receipts through root-controlled verifier, hold and switch controls. Dependency and Action pins still need review. | Automatic runtime update, approval key custody, host login, deployment secrets, root trust repair or archive access, unless the independent custodian or an authorized root administrator is also compromised. |
| Recovery operator or escrow | Hub age secret plus an archive opens wrapper, config and catalog, but still needs the matching live key for an authenticated Hub restore. Live key plus an unwrapped database exposes content. Dispatcher age secret plus an archive opens that configuration, not reusable routine credentials under the default inventory. | The other environment unless that custody is also lost. Separate holders and storage by generation and environment; total loss of required inputs makes recovery impossible. |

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

The Hub encrypts content such as snapshots, changes, progress, results and webhook secrets. It uses keyed lookups for sensitive identifiers. Operational metadata remains visible, including node, batch, task and Worker IDs, which Workers are suspended, when Workers were given access, set-aside marks, states, revisions, times, delivery channels, counts and record sizes.

Trust the running Hub and anyone with both the database and master key. Encryption at rest cannot protect process memory, plaintext exports or old standalone copies. Keep the key and its backup separate from database backups. Losing either the key or the database prevents recovery.

An authentic backup can be stale. [Offline recovery](reference.md#backup-restore-and-standalone-migration) stages a separate database. Importing a stopped standalone queue into an existing Hub leaves the plaintext source intact. Backups exclude the material listed under [backup exclusions](../skills/setup-babojubus-hub/references/recovery.md#backup-exclusions). Reconcile later work, deliveries, revocations, invitations and renewals before activating a single sender. [Stale Hub backup restore](../skills/setup-babojubus-hub/references/recovery.md#stale-hub-backup-restore) replaces surviving credentials through a fenced ceremony rather than trusting an old generation or snapshot.

<a name="review-authority"></a>

## Task scope and permissions

Snapshots are primary. Indexed tasks return only an artifact index to `bridge_get_task`; the parent reads bounded UTF-8 byte ranges with its private `claim_token` and relays only assigned content, never the token, to a subagent. `allowed_paths` limits payload keys. `committed_paths` identifies candidates for supplementary read-only GitHub checks under the [task access rules](reference.md#task-access). Neither field grants permissions. The bridge cannot enforce or audit independent Git, connector or filesystem access.

A returned answer is information, not permission. This includes commands inside it and holds for every outcome, whether or not the answer is set aside.

A profile selects requested settings. Instructions define the work within the approved scope. Neither repository text nor follow-ups can expand access.

## Task lifetime

1. Submission queues work before any notification. A failed notice leaves the task available.
2. A claim reserves a task until the lease expires. Progress renews the lease. Expired work can be claimed again.
3. An instruction changes the revision. Reassignment also revokes the current claim. A worker must review the latest revision before submitting.
4. A terminal answer releases capacity and remains immutable. The bridge checks reported evidence for consistency. Only independent runtime records can confirm the actual execution.
5. [Hub retention](reference.md#protected-hub-storage-and-retention) can expire terminal content. Replay protection survives expiry. Historical backups follow their own retention policy.

The queue looks for an earlier request with the same ID before it checks that the recipient is registered, in one transaction. A retried submission, reminder or change therefore creates no new notice and returns the same receipt ID with the current delivery state after the Worker is removed, until Hub retention expires the batch or request. A new submission, reminder or reassignment needs a registered Worker. Delivery of a notice that is still pending is a separate step. If its recipient is gone, the [outcome depends on the mode](reference.md#retries).

Only the running Hub sends the notices of its database, and it holds an exclusive lock from before it opens the database until its sends have ended. A send that is still open when the next Hub starts was therefore interrupted. That start [settles it](reference.md#retries) before anything is sent. Standalone Dispatchers have no such lock, so their interrupted notices stay open.

### Records for an incident

```mermaid
flowchart LR
  A[Worker claims] -->|same transaction| H[Access history]
  B[Subscription or suspension changes] -->|same transaction| H
  C[First accepted answer] --> R[Answer and submission time, never changed]
  O[Owner sets aside or clears] --> M[Separate mark]
  M -.describes.-> R
```

The queue records the submission time with the first accepted answer. Later retries do not change it. The owner's mark is stored beside the answer, so the answer and its evidence stay as submitted. The mark disappears when the answer expires.

A Hub also records each claim, subscription change and suspension in the transaction that makes it. The entry holds IDs and times only. It shows that access was given, not that content was read. The history is limited in age and size, and it can be missing after an upgrade, import or restore. Each lookup reports such gaps instead of presenting a partial list as complete. Standalone queues keep no access history.

The queue decides which of the owner's answers and gaps a results lookup reports. A remote node checks every page it receives against its own request.

A Hub administrator can change the database, so these records support an investigation but are not tamper-proof.

### Worker suspension

A Hub operator can [suspend a Worker](reference.md#suspend-a-worker). The hold takes effect when its database transaction commits. The same transaction revokes the Worker's claims and result replays, deletes its webhook subscriptions and pending verifications, and closes its open notices. Closed notices of expired work are removed unless a send has an unknown outcome. Every later Worker operation checks for the hold in its own transaction, even on a connection that authenticated earlier. A new submission or reassignment that names the Worker makes the same check and is refused before anything is stored.

A read, webhook check or send that was admitted before the commit can still finish. Suspension does not secure the Worker's account, stop its independent connectors or show that earlier answers are trustworthy. The owner keeps the tasks, their last progress and every accepted answer.

Resuming only lifts the hold. The Worker needs a new claim and a new subscription, and closed notices stay closed.

See [task states](reference.md#task-states-and-notification-channels) and [retries](reference.md#retries) for recovery decisions.
