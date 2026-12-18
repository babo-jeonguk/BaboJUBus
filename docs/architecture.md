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


## Protected Hub storage and retention

Hub stores protect review content and credentials before they reach SQLite. Standalone v2 stores remain keyless and compatible. A pre-encryption plaintext Hub database (including zero-sentinel variants) is refused unchanged; there is no destructive reset, automatic migration, key regeneration or plaintext fallback. Hub schema version 3 adds sealed node, node-credential and node-invitation records. An existing encrypted v2 Hub store is authenticated with its key and evolved in one atomic schema step that preserves its Hub ID and data; standalone stores have no migration path.

### Encryption and keys

Hub records use AES-256-GCM from the maintained `cryptography` package. A separately supplied master key is derived with HKDF-SHA256 into independent record-encryption and keyed-fingerprint keys. Every envelope has a fresh random 192-bit nonce, a versioned prefix, and authenticated, canonical length-delimited AAD binding the format version, random per-store ID, table, immutable record identity and field purpose. Mutable lease and revision values are not part of AAD. A keyed MAC authenticates the Hub format record; each protected row is authenticated again before use and on open.

A webhook key rotation stores the previous secret and its overlap deadline together. The Hub refuses to reopen a database if only one of those fields is present.

The master key is stored separately from the database and its backups. Prefer an owner-only (`0600`) key file outside backup/database directories, or supply 32 raw bytes, hex, base64 or the output of a callable key source. Keys must not be copied into SQLite, logs, config exports or database backups. Missing or incorrect keys and altered ciphertext fail closed with fixed errors and no writes. Losing the key loses the encrypted content; there is no recovery path without a separately retained key copy. Losing the database cannot be repaired from the key alone.

### Plaintext inventory

The Hub database exposes only operational metadata and keyed lookups: owner/local batch IDs and opaque batch refs, task IDs and worker IDs, state/revision/order, timestamps/deadlines, channel/kind/attempt sequence, safe fixed notification messages, task/relationship keys, keyed URL/subscription/ticket/request lookups, authenticated format metadata and keyed tombstones. Operator-supplied IDs must remain non-sensitive. Task payloads (instructions, projects, paths, snapshots and attachments), changes, progress, results, claim-token verifiers, webhook URLs/secrets (including previous rotation keys) and verification tickets are sealed or keyed; raw bearer tokens, URLs and secrets never appear in SQL predicates or parameters. Lengths, counts and access patterns remain observable.

### Retention and backups

Completed, unverified and blocked tasks receive an immutable `terminal_at` on first completion; identical retries do not reset it. Hub retention defaults to seven days (`DEFAULT_COMPLETED_RETENTION = 604800` seconds). `None` (`DISABLED_COMPLETED_RETENTION`) disables cleanup; booleans, non-integers and non-positive values are rejected. Cleanup runs bounded (`prune_completed(now, limit)`): on open, opportunistically with Hub write operations, and through an explicit idle sweep (`store.prune_completed`) using the injected clock. Eligibility is rechecked inside the write transaction with `terminal_at <= now - completed_retention`, so expiry occurs at the exact boundary.

Expiry removes only eligible terminal task bodies, changes, claim verifiers and task-specific notices. Queued/claimed work, including expired leases that may return to the queue, is never deleted. In mixed batches survivors keep their owner mapping and batch-wide metadata; shared subscriptions are untouched. Before starting delivery, the Hub checks the target batch for expired work even when older work is waiting for cleanup. It suppresses pending notices for expired tasks and keeps batch-wide notices while any task remains unexpired. Expiry preserves receipts and attempts while a delivery is in progress. When delivery finishes, the Hub returns the receipt and removes those records in the same transaction if the associated task has expired. For a batch-wide notice, all tasks must have expired. If delivery never finishes, routing metadata can remain indefinitely to prevent a duplicate send. Review content still expires on schedule. Hub connections keep SQLite temporary tables in memory. Keyed tombstones (`batch`, `change`, `ring`, owner-scoped) make delayed retries return stable expired errors without re-enqueueing or re-notifying while foreign owners remain indistinguishable from unknown targets. Tombstones are not bounded; the database therefore retains compact expiry history. Deleting completed content from the live store does not alter historical database backups, which remain encrypted and may still contain that content; restoring one and opening it under its original retention clock can prune those records. Backups still require the separately held key. Stop all writers when copying SQLite files or use SQLite's consistent backup API, because an active journal/WAL may be required.

### Trust boundary

A running Hub process and anyone who obtains both the database and the master key are trusted with all stored content. Live protection does not cover process memory, authorized plaintext responses/exports, pre-existing plaintext backups, whole-store rollback/replay, metadata traffic analysis or forensic erasure of old storage media. Node authentication, HTTPS termination, remote transport, backup commands, migration and operator key provisioning are separate concerns.

## Multiple Dispatcher nodes

A Hub Dispatcher is bound once to one trusted node identity, separate from the assigned Worker. Callers submit and poll using node-local batch IDs; the queue maps each owner and local ID to a stable Hub-wide batch reference used for task IDs, notices and targeted Worker claims. Status, reminders, instructions and reassignment are authorized against that owner before any replay or change, so another node's work is indistinguishable from an unknown identifier. Retries and notification deduplication are owner-scoped across restarts. Reassignment changes the Worker but preserves node ownership. Node authentication, transport and standalone-to-Hub migration are separate concerns.

## Hub node enrollment and remote connections

Nodes are independent Dispatcher identities stored only in the Hub store. Each node has a server-generated immutable ID, a generation counter, an operator binding and a revocable state. Invitations are expiring and single-use. Raw invitation secrets and node credentials are never stored in SQLite, WAL, ordinary output or configuration; the Hub stores only keyed verifiers with separate purposes and sealed authenticated records. Issued and stored node credentials use the fixed `cred_` plus 43-character URL-safe ASCII grammar and are validated before use. High-entropy secrets appear only in explicit required owner-only invitation output files (raw invitation line for protected stdin redirection), one-time no-store enrollment responses and the node's protected local credential file.

Invitation issuance publishes its required protected output file inside the write transaction before commit, so publication failure rolls back without leaving an unusable invitation or pending rotation. Redemption authenticates the invitation and checks unused state and exact expiry in one write transaction with node creation or generation rotation, verifier installation and invitation consumption. Concurrent redemption has one winner. A failed write leaves no partial identity or consumed invitation. A lost response is not replayed; the operator inspects `hub nodes` and issues a replacement with `hub rotate NODE_ID`. Rotation changes the generation, replaces the bearer atomically and invalidates the old bearer while preserving node ownership and other nodes. Revocation denies subsequent requests, deletes the current verifier and invalidates pending recovery invitations across restarts. Neither operation deletes accepted tasks, notifications, results or ownership mappings.

The versioned node identity routes (`/hub/v1/nodes/enroll` and `/hub/v1/nodes/whoami`) are separate from Worker OAuth/bearer tools and have no public operator routes. Worker authentication remains Worker-only. Node authentication derives identity exclusively from the Hub store and never accepts caller-supplied owners, forwarded headers or loopback trust; loopback nodes use the same authenticated HTTPS route. `whoami` returns only the Hub ID, canonical origin, immutable node ID and protocol version, without reading the work queue. The #22 node-to-queue seam accepts only a verified node principal; remote work endpoints and a remote work dispatcher are deferred to #28.

Remote connection settings contain only the expected canonical HTTPS origin, an optional CA reference and a protected local credential reference. `remote connect` shows the destination and trust boundary before reading the invitation from hidden input or protected stdin redirection, verifies the TLS chain and hostname with system or explicit CA trust, rejects redirects and origin changes, and confirms the issued credential with authenticated `whoami` before saving anything. Local credentials are bound to the configuration path, origin, Hub ID and node ID in an owner-only private file, using the fixed `cred_` plus 43-character URL-safe ASCII grammar; protection failure is reported without persisting. One fixed owner-only lock file per verified physical credential directory (never unlinked) serializes connect and disconnect across binding preflight, enrollment and install. The first save uses no-clobber creation; replacement requires revalidating the existing bound credential and uses atomic replacement. Existing paths are validated before redemption or removal so unrelated regular files, the config itself and another config's credentials are never overwritten or deleted. Recovery guidance uses generic node discovery until authenticated `whoami` confirms the new identity; only a verified node ID is named when local persistence fails, and unvalidated or unconfirmed response text is never reflected. A failed response or local write reports incomplete enrollment and operator recovery instead of replaying the invitation. Status separately reports local settings and fresh server-confirmed identity. Disconnect removes only the local credential, keeps remote mode and Hub data, and reports failure. None of these commands opens a standalone queue or sends review content; unavailable remote Dispatcher work fails explicitly without local fallback.

### HTTPS deployment and credential recovery

Hub listeners support either direct TLS with a configured certificate chain and key or a provider-neutral HTTPS ingress in front of an explicitly trusted, isolated loopback or Unix-domain-socket plaintext upstream. Plaintext credential-bearing listeners are not exposed on non-loopback addresses. The canonical origin comes only from Hub configuration; requests using another Host are refused and forwarded headers never determine origin or identity. Hub startup acquires an exclusive POSIX `flock` on a stable owner-only lock file (never unlinked) before changing readiness markers; only one instance owns a Hub database, and marker cleanup is scoped to that lock instance and its token. The ready marker is published only after the listener starts, and a failed startup never removes another instance's marker. `hub status` checks that the lock is held, that the marker matches the lock instance and origin, and that the listener is reachable; it uses no PID probe, opens no store and does not claim external HTTPS verification. Protected key and operator commands fail closed when owner-only key protection cannot be verified (non-POSIX platforms). Logging disables access logs, avoids request headers/bodies/URLs and suppresses unexpected exception details.

Keep the separately stored Hub key, database and invitation output private. Use immediate `hub revoke` for a compromised node; use rotation for planned or suspected credential replacement. If an enrollment response is lost or local persistence fails, do not reuse the invitation: list nodes on the Hub, then rotate the affected node or revoke it and issue a new invitation. If a device is lost, revoke its node; disconnect alone only removes the local copy.

### Verification scope

Automated integration covers real CLI subprocesses against a temporary protected Hub over verified HTTPS with independent node configurations, including a co-located loopback node using the same authenticated route. It verifies restart identity persistence, expiry, concurrent and reused invitation rejection, rotation/revocation, Worker continuity for accepted work, TLS/redirect/identity/role failures, wrong-key refusal, no local fallback and marker absence from Hub storage and diagnostics. Live multi-host deployment, external DNS and third-party ingress products are not claimed as validated here.

## Review authority

Snapshots are primary. `allowed_paths` limits payload keys. `committed_paths` identifies candidates for supplementary read-only GitHub checks under the [review access rules](reference.md#review-access). Neither field grants permissions. The bridge cannot enforce or audit independent Git, connector or filesystem access.

A profile selects requested settings. Instructions define the work within the approved scope. Neither repository text nor follow-ups can expand access.

## Task lifetime

1. Submission queues work before any notification. A failed notice leaves the task available.
2. A claim reserves a task until the lease expires. Progress renews the lease. Expired work can be claimed again.
3. An instruction changes the revision. Reassignment also revokes the current claim. A worker must review the latest revision before submitting.
4. A terminal answer releases capacity and remains immutable. The bridge checks reported evidence for consistency. Only independent runtime records can confirm the actual execution.

See [task states](reference.md#task-states-and-notification-channels) and [retries](reference.md#retries) for recovery decisions.
