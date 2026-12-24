# Staged least-privilege migration

Migrate an existing Hub in reviewed stages without creating a second queue, changing the canonical origin or protocol, re-enrolling nodes or losing accepted work. Keep one writer and one sender per queue. Use the commands and checks owned by [deploy](deploy.md), [operations](operations.md) and [recovery](recovery.md).

| Stage | Goal | New writes or notices allowed? |
| --- | --- | --- |
| 1. Baseline | Record the existing inventory, revocations and recovery map. | No new exposure. |
| 2. Prepare | Build isolated new access and service paths in parallel. | No production cutover. |
| 3. Cut over runtime | Put the stopped, reconciled Hub under the restricted identity. | Only after verification. |
| 4. Move each node | Switch each node to its restricted private path. | Existing queue only. |
| 5. Backup and restore drill | Prove scheduled backups, mirror pulls and isolated restore. | Synthetic isolated delivery only. |
| 6. CLI and stdio round trip | Prove approved work, offline completion and retrieval. | Synthetic batches only. |
| 7. Retire | Remove old routine access only on positive evidence. | No retirement without signoff. |

## Managed release adoption order

For an existing installation that will run unattended managed operation, adopt releases in this order and do not skip the order:

1. **Two approved lease-enforcing releases first.** Independently approve and verify two compatible releases with compatibility epoch `lease-v1` for each role: the minimal compatible baseline and a compatible successor or approved fallback. Follow [releases](releases.md) for the independent custodian approval, exact signed approval, verifier, install and host profile. A single build or two pointers to one build is not enough. Keep both approved artifacts available before changing a host.
2. **Hub first.** Perform [First managed installation](releases.md#first-managed-installation) for the lease-enforcing baseline on the Hub; do not run `bb-release-switch begin` on a Phase 1 host. Verify the active release, identity, queue and compatibility, and keep the compatible approved fallback. Enabling the lease-enforcing Hub does not require a new sign-in or enrollment; legacy node credentials stay usable until their first successful exchange. Step 8 of First managed installation ends the Hub's Phase 1 return window for both roles: once the lock is released or any capable Dispatcher traffic is admitted, never return to Phase 1; stay fenced and recover with the approved `lease-v1` fallback through the ordinary Operator procedure.
3. **Dispatchers second.** Perform [First managed installation](releases.md#first-managed-installation) for each Dispatcher with its verified operations kit; do not run `bb-release-switch begin` on a Phase 1 host. Complete that Dispatcher's first `remote maintain` before enabling its timers, reopening its routes or switching between releases. Confirm `remote credential-health` and the configured timer on the node. Keep one approved compatible fallback for each role.
4. **Managed renewal last.** Let each capable Dispatcher exchange its credential on its first live `remote maintain` or work preflight, or run `remote maintain` as operator. Confirm the node ID and owner stay the same, generation advances once, the finite expiry is present and the old credential is rejected. Enable and verify the daily Dispatcher timers and Hub guarded timer; then inventory remaining legacy nodes with `hub credential-health` and retire only after every node is managed or revoked.

Once the return window ends at step 8 or a managed exchange completes, a Phase 1 build is never an accepted fallback on either role, even if no local renewal state file exists. Managed admission requires the two independently approved `lease-v1` builds, and switch/rollback/reject refuse a Phase 1 predecessor. If no compatible approved fallback exists, defer rollout. Do not remove configuration keys, delete journal files or drop credentials to pass the gate. A Phase 1 Hub can still parse and serve an old config only before managed changes, and old clients can still send only while the Hub authenticates them; neither provides expiry enforcement or pending-renewal recovery.

## Rollback rules

| When | Action |
| --- | --- |
| Before any new writes or external effects | Stop and fence both sides, restore the protected original configuration and permissions, and start one original sender. Never re-enable compromised authority. |
| After new writes or notice effects | Never blindly restore an old snapshot. Preserve the latest state, reconcile accepted work, delivery outcomes, instructions, revocations, rotations and expiry first, then resume one sender on the operator-approved state. |

## 1. Baseline before changes

**Preconditions.** The operator approves the work window and has private access to the vault, independent administrator channel, backup and isolated restore tooling.

**Actions**
- Split administrative, node, transfer, service and recovery accounts.
- In the blank private checklist, record launchers and config paths; independently checked N (`hub.origin`), W (`oauth.resource_url`), protocol and Hub ID; node IDs and generations; per-node batch and task IDs, revisions, claims, outcomes and queued or uncertain notices; configured shared profile catalog and retention; ingress, socket and route inventory; live-key generation and escrow custodians or contacts, not key bytes; SSH host pins and fingerprints; current authorities; and the retained-copy-to-recovery map.
- Confirm a prior recoverable backup, test an isolated restore, identify every writer and supervisor, and drain or fence capture activity. Record independent revocations, including later changes.
- Until the CLI, Worker, Dispatcher sessions and installed skills run the same version, use only supplied snapshots for review work and do not start the cutover.
- Run later steps on isolated copies first; do not expose production publicly or notify real people during the drill.

**Verification.** Every checklist field has positive evidence; backup, restore and writer inventory agree. Unsupported versions, unknown inventory or missing escrow means stop with the original unchanged.

**Failure.** Hold without changing production. The original stays available only behind its approved controls.

**Rollback.** Nothing has changed yet, so no rollback is needed; repair the inventory or escrow gap first.

## 2. Prepare in parallel

**Preconditions.** Stage 1 evidence is complete and the reviewed build, identities, recipients and host prerequisites are approved.

**Actions**
- Root-install the reviewed pinned launcher, new service and config paths with the [hardened deployment profile](deploy.md#hardened-deployment-profile), the staged proxy, the same canonical origin, new bounded tunnel and transfer accounts, separate backup recipients, restore station and read-only export. Kit and unit copies come only from an independently verified release kit (see [releases](releases.md)), never from an arbitrary checkout.
- Prepare the managed bootstrap from [First managed installation](releases.md#first-managed-installation): approve and verify two compatible `lease-v1` releases, install both, create their render maps and receipts, stable links, rendered units, drop-ins, `host.json` and baseline `high-water` while keeping the Phase 1 installation unchanged under external fence.
- Use synthetic work against a disposable instance. Check that restricted identities cannot read administrator or each other's files and have no sudo, agent socket or write tokens. Ensure no two active senders share one queue.
- If needed, allow only the identified migration operator to use the legacy path before replacing it. Do not disable independent administrator rescue.

**Verification.** New units and config validate, restricted-identity deny checks pass, backup preflight and recipient checks pass, and the old path remains unchanged until cutover.

**Failure.** Disable the new inactive units and keys and restore previous routing and ownership without deleting backups or accepting new trust.

**Rollback.** Before new writes, revert only the prepared new assets; the original service and routing remain untouched.

## 3. Cut over runtime

**Preconditions.** Stage 2 checks pass; the maintenance lock is available; submitters are paused, work is drained, and old writers, restart supervisors and outbound senders are stopped or disabled.

**Actions**
- Preserve the protected original: matching database and sidecars, config, key and bind state, and compare the stage with the original. Never reset or initialize existing state.
- Activate the baseline Hub with [First managed installation](releases.md#first-managed-installation): external fences closed, stable launcher and helper links, rendered units and drop-ins, `host.json`, `high-water` set to the baseline ID, role check, then reopen. Keep the original Phase 1 installation under fence only as a fallback inside the return window; step 8 ends that window.
- Put one Hub under `bb-hub` with the correct files and live key. Start one sender only after reconciliation.
- Keep N and W pinned independently: node Host, node identity and destination, and restore `--expected-origin` use N; OAuth audience, discovery, front certificate and public ingress use W. Do not rewrite either authority. Keep one loopback backend and use the [deploy verification](deploy.md#what-to-verify).

**Verification.** Confirm verified discovery and the unauthenticated `401` challenge, a valid Worker bearer claim and report, guarded Origin and Host, public node routes denied with zero upstream deliveries, the permitted private node path, service ownership and readiness through a restart. Start and restart checks are in the [hardened deployment verification](deploy.md#what-to-verify), not the generic foreground-start alternative.

**Failure.** Stop the new writer and fence both routes. Record the failing check before any further action.

**Rollback.** Inside the Phase 1 return window before step 8, stop and fence the baseline and return the kept Phase 1 installation and its recorded files. Once step 8 starts or a managed exchange has completed, a Phase 1 build is never an accepted fallback: stay fenced and recover with the approved `lease-v1` release through the ordinary Operator procedure and preserve latest state. Before new writes or external effects, restore the old protected config and permissions and start one original sender, never re-enabling compromised authority. After writes or notices, preserve latest state and reconcile accepted work, delivery outcomes and revocations before one sender resumes.

## 4. Move each node

**Preconditions.** Stage 3 is verified; each node has an approved private path and its original credential and config path are recorded.

**Actions**
- Provision a fresh dedicated tunnel before switching local name resolution. Use the [node tunnel procedure](operations.md#node-tunnels), preserving the SSH endpoint, host pin, node credential path, TLS verification and original IDs.
- Follow the shared-name or IP-origin layout in [pin both authorities](deploy.md#pin-both-authorities): shared name uses a local-only resolver override for N; an IP node has no resolver override; a distinct DNS N overrides only N.
- Keep the original credential and config path; do not fresh-enroll during an outage. Verify two nodes, including two nodes reusing the same local batch ID, and old known-bad destinations with synthetic data.

**Verification.** The host pin was obtained over an independent channel; certificate name, chain and private address verify; `remote status` reports `server_confirmed: true` with the original Hub and node IDs; each node sees only its own work. A changed host or TLS identity is rejected before work is sent.

**Failure.** Stop attempts and keep the work and manifest. If safe and explicitly approved, undo only the local resolver override and restore a verified private previous route. Never expose node endpoints as the rollback, bypass TLS or change who receives work.

**Rollback.** Before new writes, restore the previous private route and leave accepted work with its owner. After new writes, follow the post-write reconciliation rule and [node revocation](operations.md#revoke-a-node) when an identity must be stopped.

## 5. Backup, mirror and stale-restore drill

**Preconditions.** Stages 3 and 4 pass; recipients, escrow, mirror stores, export jails and restore station are provisioned per [encrypted environment backups](recovery.md#encrypted-environment-backups).

**Actions**
- Observe a timer-triggered Hub offline backup and Dispatcher capture, confirm the Hub resumes, perform a real mirror pull, and preserve the last verified copies across a failed fetch. Map both current synthetic generations and digests to independent receipts.
- Revoke disposable node A after the snapshot and record that revocation independently, including SSH keys, outstanding invitations, rotations and post-snapshot events.
- On an isolated recovery principal, block inbound, outbound and external effects before first open. Unpack with the matching role identity using [unpack and restore](recovery.md#unpack-and-restore), restore exact authorized config bytes and any configured shared profile catalog, provide the separate matching live store key as a `0600` file under the restoring UID, and repoint only key, database and listener paths while preserving config binding fields. Check the saved raw config digest privately and confirm no alias to production data. Restoring a Dispatcher settings backup restores only settings, pins and public CA; it cannot restore the items listed under [backup exclusions](recovery.md#backup-exclusions).
- Apply the [recovery restore checks](recovery.md#restore): run `--check-only` with the recorded Hub ID and origin first; it authenticates and inspects a temporary copy without applying revocations or retention and creates no stage or receipt. Then stage into a new sibling path with one `--revoke-node` option per recorded node from the ledger and approved retention options; only that approved non-check run creates the staged database and receipt. For a snapshot whose surviving credentials, invitations or generations may be stale, continue with [stale Hub backup restore](recovery.md#stale-hub-backup-restore). Reading a stopped database can leave empty `-wal`/`-shm` files owned by the Hub user.
- Inspect `maintenance.json`, node states and generations, receipt inventory, stale invitations and rotations, retention, pending or uncertain deliveries, post-snapshot submissions and externally observed deliveries. Rebuild SSH authorization files from the current ledger, not old archives.
- Start one isolated sender on the disposable stage only for synthetic delivery. Verify A is denied, B is unaffected, B's accepted result is retrievable and A's accepted work is retained.
- Restore the Dispatcher settings, pins and public CA at their verified paths using [recovery](recovery.md#unpack-and-restore). Check the original config path and destination, provision a fresh dedicated SSH key, reconfirm the pinned host independently, issue a same-node rotation only after verifying the node is active, and complete the explicit restore ceremony for stale Hub state. Revalidate profiles and transport secrets before activation.

**Verification.** Hub capture, resume, pull and restore commands report success within their documented exit codes; failed fetch leaves the prior verified copy; staged revocation removes A while preserving B. Any wrong role, key, identity, origin, alias, member set or unsupported input fails closed.

**Failure.** Leave active systems and last verified copies unchanged. Quarantine only the failed staging area, hold all legacy recovery paths and do not activate or retire anything.

**Rollback.** Before new writes or notices, discard only the isolated staging output and keep the active Hub and last verified copies. After any synthetic or real external effect, reconcile before resuming a sender; never duplicate an uncertain notice or restore revoked access.

### Stale revocation handling

| Situation | Required handling |
| --- | --- |
| Node A revoked after the snapshot | Stage with a `--revoke-node` option for every recorded node revoked after the snapshot and verify `revoked`; keep A's accepted work. |
| Pending invitation or rotation existed at the snapshot | Wait until the invitation has expired, or revoke the affected node. Never reuse the invitation. |
| Old credential appears valid on a restore | Treat it as stale; do not start a sender. Follow the [stale Hub backup restore](recovery.md#stale-hub-backup-restore) ceremony to replace every surviving credential. |
| Revocation history cannot be established precisely | Keep access fenced and escalate. Do not perform a blanket trust reset. |
| SSH key changed or was removed after the snapshot | Rebuild SSH authorization from the current ledger; never restore old authorized keys. |

## 6. CLI and real stdio round trip

**Preconditions.** Stages 3 to 5 pass; use explicit synthetic batch IDs and a synthetic repository with an inspectable, nonsensitive task.

**Actions**
- Run `prepare`, then `manifest` bound to the same Worker and destination, and approve the existing manifest SHA deliberately. On the first node submit the approved batch through the CLI; on the second node run the same submission with `--dry-run` and pass the entire returned `send_args` unchanged to a real stdio `bridge_batch_send` call. Never substitute a raw or unbound call.
- Save the queue acceptance receipt, task IDs, revisions, assigned Worker and notice state separately.
- Close and restart the MCP client and stop the tunnel or Dispatcher. Do not use `remote disconnect`, which removes the local credential. Restart the Hub under its service identity while nodes are offline.
- Through public Worker OAuth over HTTPS on W, claim the intended batches, fetch tasks, report progress and submit a uniquely recognizable terminal answer using the current revision and claim token. Report `unverified` when execution evidence is missing.
- Restore the private files and start the Dispatcher CLI and a fresh stdio process with no stdin prompts and no agent or human authentication. Retrieve the same task IDs and answers through CLI `status` and `bridge_batch_status`, with the same Worker and origin. In managed operation, the offline interval may cross the renewal window: the next live call or `remote maintain` exchanges the credential automatically, preserving the node ID, owner and accepted work. A stale intent recovers before work is sent; if it remains pending, keep the credential files and follow the installed Dispatcher guide's `references/remote.md` warning guidance when available.
- Replay the identical uncertain submission with the same approved payload and identity. Verify one queue task and no duplicate notice or delivery, not just an HTTP `200`. Repeat only with identical identity and approved bytes.
- Test a changed Worker, changed destination and changed approved bytes; each must queue nothing and leave the original work untouched.
- As a separate de-registration drill, `remote disconnect` removes only the local binding and auto-enrollment does not occur. After owner-approved rotation for the same node, reconnect using the original config identity and recover the same accepted record.

**Verification.** Both nodes retain the same local batch ID without seeing each other's work; Worker and CLI retrieve identical task IDs, answers, Worker and origin after restart; the replay adds no task or notice; negatives add nothing.

**Failure.** Stop and hold the test queues; do not switch queues, create replacement batches, re-enroll nodes or resend uncertain notices blindly.

**Rollback.** Before new writes or notices, discard synthetic work and restore the prior private state. After any external effect, reconcile accepted work and delivery outcomes before resuming the sender; never undo with a stale snapshot.

## Remaining exposure

The architecture and security guide owns the compromise impact table. Use that table for remaining exposure from compromise of each host, repository and archive copy; do not copy or replace it in private checklists, repositories or tickets. The migration reduces routine authority but does not claim end-to-end encryption.

## 7. Retirement gate

**Preconditions.** Stages 1 to 6 have positive evidence and restore and rollback receipts for every retained generation. Independent private operator signoff is available. Rehearse both rollback modes once before retiring any old grant: pre-write reversal and post-write reconciliation or HOLD.

**Actions.** At the planned cutover, deny the old routine key or forward, public node ingress and obsolete transfer identity, and terminate active transports. Confirm old credentials are denied after rotation or revocation, the replacement or unaffected node and Worker still operate, and no stale writer or sender remains. Keep escrow, old readers and mapped keys for all retained generations until verified rewrap or approved expiry; retiring stale routine authorization never destroys archival decryption material.

**Verification.** No old access path, routine credential, key or backup copy is retired until every gate check below has positive evidence. A skipped, missing or unexplained check is a failure and means HOLD. Manual operator signoff is required; no script deletes keys or grants completion. Record results privately, including what passed, failed and remains host-specific.

**Failure.** If a denial test fails, fence old and new conflicting access and correct it before declaring completion. Any failed, missing or skipped gate check keeps all old access and recovery material in place.

**Rollback.** Use the global rollback table: before new writes or notices restore the protected original with one sender; after writes or notices reconcile first or HOLD. Never retire the last verified copy or key material while a check is unresolved.

| Gate check | Positive evidence required | HOLD condition |
| --- | --- | --- |
| Baseline and inventory | All checklist entries and independent revocations recorded. | Unknown inventory, missing escrow or unsupported version. |
| Runtime cutover | Discovery, `401`, Worker round trip, Origin and Host, public deny and private node path verified through restart. | Any failed or skipped check. |
| Node paths | Both nodes server-confirmed with original IDs; bad destinations and identities rejected. | Any fallback, re-enrollment or identity change. |
| Backup and mirror | Observed scheduled capture, resume, real pull and last verified copy survived a failure. | Unobserved timer, failed pull or unverified copy. |
| Isolated restore and stale revocations | Matching live key, ID, origin and ledger applied; A denied, B works, accepted work retained; Dispatcher restored and round-tripped. | Wrong key or identity, resurrected credential, alias or unresolved access. |
| CLI and stdio | Same task IDs and answers after restart with no prompt or duplicate; negatives queued nothing. | Any duplicate, prompt, changed recipient or queued negative. |
| Rollback rehearsal | Both pre-write reversal and post-write reconciliation/HOLD recorded. | Missing or failed rehearsal. |
| Old access denial | Old routine key, forward, public node ingress and obsolete transfer identity denied; unaffected node and Worker operate. | Any denial failure or stale writer. |
| Retained recovery material | Every retained generation maps to working escrow, reader and restore evidence. | Missing or unverified recovery input. |
| Signoff | Independent private operator approval records every gate check and host-specific limits. | Missing signoff or any unexplained skip. |

## Private operator checklist

Copy this blank checklist to the access-controlled operator vault outside the checkout. Fill it only there. Never put a completed record in Git, pull requests, tickets, job output, skills, manifests or plaintext exports.

| Check | Evidence or result | Operator and time |
| --- | --- | --- |
| Accounts split; launchers, config paths, N, W, protocol and Hub ID recorded |  |  |
| Node IDs, generations, SSH pins and fingerprints recorded |  |  |
| Per-node batches, tasks, revisions, claims, outcomes and notices recorded |  |  |
| Catalog, retention, ingress, sockets, routes and listener inventory recorded |  |  |
| Live-key generation, escrow custodians and retained-copy recovery map recorded |  |  |
| Prior backup restored in isolation; writers and supervisors identified |  |  |
| Independent revocations recorded, including post-snapshot changes |  |  |
| New units, proxy, tunnel, transfer accounts and recipients staged |  |  |
| Restricted-identity deny checks and single-sender check passed |  |  |
| Legacy path limited to migration operator; administrator rescue retained |  |  |
| Runtime cutover verification and restart readiness passed |  |  |
| Both nodes moved, server-confirmed and isolated with shared local ID |  |  |
| Timer-triggered Hub backup, Dispatcher capture and Hub resume passed |  |  |
| Mirror pull, failed fetch and last verified copy persisted |  |  |
| Disposable A revoked after snapshot; ledger and independent receipts recorded |  |  |
| Isolated restore key, ID, origin, staging, stale revocations and sender check passed |  |  |
| Dispatcher restore, doctor, remote status and round trip passed |  |  |
| CLI and real stdio round trip, replay and negative cases passed |  |  |
| De-registration drill and same-node rotation preserved accepted work |  |  |
| Pre-write and post-write rollback rehearsals passed |  |  |
| Old routine key, forward, public node ingress and transfer identity denied |  |  |
| Unaffected node and Worker still operate; no stale writer or sender |  |  |
| Retained generations mapped to escrow, readers and working restore evidence |  |  |
| All retirement gate checks evidenced; no unexplained skip |  |  |
| Independent operator signoff: HOLD or PROCEED |  |  |
