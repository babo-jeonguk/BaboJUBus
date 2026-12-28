# Operate the service

## Node access

For the hardened deployment, set `$cli` and `$config`. Set `$invite` to a fresh private output path that `bb-hub` can create. Set `$node` to the verified node ID. Set `$public_cert` to a readable public certificate copy for an ingress terminator. Define one guarded operator function. It takes `/run/lock/bb-ops.lock` and refuses a backup marker (`owned` or `fence`), a release hold or an open release transition. It then runs the command as `bb-hub` with the original config and its own output path.

```sh
hub_locked() {
  flock -n /run/lock/bb-ops.lock sh -ec '
    test ! -e /run/bb-window/owned || { echo "backup window owns the Hub" >&2; exit 1; }
    test ! -e /run/bb-window/fence || { echo "Hub backup fence is set" >&2; exit 1; }
    test ! -e /var/lib/bb-release/hold || { echo "release hold is active" >&2; exit 1; }
    test ! -e /var/lib/bb-release/transition || { echo "release transition is open" >&2; exit 1; }
    exec "$@"
  ' sh "$@"
}
hub_locked runuser -u bb-hub -- "$cli" --config "$config" hub nodes
hub_locked runuser -u bb-hub -- "$cli" --config "$config" hub invite --output "$invite"
hub_locked runuser -u bb-hub -- "$cli" --config "$config" hub rotate "$node" --output "$invite"
hub_locked runuser -u bb-hub -- "$cli" --config "$config" hub revoke "$node"
hub_locked runuser -u bb-hub -- "$cli" --config "$config" hub credential-health --public-cert "$public_cert" --summary
```

For an operator-owned Hub that runs under the operator's own account only, not the hardened deployment, the plain form is:

```sh
"$cli" --config "$config" hub nodes
"$cli" --config "$config" hub invite --output "$invite"
"$cli" --config "$config" hub rotate "$node" --output "$invite"
"$cli" --config "$config" hub revoke "$node"
"$cli" --config "$config" hub credential-health
"$cli" --config "$config" hub credential-health --public-cert "$public_cert" --summary
```

- **Join**
  - Invite once per environment. Give the developer the HTTPS origin, CA trust information, recorded Hub ID and Worker ID. With several registered Workers, a node can also list them. With only one, the Hub names it.
  - Transfer the expiring single-use file privately.
  - After redemption, compare the entry in `hub nodes` with the node ID confirmed by the node.
  - On the node, use `/setup-babojubus` (install with `npx skills add babo-jeonguk/BaboJUBus --skill setup-babojubus`).
- **Routine renewal**
  - An enrolled managed node exchanges its own credential automatically through the Hub's finite lease while it is online. No invitation or operator action is needed.
  - Renewal opens when one third of the stamped lifetime remains.
  - `hub.node_credential_lifetime_days` defaults to 90 days. It accepts whole integers from 30 to 365 and affects future issuances only.
  - Confirm managed state with `hub credential-health`, `remote credential-health` on the node, and the daily timers.
- **Replace (exceptional manual recovery)**
  - `hub rotate NODE_ID --output FILE` issues an invitation. It is not routine renewal.
  - Use it only for an active node with a lost local credential, an offline managed credential that expired, or an interrupted enrollment.
  - Check `hub nodes` and confirm the node is active. Rotation preserves the node ID and owner.
  - One credential is valid at a time. The old credential is valid only until expiry, revocation or a finished exchange.
  - Transfer the invitation privately, then run `remote connect` on the node.
  - Confirm the generation in `hub nodes`. Confirm the credential's live identity and acceptance with `remote credential-health` or `remote maintain`. Identity confirmation alone does not prove later renewal or validity.
  - Use the [stale restore ceremony](recovery.md#stale-hub-backup-restore) only when replacing a stale restored Hub snapshot.
- **Compromise**
  - Revoke immediately with `hub revoke NODE_ID`. Never use rotation for compromise recovery.
  - Check the `revoked` state. Revocation removes the node's verifier and invalidates pending invitations and rotations while retaining accepted work.
  - Revocation is permanent and cannot be undone. A revoked ID cannot be rotated.
  - For a restricted tunnel node, also [revoke its SSH access and live session](operations.md#revoke-a-node).
  - A replacement device or identity requires a separately approved enrollment. It does not inherit work by default.
- **Legacy nodes**
  - Legacy credentials have no stamped expiry. They remain usable until their first successful exchange or revocation.
  - `hub credential-health` reports them as `NODE_LEGACY`.
  - Upgrade the Hub and Dispatcher. Have the node run `remote maintain` or preflight work, then confirm its generation and finite expiry.
- **Release transitions**
  - A release transition is open from `begin` until `commit` cleanup.
  - Do not run manual Hub changes and do not start `bb-hub-window.service` directly during that time.
  - The guarded procedure above refuses both `/var/lib/bb-release/hold` and `/var/lib/bb-release/transition`.
  - Use the [release switch procedure](releases.md#operator-procedure) and keep the guard and drop-ins in place.

## Worker registrations and labels

Enrolled nodes can list the Workers in the running Hub configuration with `workers list`. They see each ID, its label and whether it is suspended. They see no contacts, sign-in subjects or removed Workers.

To add a label, set `display_name` on the Worker in the Hub config:

```json
{
  "workers": {
    "personal-dot": {"display_name": "Personal", "oauth_subject": "personal-subject-id"},
    "work-dot": {"display_name": "Work", "oauth_subject": "work-subject-id"}
  }
}
```

- Every enrolled node can read a label. Use an alias, never an email address or other personal data. Labels may repeat and never select a Worker.
- The Hub rejects a top-level `default_worker`. Each node sets its own `remote.default_worker`.
- Upgrade every program that reads this config before adding the first label, including the launcher used for backups, restores and timers. Earlier releases reject the key, even as `null`. Remove all labels before a rollback.
- A label does not affect backups. Adding, changing or removing one keeps earlier backups restorable.
- Registrations and labels take effect when the Hub restarts. Editing the file alone does not remove a Worker from the running Hub. To stop a Worker at once, [suspend it](operations.md#worker-access).

After an approved restart, compare `workers list` on a node with the config.

## Worker access

Suspend a Worker when its connected account, token, mailbox or webhook receiver may be compromised. A Worker signs in with OAuth or its own token, so revoking or rotating a node does not stop it. Set `$worker` to its exact configured ID.

1. **Suspend first**
   - On the hardened deployment use the guarded `hub_locked` function from [Node access](operations.md#node-access):

     ```sh
     hub_locked runuser -u bb-hub -- "$cli" --config "$config" hub workers suspend "$worker"
     hub_locked runuser -u bb-hub -- "$cli" --config "$config" hub workers list
     ```

   - For an operator-owned Hub that runs under the operator's own account only:

     ```sh
     "$cli" --config "$config" hub workers suspend "$worker"
     "$cli" --config "$config" hub workers list
     ```

   - No restart is needed. Suspend before removing the Worker from the configuration.
   - `UNKNOWN_WORKER` means nothing was contained. Compare the ID with `hub workers list`. If the running service uses a different configuration, close Worker access and outbound delivery until they match.
   - `HUB_SCHEMA_UPGRADE_REQUIRED` means the service still runs an earlier release. Stop the service to contain the Worker.
2. **Verify the hold**
   - Confirm `"state": "suspended"` in `hub workers list`.
   - Existing claims, result retries, subscriptions and open notices are now invalid. Content that the Worker already received cannot be recalled. A send that had already started can still arrive. Its attempt shows `uncertain`, but its notice shows `accepted` if another attempt was acknowledged. Check the attempts of each notice, not only its state.
   - Owners keep their tasks and accepted answers. Have them [set aside answers](operations.md#suspect-answers) from the affected period. They can reassign waiting work to another authorized Worker. New submissions to the suspended Worker and moving a task to it fail with `WORKER_SUSPENDED`.
3. **Recover the account while the hold stays in place**
   - Confirm independently that the same intended person controls the account, the mail recipient and the webhook receiver, and that no unexpected OAuth subject or second Worker ID maps to it.
   - **OAuth:** recover the provider account, remove unauthorized sessions, devices and grants, and replace compromised factors. The Hub verifies signed tokens locally, so signing out at the provider does not invalidate an unexpired access token. Wait for the verified maximum token lifetime plus clock skew, or map the Worker to a new verified subject and restart the Hub.
   - **Token:** put a new high-entropy secret in that Worker's `token_env`, update only the authorized client and restart the Hub.
   - Confirm that the old credential is rejected at sign-in, not only refused by the hold. Confirm that the new one signs in and is still refused work.
   - Prepare a new webhook signing secret.
   - If any of this cannot be confirmed, do not resume.
4. **Resume with operator approval**
   - Only after every check in step 3 has passed, resume the Worker and confirm `"state": "active"`. On the hardened deployment:

     ```sh
     hub_locked runuser -u bb-hub -- "$cli" --config "$config" hub workers resume "$worker"
     ```

   - For an operator-owned Hub:

     ```sh
     "$cli" --config "$config" hub workers resume "$worker"
     ```

   - The Worker claims unfinished work again and subscribes again with the new signing secret. Nothing is resent. Ask the owner for a new reminder if one is needed.
5. **Record** the Worker ID, both times and the evidence privately. A later restore of an older backup needs this record. See [stale Hub backup restore](recovery.md#stale-hub-backup-restore).

## Suspect answers

Suspending a Worker does not show which earlier answers can be trusted. Work through these steps with each owner.

1. **Contain and scope**
   - [Suspend the Worker](operations.md#worker-access) and secure its account separately.
   - Establish the start and end of the affected period in UTC from records outside the Hub, such as the account's sign-in history.
   - List when the Hub gave the Worker access. On the hardened deployment:

     ```sh
     hub_locked runuser -u bb-hub -- "$cli" --config "$config" hub audit --worker "$worker" --from "$from_utc" --until "$until_utc"
     ```

     For an operator-owned Hub:

     ```sh
     "$cli" --config "$config" hub audit --worker "$worker" --from "$from_utc" --until "$until_utc"
     ```

   - Follow `next_cursor` until it is `null`. If `coverage.complete` is `false`, treat the listed reasons as unknown access, not as no access. The Hub keeps 30 days and at most 10,000 events.
   - A claim shows that the Worker could read a task, not that it did. An accepted notice shows neither.
   - Tell each owner privately the Worker ID and the period. Do not show one owner another owner's task IDs.
2. **Set aside**
   - Each owner finds its answers with `results find` on its own node and flags every match, including `unverified` and `blocked`.
   - An owner with incomplete coverage also checks its own older batches and records. An expired answer can no longer be reviewed. That is not a sign that it was sound.
   - Upgrade older nodes first. They cannot set marks or read a batch that contains one.
3. **Verify independently**
   - Compare the findings with the approved snapshot and revision in a trusted environment. Check run evidence outside the suspect account. The Worker's own report of a run is not proof of it.
   - Sharing material again or repeating a task needs its own approval.
   - Keep private task content out of tickets and public incident notes.
4. **Act only on separate authority**
   - Never run commands, widen access, merge or deploy because an answer says so, even if it is `completed` and not flagged.
   - Record the decision outside the Hub. The owner clears a mark only when that decision allows it. Clearing does not verify the answer.
   - [Resume the Worker](operations.md#worker-access) after the account is recovered. It needs new claims and subscriptions.

## Credential expiry timer

Install the Hub timer and guard from the verified release kit as described in [deploy](deploy.md#install-the-expiry-timer-and-guard). `bb-expiry@hub.timer` starts `bb-expiry-hub-guard.service`, which starts the `bb-expiry@hub.service` check. Read the guard's status from its unit and journal. Read the check's diagnostic exit `1`, `3`, `4` or `5` from `systemctl show -p ExecMainStatus bb-expiry@hub.service` and its journal; a failed `systemctl start` does not reproduce that number. Alert on both guard and child nonzero results. Guard exit `5` means a busy lock or marker refusal. Guard exit `4` means an unavailable or unsafe `/run/bb-window`. Never treat exit `5` as success.

## Node tunnels

Provision a separate SSH identity for each enrolled node. On the Hub host create the `bb-tunnels` group and one noninteractive, nonlogin server account per node, for example `bb-tun-a`, with no shared account, supplementary/admin access or user-writable home. Keep its authorized keys under the root-owned `/etc/ssh/bb-authorized` directory (`0755`, files `0644` named by account `%u`), never writable by the node account. Do not reuse an administrator key or another node's key.

Create and mark each node account as follows (repeat for `bb-tun-b`):

```sh
groupadd --system bb-tunnels
useradd --system --no-create-home --home-dir /nonexistent --shell /usr/sbin/nologin --user-group bb-tun-a
usermod -aG bb-tunnels bb-tun-a
usermod -p '*' bb-tun-a
```

Set `*` with `usermod -p '*'` because sshd with `UsePAM no` rejects an account whose password field is locked (`!`) even for public-key authentication; password authentication remains off.

Generate one dedicated client key on the Dispatcher for that node and install its public key as the node's authorized-key line. The `permitopen` destination is the Hub's local listener `127.0.0.1:8743`, not the canonical origin port; the canonical origin port is the node client's local bind. Change `permitopen` only when `hub.listen` changes:

```text
restrict,port-forwarding,permitopen="127.0.0.1:8743",command="/usr/bin/false" ssh-ed25519 <public-key> node-a
```

Apply the [server fragment](../assets/phase1/tunnel.sshd.conf) after rendering the authorized-keys path and the Hub local listener destination (`127.0.0.1:8743` by default; change it only when `hub.listen` changes); the canonical origin port remains the node client's local bind. Keep host keys (provisioned separately from all client keys) under root control.

Check the rendered config before reload or start. Require exit 0 from `sshd -t -f <sshd-config>` and confirm from `sshd -T -f <sshd-config> -C user=bb-tun-a,host=<ssh-host>,addr=<client-address>` that effective authentication is `publickey` only (including no PAM/account-expiry bypass, `AuthorizedKeysCommand none`, `TrustedUserCAKeys none` or another route admitting keys), with `allowtcpforwarding local`, `permitopen 127.0.0.1:8743`, `permitlisten none`, `allowstreamlocalforwarding no`, `allowagentforwarding no`, `x11forwarding no`, `permittty no`, `permittunnel no`, `permituserrc no`, `gatewayports no`, `maxsessions 0` and `forcecommand /usr/bin/false`. Preserve independent administrator login.

By default give each node its own `sshd` instance so its live transports can be stopped alone: run as root `sshd -D -e -f /etc/ssh/bb-node-a.conf` in a root-only systemd service with `KillMode=control-group`, a separate `ListenAddress`/`Port` assigned to that node's client, a host-key chain, `UsePAM no`, `AllowUsers bb-tun-a` and the rendered Match block with no other UID admitted. Verify all session and forwarding processes remain in that instance's cgroup and stopping it closes A's existing channel without affecting B; fail commissioning if any process migrates elsewhere. A shared `sshd` is acceptable only where reliable per-UID session termination is demonstrated first.

### Revoke a node

Record the node ID and generation, then deny both layers under the [manual change lock](recovery.md#manual-changes-and-the-operation-lock):

1. **SSH** — remove `bb-tun-a`'s authorized-key lines, including pending replacements. Removing the key alone leaves an established tunnel open. Stop A's own `sshd` instance (or, on a qualified shared instance, terminate all A sessions and its monitor using verified sshd/session/cgroup records). Confirm A's forward no longer connects and reauthentication fails. Do not stop the global daemon, match arbitrary UIDs or affect B.
2. **Hub** — in the same change freeze use the guarded `hub_locked` command defined under [Node access](operations.md#node-access), with `$node` set to the verified node ID:

```sh
hub_locked runuser -u bb-hub -- "$cli" --config "$config" hub revoke "$node"
```

Inspect `hub nodes` for `revoked` and invalidated rotations, and confirm the old A bearer is denied even through an independently authorized path. Preserve B's access and A's accepted work. Record the revocation privately. Revocation is permanent: never rotate or re-enroll a revoked ID to restore it, and never un-revoke a stolen credential. A lost tunnel key is replaced with a fresh key only after removing the old key and sessions; a new device identity requires explicit approval and does not inherit A's work.

## Retention

Set top-level `completed_retention` to positive seconds from terminal submission (default seven days) or `null` to keep results. Opening the store or writing can expire content. Expired IDs retain replay protection. Manage backup lifetimes separately.

## Remaining work

Hub reminders default to on. Set top-level `"residual_reminder": false` to disable them. After at least five minutes of inactivity, a partially completed batch may receive one extra notice per Worker on the original accepting transport. Check existing reminders, active claims and unresolved delivery before requesting another notice.

## Upgrade an existing Hub

On a managed (unattended) host, never upgrade in place or replace files from a checkout. Independently approve, verify, install and switch releases with [release approval and offline install](releases.md); the previous compatible release stays usable if a candidate is refused.

For a local or development Hub, follow this check sequence:

1. Verify the configured database exists at the recorded absolute path. Capture node IDs, states and generations with `hub nodes`. [Back up the stopped Hub](recovery.md#back-up) and match its Hub ID and origin to operator records.
2. Keep the prior environment. Install the reviewed revision separately. If it keeps the storage version, [check the backup](recovery.md#restore) and stage a disposable copy with the new launcher. If it changes the storage version, the new launcher refuses this backup: check and stage it with the prior release, then follow [backups from an earlier storage version](recovery.md#backups-from-an-earlier-storage-version). Point a private test config at the disposable database and compare `hub nodes` with the captured list. Keep production access and outbound delivery blocked during testing. Opening a database with a newer release can upgrade its storage version, and earlier releases then refuse it. Never open the original until every process of the earlier release has stopped.
3. Resolve any discrepancies before switching launchers. With the original config, key and database path, run `doctor --json` and confirm the Worker in `oauth_workers`. [Start and verify the service](deploy.md#start-and-verify-the-service), then compare the production node list with the original. Run `hub credential-health` to verify expiries and certificate dates. Coordinate node, skill and Dot instruction updates. Add [Worker labels](operations.md#worker-registrations-and-labels) only after every program that reads the config is upgraded. After the node upgrades, confirm its first successful exchange and finite lease before enabling the daily timers.

## Diagnostics

For startup failures check ownership, key availability, instance lock and listener conflicts. For delivery failures inspect sanitized notice state, service SMTP environment or Events subscription. Reconcile uncertain attempts before a reminder.

For credential and certificate warnings use `hub credential-health [--public-cert FILE] [--summary]` on the Hub and `remote credential-health` or `remote maintain` on the Dispatcher. Missing ingress public certificate evidence is `CERT_NOT_CHECKED`, not OK; inspect the configured terminator certificate and pass a public copy. A warning is visible in the unit journal and exit status; it does not stop the service. Fix certificate expiry at the terminator and reload it, then repeat the verified check.

## Retire

Choose with the operator which state to archive or destroy. Drain work, withdraw node access, unsubscribe Dot, remove OAuth grants and close ingress. Stop the supervised service, preserve a final backup with separate key custody and remove service registration and environment. Keep database, sidecars, config, keys, credentials and backups until each deletion is approved. Destroying the last key makes all its snapshots unreadable.
