# Offline maintenance

Use local storage supporting atomic no-replace directory publication and directory sync (Linux with `renameat2`). Existing WAL files require Python 3.12+ and SQLite `SQLITE_DBCONFIG_NO_CKPT_ON_CLOSE`. Choose distinct absolute paths without aliases, fresh outputs under private directories and enough memory for a database copy. Reading a stopped Hub's database can leave empty `-wal` and `-shm` files owned by the Hub user; that is expected inspection residue and is not evidence of a current writer.

## Back up

Drain active claims. Stop writers, Workers and notification senders on every affected queue. Disable automatic restarts. Confirm they are stopped before passing `--stopped`. Keep the matching Hub key in separate custody. For a hardened Hub, run this as `bb-hub` under the operation lock and owned check described in [manual changes and the operation lock](recovery.md#manual-changes-and-the-operation-lock):

```sh
"$cli" --config "$config" hub backup --out "$snapshot" --config-out "$saved_config" --stopped
```

Keep the config outside the snapshot. Record the Hub ID, origin and redacted inventory. For a partial output preserve the protected config and retry with fresh paths. Verify the snapshot with the restore check.

### Backup exclusions

Backups do not contain:

- the Hub live key;
- TLS and service keys;
- release approvals, high-water marks, hold and transition state;
- on a Dispatcher, the node credential, renewal journal (pending intent and ready state), credential lock, tunnel key, agent or home;
- release and signer policy files, which are provisioned separately from independent custody and never restored from an archive.

A Dispatcher settings backup cannot restore the renewal journal or approvals.

For the separate age-encrypted Hub and Dispatcher archives, mirrors and isolated recovery, follow [encrypted environment backups](recovery.md#encrypted-environment-backups).

## Restore

Use the matching configuration and recovered key. Pin the independently recorded identity.

```sh
"$cli" --config "$config" hub restore --from "$snapshot" --stage "$stage" --expected-hub-id "$hub_id" --expected-origin "$origin" --check-only
```

Review claims, outstanding notices and retention due at first open. Reconcile later invitations, rotations, revocations and accepted changes against independent records. Apply known revocations with repeated `--revoke-node ID`. Suspend each Worker whose account or token was compromised or replaced after the snapshot with repeated `--suspend-worker ID`, even if it is active again today. Resolve stale invitations and credentials before reopening access. Compare access history and set-aside marks with independent records, because both end at the snapshot. A missing mark does not clear an answer. Use `--apply-retention` for approved staged expiry. For an older snapshot whose surviving node credentials, invitations or generations are stale, do not reopen directly: follow [stale Hub backup restore](recovery.md#stale-hub-backup-restore).

### Backups from an earlier storage version

Restore accepts only a backup with the current storage version. Before upgrading, take a backup with the release that wrote the database and verify it with that release. Keep that release available with the backup.

To recover such a backup later, work on an isolated host with network access and senders blocked:

1. Validate and stage the backup with the release that wrote it. Keep the original backup and its receipt unchanged.
2. Copy the staged database. Point an isolated config at the copy and open it once with the current release, for example with `hub nodes`. This upgrades the copy and applies due retention. It does not prove that the history is complete.
3. Take a new backup of the upgraded copy with the current release. Restore from that backup with the `--revoke-node` and `--suspend-worker` options you need.

If the earlier release is unavailable, stop. Never change a version marker or edit a manifest.

Always run step 3. Only a restore with the current release marks the history as restored.

A backup keeps its access history for as long as you keep the backup. The Hub's 30-day limit applies again to each new backup and restored stage.

## Stale Hub backup restore

Use this ceremony when restoring a Hub backup whose surviving node credentials,
generations, invitations or approvals may be stale. Generation is a counter, not proof of
a secret's identity. Never trust an archived credential or the absence of a deny entry as
clear authorization. Reuse the same node ID with a fresh credential. Never copy an old
bearer into the restored stage.

Set these private values from independently recorded operator evidence: `$isolated_config`,
`$recovered_hub`, `$stage`, `$hub_id`, `$origin` and each `$node_id`. `$isolated_config`
is an isolated Hub config whose `database` is `$stage/hub.sqlite3` and whose
`hub.key_file` is the matching recovered live key. Keep all stages and clients fenced
until the last step passes.

1. **Fence and inventory**

   - Fence old and staged Hubs, work, deliveries, client launches and established tunnels, including after reboot.
   - Prove the old Hub cannot return.
   - Take the operation lock and check the Phase 1 markers and release state as in [manual changes and the operation lock](recovery.md#manual-changes-and-the-operation-lock).
   - Freeze approvals.
   - Obtain independently the expected Hub ID and origin `N`, owner-to-node bindings in force, device and SSH identity, withdrawals and supersessions.
   - An archived credential or absence from a deny list proves no authorization.
   - Obtain the record of every Worker that was suspended, recovered or given new credentials after the backup. Without that record, keep the image offline.

2. **Check, then stage a fresh copy**

   - Validate without staging first.
   - Stage into a fresh sibling path with a `--revoke-node` option for every **present** node not positively authorized.
   - Add a `--suspend-worker` option for every Worker in that record, including one that was resumed since. The snapshot can still hold its old claims, result tokens, subscriptions and notices. An ID that is no longer configured is accepted.
   - Ask each owner which answers it set aside after the backup. The owners must flag them again before anyone uses them. Discard review requests prepared before the restore.
   - Keep already-revoked nodes revoked. Absent or later-revoked IDs remain independently denied and are not created.
   - Rebuild SSH admission only from current records.
   - Missing identities enrolled after the backup, or post-backup work, need independent reconciliation, never reassignment.

   ```sh
   babojubus --config "$isolated_config" hub restore --from "$recovered_hub/snapshot" --stage "$stage" --expected-hub-id "$hub_id" --expected-origin "$origin" --check-only
   babojubus --config "$isolated_config" hub restore --from "$recovered_hub/snapshot" --stage "$stage" --expected-hub-id "$hub_id" --expected-origin "$origin" --revoke-node NODE_ID --suspend-worker WORKER_ID
   ```

3. **Wait out all unused invitations**

   - With admissions shut and no invitations issued, run `hub credential-health` against the staged copy with the isolated config.
   - Read the authenticated `last_unused_invite_expires_at` from the full report. `--summary` omits it.
   - Wait until trustworthy UTC is at or after that instant, including untargeted enrollment invitations, then recheck.
   - If the wait is impossible, do not activate this image.

   ```sh
   babojubus --config "$isolated_config" hub credential-health
   ```

   Reading the stopped staged database can leave empty `-wal` and `-shm` files owned by the Hub user. Keep them under the staging owner. Do not skip this check because they exist.

4. **Replace every surviving node credential**

   - Redeeming a rotation needs the staged Hub. Before its first start, reconcile every entry of `inventory.uncertain_deliveries` in the stage's `maintenance.json` with the transport, including its `attempt_states`. That start settles what is `sending` without sending it again.
   - For every remaining independently approved node, including one whose generation already equals the snapshot, privately authenticate its current operator and device.
   - Issue one fresh same-ID rotation.
   - Redeem it on the isolated TLS path at canonical `N`.
   - Expose enrollment and credential verification only to the authorized recovery process. Never expose them to ordinary work, other nodes or the public Worker route `W`.
   - Issuance alone does not remove the restored bearer. A successful redemption replaces it in one transaction.
   - Confirm the expected Hub ID, node ID and owner. Confirm the credential's live `whoami`.
   - If the restored image was legacy, complete a capable exchange on the same restricted path and verify a finite lease before ordinary use.
   - Close the path when finished.
   - A lost reply leaves the image stale. Inspect it and rotate again if unconfirmed, or revoke. Keep an unreachable node fenced, or revoke or exclude it before reopening. Never reuse an invitation.

   ```sh
   babojubus --config "$isolated_config" hub rotate NODE_ID --output "$invitation"
   babojubus --config "$config" remote connect --restore-node NODE_ID --expect-hub-id HUB_ID
   ```

   Supply the one-time invitation on protected stdin, for example by redirecting a private invitation file. `< "$invitation"` may be appended to that command.

5. **Use the explicit restore option only in this ceremony**

   - Use `remote connect --restore-node NODE_ID --expect-hub-id HUB_ID` only after the operator independently confirms this stale restore, the node is active and the pairing is authorized. Never use it for ordinary connection or renewal.
   - The command replaces the old local credential and any pending renewal. It is allowed even when the replacement generation is equal to or lower than the local one.
   - Compare the expected Hub ID and node ID from step 1, plus the expected owner and device binding, with the replacement binding. Compare the replacement `whoami` with those independent values, not just the enrollment reply.
   - Success means the command reports connected and server-confirmed for the same node ID with the expected Hub ID, node ID and owner. Confirm the replacement credential is accepted and the old restored bearer is rejected. Keep clients gated until every node is confirmed.
   - If the command crashes, fails or leaves an unclear result, keep clients and routes closed and keep the credential files. Repeat the confirmed ceremony with a fresh invitation or revoke the node. Never silently delete intent files, pump counters or use ordinary `remote connect`.

6. **Verify, reconcile and reopen last**

   - Verify every current credential is freshly confirmed or revoked.
   - Verify all earlier invitations are expired, invalidated or consumed.
   - Verify withdrawn transport is still denied.
   - Compare `hub workers list` on the staged copy with the record from step 1. Resume a Worker only after its [account recovery](operations.md#worker-access) is confirmed. It then needs new claims and subscriptions.
   - Reconcile claims, notices and work independently.
   - Reopen one sender and the Hub last, then normal routes.
   - Under these gates, restored stale bearers never work on a reopened route and revoked or superseded bindings are not resurrected.
   - A compromised current identity or custodian, or an unfenced second Hub, invalidates this conclusion.

## Encrypted environment backups

The Hub, Dispatcher and mirror are separate machines. Install only the role's own policy, directories, units and timer on each host. On managed Hub and Dispatcher hosts, install the role's kit helper files only from an independently verified release kit (see [releases](releases.md)), never from a checkout. A mirror host has no release switch: set it up from a separately authenticated, reviewed copy that supplies its mirror inputs, as described under [Install on the mirror host](recovery.md#install-on-the-mirror-host). Routine capture and pull never receive a private age identity or recovery key; keep recovery identities offline in separate custody.

### Policy files and recipients

Root owns `/etc/bb/backup` and its root-owned `0640` group-readable policy files (`root:bb-hub`, `root:<dispatcher-group>` or `root:bb-mirror`); capture, service, mirror and node identities cannot write them. Both policies carry the same two distinct lowercase native age X25519 public recipients. Missing, malformed or equal recipients fail before capture. The role selects one recipient for `age -r`; no routine script accepts an identity, plugin, SSH recipient or extra age flag.

| Field | Hub | Dispatcher | Mirror | Rule |
| --- | --- | --- | --- | --- |
| `role` | required | required | required | Exact `hub`, `dispatcher` or `mirror` |
| `hub_recipient`, `dispatcher_recipient` | required | required | — | Distinct lowercase `age1...` public keys |
| `config_file` | required | required | — | Enrolled absolute config path |
| `expected_hub_id`, `expected_origin` | required | — | — | Independently recorded identity; origin is compared as an exact string |
| `shared_profiles_file` | conditional | — | — | Required when the Hub config sets it; exact absolute path |
| `known_hosts_file` | — | required | — | Public host pin file |
| `profiles_file`, `ca_file` | — | optional | — | Enrolled catalog and custom CA paths; `ca_file` must match the config |
| `max_bytes` | optional | optional | optional | Hard archive/pull bound; at most `4294967296` (default `4294967296`) |

Replace placeholders from the offline custodian and enrollment record:

```json
{
  "role": "hub",
  "hub_recipient": "<hub-age-recipient>",
  "dispatcher_recipient": "<dispatcher-age-recipient>",
  "config_file": "/etc/bb/hub/config.json",
  "expected_hub_id": "<hub-id>",
  "expected_origin": "https://hub.example.invalid",
  "shared_profiles_file": "/etc/bb/hub/shared-profiles.json"
}
```

```json
{
  "role": "dispatcher",
  "hub_recipient": "<hub-age-recipient>",
  "dispatcher_recipient": "<dispatcher-age-recipient>",
  "config_file": "/etc/bb/dispatcher/config.json",
  "known_hosts_file": "/etc/bb/dispatcher/ssh-known-hosts",
  "profiles_file": "/etc/bb/dispatcher/profiles.json",
  "ca_file": "/etc/bb/dispatcher/node-ca.pem"
}
```

```json
{
  "role": "mirror",
  "max_bytes": 4294967296
}
```

Capture validates the original config path and role with `doctor --json` as its owner. Provider credentials are not injected: on a credential-free capture only `SMTP_PASSWORD_MISSING` is allowed, and only when every SMTP sender has a valid password-variable mapping. Other doctor failures, wrong mode/owner/mode bits or missing artifacts block capture. Dispatcher capture reads only approved files and rejects credential files, private keys, symlinks and special files.

### Choose two recipients and escrow keys

On an offline recovery system generate unrelated Hub and Dispatcher age identities:

```sh
umask 077
age-keygen -o /secure/offline/hub-identity.txt
age-keygen -o /secure/offline/dispatcher-identity.txt
```

Copy only each printed public `age1...` key into the policies. Keep the private identities offline and separate from each other and from the Hub live store key escrow. One role cannot open the other role's archive; the mirror holds neither.

The Hub live store key (`hub.key_file`, 32 bytes, `0600` under the service identity) is a third secret. Keep its online copy and a separately protected offline escrow for every key generation. It never enters an archive, identity file or mirror. Hub restore needs the matching live key in addition to the age identity. The identity alone decrypts the wrapper, config, catalog and manifest but cannot authenticate or open encrypted records. A Dispatcher archive restores settings, pins, catalog and public CA only. It does not restore the items listed under [backup exclusions](recovery.md#backup-exclusions). Provision fresh tunnel and node credentials, same-node rotations and transport secrets separately. Restoring settings alone does not restore access or current authorization.

### Install on the Hub host

Set `kit` to the verified operations kit directory supplied for the role. Both fetch accounts use `usermod -p '*'` below: `useradd --system` leaves a locked `!` password that `sshd` with `UsePAM no` rejects even for key authentication, while `*` has no matchable password and allows public-key login. On a managed Hub host, create the stable launcher and helper links once with the commands under [Stable launchers and helpers](releases.md#stable-launchers-and-helpers) instead of installing copies of `archive.py` or `window`; those links follow `/opt/bb/current` across release switches. Only on a host without managed releases, install the local helper copies instead:

```sh
install -d -m 0755 -o root -g root /usr/local/libexec/bb
install -m 0755 -o root -g root "$kit/assets/phase1/archive.py" /usr/local/libexec/bb/archive.py
install -m 0755 -o root -g root "$kit/assets/phase1/window" /usr/local/libexec/bb/window
```

Install the Hub policy, units and only the Hub timer from the verified kit:

```sh
groupadd --system bb-read-hub
useradd --system --no-create-home --shell /usr/sbin/nologin bb-fetch-hub
usermod -p '*' bb-fetch-hub
usermod -a -G bb-read-hub bb-fetch-hub
install -d -m 0755 -o root -g root /etc/ssh/bb-authorized
install -m 0644 -o root -g root /secure/keys/fetch-hub.pub /etc/ssh/bb-authorized/bb-fetch-hub
install -d -m 0755 -o root -g root /usr/local/libexec/bb /etc/bb/backup
install -m 0640 -o root -g bb-hub <rendered-hub-policy> /etc/bb/backup/hub.json
install -m 0644 -o root -g root <rendered-export-sshd-hub> /etc/ssh/bb-export-hub.conf
install -m 0644 -o root -g root "$kit/assets/phase1/hub-window.service" /etc/systemd/system/bb-hub-window.service
install -m 0644 -o root -g root "$kit/assets/phase1/hub-window.timer" /etc/systemd/system/bb-hub-window.timer
install -m 0644 -o root -g root "$kit/assets/phase1/capture@.service" /etc/systemd/system/bb-capture@.service
install -d -m 0755 -o root -g root /etc/systemd/system/bb-capture@hub-preflight.service.d
install -m 0644 -o root -g root "$kit/assets/phase1/capture@hub-preflight.conf" /etc/systemd/system/bb-capture@hub-preflight.service.d/override.conf
install -d -m 0755 -o root -g root /srv/bb-export/hub
install -d -m 0700 -o bb-hub -g bb-hub /srv/bb-stage/hub
install -d -m 2750 -o bb-hub -g bb-read-hub /srv/bb-export/hub/published /srv/bb-export/hub/published/objects
```

Only `bb-fetch-hub` is a member of `bb-read-hub`; the Hub capture unit receives the group through `SupplementaryGroups=bb-read-hub`. Tunnel, node and mirror identities are not members. Keep `/etc/bb/hub` owned `bb-hub:bb-hub` `0700` with `config.json`, `store.key` and any configured `shared-profiles.json` regular `0600`; keep `/var/lib/bb-hub` `0700` with state files `0600`. Render `assets/phase1/export.sshd.conf` for `bb-fetch-hub` and `/srv/bb-export/hub`, include it in the dedicated export listener and verify `sshd -t` plus effective `sshd -T` policy before reload; authorized keys are root-owned and not writable by the fetch account. The preflight drop-in removes all writable paths. Create `/etc/bb/backup/window-enabled` only after checks pass:

```sh
install -m 0600 -o root -g root /dev/null /etc/bb/backup/window-enabled
systemctl daemon-reload
systemctl enable --now bb-hub-window.timer
systemctl start bb-hub-window.service
```

The window runs preflight first, then stops the Hub, runs capture, restores only the previously active Hub and waits for real `hub status` readiness. The first successful capture writes sequence `00000000000000000001` and `/srv/bb-stage/hub/initialized`. Do not reset a missing or corrupt initialized head; keep old objects for approved retention.

The window defers while a claim is live, a notice is `pending` or `sending`, or a delivery attempt is `sending`. It checks this before it stops the Hub, and then exits 3 without stopping it. Capture checks the backup again. If one of these conditions arose in between, the capture unit logs `result=deferred`. The window then exits 4 once the Hub is ready again, or 6 if it is not. Either way the last published backup stays current.

A notice does not defer the window once it and all its attempts are closed, even if one of them is `uncertain`, because nothing sends it again. Exit 0 therefore means a good backup and a ready Hub, not that every message was delivered. The backup keeps such an entry as stored, so the same one can appear under `uncertain_deliveries` in every later report. Before the first Hub start on a restored copy, [review these entries](recovery.md#verify-and-activate-either-stage).

### Install on the Dispatcher host

Install the Dispatcher policy, capture unit, timer and rendered drop-in from the verified kit. On a managed Dispatcher host, create the stable launcher and `/usr/local/libexec/bb/archive.py` links with the commands under [Stable launchers and helpers](releases.md#stable-launchers-and-helpers) instead of installing a copy. Only on a host without managed releases, install the local helper copy instead:

```sh
install -d -m 0755 -o root -g root /usr/local/libexec/bb
install -m 0755 -o root -g root "$kit/assets/phase1/archive.py" /usr/local/libexec/bb/archive.py
```

```sh
groupadd --system bb-read-dispatcher
useradd --system --no-create-home --shell /usr/sbin/nologin bb-fetch-dispatcher
usermod -p '*' bb-fetch-dispatcher
usermod -a -G bb-read-dispatcher bb-fetch-dispatcher
install -d -m 0755 -o root -g root /etc/ssh/bb-authorized
install -m 0644 -o root -g root /secure/keys/fetch-dispatcher.pub /etc/ssh/bb-authorized/bb-fetch-dispatcher
install -d -m 0755 -o root -g root /usr/local/libexec/bb /etc/bb/backup
install -m 0640 -o root -g <dispatcher-group> <rendered-dispatcher-policy> /etc/bb/backup/dispatcher.json
install -m 0644 -o root -g root <rendered-export-sshd-dispatcher> /etc/ssh/bb-export-dispatcher.conf
install -m 0644 -o root -g root "$kit/assets/phase1/capture@.service" /etc/systemd/system/bb-capture@.service
install -m 0644 -o root -g root "$kit/assets/phase1/dispatcher-capture.timer" /etc/systemd/system/bb-capture@dispatcher.timer
install -d -m 0755 -o root -g root /etc/systemd/system/bb-capture@dispatcher.service.d
install -m 0644 -o root -g root <rendered-dispatcher-dropin> /etc/systemd/system/bb-capture@dispatcher.service.d/override.conf
install -d -m 0755 -o root -g root /srv/bb-export/dispatcher
install -d -m 0700 -o <dispatcher-user> -g <dispatcher-group> /srv/bb-stage/dispatcher
install -d -m 2750 -o <dispatcher-user> -g bb-read-dispatcher /srv/bb-export/dispatcher/published /srv/bb-export/dispatcher/published/objects
```

Only `bb-fetch-dispatcher` is a member of `bb-read-dispatcher`; the Dispatcher capture drop-in sets `SupplementaryGroups=bb-read-dispatcher`. Tunnel, node and mirror identities are not members. For the example paths under `/etc/bb/dispatcher`, keep the directory `<dispatcher-user>:<dispatcher-group>` `0700`, `config.json` owned `<dispatcher-user>` `0600`, and `ssh-known-hosts`, optional `profiles.json` and `node-ca.pem` owned by `<dispatcher-user>` or root with no group/world write (`0644` or `0600`); the drop-in binds only these approved files read-only at their original absolute names. Render `/etc/ssh/bb-export-dispatcher.conf` from `assets/phase1/export.sshd.conf` for `bb-fetch-dispatcher`, jail `/srv/bb-export/dispatcher` and the Dispatcher user, then include it in the dedicated export listener and verify `sshd -t` and effective `sshd -T`. Render `capture@dispatcher.conf` with the enrolled user/group, uid/gid and approved absolute input paths. It replaces the read group with `bb-read-dispatcher`; `ProtectHome=tmpfs` plus the private `TemporaryFileSystem` parent and read-only binds expose only the approved inputs. Never bind the credential, agent socket or whole home. Enable and initialize:

```sh
systemctl daemon-reload
systemctl enable --now bb-capture@dispatcher.timer
systemctl start bb-capture@dispatcher.service
```

The first successful run writes sequence `00000000000000000001` and `/srv/bb-stage/dispatcher/initialized`.

#### Change captured Dispatcher files

Before changing any approved input (config, SSH host pins, profiles or public CA) or its path in the policy or drop-in, stop the timer and any running capture. A running capture keeps reading the file bound into its mount, so replacing the path while it runs could publish the old settings as the newest generation. A stopped capture leaves the previous generation current unless it had already completed publication of a complete new generation. Run `systemctl daemon-reload` before the capture if a policy or drop-in path changed.

```sh
systemctl stop bb-capture@dispatcher.timer bb-capture@dispatcher.service
# change the files, keeping the owner and mode above
# if a policy or drop-in path changed:
systemctl daemon-reload
systemctl start bb-capture@dispatcher.service
```

Confirm that the capture succeeded and that the sequence in `/srv/bb-export/dispatcher/published/current` increased. If it failed, leave the timer stopped until the cause is fixed. Then start the timer once:

```sh
systemctl start bb-capture@dispatcher.timer
```

### Install on the mirror host

Neither role release kit contains `mirror.ssh_config`, `mirror@.service` or `mirror@.timer`. Set up a mirror from a separately authenticated, reviewed copy that supplies those mirror inputs and `archive.py`; do not take mirror units or configuration from a release kit or checkout. Render `mirror.ssh_config` by replacing only the source hostnames and ports. Pin each source host key from an independent channel, writing `bb-export-hub <pinned-host-key>` to `hub.known_hosts` and `bb-export-dispatcher <pinned-host-key>` to `dispatcher.known_hosts`. Put only each mirror public key in the matching source's root-owned authorized-key file. A mirror host has no release switch and keeps its own copy `/usr/local/libexec/bb/archive.py` from that reviewed copy. Install the mirror policy, helper script, units and both mirror timers. Initialize each role store explicitly with its empty-state marker; pull never treats an uninitialized head as empty.

Set `mirror_inputs` to the root-only directory containing the separately authenticated, reviewed mirror copy:

```sh
groupadd --system bb-mirror
useradd --system --no-create-home --shell /usr/sbin/nologin -g bb-mirror bb-mirror
install -d -m 0750 -o root -g bb-mirror /etc/bb/mirror
install -m 0600 -o bb-mirror -g bb-mirror /secure/keys/mirror-hub.key /etc/bb/mirror/hub.key
install -m 0600 -o bb-mirror -g bb-mirror /secure/keys/mirror-dispatcher.key /etc/bb/mirror/dispatcher.key
install -m 0644 -o root -g root <rendered-known-hosts-hub> /etc/bb/mirror/hub.known_hosts
install -m 0644 -o root -g root <rendered-known-hosts-dispatcher> /etc/bb/mirror/dispatcher.known_hosts
install -m 0644 -o root -g root <rendered-mirror-ssh-config> /etc/bb/mirror/ssh_config
install -d -m 0755 -o root -g root /usr/local/libexec/bb /etc/bb/backup
install -m 0640 -o root -g bb-mirror <rendered-mirror-policy> /etc/bb/backup/mirror.json
install -m 0755 -o root -g root "$mirror_inputs/archive.py" /usr/local/libexec/bb/archive.py
install -m 0644 -o root -g root "$mirror_inputs/mirror@.service" /etc/systemd/system/bb-mirror@.service
install -m 0644 -o root -g root "$mirror_inputs/mirror@.timer" /etc/systemd/system/bb-mirror@.timer
install -d -m 0700 -o bb-mirror -g bb-mirror /var/lib/bb-mirror /var/lib/bb-mirror/hub /var/lib/bb-mirror/hub/objects /var/lib/bb-mirror/hub/history /var/lib/bb-mirror/dispatcher /var/lib/bb-mirror/dispatcher/objects /var/lib/bb-mirror/dispatcher/history
printf 'v1\n' > /var/lib/bb-mirror/hub/empty
printf 'v1\n' > /var/lib/bb-mirror/dispatcher/empty
chown bb-mirror:bb-mirror /var/lib/bb-mirror/hub/empty /var/lib/bb-mirror/dispatcher/empty
chmod 0600 /var/lib/bb-mirror/hub/empty /var/lib/bb-mirror/dispatcher/empty
systemctl daemon-reload
systemctl enable --now bb-mirror@hub.timer bb-mirror@dispatcher.timer
```

### Manual changes and the operation lock

All sanctioned local mutators, including manual backup, revoke, upgrade and retirement, take the stable root lock and check window ownership, markers and release state while holding it:

```sh
flock -n /run/lock/bb-ops.lock sh -ec '
  test ! -e /run/bb-window/owned || { echo "backup window owns the Hub" >&2; exit 1; }
  test ! -e /run/bb-window/fence || { echo "Hub backup fence is set" >&2; exit 1; }
  test ! -e /var/lib/bb-release/hold || { echo "release hold is active" >&2; exit 1; }
  test ! -e /var/lib/bb-release/transition || { echo "release transition is open" >&2; exit 1; }
  exec "$@"
' sh <operator-command>
```

Keep the lock descriptor open for the whole command; do not remove the lock file between jobs. Do not start `bb-hub-window.service` directly while a release hold or transition exists; release transition checks apply to every manual change, backup, revoke and restore command.

### Unpack and restore

Run unpack only on an offline or isolated recovery principal with the exact role identity in private `0600` custody. `--out` must be new. Success publishes atomically. Exit 6 means the complete output is visible but its durability is unconfirmed: keep the destination, inspect it in isolation, and do not retry the same path. Other failures publish nothing.

```sh
python3 -I /usr/local/libexec/bb/archive.py unpack hub \
  --archive /secure/recovery/hub-object.age --identity /secure/offline/hub-identity.txt --out "$recovered_hub"
python3 -I /usr/local/libexec/bb/archive.py unpack dispatcher \
  --archive /secure/recovery/dispatcher-object.age --identity /secure/offline/dispatcher-identity.txt --out "$recovered_dispatcher"
```

Check independent recorded role, generation and digest first. Wrong role or identity, modified ciphertext and unexpected, duplicate, link or extension members fail closed. Hub members are `snapshot/hub.sqlite3`, `snapshot/manifest.json`, `hub-config.json` and `shared-profiles.json` only when configured. Dispatcher members are `node-config.json`, `ssh-known-hosts`, optional `profiles.json` and `node-ca.pem` only when configured. Public metadata, pins and certificates are validated as public data. Unpack checks `profiles.json` and `shared-profiles.json` only structurally; validate them with `doctor --profiles` on the recovery host before use.

For a Hub, compare `hub-config.json` with the saved digest privately and keep the exact semantic binding (mode, workers, SMTP mapping, OAuth, lease, retention, origin). Point only isolated database/key/listener paths at the disposable copy and provide the separate matching live store key as the isolated owner (`0600`). Confirm no alias to the live database, stage, snapshot or lock. Check-only creates no stage or config output:

```sh
babojubus --config "$isolated_config" hub restore --from "$recovered_hub/snapshot" --stage "$isolated_stage_check" --expected-hub-id "$hub_id" --expected-origin "$origin" --check-only
```

Then stage with known post-snapshot revocations from the independent ledger, using one `--revoke-node` option per recorded node into a fresh sibling path:

```sh
babojubus --config "$isolated_config" hub restore --from "$recovered_hub/snapshot" --stage "$isolated_stage" --expected-hub-id "$hub_id" --expected-origin "$origin" --revoke-node "$node_a"
```

Inspect `maintenance.json`, node states/generations and retained node access. Wrong live key, wrong Hub ID/origin, corrupt manifest or existing unknown output fails closed and leaves live and snapshot data unchanged. Reconcile notifications, accepted work, pending invitations and rotations after the snapshot before activation; never resurrect a revoked node, apply every recorded revocation and keep unresolved access fenced.

For a Dispatcher, restore only the validated config, pin and public CA at their verified paths, keep the original config path binding, provision a fresh dedicated SSH key and server rotation, then issue a same-node rotation with `hub rotate NODE_ID --output FILE` and complete it through the explicit operator restore ceremony when the restored Hub state is stale; ordinary `remote connect` is only for a fresh enrollment or explicit local replacement. Never expect a Dispatcher settings backup to restore the renewal journal, pending intent or approvals. Revalidate profiles and transport secrets, run `doctor` and `remote status`, and never start a service or sender during unpack or staging. A copied archive is not an impersonation kit.

#### What a ciphertext checksum proves

The descriptor SHA-256 and byte count detect corruption or transport mismatch only. They are not a signature, publisher proof or freshness attestation: anyone holding the public recipient can encrypt arbitrary content, and a compromised producer can replace ciphertext and descriptor. SSH authenticates the peer during transfer; the authenticated inner Hub manifest uses the separate live store key. Keep independent expected generation/digest records and offline restore evidence for retained copies.

## Migrate standalone v2

Prepare an existing Hub with active destination nodes. Follow [backup](recovery.md#back-up) for the Hub and preserve the stopped standalone config, plaintext database and sidecars together on encrypted storage. Map every source batch ID exactly once to an active node ID in a private JSON object. Check for collisions with that owner's existing batches.

```sh
"$cli" --config "$config" hub migrate-standalone --source-config "$source_config" --owners "$owners" --stage "$stage" --stopped --check-only
```

A standalone v3 queue already records submission times and set-aside marks, and migration keeps both. For terminal tasks without a recorded time supply `--completed-at FILE` mapping task IDs to trusted Unix timestamps. The default blocks missing times. With approval, `--missing-timestamp-policy expire` discards undated terminal content and keeps replay tombstones.

## Verify and activate either stage

1. Repeat the selected check with final options, then remove `--check-only` to create `hub.sqlite3` and `maintenance.json` in the isolated stage. Compare source inventories and receipt mappings with staged work, revisions, results and expiry.
2. Block outbound delivery and production access **before startup** on a disposable copy. Startup drains pending notices. Verify owner visibility and second-node isolation, Worker claims and routing with synthetic work and a recording transport. Check subscription scope, expiry and rotation.
3. Before the first Hub start on the staged database, reconcile every entry of `inventory.uncertain_deliveries` in its `maintenance.json` with the transport, including its `attempt_states`. That start settles what is `sending` without sending it again, so the disposable copy no longer shows which ones were `sending`. Account for all post-snapshot changes. Keep both sides stopped until discrepancies are resolved. Present evidence for activation approval.
4. Point the stopped Hub config at the verified staged database. Keep old services fenced, start one sender and verify identity, routing and outstanding work. Retain the protected originals.

For rollback, stop both sides. Before new production writes or external effects, restore the untouched original config and queue with one sender. Afterwards reconcile new work, credential changes, expiry and delivery history first.
