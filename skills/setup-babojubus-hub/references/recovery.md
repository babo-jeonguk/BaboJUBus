# Offline maintenance

Use local storage supporting atomic no-replace directory publication and directory sync (Linux with `renameat2`). Existing WAL files require Python 3.12+ and SQLite `SQLITE_DBCONFIG_NO_CKPT_ON_CLOSE`. Choose distinct absolute paths without aliases, fresh outputs under private directories and enough memory for a database copy.

## Back up

Drain active claims. Stop writers, Workers and notification senders on every affected queue. Disable automatic restarts. Confirm they are stopped before passing `--stopped`. Keep the matching Hub key in separate custody.

```sh
"$cli" --config "$config" hub backup --out "$snapshot" --config-out "$saved_config" --stopped
```

Keep the config outside the snapshot. Record the Hub ID, origin and redacted inventory. For a partial output preserve the protected config and retry with fresh paths. Verify the snapshot with the restore check.

For the separate age-encrypted Hub and Dispatcher archives, mirrors and isolated recovery, follow [encrypted environment backups](recovery.md#encrypted-environment-backups).

## Restore

Use the matching configuration and recovered key. Pin the independently recorded identity.

```sh
"$cli" --config "$config" hub restore --from "$snapshot" --stage "$stage" --expected-hub-id "$hub_id" --expected-origin "$origin" --check-only
```

Review claims, outstanding notices and retention due at first open. Reconcile later invitations, rotations, revocations and accepted changes against independent records. Apply known revocations with repeated `--revoke-node ID` and resolve stale invitations and credentials before reopening access. Use `--apply-retention` for approved staged expiry.

## Encrypted environment backups

This kit owns the age-encrypted backup archives for the Hub and Dispatcher environments and their read-only mirror transfer. Routine capture and pull processes never receive a private age identity or recovery key. Keep recovery identities off the Hub, Dispatcher and mirror, on offline media in separate custody.

### Policy files and recipients

Root owns `/etc/bb/backup` and the root-owned `0600` policy files. The capture, service, mirror and node identities must not be able to write them. Use two distinct native age X25519 public recipients, `hub_recipient` and `dispatcher_recipient`, recorded as one lowercase `age1...` token each; missing, malformed or equal recipients fail before any capture. The role selects the one recipient used for `age -r`; no routine script accepts an identity, plugin, SSH recipient or extra age flag. The Hub also records its expected ID/origin so a wrong backup or restore check stops publication.

Set the policy fields to the enrolled absolute paths. `shared_profiles_file` must be present when the Hub config configures it, and omitted otherwise. For the Dispatcher, `ca_file` must match a configured custom CA and `profiles_file` records the enrolled catalog path, including a nonstandard one; `known_hosts_file` is always required. Both policies carry the same validated recipient pair.

The policy examples below use placeholders; replace them from the offline custodian and enrollment record:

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

Capture validates the original config path and role with the installed CLI's `doctor --json` as its owner. Missing credentials are not injected to obtain exit zero: on a credential-free capture, only `SMTP_PASSWORD_MISSING` is permitted when every configured SMTP sender has a valid password-variable mapping. Any other doctor failure, wrong mode/owner/mode bits or missing artifact blocks capture. Config-derived optional paths must equal the policy paths. Dispatcher capture reads only the approved files and refuses credential files, private keys, symlinks and special files.

### Choose two recipients and escrow keys

On an offline recovery system generate two unrelated native age identities and store them in separate protected custody, for example:

```sh
umask 077
age-keygen -o /secure/offline/hub-identity.txt
age-keygen -o /secure/offline/dispatcher-identity.txt
```

Copy only each printed public `age1...` key into the root-owned policies. Keep the private identity files offline, separate from the Hub live store key escrow and from each other. A Dispatcher identity cannot open a Hub archive and vice versa, and a mirror holds neither.

The Hub live store key (`hub.key_file`, 32 bytes, owner-only `0600` under the service identity) is a third secret. Keep its online copy for the running service and a separately protected offline escrow for every key generation. It never enters an archive, age identity file or mirror. A Hub restore additionally requires the matching live key; the age identity alone decrypts the wrapper, configuration, catalog and snapshot manifest but cannot authenticate or open the encrypted records. For the Dispatcher, the archive restores settings, pins, catalog and public CA only; no node bearer, private tunnel key, agent or home is archived. Provision a fresh tunnel key, server rotation or replacement credential separately, and re-provide transport-specific secrets.

### First-time initialization and timers

From the installed `setup-babojubus-hub` skill directory set `kit="$PWD"`. Root creates the fixed export and scratch trees with the writer's restricted read group:

```sh
install -d -m 0755 -o root -g root /srv/bb-export/hub /srv/bb-export/dispatcher
install -d -m 0700 -o bb-hub -g bb-hub /srv/bb-stage/hub
install -d -m 0700 -o <dispatcher-user> -g <dispatcher-group> /srv/bb-stage/dispatcher
install -d -m 2750 -o bb-hub -g bb-read-hub /srv/bb-export/hub/published /srv/bb-export/hub/published/objects
install -d -m 2750 -o <dispatcher-user> -g bb-read-dispatcher /srv/bb-export/dispatcher/published /srv/bb-export/dispatcher/published/objects
```

Grant each capture writer membership in its own `bb-read-<role>` group (for example with a root-installed capture drop-in `SupplementaryGroups=bb-read-hub` or the dispatcher equivalent); never add mirror or tunnel identities to that group. The first successful Hub capture writes sequence `00000000000000000001` and creates the protected initialized marker `/srv/bb-stage/hub/initialized` outside the jail; the first Dispatcher capture does the same in `/srv/bb-stage/dispatcher/initialized`. Later captures increment the existing head. Do not delete or reset a corrupt or missing head after initialization: capture refuses to reinitialize it. Keep old objects for operator-approved retention.

Initialize each mirror store explicitly with its empty-state marker; pull does not treat an uninitialized missing head as empty:

```sh
install -d -m 0700 -o bb-mirror -g bb-mirror \
  /var/lib/bb-mirror/hub /var/lib/bb-mirror/hub/objects /var/lib/bb-mirror/hub/history \
  /var/lib/bb-mirror/dispatcher /var/lib/bb-mirror/dispatcher/objects /var/lib/bb-mirror/dispatcher/history
printf 'v1\n' > /var/lib/bb-mirror/hub/empty
printf 'v1\n' > /var/lib/bb-mirror/dispatcher/empty
chown bb-mirror:bb-mirror /var/lib/bb-mirror/hub/empty /var/lib/bb-mirror/dispatcher/empty
chmod 0600 /var/lib/bb-mirror/hub/empty /var/lib/bb-mirror/dispatcher/empty
```

Install the fixed units and helper scripts root-owned. The Dispatcher drop-in is rendered with the enrolled non-root user/group and only the approved inputs visible read-only at their original absolute names, with traversable ancestors and an effective-UID-owned `0700` immediate parent; never bind the credential, agent socket or whole home. The preflight drop-in removes all writable paths. Chroot and Match directives from `export.sshd.conf` require the root provisioning lane; do not copy them into an unprivileged test.

```sh
install -d -m 0755 -o root -g root /usr/local/libexec/bb /etc/bb/backup
install -m 0755 -o root -g root "$kit/assets/phase1/archive.py" /usr/local/libexec/bb/archive.py
install -m 0755 -o root -g root "$kit/assets/phase1/window" /usr/local/libexec/bb/window
install -m 0644 -o root -g root "$kit/assets/phase1/hub-window.service" /etc/systemd/system/bb-hub-window.service
install -m 0644 -o root -g root "$kit/assets/phase1/hub-window.timer" /etc/systemd/system/bb-hub-window.timer
install -m 0644 -o root -g root "$kit/assets/phase1/capture@.service" /etc/systemd/system/bb-capture@.service
install -m 0644 -o root -g root "$kit/assets/phase1/dispatcher-capture.timer" /etc/systemd/system/bb-capture@dispatcher.timer
install -m 0644 -o root -g root "$kit/assets/phase1/mirror@.service" /etc/systemd/system/bb-mirror@.service
install -m 0644 -o root -g root "$kit/assets/phase1/mirror@.timer" /etc/systemd/system/bb-mirror@.timer
install -d -m 0755 -o root -g root /etc/systemd/system/bb-capture@hub-preflight.service.d /etc/systemd/system/bb-capture@dispatcher.service.d
install -m 0644 -o root -g root "$kit/assets/phase1/capture@hub-preflight.conf" /etc/systemd/system/bb-capture@hub-preflight.service.d/override.conf
install -m 0644 -o root -g root "$kit/assets/phase1/capture@dispatcher.conf" /etc/systemd/system/bb-capture@dispatcher.service.d/override.conf
```

Create `/etc/bb/backup/window-enabled` only after enrollment and recipient/tool/disk checks pass. Then reload systemd and enable only the fixed timers; enabling a timer schedules work, not a successful backup:

```sh
install -m 0600 -o root -g root /dev/null /etc/bb/backup/window-enabled
systemctl daemon-reload
systemctl enable --now bb-hub-window.timer bb-capture@dispatcher.timer bb-mirror@hub.timer bb-mirror@dispatcher.timer
systemctl start bb-hub-window.service
systemctl start bb-capture@dispatcher.service
```

The explicit first starts initialize the export sequences and let the operator observe the first success. The scheduled window stops the Hub, runs preflight and capture, restores only the previously active Hub and waits for readiness; capture starts no second Hub writer. Keep old verified objects and independent receipts of generation/digest; never prune automatically.

### Unpack and restore

Run unpack only on an offline or isolated recovery principal with the exact role identity in private `0600` custody. `--out` must be a new path; on success the recovered directory is published atomically, and on failure nothing is published.

```sh
python3 -I /usr/local/libexec/bb/archive.py unpack hub \
  --archive /secure/recovery/hub-object.age --identity /secure/offline/hub-identity.txt --out "$recovered_hub"
python3 -I /usr/local/libexec/bb/archive.py unpack dispatcher \
  --archive /secure/recovery/dispatcher-object.age --identity /secure/offline/dispatcher-identity.txt --out "$recovered_dispatcher"
```

Check independent recorded role, generation and digest first; wrong role, wrong identity, modified/truncated ciphertext and unexpected/duplicate/link/extension tar members fail closed. Inspect the member set: Hub contains `snapshot/hub.sqlite3`, `snapshot/manifest.json`, `hub-config.json` and `shared-profiles.json` only when configured; Dispatcher contains `node-config.json`, `ssh-known-hosts`, optional `profiles.json` and `node-ca.pem` only when configured. Config, profile, pin and certificate files are validated as public data.

For a Hub, compare the raw `hub-config.json` with the saved digest privately, keep the exact semantic config binding (mode, workers, SMTP mapping, OAuth, lease, retention, origin), point only isolated database/key/listener paths at the disposable copy, and provide the separate matching live store key as the isolated owner (`0600`). Confirm no alias to the production database, stage, snapshot or lock. Check-only validates a temporary copy and creates no stage or config output:

```sh
babojubus --config "$isolated_config" hub restore --from "$recovered_hub/snapshot" --stage "$isolated_stage_check" --expected-hub-id "$hub_id" --expected-origin "$origin" --check-only
```

Then check with known post-snapshot revocations from the independent ledger, first with `--check-only`, then without it to create the staged `hub.sqlite3` and `maintenance.json` in a new sibling path. Inspect the receipt, node states/generations and retained node access. Wrong live key, wrong Hub ID/origin, corrupt manifest or existing unknown output fails closed and leaves live and snapshot data unchanged.

```sh
babojubus --config "$isolated_config" hub restore --from "$recovered_hub/snapshot" --stage "$isolated_stage" --expected-hub-id "$hub_id" --expected-origin "$origin" --revoke-node "$node_a" --revoke-node "$node_a"
```

Reconcile notifications, accepted work, pending invitations and rotations after the snapshot before activation. A node revoked after the snapshot is not resurrected by restoring the archive: apply every recorded revocation, check the result, and keep unresolved access fenced rather than granting blanket trust. For a Dispatcher, restore only the validated config, pin and public CA at their verified paths, keep the original config path binding, provision a fresh dedicated SSH key and server rotation, reclaim/rotate the same node credential through the operator path, and revalidate profiles and transport secrets. Run `doctor` and `remote status`; a copied archive is not an impersonation kit. Never start a service or sender during unpack or staging.

#### What a ciphertext checksum proves

The descriptor SHA-256 and byte count detect corruption or transport mismatch only. They are not a signature, publisher proof or freshness attestation: anyone holding the public recipient can encrypt arbitrary content, and a compromised producer can replace ciphertext and descriptor. SSH authenticates the peer during transfer; the authenticated inner Hub manifest uses the separate live store key. Keep independent expected generation/digest records and offline restore evidence for retained copies.

## Migrate standalone v2

Prepare an existing Hub with active destination nodes. Follow [backup](recovery.md#back-up) for the Hub and preserve the stopped standalone config, plaintext database and sidecars together on encrypted storage. Map every source batch ID exactly once to an active node ID in a private JSON object. Check for collisions with that owner's existing batches.

```sh
"$cli" --config "$config" hub migrate-standalone --source-config "$source_config" --owners "$owners" --stage "$stage" --stopped --check-only
```

For terminal tasks supply `--completed-at FILE` mapping task IDs to trusted Unix timestamps. The default blocks missing times. With approval, `--missing-timestamp-policy expire` discards undated terminal content and keeps replay tombstones.

## Verify and activate either stage

1. Repeat the selected check with final options, then remove `--check-only` to create `hub.sqlite3` and `maintenance.json` in the isolated stage. Compare source inventories and receipt mappings with staged work, revisions, results and expiry.
2. Block outbound delivery and production access **before startup** on a disposable copy. Startup drains pending notices. Verify owner visibility and second-node isolation, Worker claims and routing with synthetic work and a recording transport. Check subscription scope, expiry and rotation.
3. Reconcile each sending or uncertain notice with the transport and account for all post-snapshot changes. Keep both sides stopped until discrepancies are resolved. Present evidence for activation approval.
4. Point the stopped Hub config at the verified staged database. Keep old services fenced, start one sender and verify identity, routing and outstanding work. Retain the protected originals.

For rollback, stop both sides. Before new production writes or external effects, restore the untouched original config and queue with one sender. Afterwards reconcile new work, credential changes, expiry and delivery history first.
