# Operate the service

## Node access

For the hardened deployment, set `$cli` and `$config`, then take the operation lock and check window ownership outside before running the CLI as `bb-hub` with the original config and its own output path:

```sh
flock -n /run/lock/bb-ops.lock sh -c \
  'test ! -e /run/bb-window/owned || { echo "backup window owns the Hub" >&2; exit 1; }; exec "$@"' \
  sh runuser -u bb-hub -- "$cli" --config "$config" hub nodes
flock -n /run/lock/bb-ops.lock sh -c \
  'test ! -e /run/bb-window/owned || { echo "backup window owns the Hub" >&2; exit 1; }; exec "$@"' \
  sh runuser -u bb-hub -- "$cli" --config "$config" hub invite --output "$invite"
flock -n /run/lock/bb-ops.lock sh -c \
  'test ! -e /run/bb-window/owned || { echo "backup window owns the Hub" >&2; exit 1; }; exec "$@"' \
  sh runuser -u bb-hub -- "$cli" --config "$config" hub rotate "$node" --output "$invite"
flock -n /run/lock/bb-ops.lock sh -c \
  'test ! -e /run/bb-window/owned || { echo "backup window owns the Hub" >&2; exit 1; }; exec "$@"' \
  sh runuser -u bb-hub -- "$cli" --config "$config" hub revoke "$node"
```

Set `$invite` to a fresh private output path for each issuance that `bb-hub` can create, and `$node` to the verified node ID. For an operator-owned Hub that runs under the operator's own account only, not the hardened deployment, the plain form is:

```sh
"$cli" --config "$config" hub nodes
"$cli" --config "$config" hub invite --output "$invite"
"$cli" --config "$config" hub rotate "$node" --output "$invite"
"$cli" --config "$config" hub revoke "$node"
```

- **Join** — invite once per environment. Give the developer the HTTPS origin, CA trust information, recorded Hub ID and Worker ID. Transfer the expiring single-use file privately. After redemption, compare the new entry in `hub nodes` with the developer’s server-confirmed node ID. On the node, use `/setup-babojubus` (install with `npx skills add babo-jeonguk/BaboJUBus --skill setup-babojubus`).
- **Replace** — after a lost response inspect nodes first. Rotate an enrolled node to preserve ownership. The old credential remains valid until redemption. Confirm the new generation in the list and matching server-confirmed identity on the node.
- **Compromise** — revoke immediately. Check revoked state. This invalidates access and pending rotations while retaining accepted work. For a restricted tunnel node, also [revoke its SSH access and live session](operations.md#revoke-a-node).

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
2. **Hub** — in the same change freeze take the operation lock and check window ownership outside, then run as `bb-hub` with the original config:

```sh
flock -n /run/lock/bb-ops.lock sh -c \
  'test ! -e /run/bb-window/owned || { echo "backup window owns the Hub" >&2; exit 1; }; exec "$@"' \
  sh runuser -u bb-hub -- "$cli" --config "$config" hub revoke "$node"
```

Inspect `hub nodes` for `revoked` and invalidated rotations, and confirm the old A bearer is denied even through an independently authorized path. Preserve B's access and A's accepted work. Record the revocation privately; replace a lost key with a fresh key and same-node rotation, and never un-revoke a stolen credential.

## Retention

Set top-level `completed_retention` to positive seconds from terminal submission (default seven days) or `null` to keep results. Opening the store or writing can expire content. Expired IDs retain replay protection. Manage backup lifetimes separately.

## Remaining work

Hub reminders default to on. Set top-level `"residual_reminder": false` to disable them. After at least five minutes of inactivity, a partially completed batch may receive one extra notice per Worker on the original accepting transport. Check existing reminders, active claims and unresolved delivery before requesting another notice.

## Upgrade an existing Hub

1. Verify the configured database exists at the recorded absolute path. Capture node IDs, states and generations with `hub nodes`. [Back up the stopped Hub](recovery.md#back-up) and match its Hub ID and origin to operator records.
2. Keep the prior environment. Install the reviewed revision separately and [check the backup](recovery.md#restore) with the new launcher. Stage a disposable copy, point a private test config at its database and compare `hub nodes` with the captured list. Keep production access and outbound delivery blocked during testing.
3. Resolve any discrepancies before switching launchers. With the original config, key and database path, run `doctor --json` and confirm the Worker in `oauth_workers`. [Start and verify the service](deploy.md#start-and-verify-the-service), then compare the production node list with the original. Coordinate node, skill and Dot instruction updates.

## Diagnostics

For startup failures check ownership, key availability, instance lock and listener conflicts. For delivery failures inspect sanitized notice state, service SMTP environment or Events subscription. Reconcile uncertain attempts before a reminder.

## Retire

Choose with the operator which state to archive or destroy. Drain work, withdraw node access, unsubscribe Dot, remove OAuth grants and close ingress. Stop the supervised service, preserve a final backup with separate key custody and remove service registration and environment. Keep database, sidecars, config, keys, credentials and backups until each deletion is approved. Destroying the last key makes all its snapshots unreadable.
