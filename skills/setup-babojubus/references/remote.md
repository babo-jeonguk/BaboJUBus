# Connect a Dispatcher

Use POSIX with file locking and owner-only permissions (Linux filesystem on WSL). Confirm the operator's HTTPS origin, CA trust and Hub ID. The node owns batches. The Worker receives assignments. Preparation stays local and the running Hub can read submitted content.

Follow [installation and paths](installation.md). Save the following JSON at a separate, stable `$config` path with a dedicated credential file. The Hub hosts the database, Worker, OAuth and notifications.

```json
{
  "mode": "remote",
  "remote": {
    "origin": "https://hub.example.com",
    "credential_file": "hub-node-credential.json"
  }
}
```

For a private CA set `remote.ca_file` to its verified certificate path. Run the static check first. At connect, compare the displayed origin before entering the single-use invitation at the hidden prompt. For automation redirect a protected file to stdin.

```sh
"$cli" --config "$config" doctor --json
"$cli" --config "$config" remote connect
"$cli" --config "$config" remote status
```

Require exit 0 and `server_confirmed: true`. Match `origin` and `hub_id` to operator records. Confirm the newly assigned `node_id` with the operator before sending work.

To set an optional default Worker, keep passing `--worker` until setup is complete.

1. Upgrade every CLI, stdio launcher and automation that reads this config. Update the skills. Older versions reject the key even when set to `null`.
2. Run `doctor --json` with the intended launcher and config. Require exit 0 and check for `remote_default_worker`.
3. Have the operator confirm the Worker ID for the verified origin, Hub and node and set `remote.default_worker` in that config. Repeat the check and match `remote_default_worker` to the approved ID.

To roll back, restore explicit `--worker` arguments and remove the key before downgrading the CLI and skills.

For agent use, [register the stdio Dispatcher](connection.md#register-stdio-dot-bridge-dispatcher-mcp-server) with the verified config.

## Restricted tunnel

For a restricted deployment the Hub operator uses the `setup-babojubus-hub` skill (install with `npx skills add babo-jeonguk/BaboJUBus --skill setup-babojubus-hub`) to give this node one nonlogin server account, one dedicated Dispatcher key and a rendered client config and service from that skill's `tunnel.ssh_config` and `tunnel.service`. Run the service so SSH establishes and maintains the path without a Dispatcher process, terminal, agent or input:

```sh
ssh -F /etc/bb/tunnel/ssh_config -NT bb-node-path
```

The unit keeps `Restart=always` and `ExitOnForwardFailure=yes`, and the client config keeps `BatchMode yes`, `RequestTTY no`, `IdentityAgent none`, `IdentitiesOnly yes`, `ForwardAgent no`, `ControlMaster no`, `StrictHostKeyChecking yes` and the pinned host key file. Keep the private tunnel key and config in the operator-provisioned `/etc/bb/tunnel` permissions, never in a repository or unlocked agent: root owns `/etc/bb/tunnel` (`0750`, group `bb-tunnel`), its `0600` key is owned by `bb-tunnel`, and the host pin file and config are root-owned `0644`. Reconnection requires no prompt; keep the tunnel running before `remote connect`, `remote status` and submissions.

Choose the local forward for the enrolled authority layout and keep `remote.origin`, TLS hostname and SNI, trusted CA, credential path, Hub ID and node ID unchanged:

- **Shared DNS name** — the operator provides a local-only resolver override for the canonical Hub hostname to `127.0.0.2` (no nonloopback A/AAAA record, or a per-namespace hosts view if this machine also reaches the public Worker endpoint). Keep `LocalForward 127.0.0.2:443 127.0.0.1:8743`, substituting the configured canonical port for `443` when it is not 443. `edge.example.invalid` is the independently resolved SSH endpoint, never this alias.
- **IP loopback origin** — for a canonical origin such as `https://127.0.0.1:8743`, add no resolver or hosts override. Forward the same loopback address and port to the Hub backend, for example `LocalForward 127.0.0.1:8743 127.0.0.1:8743` for the split example where the public Worker resource keeps its own name and stays public. For a nondefault origin port use that port consistently on the forward. An unprivileged port needs no capability; drop both `CAP_NET_BIND_SERVICE` unit values instead of changing the system-wide privileged-port setting.

Do not rewrite `remote.origin` to `localhost`, add HTTP `Host` overrides, install a wildcard override or disable TLS. If the socket cannot bind safely, stop and have the operator resolve the port or previous approved high-port origin; never fall back to public ingress or re-enroll the node.

Keep the canonical enrolled Hub origin `N` (`remote.origin` must match) and the public Worker resource URL `W` (the exact HTTPS resource ending in `/mcp`, for example `https://worker.example.invalid/mcp` in a split layout) pinned independently. Do not require their authorities to match or rewrite either value; node Host and destination checks use `N`, while public discovery and Worker OAuth use `W`.

## Host key and TLS identity

Pin the SSH server host key from an independent administrator channel, not trust-on-first-use or `ssh-keyscan` alone. Record the exact ed25519 public key and fingerprint. In `/etc/bb/tunnel/known_hosts` write the `bb-hub-transport` alias entry, which is independent of the SSH port. For example:

```text
bb-hub-transport ssh-ed25519 <trusted-host-public-key>
```

Keep the config's `HostKeyAlias bb-hub-transport`, `HostKeyAlgorithms ssh-ed25519`, `StrictHostKeyChecking yes`, `GlobalKnownHostsFile /dev/null` and `UpdateHostKeys no`. A changed host key stops the tunnel before any work is sent; obtain a replacement key through the independent channel and update the pin only with operator approval. On a Dispatcher with scheduled backups, the tunnel pin in `/etc/bb/tunnel/known_hosts` and the captured `known_hosts_file` may be different files; change pins and other captured settings (config, profiles and public CA) only through the change procedure in the installed `setup-babojubus-hub` skill's `references/recovery.md` section "Change captured Dispatcher files" (install with `npx skills add babo-jeonguk/BaboJUBus --skill setup-babojubus-hub`).

TLS verification is separate: `remote.origin` must match the Hub's enrolled origin, `remote.ca_file` names the verified trust anchor when a private CA is used, and the Hub certificate name and chain must verify. A changed server key or a certificate outside the trust anchor fails TLS before HTTP work reaches the Hub. Routine renewal of a valid same-name certificate under that trust anchor is not an identity change. Do not bypass either check or point the client at public ingress; require `remote status` to report `server_confirmed: true` with the recorded IDs after any transport change.

## Disconnect and reconnect

```sh
"$cli" --config "$config" remote disconnect
```

Distinguish three cases:

- **Outage** — the tunnel or Hub is unavailable. The bound local credential remains; the supervised tunnel reconnects without input. After recovery, run `remote status` with the existing credential and require the same origin, Hub and node. Retry an uncertain submission only with its original batch ID and identical payload; do not disconnect or re-enroll because of an outage.
- **`remote disconnect`** — removes only the bound local credential. Config, server access and accepted work persist. Use it only for intentional local removal, not for an outage. After `remote disconnect` or an uncertain enrollment, have the operator inspect `hub nodes` and issue a rotation for the same node; redeem it once with `remote connect` and repeat identity verification. A new enrollment creates a different node with its own queue view.
- **Lost device** — treat it as compromise. The operator revokes the node at the Hub and removes its SSH key, stops its own SSH instance or terminates its live sessions, then confirms the old credential is denied and accepted work retained. A replacement gets a fresh tunnel key and same-node rotation, never the old key or a new credential for a different node.

If the origin, Hub or node changes, have the operator reconfirm or remove `remote.default_worker` before use.
