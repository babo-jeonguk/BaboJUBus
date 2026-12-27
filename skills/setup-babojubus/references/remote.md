# Connect a Dispatcher

Use POSIX with file locking and owner-only permissions (Linux filesystem on WSL). Confirm the operator's HTTPS origin, CA trust and Hub ID. The node owns batches. The Worker receives assignments. Preparation stays local and the running Hub can read submitted content.

## Managed or unattended hosts

A managed Dispatcher host installs only an independently approved, verified release and its verified operations kit supplied by the operator. `uv`, `pipx`, `git+` and a checkout at a pinned ref are for local or development use only; they are not sufficient here, and there is no in-place upgrade. If the verified operations kit is absent, stop and ask the operator for the verified kit from the approved release. Never fall back to `pipx`, install from a checkout or enable a timer from unverified files.

For a local or development connection, follow [installation and paths](installation.md). Save the following JSON at a separate, stable `$config` path with a dedicated credential file. The Hub hosts the database, Worker, OAuth and notifications.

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

Require exit 0 and `server_confirmed: true`. Match `origin` and `hub_id` to operator records. Confirm the assigned `node_id` with the operator before sending work. Identity confirmation proves only that the current request authenticated; it does not prove that the credential will keep working, renew or survive expiry. Check managed credential state with `remote credential-health` or `remote maintain` below.

A default Worker is optional. Without one, the Hub names the Worker when exactly one is registered. Set a default if several are registered, or if the Hub is an earlier release and returns `WORKER_RESOLUTION_UNSUPPORTED`. Keep passing `--worker` until setup is complete.

1. Upgrade every CLI, stdio launcher and automation that reads this config. Update the skills. Older versions reject the key even when set to `null`.
2. Run `doctor --json` with the intended launcher and config. Require exit 0 and check for `remote_default_worker`.
3. Run `workers list` with the same config to see the registered IDs, labels and suspensions. If it returns `WORKER_DISCOVERY_UNSUPPORTED`, the Hub is an earlier release, so ask the operator for the IDs.
4. Have the operator confirm the Worker ID for the verified origin, Hub and node and set `remote.default_worker` in that config. Repeat the check and match `remote_default_worker` to the approved ID. In `workers list --json` require `default_missing: false`.

The default belongs to this config. It affects no other node, and the Hub does not know it. To change it, edit the same key and repeat the check. To clear it, remove the key or set it to `null`, then require `remote_default_worker: null`. With several registered Workers, `workers resolve` then returns `WORKER_REQUIRED` as intended. Labels and registrations belong to the Hub operator.

To roll back, restore explicit `--worker` arguments and remove the key before downgrading the CLI and skills.

For agent use, [register the stdio Dispatcher](connection.md#register-stdio-dot-bridge-dispatcher-mcp-server) with the verified config.

## Credential renewal and health

A managed node keeps the same node ID, owner and queue. When both Hub and Dispatcher support managed leases, the first live exchange converts a legacy credential to a finite expiry. Routine renewal opens when one third of the stamped lifetime remains; the Hub default is 90 days, with `hub.node_credential_lifetime_days` accepting 30 to 365 days on the Hub. Renewal happens automatically during live work preflight or when `remote maintain` runs. Only one credential is valid at a time, and an old credential is valid only until expiry, revocation or a finished exchange. A Dispatcher never enrolls itself, changes its owner or Hub, approves restored state or rotates through an invitation as routine renewal.

Use these commands from the installed launcher and config:

```sh
"$cli" --config "$config" remote credential-health
"$cli" --config "$config" remote credential-health --summary
"$cli" --config "$config" remote maintain
"$cli" --config "$config" remote maintain --summary
```

- `remote credential-health` checks the current credential and the verified peer certificate over HTTPS. It is read-only: it creates no directory, lock, state file or renewal, changes no credential and sends no work. It never creates a credential if the files or lock are invalid; it reports `NODE_STATE_UNVERIFIED` instead.
- `remote maintain` reconciles an interrupted renewal or renews once when the credential is legacy or due. After successful renewal it prints `RENEWED generation=N` on stderr, including with `--summary`. If maintenance fails before expiry and the Hub still accepts the old credential, the old usable credential stays in place and that call sends no work. A short-lived configured lease or certificate can still produce a warning after a successful renewal.
- `--summary` prints only fixed redacted codes, counts, severities, days and role. Without it, fixed guidance lines go to stderr. Neither form prints credentials, invitations, keys, private paths, URLs, config or certificate contents.

Exit codes: `0` checked OK or maintenance completed without warning; `1` actionable failure, expired credential or critical result; `2` command misuse or invalid configuration; `3` warning; `4` unverified result other than the retryable codes; `5` retryable busy lock or Hub outage with no work sent. A `failed` check gives exit `1`. Otherwise any unverified result gives exit `5` when a check code is `HUB_UNREACHABLE` or `HUB_BUSY`, and exit `4` otherwise. Otherwise a warning gives exit `3`. `remote status` keeps its seven-field JSON and separate success rule.

### Warnings and next actions

| Code | Meaning | Next action |
| --- | --- | --- |
| `OK` | Check passed. | None. |
| `NODE_DUE` | Managed credential is nearing expiry; failed within 7 days. | Bring the private path online and run `remote maintain`. |
| `NODE_LEGACY` | The Hub or node has not exchanged a managed lease. | Upgrade both Hub and Dispatcher, then run `remote maintain`. |
| `RENEWAL_PENDING` | A renewal was interrupted and is not yet confirmed. | Keep the credential files, restore the original private path and run `remote maintain`; see below. |
| `NODE_AUTH_REQUIRED` | The Hub rejected node access. | Tell the operator to check `hub nodes`. If active, the operator issues a same-node replacement with `hub rotate NODE_ID --output FILE` and you run `remote connect`. If revoked, stop. |
| `NODE_EXPIRED` | The recorded expiry has passed. | Confirm with the operator and use the same-node replacement procedure. |
| `GENERATION_CONFLICT` | The generation changed unexpectedly or local state disagrees. | Stop and verify with the operator; if compromise is suspected the operator revokes the node and tunnel. |
| `TLS_EXPIRING` | The verified certificate expires in `days_left` days; failed within 7 days or expired. | Renew the certificate at its terminator, reload it and repeat the verified check. |
| `TLS_UNVERIFIED` | The certificate or hostname could not be verified. | Check the original hostname, CA, clock and tunnel. Do not disable verification. |
| `CERT_NOT_CHECKED` | No verified certificate date is available. | Check the configured terminator certificate before relying on the report. |
| `DESTINATION_CHANGED` | The Hub or node is not the approved destination. | Restore the original binding; no work was sent. |
| `NODE_CREDENTIAL_MISSING` | No local node credential is available. | Restore the approved private file or ask the operator for a same-node rotation. |
| `NODE_STATE_UNVERIFIED` | Local credential files or their lock could not be verified. | Keep them; check owner, mode and directory, then repeat. |
| `HUB_UNREACHABLE` | The Hub was not reachable over verified HTTPS. | Check the private path, tunnel and Hub, then retry. |
| `HUB_BUSY` | The credential lock or Hub is busy. | Retry later. |
| `HUB_RESPONSE_INVALID` | The Hub returned an invalid response. | Check the Hub and tunnel, then retry. |

### Pending renewal

`RENEWAL_PENDING` means a candidate credential was saved but the exchange was not confirmed.

- Keep the primary credential, hidden renewal state and lock file together in the credential directory.
- Do not delete, edit or replace them with an older backup.
- If the directory, config, credential file or CA moved, restore the original private path, owner and mode.
- Run `remote maintain`. It probes the saved candidate before the old credential and reuses the same candidate. It saves no second candidate while the pending state exists.
- If the result is still a rejection or conflict, stop and tell the operator. Do not re-enroll, delete files or use a different Hub or queue.

### What to tell the operator

Report the node ID, Hub ID, origin, fixed warning code, generation and whether the private tunnel is running. Never send the credential, candidate, invitation, private key, config contents, raw paths or certificate details. Ask the operator to inspect `hub nodes` with the Hub operator tools, compare the node state and generation independently and say whether the node is active or revoked.

- If active and the local credential is lost or expired offline, ask for a same-node replacement with `hub rotate NODE_ID --output FILE`. Transfer the invitation privately and run `remote connect` once. Rotation is exceptional manual recovery, not routine renewal.
- If compromised, report it immediately so the operator revokes the node and removes its tunnel admission; revocation is permanent and the old ID is not reused.
- If an interrupted renewal remains pending after keeping the files and restoring the original path, send `remote maintain` output and ask the operator to confirm the node was not revoked or replaced. Only the Hub operator stale-restore ceremony uses `remote connect --restore-node NODE_ID --expect-hub-id HUB_ID`; do not use those options on your own.

### Dispatcher timer

The managed Dispatcher installs daily `bb-expiry@dispatcher.timer`. Render the role copies from the verified operations kit templates `assets/phase1/expiry@.service` and `expiry@.timer`.

- It runs `remote maintain --summary` as the enrolled Dispatcher user and group.
- Its sandbox uses `ProtectHome=read-only` and puts only the credential directory in `ReadWritePaths`. If enrolled paths need another writable path, test the effective sandbox or do not enable the timer.
- The timer is daily, persistent across missed runs and randomized within 30 minutes. A reboot or outage catch-up runs maintenance again.
- Install the rendered files, reload systemd and enable the timer:

```sh
install -o root -g root -m 0644 <rendered-expiry-service> /etc/systemd/system/bb-expiry@.service
install -o root -g root -m 0644 <rendered-expiry-timer> /etc/systemd/system/bb-expiry@.timer
systemctl daemon-reload
systemctl enable --now bb-expiry@dispatcher.timer
```

- Verify it is enabled and inspect its unit status and journal:

```sh
systemctl status bb-expiry@dispatcher.timer
journalctl -u bb-expiry@dispatcher.service
```

- A nonzero unit exit or deferred scheduling is visible to monitoring. Never suppress it or treat it as success.
- Fix warnings through their next action. Reload the terminator certificate where needed and repeat `remote credential-health`.
- Never run the timer as root or from an unverified checkout.

## Restricted tunnel

On a managed (unattended) host, the Hub operator provisions the node's tunnel from the verified operations kit supplied with the approved release, using its rendered `tunnel.ssh_config` and `tunnel.service`. Do not use `npx skills add`, a repository checkout or an unverified skill copy on a managed host. On an unmanaged local or development install only, the operator uses the `setup-babojubus-hub` skill (install with `npx skills add babo-jeonguk/BaboJUBus --skill setup-babojubus-hub`) to give this node one nonlogin server account, one dedicated Dispatcher key and a rendered client config and service from that skill's `tunnel.ssh_config` and `tunnel.service`. Run the service so SSH establishes and maintains the path without a Dispatcher process, terminal, agent or input:

```sh
ssh -F /etc/bb/tunnel/ssh_config -NT bb-node-path
```

The unit keeps `Restart=always` and `ExitOnForwardFailure=yes`, and the client config keeps `BatchMode yes`, `RequestTTY no`, `IdentityAgent none`, `IdentitiesOnly yes`, `ForwardAgent no`, `ControlMaster no`, `StrictHostKeyChecking yes` and the pinned host key file. Keep the private tunnel key and config in the operator-provisioned `/etc/bb/tunnel` permissions, never in a repository or unlocked agent: root owns `/etc/bb/tunnel` (`0750`, group `bb-tunnel`), its `0600` key is owned by `bb-tunnel`, and the host pin file and config are root-owned `0644`. Reconnection requires no prompt; keep the tunnel running before `remote connect`, `remote status`, `remote credential-health`, `remote maintain` and submissions.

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

Keep the config's `HostKeyAlias bb-hub-transport`, `HostKeyAlgorithms ssh-ed25519`, `StrictHostKeyChecking yes`, `GlobalKnownHostsFile /dev/null` and `UpdateHostKeys no`. A changed host key stops the tunnel before any work is sent; obtain a replacement key through the independent channel and update the pin only with operator approval. On a Dispatcher with scheduled backups, the tunnel pin in `/etc/bb/tunnel/known_hosts` and the captured `known_hosts_file` may be different files. On a managed host, change pins and other captured settings (config, profiles and public CA) only through the captured-file change procedure supplied by the Hub operator from the verified operations kit; the Dispatcher kit does not contain `references/recovery.md`, so ask the Hub operator to perform and supply that procedure. On an unmanaged local install only, it is in the installed `setup-babojubus-hub` skill's `references/recovery.md` section "Change captured Dispatcher files" (install with `npx skills add babo-jeonguk/BaboJUBus --skill setup-babojubus-hub`).

TLS verification is separate: `remote.origin` must match the Hub's enrolled origin, `remote.ca_file` names the verified trust anchor when a private CA is used, and the Hub certificate name and chain must verify. A changed server key or a certificate outside the trust anchor fails TLS before HTTP work reaches the Hub. Routine renewal of a valid same-name certificate under that trust anchor is not an identity change. Do not bypass either check or point the client at public ingress; require `remote status` to report `server_confirmed: true` with the recorded IDs after any transport change, and confirm current managed state with `remote credential-health`.

## Disconnect and reconnect

```sh
"$cli" --config "$config" remote disconnect
```

Distinguish these cases:

- **Outage** — the tunnel or Hub is unavailable. The bound local credential remains; the supervised tunnel reconnects without input. After recovery, run `remote status` with the existing credential and require the same origin, Hub and node. If a renewal was pending, keep the files and run `remote maintain`. Retry an uncertain submission only with its original batch ID and identical payload; do not disconnect or re-enroll because of an outage.
- **`remote disconnect`** — removes only the bound local credential and renewal state. Config, server access and accepted work persist. Use it only for intentional local removal, not for an outage or a pending renewal. After `remote disconnect` or an uncertain enrollment, have the operator inspect `hub nodes` and issue a same-node rotation with `hub rotate NODE_ID --output FILE`; redeem it once with `remote connect` and repeat identity verification. The old credential is valid only until expiry, revocation or a finished exchange. A fresh enrollment creates a different node with its own queue view.
- **Lost device** — treat it as compromise. The operator revokes the node at the Hub and removes its SSH key, stops its own SSH instance or terminates its live sessions, then confirms the old credential is denied and accepted work retained. Revocation is permanent and cannot be undone by rotation. A replacement gets a fresh tunnel key and a separately approved identity; never reuse the old key, revoked node ID or a credential for a different node.

If the origin, Hub or node changes, have the operator reconfirm or remove `remote.default_worker` before use.
