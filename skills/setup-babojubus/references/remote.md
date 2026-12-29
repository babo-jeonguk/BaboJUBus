# Connect a Dispatcher

Use POSIX with file locking and owner-only permissions (Linux filesystem on WSL). Confirm the operator's HTTPS origin, CA trust and Hub ID. The node owns batches. The Worker receives assignments. Preparation stays local and the running Hub can read submitted content.

Follow [installation and paths](installation.md). If the Hub operator supplies a release or operations kit, use that one. Save the following JSON at a separate, stable `$config` path with a dedicated credential file. The Hub hosts the database, Worker, OAuth and notifications.

```json
{
  "mode": "remote",
  "remote": {
    "origin": "https://hub.example.com",
    "credential_file": "hub-node-credential.json"
  }
}
```

For a private CA, copy the verified certificate beside the config and set `remote.ca_file` to it. Relative paths start at the config directory. Run the static check first. At connect, compare the displayed origin before entering the single-use invitation at the hidden prompt. For automation redirect a protected file to stdin.

```sh
"$cli" --config "$config" doctor --json
"$cli" --config "$config" remote connect
"$cli" --config "$config" remote status
```

Require exit 0 and `server_confirmed: true`. Match `origin` and `hub_id` to operator records. Confirm the newly assigned `node_id` with the operator before sending work.

A default Worker is optional. To set one, run `workers list`, have the operator confirm the ID and set `remote.default_worker` to it. Check the result with `workers resolve`. The default affects only this config.

For agent use, [register the stdio Dispatcher](connection.md#register-stdio-dot-bridge-dispatcher-mcp-server) with the verified config.

## Keep the credential valid

The node credential expires. It renews by itself while the node is in use. On an idle node run `remote maintain` daily.

```sh
"$cli" --config "$config" remote credential-health
"$cli" --config "$config" remote credential-health --summary
"$cli" --config "$config" remote maintain --summary
```

`credential-health` only checks. `maintain` also renews a credential that is due and finishes an interrupted renewal. Run either without `--summary` to see the next action for each warning, then follow it.

| Exit | Meaning |
| --- | --- |
| `0` | Healthy |
| `2` | Invalid arguments or configuration |
| `3` | Warning |
| `5` | The Hub was busy or unreachable. Retry later. |
| `1`, `4` | Failed or could not be verified. Resolve it before sending work. |

After an interrupted renewal, keep every file in the credential directory and run `remote maintain`. Deleting files, restoring an older copy or enrolling again can lock the node out.

If the Hub still rejects the node, give the operator the node ID, Hub ID and warning code. Keep the credential, invitation and config private. The operator can issue a replacement for an active node. Redeem it once with `remote connect`.

## Use an SSH tunnel

If the operator supplies a tunnel, keep its service running before any `remote` command or submission. Use the supplied SSH config and service unchanged, and get the server's host key from the operator through a separate trusted channel.

Keep `remote.origin`, the TLS hostname, CA and credential path as enrolled. If the host key or certificate changes or the local port is taken, stop and ask the operator. Never disable verification or switch to a public address.

## Disconnect and reconnect

```sh
"$cli" --config "$config" remote disconnect
```

This removes the bound local credential. Config, server access and accepted work persist.

| Situation | Next action |
| --- | --- |
| Outage | Keep the credential. After recovery run `remote status` and require the same origin, Hub and node. |
| Disconnected or uncertain enrollment | Have the operator inspect `hub nodes` and issue a rotation for the same node. Redeem it once with `remote connect` and verify the identity again. A new node gets its own queue view. |
| Lost or compromised device | Tell the operator at once to revoke the node and its tunnel access. Revocation is permanent. |

If the origin, Hub or node changes, have the operator confirm `remote.default_worker` again.
