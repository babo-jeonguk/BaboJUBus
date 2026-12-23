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

## Disconnect and reconnect

```sh
"$cli" --config "$config" remote disconnect
```

This removes the bound local credential. Config, server access and accepted work persist. After an outage, run `remote status` with the existing credential. After disconnect or uncertain enrollment, have the operator inspect `hub nodes` and issue a rotation for the same node to retain batch access. Redeem once with connect and repeat identity verification. A new node gets its own queue view. If the origin, Hub or node changes, have the operator reconfirm or remove `remote.default_worker` before use. For device loss, request revocation.
