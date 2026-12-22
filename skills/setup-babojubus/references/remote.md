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

To reuse a Worker for future submissions, record its operator-approved ID alongside the verified origin, Hub ID and node ID in your setup notes.

For agent use, [register the stdio Dispatcher](connection.md#register-stdio-dot-bridge-dispatcher-mcp-server) with the verified config.

## Disconnect and reconnect

```sh
"$cli" --config "$config" remote disconnect
```

This removes the bound local credential. Config, server access and accepted work persist. After an outage, run `remote status` with the existing credential. After disconnect or uncertain enrollment, have the operator inspect `hub nodes` and issue a rotation for the same node to retain batch access. Redeem once with connect and repeat identity verification. A new node gets its own queue view. For device loss, request revocation.
