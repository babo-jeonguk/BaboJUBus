# Resolve only what this operation needs

| Operation | Required inputs |
| --- | --- |
| Local preparation | Trusted absolute `$cli` |
| CLI status | Original queue's `$cli` and absolute `$config` |
| MCP status or follow-up | Confirmed original `dot-bridge-dispatcher` queue |
| Submission | `$cli`, existing absolute local `$config`, queue, worker and channel |

Prefer a trusted connected dispatcher. CLI supports submission and status. For MCP, confirm the queue from trusted server metadata using literal absolute `--config` or, if absent, absolute `BABOJUBUS_CONFIG`. A matching worker name or shell default cannot establish queue identity.

Resolve the launcher from a confirmed absolute path, trusted PATH or direct dispatcher command. Clarify conflicting or wrapped launchers.

For CLI discovery, omit the config option to check the environment or platform default. Pin the returned path and check the intended configuration.

```sh
"$cli" --json-errors --config "$config" doctor --json
```

Resolve any failed static checks before proceeding. Resolve the worker for submissions by config mode.

- **Standalone** (default) — choose the requested or sole registered worker. For OAuth verify membership in `oauth_workers`.
- **Remote** — resolve the Worker ID below. Match the approved origin, Hub and node to the manifest destination. For live identity checks use `remote status` and require `server_confirmed`.
- **Hub** — select the submitting node's remote config.

Ask if the destination remains ambiguous.

## Remote Worker ID

1. Use the Worker ID the user specifies for this destination.
2. Otherwise use `remote_default_worker` from the successful `doctor --json` check for the intended `$config`.
3. If the value is `null`, ask the user for the Worker ID.

If an older CLI omits the field, use an explicit ID from the operator or upgrade the CLI. Never guess from raw config, credentials, metadata or previous batches.

Clarify conflicting instructions or a Worker outside the delegation. Obtain explicit approval before switching Workers.
