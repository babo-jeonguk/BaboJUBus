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

Resolve any failed static checks before proceeding. Check the config mode, then resolve the [Worker ID](bindings.md#worker-id) for submissions.

- **Standalone** (default) — for OAuth verify that the resolved Worker is in `oauth_workers`.
- **Remote** — match the approved origin, Hub and node to the manifest destination. For live identity checks use `remote status` and require `server_confirmed`.
- **Hub** — switch to the submitting node's remote config and repeat the check with it.

Ask if the destination remains ambiguous.

## Worker ID

If the user names a Worker ID, use it unchanged. Otherwise ask the bridge. This sends no work.

```sh
"$cli" --json-errors --config "$config" workers resolve
```

Set `$worker` to the returned `worker` and tell the user the `reason`. `remote_default` is the ID that `doctor --json` shows as `remote_default_worker`. `sole_registered` is the only registered Worker. A connected dispatcher returns the same answer from `bridge_resolve_worker`.

| Error | Next action |
| --- | --- |
| `WORKER_REQUIRED` | Several Workers are registered. Ask the user for the exact ID. |
| `WORKER_RESOLUTION_UNSUPPORTED`, or the CLI has no `workers` command | The Hub or CLI is an earlier release. Use an explicit ID from the user or operator, or have it upgraded. Submission with an explicit ID still works. |
| Any other error | Resolve the reported configuration, credential or connection problem. Keep the queue. |

Never guess from raw config, credentials, metadata, task content or previous batches.

Clarify conflicting instructions or a Worker outside the delegation. Obtain explicit approval before switching Workers.
