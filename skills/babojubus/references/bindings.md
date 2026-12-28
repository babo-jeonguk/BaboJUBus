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

Require passing static checks. Check the config mode, then resolve the [Worker ID](bindings.md#worker-id) for submissions.

- **Standalone** (default) — for OAuth verify that the resolved Worker is in `oauth_workers`.
- **Remote** — match the approved origin, Hub and node to the manifest destination. For live identity checks use `remote status` and require `server_confirmed`.
- **Hub** — switch to the submitting node's remote config and repeat the check with it.

Ask if the destination remains ambiguous.

## Worker ID

If the user names a Worker ID, use it unchanged. Otherwise ask the bridge. This sends no work.

```sh
"$cli" --json-errors --config "$config" workers resolve
```

Set `$worker` to the returned `worker` and tell the user the `reason`. Over MCP use `bridge_resolve_worker`.

On `WORKER_REQUIRED`, several Workers are registered. Show the list and ask the user for one exact ID. If the user cannot answer now, report the prepared files and the list, and end there. Only the user can settle this. Names, config entries and earlier batches do not show which Worker may receive the files. Over MCP use `bridge_list_workers`.

```sh
"$cli" --json-errors --config "$config" workers list --json
```

Leave out suspended Workers. Use the choice for this batch only and leave the saved default alone.

On any other error, resolve the reported problem on the same queue or ask the user for an exact ID. Obtain explicit approval before switching Workers.
