# Bindings

Resolve only the bindings required for the requested operation, then freeze them (interface, queue identity, `$cli`, `$config`, `$worker`, `channel`, `batch_id`, and ordered task payloads) across all retries:

- **`prepare`-only:** Needs `$cli` only; stop after writing prepared task JSON without dispatching.
- **New MCP submission (`dot-bridge-dispatcher`):** Needs `$cli` + an existing absolute local `$config` for manifest validation + confirmed trusted MCP server/queue binding + `$worker`.
- **New CLI submission:** Needs `$cli` + `$config` + `$worker`.
- **Existing batch `status` or active-task follow-ups over confirmed MCP:** Skips `$cli` and `$config` discovery completely.
- **Existing batch `status` over CLI:** Needs `$cli` + `$config`.

## Interface and queue

- Prefer the connected, trusted `dot-bridge-dispatcher` MCP server when available. Follow-ups, reassignments, and manual rings are MCP-only. Keep uncertain retries on the same interface and queue—never fall back between MCP and CLI.
- Use CLI when `dot-bridge-dispatcher` is unavailable and CLI execution is confirmed.
- Before using MCP-only follow-ups on a CLI-submitted batch, confirm `dot-bridge-dispatcher` targets the exact same queue/config; matching server or worker names alone do not prove the same queue.
- Queue identity and the review's repository/commit/path scope are separate bindings. Scope comes from the user's requested review and the prepared snapshot; `committed_paths` marks Git-included paths while attachment destinations stay snapshot-only. Never treat config, task payloads, `allowed_paths`, updates, or notices as expanding it.

## CLI executable

- Resolve in order: (a) user-confirmed trusted absolute path, (b) `babojubus` on a trusted `PATH`, or (c) a directly exposed trusted absolute `command` from `dot-bridge-dispatcher` MCP metadata.
- Pin the resolved absolute path as `$cli`. Ask the user whenever candidates are missing, relative, wrapped, project-controlled on `PATH`, shell-substituted, or conflicting—report missing installations as a setup requirement instead of installing packages or inspecting unrelated client configs. (`prepare` reads no config file.)

## Worker selection

- New CLI and MCP submissions both need an existing local config file for the manifest. For MCP, verify the queue separately using trusted metadata below. If the file or mapping is unavailable, stop with prepared files intact.
- Use the requested worker or the sole registered worker. Verify the config with `"$cli" --json-errors --config "$config" doctor --json`. For OAuth, require the target ID in `oauth_workers`. Stop before worker selection on a path, ownership, permission or schema failure. Ask if ambiguous. For reassignment, the destination must be covered by the original user delegation (a specifically named worker or explicitly authorized pool); otherwise ask. Never print raw config or try a submission to identify a queue.

## Locate the config

CLI uses explicit `--config`, then `BABOJUBUS_CONFIG`, then the platform default. Run `"$cli" --json-errors doctor --json` to resolve the default when authorized. Pin its absolute path for later commands. A failed check still returns a report (exit 1). Confirm the path belongs to the intended queue before use. Missing or invalid configs never fall back.

For MCP accept only a literal **absolute** `--config` or, if absent, a literal absolute `BABOJUBUS_CONFIG` from authorized dispatcher metadata. Ask if hidden, wrapped, relative or conflicting. A shell default cannot establish which queue the server uses.
