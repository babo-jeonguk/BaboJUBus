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

Require passing static checks. Choose the requested or sole registered worker. For OAuth, verify membership in `oauth_workers`. Ask if the destination remains ambiguous.
