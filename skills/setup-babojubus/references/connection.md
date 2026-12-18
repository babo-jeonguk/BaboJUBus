# Connection, Notifications, and Optional Integrations

Use the [private path and permission rules](installation.md). For an existing deployment merge only requested changes. For a v1 queue follow [migration](maintenance.md) first.

## 1. OAuth 2.1 configuration (ChatGPT Dot)

ChatGPT custom MCP servers use OAuth 2.1 (authorization code + PKCE, `RS256` access tokens over HTTPS). Verify these requirements before writing config:
- `oauth.issuer`, `oauth.jwks_url`, and `oauth.resource_url` must all use HTTPS without credentials, queries, or fragments.
- `oauth.resource_url` must have exact path `/mcp`.
- `oauth.scope` defaults to `"bridge:worker"`.
- Each `workers.<worker_id>.oauth_subject` must be unique and match that ChatGPT account's stable `sub` claim. Never reuse an existing `worker_id` for a different principal.

For a new installation choose a fresh database path. Replace example values with verified settings.

```json
{
  "database": "state.sqlite3",
  "lease_seconds": 1800,
  "oauth": {
    "issuer": "https://login.example.com",
    "jwks_url": "https://login.example.com/jwks",
    "resource_url": "https://review.example.com/mcp",
    "scope": "bridge:worker"
  },
  "workers": {
    "personal-dot": {
      "oauth_subject": "user-subject-id"
    }
  }
}
```

When no worker service is already running for `$config`, start the OAuth worker. It defaults to `127.0.0.1:8731`; use `--host` and `--port` to select another bind. Pass IPv6 addresses bare, for example `--host ::1`:

```sh
"$cli" --config "$config" worker --oauth
```

### HTTPS reverse proxy or tunnel (explicit user approval required)

Obtain explicit user approval before exposing endpoints publicly:
- Forward both `/mcp` and `/.well-known/oauth-protected-resource/mcp` on your public HTTPS reverse proxy or tunnel. The `http://127.0.0.1:8731` backend is the same-host/default-bind example; for a separate host, terminate TLS at the proxy and restrict access to the worker port.
- Ensure the proxy forwards an allowed `Host` authority. Allowed HTTP `Host` authorities are `127.0.0.1:<port>`, `localhost:<port>`, a concrete bind's canonical authority (`host:<port>` for IPv4/DNS, `[address]:<port>` for IPv6), and, in OAuth mode, the `oauth.resource_url` authority including any explicit port. Wildcard binds add no authority. A remote proxy should forward the configured resource authority.
- Install the custom MCP plugin in ChatGPT with OAuth selected.
- For Dot custom instructions, preserve any existing instructions and apply or merge [dot-instructions.md](dot-instructions.md) only with explicit user approval. Do not broaden repository access or saved access scope unless the owner separately requests and approves it.

### Optional connected GitHub access (separate from worker OAuth)

Worker OAuth authenticates the bridge. GitHub permissions are independent. Leave them unchanged. Supplement snapshots only with necessary read-only checks of `committed_paths` when an independent trusted basis confirms the same repository, pinned commit SHAs and exact paths. Attachments and tasks without committed paths stay snapshot-only. If uncertain, use the snapshot and report the limitation.

## 2. Local bearer-token mode (offline / local testing only)

Do not confuse local bearer mode with ChatGPT Dot OAuth. Bearer mode uses `token_env` (no `oauth` block and no `--oauth` flag) for offline or local MCP client testing:

```json
{
  "database": "state.sqlite3",
  "lease_seconds": 1800,
  "workers": {
    "personal-dot": {
      "token_env": "BABOJUBUS_PERSONAL_WORKER_TOKEN"
    }
  }
}
```

Supply a unique random bearer token (`>= 32` characters) via the named environment variable only to the worker process (never print it in chat, logs, or manifests), then run `"$cli" --config "$config" worker`.

## 3. Notification channels

Confirm Dot Mail availability directly in the user's ChatGPT account rather than assuming from plan tier. With either channel, Dot still reads task content through the OAuth-authenticated `/mcp` endpoint; notifications carry only routing metadata.

### Dot Mail via SMTP (recommended when available)

Add `smtp`, `dot_email`, and `owner_email` to the existing `config.json` while keeping `oauth` and `oauth_subject` intact (`dot_email` must be `dotmail.com` or `*.dotmail.com`; `owner_email` must be the ChatGPT account owner's email that authenticates to SMTP):

```json
{
  "database": "state.sqlite3",
  "lease_seconds": 1800,
  "oauth": {
    "issuer": "https://login.example.com",
    "jwks_url": "https://login.example.com/jwks",
    "resource_url": "https://review.example.com/mcp",
    "scope": "bridge:worker"
  },
  "smtp": {
    "host": "smtp.example.com",
    "port": 465,
    "implicit_tls": true,
    "password_env_by_sender": {
      "owner@example.com": "BABOJUBUS_SMTP_PASSWORD"
    }
  },
  "workers": {
    "personal-dot": {
      "oauth_subject": "user-subject-id",
      "dot_email": "your-dot@dotmail.com",
      "owner_email": "owner@example.com"
    }
  }
}
```

- For STARTTLS, set `"implicit_tls": false` and the matching port (such as `587`).
- Provide `BABOJUBUS_SMTP_PASSWORD` **only** to the dispatcher or submitting CLI process. Never place SMTP credentials on the `worker` service.

### MCP Events (`bridge.work_available`)

When Dot Mail is not configured for a worker:
1. Refresh the `dot-bridge` custom MCP plugin in ChatGPT so event capabilities are loaded.
2. Separately ask Dot to subscribe to `bridge.work_available` and confirm the subscription succeeded.

### Channel selection semantics

- `auto` uses Dot Mail via SMTP when global `smtp` plus both `dot_email` and `owner_email` are configured for the worker, and active MCP Events subscriptions otherwise—with **no failover** after an attempt.

## 4. Optional local-agent integrations (independent)

### Register stdio `dot-bridge-dispatcher` MCP server

Use literal absolute paths for both `command` and `--config` (no `~`, relative paths, or shell interpolation). Add SMTP credential env vars in `env` only if using Dot Mail over MCP:

```json
{
  "mcpServers": {
    "dot-bridge-dispatcher": {
      "command": "/absolute/path/to/babojubus",
      "args": ["--config", "/absolute/private/path/to/config.json", "dispatcher"]
    }
  }
}
```

### Install the operational Agent Skill (optional)

Installing the operational `babojubus` skill is separate from registering MCP and provides workflow guidance only (it does not install the CLI, edit configs, or grant permissions):

```sh
npx skills add babo-jeonguk/BaboJUBus --skill babojubus
```
