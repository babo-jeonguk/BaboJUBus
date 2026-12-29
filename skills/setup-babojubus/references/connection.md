# Connection, Notifications, and Optional Integrations

Use the [private path and permission rules](installation.md). For an existing deployment merge only requested changes.

## 1. OAuth 2.1 configuration (ChatGPT Dot)

Set these values from the OAuth provider and the ChatGPT account:

- `oauth.issuer` and `oauth.jwks_url` — the provider's HTTPS URLs.
- `oauth.resource_url` — the public HTTPS URL of this Worker, ending in `/mcp`.
- `oauth_subject` — the account's stable `sub` claim, different for each Worker. Keep each Worker ID bound to its original account.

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

### HTTPS reverse proxy or tunnel
- Forward `/mcp` and `/.well-known/oauth-protected-resource/mcp` to the worker, by default `http://127.0.0.1:8731`. If the proxy runs on another host, restrict access to the worker port.
- Forward the `Host` of `oauth.resource_url`, including any explicit port.
- Install the custom MCP plugin in ChatGPT with OAuth selected.
- Preserve the owner’s existing Dot instructions when merging the template.

### GitHub access

Worker OAuth authenticates the bridge. GitHub permissions are independent. Leave them unchanged. The [Dot template](dot-instructions.md) covers when Dot may use them.

## 2. Local bearer-token mode (offline / local testing only)

For local MCP tests, use `token_env` and omit the OAuth settings.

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

Supply a unique random bearer token (`>= 32` characters) via the named environment variable only to the worker process, then run `"$cli" --config "$config" worker`.

## 3. Notification channels

Confirm in the user's ChatGPT account that Dot Mail is available. Notices carry only routing metadata, so Dot needs the `/mcp` connection with either channel.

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
- Provide `BABOJUBUS_SMTP_PASSWORD` **only** to the dispatcher or submitting CLI process.

### MCP Events (`bridge.work_available`)

For a Worker that uses Events:

1. Refresh the `dot-bridge` custom MCP plugin in ChatGPT so event capabilities are loaded.
2. Separately ask Dot to subscribe to `bridge.work_available` and confirm the subscription succeeded.

### Channel selection

`auto` uses Dot Mail when `smtp`, `dot_email` and `owner_email` are configured, and otherwise MCP Events. It keeps that channel after a failed attempt.

## 4. Optional local-agent integrations (independent)

### Register stdio `dot-bridge-dispatcher` MCP server

Use literal absolute paths. For standalone Dot Mail, supply the sender variable through the Dispatcher environment.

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

### Install other Agent Skills

To delegate tasks:

```sh
npx skills add babo-jeonguk/BaboJUBus --skill babojubus
```

To deploy or administer a Hub:

```sh
npx skills add babo-jeonguk/BaboJUBus --skill setup-babojubus-hub
```
