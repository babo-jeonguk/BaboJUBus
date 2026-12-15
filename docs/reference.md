# Configuration, CLI, and MCP Reference

This document covers configuration options, local bearer-token mode, CLI commands, MCP tools, notification channels, and troubleshooting for BaboJUBus.

## Configuration (`config.json`)

The default config path is `.babojubus/config.json` (override with `--config PATH`). Relative `database` paths are resolved next to `config.json`.

### Fields

| Field | Required | Default | Notes |
| --- | --- | --- | --- |
| `database` | No | `"state.sqlite3"` | SQLite database filename or path relative to `config.json`. |
| `lease_seconds` | No | `1800` | Claim lease duration in seconds (`60`–`86400`). |
| `workers` | Yes | — | Map of worker IDs (`1`–`80` chars: `[A-Za-z0-9][A-Za-z0-9_.-]*`) to worker definitions. At least one worker is required. |
| `oauth` | For `--oauth` | `null` | OAuth 2.1 verifier settings (`issuer`, `jwks_url`, `resource_url`, optional `scope` defaulting to `"bridge:worker"`). All URLs must use HTTPS without credentials, queries, or fragments; `resource_url` must end with `/mcp`. |
| `smtp` | For Dot Mail | `null` | Outbound SMTP settings (`host`, `port` default `465`, `implicit_tls` default `true`, `password_env_by_sender` map of sender email → env var name). |

Each entry under `workers.<worker_id>` accepts:

| Field | Notes |
| --- | --- |
| `token_env` | Environment variable name holding a static bearer token (at least 32 chars). Used in default bearer mode. Must be unique per worker. |
| `oauth_subject` | Stable JWT `sub` claim for that worker in `--oauth` mode. Must be unique per worker. |
| `dot_email` | Dot Mail inbox address (`dotmail.com` or `*.dotmail.com`). Must be paired with `owner_email` and unique per worker. |
| `owner_email` | ChatGPT account email that owns the Dot and authenticates to SMTP. Must be paired with `dot_email`. |

### Local bearer-token mode (without OAuth / Dot)

For offline testing or local MCP clients, keep a `token_env` worker in `.babojubus/config.json` (as in [config.example.json](../config.example.json)) and start the worker without `--oauth`:

```sh
export BABOJUBUS_BUSINESS_WORKER_TOKEN="$(.venv/bin/python -c 'import secrets; print(secrets.token_urlsafe(32))')"
.venv/bin/babojubus --config .babojubus/config.json worker
```

The worker listens on `http://127.0.0.1:8731/mcp` and requires `Authorization: Bearer <token>`.

### Dot Mail (SMTP, recommended)

Add `smtp`, `dot_email`, and `owner_email` to `.babojubus/config.json`:

```json
{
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

- `owner_email` must be the ChatGPT account email that owns the Dot. Your SMTP server must authenticate and send as that address. [Set up and use your Dot's email](https://help.openai.com/en/articles/20001732-set-up-and-use-your-dots-email)
- Set the mapped password variable (`BABOJUBUS_SMTP_PASSWORD` in this example) in your shell environment for CLI runs, or in the MCP server's `env` block when using `dot-bridge-dispatcher` over stdio.
- For STARTTLS, set `"implicit_tls": false` and the matching port (such as `587`).
- Emails carry only notification metadata and fixed text directing Dot to MCP. Dot still needs OAuth to read tasks through `/mcp`.

## Running in the background

Keep both `babojubus worker` and your HTTPS reverse proxy or tunnel running whenever Dot claims tasks or submits results.

### Linux (`systemd --user`)

Create `~/.config/systemd/user/babojubus-worker.service` (adjust paths and `--port` as needed):

```ini
[Unit]
Description=BaboJUBus MCP Worker
After=network-online.target
Wants=network-online.target

[Service]
Type=simple
WorkingDirectory=/path/to/BaboJUBus
ExecStart=/path/to/BaboJUBus/.venv/bin/babojubus --config /path/to/BaboJUBus/.babojubus/config.json worker --oauth --port 8731
Restart=on-failure
RestartSec=5

[Install]
WantedBy=default.target
```

If you run in bearer mode instead of `--oauth`, add `EnvironmentFile=/path/to/BaboJUBus/.babojubus/worker.env` (mode `0600`) with the worker token environment variables.

Run your HTTPS tunnel or reverse proxy as a companion service (for example `babojubus-tunnel.service` pointing at `http://127.0.0.1:8731` with `After=babojubus-worker.service`), then enable both to start automatically at boot:

```sh
systemctl --user daemon-reload
systemctl --user enable --now babojubus-worker.service
loginctl enable-linger "$USER"
```

Inspect logs or stop/disable the service:

```sh
journalctl --user -u babojubus-worker.service -f
systemctl --user disable --now babojubus-worker.service
```

### macOS and Windows

- **macOS:** Register `babojubus worker --oauth` and your tunnel/proxy client as `launchd` user agents in `~/Library/LaunchAgents/` with `RunAtLoad` and `KeepAlive`.
- **Windows:** Register both commands in Task Scheduler ("At log on" or "At startup") or run them through a local service manager.

## CLI commands

Global option: `--config PATH` (default `.babojubus/config.json`).

### `prepare`

Build one read-only task JSON object from selected Git files and optional local UTF-8 files.

- `--repo` must be the exact Git worktree root.
- `--role` accepts `reviewer` or `design-checker`. `--effort` accepts `medium` or `high` (default `high`).
- `--base` and `--head` are pinned to commit SHAs with Git object replacements disabled. `--head` defaults to `HEAD`. Pass the same SHA to both for a pre-implementation design check.
- Repeat `--include` for one or more distinct, normalized paths relative to the worktree root. Each path must name a regular Git file in at least one commit. Both entries are checked, so symlinks, directories, and gitlinks are rejected even if the other revision contains a regular file. Deleted files stay on the allowlist and appear in the patch without a head snapshot.
- `--instruction-file` supplies the UTF-8 task instruction, which must contain 1–16,000 characters after trimming. `.dot-bridge/diff.patch` starts with the base and head SHAs and has zero hunks for unchanged paths. Git's raw diff records must match the selected files exactly.
- Repeat `--artifact "ARTIFACT_PATH=LOCAL_FILE"` to attach uncommitted UTF-8 files. Destination paths must be distinct from the includes and the reserved diff path.
- Each task allows up to 100 paths and 512 KiB of UTF-8 artifacts, including snapshots, the diff and its preamble, and explicit attachments.

### `dispatch`

Register 1–6 ordered task payloads and request a notification. For a single authorized request, use Bash and pipe directly into the default stdin input.

```bash
set -e -o pipefail
repo="/path/to/repo"
request="/path/to/request.md"
config=".babojubus/config.json"
worker="personal-dot"
batch_id="review-round-1"
base="$(git --no-replace-objects -C "$repo" rev-parse --verify 'HEAD~1^{commit}')"
head="$(git --no-replace-objects -C "$repo" rev-parse --verify 'HEAD^{commit}')"

.venv/bin/babojubus prepare --repo "$repo" --project my-project \
  --role reviewer --instruction-file "$request" \
  --base "$base" --head "$head" --include "src/app.py" |
  .venv/bin/babojubus --config "$config" dispatch "$batch_id" --worker "$worker"
```

For generated requests or a multi-task batch, create the files inside a private temporary directory. This example uses the same pinned commits, config, and worker as above.

```bash
(
  set -euo pipefail
  umask 077
  work="$(mktemp -d "${TMPDIR:-/tmp}/babojubus.XXXXXXXX")"
  trap 'rm -rf "$work"' EXIT
  trap 'exit 129' HUP
  trap 'exit 130' INT
  trap 'exit 143' TERM
  chmod 700 "$work"

  printf '%s\n' 'Review the authorized application changes.' > "$work/app.md"
  printf '%s\n' 'Review the authorized test changes.' > "$work/tests.md"
  .venv/bin/babojubus prepare --repo "$repo" --project my-project \
    --role reviewer --instruction-file "$work/app.md" \
    --base "$base" --head "$head" --include "src/app.py" > "$work/app.json"
  .venv/bin/babojubus prepare --repo "$repo" --project my-project \
    --role reviewer --instruction-file "$work/tests.md" \
    --base "$base" --head "$head" --include "tests/test_app.py" > "$work/tests.json"
  batch_id="review-round-2"
  .venv/bin/babojubus --config "$config" dispatch "$batch_id" --worker "$worker" \
    --task "$work/app.json" --task "$work/tests.json" || {
      .venv/bin/babojubus --config "$config" status "$batch_id" || true
      # If dispatch failed before recording the batch, retry with the exact same payloads before EXIT removes "$work".
      exit 1
    }
)
```

- Omit `--task` or pass `--task -` to read one task JSON from stdin. Repeat `--task FILE` up to six times, in submission order.
- `--channel` defaults to `auto`, as does MCP `bridge_batch_send`.
- Check status and retry an uncertain submission with the original task payloads in their original order, the same worker and channel, and the same `batch_id`. Use the original generated files while the private directory still exists. Changed inputs conflict. Pass `--channel events` when retrying a batch submitted under the previous CLI default of `events`.

### `status`

Inspect task states, progress, results, and notification delivery attempts:

```sh
.venv/bin/babojubus --config .babojubus/config.json status review-round-1 --wait 120
```

- `--wait SECONDS`: polls until every task in the batch reaches `completed` or `blocked`, or until the timeout expires (`0` returns immediately).

### `dispatcher` and `worker`

- `babojubus [--config PATH] dispatcher`: runs the local dispatcher MCP server on stdio.
- `babojubus [--config PATH] worker [--port 8731] [--oauth]`: runs the worker Streamable HTTP MCP server on `127.0.0.1:<port>/mcp`.

## MCP tools

Both MCP servers expose server-level `InitializeResult.instructions`, parameter-level JSON Schema descriptions (including `Task` and `Result` fields), and `ToolAnnotations` so connected clients receive workflow rules and side-effect hints automatically on connect.

MCP database operations run off the async event loop. `bridge_get_task` uses a read-only SQLite transaction. `bridge_batch_status` uses a write transaction to expire claims.

### Dispatcher (`babojubus dispatcher`, stdio)

| Tool | Purpose |
| --- | --- |
| `bridge_batch_send` | Queue 1–6 ordered tasks for a worker and request notification (`channel` defaults to `auto`). Reuse `batch_id` on identical retry. |
| `bridge_ring_doorbell` | Manually re-notify a worker that has active tasks in a batch without creating work. Reuse `request_id` on identical retry. |
| `bridge_add_instruction` | Append a follow-up instruction to an active task, increment its `revision`, and request automatic notification. Shares the `request_id` change namespace with `bridge_reassign_task`. |
| `bridge_reassign_task` | Cancel an active task's current claim, increment its `revision`, move it to another worker's queue, and notify affected workers. Shares the `request_id` change namespace with `bridge_add_instruction`. |
| `bridge_batch_status` | Return task states, claims, progress, results, and notification attempts for a batch. Also requeues expired claims globally and clears their progress (`readOnlyHint=False`). |

### Worker (`babojubus worker`, Streamable HTTP)

| Tool | Purpose |
| --- | --- |
| `bridge_claim_tasks` | Lease up to 6 queued tasks (optionally filtered by `batch_id`), subject to the 6-active-lease cap per worker. Non-idempotent: repeating a lost response can claim additional tasks. |
| `bridge_get_task` | Read a live claim's instructions, `allowed_paths`, read-only artifacts, `revision`, lease expiry, and follow-up `updates` without renewing the lease (`readOnlyHint=True`). |
| `bridge_report_progress` | Replace progress text and renew the live claim lease by `lease_seconds`. Compare the returned `revision` against the reviewed revision. |
| `bridge_submit_result` | Submit `completed` or `blocked` for the current `revision` (`body` up to 100,000 chars). Identical `(claim_token, revision, result)` replays are idempotent; stale revisions or conflicting results are rejected. |

## Task states and notification channels

- **Task states:** `queued` → `claimed` → `completed` or `blocked`. Expired claims return to `queued` automatically.
- **Notification channels:**

| Channel | Behavior | `disabled` detail (zero attempts) |
| --- | --- | --- |
| `auto` | Use Dot Mail via SMTP when configured for the worker, otherwise use MCP Events. No failover after an attempt. | `SMTP is not configured for this worker and no MCP Events subscription is active.` |
| `smtp` | Use Dot Mail via SMTP only. | `SMTP notification is disabled.` |
| `events` | Use active MCP Events subscriptions only. | `No active MCP Events subscription.` |
| `none` | Suppress this notice and queue the tasks. | `Notification suppressed by channel=none.` |

SMTP is configured for a worker when global `smtp`, `dot_email`, and `owner_email` are present. A missing sender mapping or a missing or empty password records one failed `smtp` attempt, with zero SMTP connections and no MCP Events failover.

`bridge_add_instruction` and `bridge_reassign_task` use `auto` for each recipient, independent of the original batch channel. A reassignment can route the new assignment and a live former claimant's revocation through different transports.

A pending notice validates its worker against the current configuration before moving to `sending`, including with `channel=none`. If the assignee or a former claimant was removed, repair the configuration and replay the same change ID and arguments. The task change and original notice IDs are already committed. Replay returns stored receipts in order and routes any pending notices.

MCP Events admits up to eight active webhook subscriptions per worker, independently of the six-lease cap. Active subscriptions can renew or rotate keys at the limit. Legacy rows above the limit remain valid and may renew or be removed. Unsubscribe revokes both the active subscription and all its pending verifications. A superseded verification returns JSON-RPC `-32602` with the original request ID. Verification transport and challenge failures use `-32015`.

Each callback gets one five-second monotonic budget across DNS, address fallback, TLS, HTTP headers, and any challenge read (up to 4,096 bytes). Synchronous system DNS has no portable per-call timeout. DNS elapsed time counts against the budget, and an expired lookup prevents any connection attempt. Timed-out verification returns reason `timeout`; a timed-out delivery records a retryable `uncertain` attempt. Delivery processes subscriptions in groups of eight in expiry and ID order. A receipt uses the highest outcome across all attempts and recipients: `accepted`, then `uncertain`, then `failed`.

The queue commits before notification delivery. Tasks remain queued when a notice fails, is uncertain, or is disabled, including with `channel=none`.

## Troubleshooting

- **Notification remains in `sending`.** Delivery was claimed and may have been interrupted. Check your webhook or mail server logs before calling `bridge_ring_doorbell` with a new `request_id`.
- **Task finishes as `blocked` but includes review findings.** Workers that cannot confirm their subagent's model, reasoning effort, or run reference are instructed to submit `outcome: "blocked"` while still placing their findings in `result.body`.
- **`bridge_submit_result` fails with `Task revision changed`.** A follow-up instruction was added via `bridge_add_instruction`. Call `bridge_get_task` to read the latest `updates` and `revision`, then resubmit with the new revision number.
- **`bridge_claim_tasks` returns `[]` even though tasks are queued.** The worker already holds 6 active, unexpired leases across all batches. Submit results or wait for leases to expire before claiming more.
- **OAuth token rejected (`401`).** Verify the token uses `RS256`, `iss` matches `oauth.issuer`, `aud` matches `oauth.resource_url`, `scope` includes `oauth.scope`, `exp` is valid, and `sub` matches a worker's `oauth_subject`.
- **Reverse proxy or tunnel returns `421` / invalid `Host` error.** DNS rebinding protection only allows `127.0.0.1:<port>`, `localhost:<port>`, and the host from `oauth.resource_url`. Ensure your proxy or tunnel forwards one of those `Host` headers.
- **SMTP notification fails with `No SMTP credential is configured`.** Confirm the environment variable named in `smtp.password_env_by_sender` is set and non-empty in the process that runs `dispatch` or `dispatcher` (for stdio MCP, set it in the client's `env` block).
