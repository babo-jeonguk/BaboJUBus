# Configuration, CLI, and MCP Reference

Start with the [first task](../README.md#quick-test). Use `babojubus COMMAND --help` for syntax.

## Configuration (`config.json`)

Keep your configuration private (POSIX owner-only directory `0700` and file `0600`, no symlinks). Check Windows ACLs separately. Use absolute paths for services, manifests and approved submissions. Config lookup order is:

1. Explicit global `--config PATH` (before the subcommand). Relative paths start in the current directory.
2. `BABOJUBUS_CONFIG` environment variable (must be an absolute path after optional current-user `~` expansion; no `~user` expansion, blank values, or shell interpolation).
3. Platform per-user default:

| Platform | Default path | Notes |
| --- | --- | --- |
| Linux / WSL / POSIX | `$XDG_CONFIG_HOME/babojubus/config.json` or `$HOME/.config/babojubus/config.json` | Empty or relative `XDG_CONFIG_HOME` falls back to `$HOME/.config`. |
| macOS | `$HOME/Library/Application Support/babojubus/config.json` | Always under the user's `Library/Application Support`. |
| Windows | `%APPDATA%\babojubus\config.json` | Falls back to `<home>\AppData\Roaming\babojubus\config.json` if `APPDATA` is unset/empty; a malformed `APPDATA` errors. |

Relative database paths start beside the selected config. Commands do not search the checkout or fall back when a selected file is invalid.

### Upgrading from a checkout-local setup

For a compatible database, choose one way to keep using the former default `./.babojubus/config.json`.

- Pin `--config /path/to/BaboJUBus/.babojubus/config.json` (or `BABOJUBUS_CONFIG`) in scripts, `dot-bridge-dispatcher` MCP registrations, and background service units; **or**
- Stop all writers (`worker`, `dispatcher`, CLI runs), back up `config.json` and SQLite state (including any `-wal`/`-shm` sidecars), and move them together (or keep an absolute `database` path) to the new location. Never reassign an existing worker ID to a different principal.

If the database format is unsupported, pause submissions and reconcile outstanding work with the original release. Stop writers, senders and automatic restarts. Verify a private backup of the config, database and sidecars. Use a separate fresh queue and new IDs. Never edit the old format in place. Reconnect clients and test manual processing before enabling automatic delivery.

[Standalone migration](#migrate-a-stopped-standalone-queue) imports a stopped v2 queue into an existing Hub. It cannot upgrade an unsupported database.

### Fields

| Field | Required | Default | Notes |
| --- | --- | --- | --- |
| `database` | No | `"state.sqlite3"` | Use an absolute path or a path relative to the config directory. Omit in remote mode. |
| `lease_seconds` | No | `1800` | Claim lease duration in seconds (`60`–`86400`). |
| `completed_retention` | No | 7 days (`604800`) | Hub completed-task retention in positive whole seconds, or `null` to disable automatic content expiry. Booleans, non-integers and non-positive values are rejected. |
| `residual_reminder` | No | `true` | [Remind a Worker about remaining tasks](#residual-work-reminders) on a Hub. Omit in remote mode. |
| `workers` | Standalone or Hub | — | Map of worker IDs (`1`–`80` chars: `[A-Za-z0-9][A-Za-z0-9_.-]*`) to worker definitions. At least one worker is required. |
| `default_worker` | No | `null` | Standalone only. ID of the Worker for new work that [names no Worker](#worker-selection), under the `workers` key rules. Omit or set to `null` for no default. An ID that is not registered can still be read, but new work for it is refused. Hub and remote configs reject the key, even as `null`. |
| `oauth` | For `--oauth` | `null` | OAuth 2.1 verifier settings (`issuer`, `jwks_url`, `resource_url`, optional `scope` defaulting to `"bridge:worker"`). All URLs must use HTTPS without credentials, queries, or fragments; `resource_url` path must be `/mcp`. |
| `smtp` | For Dot Mail | `null` | Outbound SMTP settings (`host`, `port` default `465`, `implicit_tls` default `true`, `password_env_by_sender` map of sender email → env var name). |
| `mode` | No | `"standalone"` | Explicit `"standalone"`, `"hub"` or `"remote"`. Contradictory combinations of `hub`, `remote`, local storage or Worker/notification settings are rejected. |
| `hub` | For `mode: "hub"` | `null` | Required Hub settings: canonical HTTPS `origin`, separate protected `key_file`, and `listen` (`direct-tls` with `tls.cert_file`/`tls.key_file`, or `ingress` with `trusted_upstream: true` and a loopback `host` or `unix_socket`). Paths resolve relative to the config file. |
| `hub.node_credential_lifetime_days` | No | `90` | Hub only. Whole integer from `30` to `365` days for newly issued or renewed managed node credentials. Booleans, floats, strings and out-of-range values are rejected. Existing legacy records and already issued expiries are not reinterpreted. |
| `remote` | For `mode: "remote"` | `null` | Required remote node settings: canonical HTTPS `origin`, optional `ca_file`, and protected local `credential_file`. Remote configs forbid Hub database, key, local `workers`, OAuth, SMTP and lease settings. Paths resolve relative to the config file. |
| `remote.default_worker` | No | `null` | Remote only. Omit or set to `null` for no default. Otherwise use a case-sensitive ID matching the `workers` key rules. It receives new work that [names no Worker](#worker-selection). Invalid values fail config validation even with `--worker`. |

Each entry under `workers.<worker_id>` accepts:

| Field | Notes |
| --- | --- |
| `token_env` | Environment variable name holding a static bearer token (at least 32 chars). Used in default bearer mode. Must be unique per worker. |
| `oauth_subject` | Stable JWT `sub` claim for that worker in `--oauth` mode. Must be unique per worker. |
| `dot_email` | Dot Mail inbox address (`dotmail.com` or `*.dotmail.com`). Must be paired with `owner_email` and unique per worker. |
| `owner_email` | ChatGPT account email that owns the Dot and authenticates to SMTP. Must be paired with `dot_email`. |
| `display_name` | Optional label shown beside the Worker ID, 1–80 characters. Labels may repeat and never select a Worker. Every enrolled node can read them, so use an alias such as `Work` instead of personal data. Leading or trailing spaces, `@`, control and invisible characters, and any space other than the plain one are rejected. |

A release without `display_name` or the standalone `default_worker` rejects a config that contains the key, even as `null`. Upgrade every program that reads the config before adding one. Remove them before a rollback.

A standalone Dispatcher, a Worker service and a Hub read their config when they start. Restart them after changing `workers`, a label or the standalone default. A remote Dispatcher reads `remote.default_worker` again for each lookup.

### Local bearer-token mode (without OAuth / Dot)

For offline testing or local MCP clients, create a private config with a `token_env` worker (same shape as [config.example.json](../config.example.json)):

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

Set `config` to the absolute config path. Start the worker in a separate shell and securely give the client the same token.

```sh
export BABOJUBUS_PERSONAL_WORKER_TOKEN="$(python3 -c 'import secrets; print(secrets.token_urlsafe(32))')"
babojubus --config "$config" worker
```

The worker listens on `http://127.0.0.1:8731/mcp` and requires `Authorization: Bearer <token>`.

### Dot Mail (SMTP, recommended)

Add `smtp`, `dot_email`, and `owner_email` to your `config.json` (preserving your `oauth` settings and `oauth_subject`):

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

Keep SMTP secrets out of the worker environment. Run `doctor --json` in the submitting shell after configuring SMTP.

### Hub and remote node modes

Omitting `mode` selects standalone. For complete configuration examples follow [fresh Hub deployment](../skills/setup-babojubus-hub/references/deploy.md) or [remote enrollment](../skills/setup-babojubus/references/remote.md).

Remote nodes use the Hub for submissions, status and follow-ups. They open no local queue and run no Worker or notification sender. Keep the Hub key, database and service credentials on the Hub. A remote [profile lookup](#profiles-profilesjson) can require connectivity even before submission.

Use [remote commands](#remote) to check enrollment, [approval versions](#approval-versions) to verify a destination and [retries](#retries) to reconcile interrupted submissions.

## Profiles (`profiles.json`)

Choose one selector per task. Put the objective and reporting requirements in the instruction file.

| Selector | Request |
| --- | --- |
| `--model ID [--effort LEVEL]` | Listed model and supported effort. Defaults to that model’s catalog default. |
| `--profile NAME` | Preset model and effort. Built-ins `reviewer`, `design-checker` and `analyst` request `gpt-6.3-astra` with `high` effort. |

Run `babojubus --config PATH profiles list [--json]` to inspect the effective ID, model, effort and source in ID order. Use the same config for preparation. Each name selects one whole entry, in this order.

1. **Local** (`local`). Save `profiles.json` beside the Dispatcher config or select a replacement local file with the global `--profiles-file /absolute/path/to/profiles.json`. Validate the local file with `doctor --profiles`.
2. **Hub** (`shared`). To publish a catalog, set `"shared_profiles_file": "shared-profiles.json"` inside the Hub config's `hub` object. Relative paths start at the Hub config directory. Restart the Hub after changing its config. The Hub reads the specified file on each lookup, so replacing its contents takes effect on the next request. Every enrolled node can read all entries. Keep private presets in a separate file. The Hub publishes an empty catalog when this setting is omitted. Back up the file separately from the queue.
3. **Built-in** (`builtin`). Any name above can override a built-in. A local entry without effort uses `high`, even when the shared entry specifies `medium`.

Explicit models skip profile resolution. Local hits work offline. Standalone uses only local and built-in entries.

Remote listing and batches with a local miss fetch the shared catalog once. Only the destination is sent. Upgrade the Hub first. A required lookup fails if the Hub is unreachable, incompatible or returns invalid data.

When a lookup needs the config, a missing path selected by `--config` or `BABOJUBUS_CONFIG` fails. An absent platform default allows standalone preparation. A missing explicit profile file also fails.

Both files use strict UTF-8 JSON with unique keys, up to 64 KiB and 100 profiles each. For example, a Hub operator can share the following presets.

```json
{
  "version": 2,
  "profiles": {
    "reviewer": {"model": "gpt-6.2-astra", "effort": "medium"},
    "paper-compare": {"model": "example-model-v2", "effort": "high"}
  }
}
```

- `version` must be `2`; `profiles` is required. Unknown fields, wrong types, explicit nulls and blank values are rejected. `role` is rejected even when null.
- Version 1 catalogs are rejected with a redacted migration diagnostic: retain each wanted `model`/`effort` tuple (default `effort` `high`), remove `role`, move any intended framing into task instructions, bump `version` to `2`, and validate.
- Profile IDs use the same case-sensitive 1–80 character ASCII ID syntax as workers. `model` is a required opaque ID matching `[A-Za-z0-9][A-Za-z0-9._-]{0,127}`; `effort` defaults to `high` and uses the bounded lowercase effort-ID syntax `[a-z][a-z0-9_-]{0,31}`.
- The private profile catalog must be a regular file with no symlink or `..` traversal. On POSIX the parent directory must be owned by the current user with mode `0700` and the file owned by the current user with mode `0600`; other platforms do not claim POSIX or Windows ACL verification.


Custom profiles can request hidden models. Known models require supported efforts. Unknown model IDs in custom profiles or raw tasks remain unverified requests. Preparation freezes the selected values. `profile_id` records the preset name only. Later catalog changes cannot alter submission.

## CLI commands

Place global options before the subcommand. Use `--config PATH` (overrides `BABOJUBUS_CONFIG` and the platform per-user default) and `--profiles-file PATH` (explicit absolute profiles catalog path; defaults to `profiles.json` beside the selected config path).

Use the global `--json-errors` flag before the subcommand for machine-readable argument and command errors on stderr (exit 2). The envelope is `{"error":{"code":"UNKNOWN_BATCH","retryable":false}}`. A submission that ends in `REMOTE_OUTCOME_UNKNOWN` adds `worker`, the ID it was sent to. Codes include `INVALID_ARGUMENTS`, `CONFIG_INVALID`, `INVALID_INPUT`, `INVALID_SUBMISSION`, `WORKER_REQUIRED`, `WORKER_RESOLUTION_UNSUPPORTED`, `WORKER_DISCOVERY_UNSUPPORTED`, `UNKNOWN_WORKER`, `WORKER_SUSPENDED`, `UNKNOWN_BATCH`, `BATCH_CONFLICT`, `DATABASE_ERROR`, `IO_ERROR` and `GIT_TIMEOUT`. Stop on these errors. `retryable` is `true` only for `REMOTE_UNAVAILABLE`, a lookup without a readable reply, and `HUB_LOCK_BUSY`, a Hub start that met a brief status check. Repeat the same command after them. A lost response needs separate recovery. Delivery outcomes remain part of successful submission responses.

### `doctor`

Run `babojubus doctor` for text or `babojubus --config "$config" doctor --json` for a report with `ok`, `config`, `workers`, `oauth_workers` and `checks`. Exit 1 indicates failed checks and still writes the report to stdout. Exit 0 means all performed checks passed.

The command checks the config path, POSIX ownership and permissions before loading the file. It applies the same size, unique JSON key and schema checks as `submit`. Failures report `CONFIG_INVALID`. It also checks OAuth subject availability and configured SMTP sender credentials in the current environment.

`oauth_workers` lists IDs with both global OAuth configuration and a subject. Mixed authentication passes with `OAUTH_PARTIAL`. Check the target ID even on exit 0. Use a canonical path without symlinks or parent traversal. Fresh server-confirmed identity proves only the current authenticated request, not that the credential will remain valid or keep renewing.

Add `--profiles` to also validate the profiles catalog locally. It reports `PROFILES_VALID` with a profile count, `PROFILES_INVALID` on a malformed, legacy-version, or unsafe catalog, or `PROFILES` skipped when the optional default catalog is absent. Values and raw validation errors are not printed; an explicit `--profiles-file PATH` must exist and be valid.

A valid remote config adds `remote_default_worker` to the JSON report, and a valid standalone config adds `standalone_default_worker`. Each shows the configured ID or `null`. In standalone mode an ID that is not registered fails with `DEFAULT_WORKER_NOT_REGISTERED`. In remote mode only the Hub knows its registrations, so check them with [`workers list`](#list-workers).

The check opens no database and makes no network requests. Service health, HTTPS and delivery remain unverified. Windows ACLs require separate inspection. A missing SMTP password in the current shell does not establish what a running dispatcher inherited.

### `models`

`babojubus models [--json] [--include-hidden]` lists the bundled catalog version, IDs and supported efforts offline. Hidden models remain unavailable for direct selection. Check actual availability with the runtime.

### `hub`

Use `mode: "hub"` and an owner-only key file. Only one Hub can serve a database, also when configurations reach it through a symlink. An earlier release locks the configured path instead. If any configuration uses such a symlink, confirm that every Hub process has ended before you upgrade or roll back. `hub status` reports `configured`, `reachable`, `ready` and `origin` without opening the database. Verify public HTTPS separately.

Opening a compatible encrypted Hub v2, v3 or v4 database with its original key authenticates it and upgrades the schema to v5 while preserving the Hub ID and data. Earlier releases refuse a v5 database, so stop every process of the earlier release and [back up](#prepare-and-back-up) first. The Hub rejects plaintext and unsupported databases unchanged. A stopped standalone queue requires a separate [staged import](#migrate-a-stopped-standalone-queue).

- `hub init-key` creates a random 32-byte key at `hub.key_file` for a fresh database. Use a dedicated owner-only directory. The command creates a new `0600` file exclusively and reports only creation status. Existing databases require their original key.
- `hub start` opens the protected Hub store, reuses the existing Worker MCP/OAuth and notification wiring, and serves the versioned node identity routes (`/hub/v1/nodes/enroll`, `/hub/v1/nodes/whoami`, `/hub/v1/nodes/renew`) beside `/mcp`. Direct TLS requires certificate and key; ingress mode requires explicit `trusted_upstream` and a loopback or Unix-socket upstream. Access logging is disabled and unexpected errors return fixed messages.
- `hub invite --output FILE [--ttl SECONDS]` writes a single-use invitation to a new private file (`0600` in a `0700` directory). Transfer it securely. Standard output contains metadata only.
- `hub rotate NODE_ID --output FILE [--ttl SECONDS]` issues a same-node replacement invitation. Use it only for an active node that needs manual replacement, such as an expired offline node or lost local credential; routine renewal is automatic. A revoked node cannot be rotated. The old credential is valid only until expiry, revocation or a finished exchange, not indefinitely until redemption.
- `hub credential-health [--public-cert FILE] [--summary]` is a local operator-only read-only check, never an HTTP route. It opens the existing Hub database read-only without creating or migrating it, reports node lease state and `last_unused_invite_expires_at`, reads the configured direct-TLS `tls.cert_file` date without reading the private key, and checks a supplied public certificate copy for an ingress terminator.

```sh
babojubus --config /absolute/private/hub.json hub invite --output /absolute/private/invite.txt
babojubus --config /absolute/private/remote.json remote connect < /absolute/private/invite.txt
```
- `hub nodes` lists node IDs, state, generation, timestamps and pending invitation expiry without secrets. `hub revoke NODE_ID` immediately denies the node, removes its verifier and invalidates outstanding recovery invitations across restarts while leaving accepted tasks and ownership mappings intact.

If enrollment loses its response or the credential cannot be saved, inspect `hub nodes` and rotate or revoke. Never replay the invitation.

For offline operations follow [hub backup](#prepare-and-back-up), [hub restore](#test-restore-and-reconciliation), [hub migrate-standalone](#migrate-a-stopped-standalone-queue) or [encrypted environment backups](../skills/setup-babojubus-hub/references/recovery.md#encrypted-environment-backups).

### Suspend a Worker

Suspend a Worker when its account or token may be compromised. Run these commands on the Hub host, with the Hub key. The Hub can be running or stopped, and no restart is needed.

```sh
babojubus --config /absolute/private/hub.json hub workers suspend WORKER_ID
babojubus --config /absolute/private/hub.json hub workers list
```

`hub workers list` is for the operator and returns a JSON array ordered by Worker ID. It includes suspended Workers that are no longer in the configuration. Dispatchers use [`workers list`](#list-workers) instead.

```json
[{"worker_id": "personal-dot", "configured": true, "state": "suspended"}]
```

`state` is `active` or `suspended`. `active` means only that the Worker is not suspended, not that it can sign in. `suspend` and `resume` return the same three fields plus `changed`. Repeating a command succeeds with `"changed": false`.

| Error | Meaning |
| --- | --- |
| `UNKNOWN_WORKER` | The ID is neither configured nor suspended. Nothing changed and nobody was suspended. |
| `WORKER_NOT_CONFIGURED` | A suspended Worker is missing from the configuration. Restore its entry before resuming it. |
| `HUB_DATABASE_MISSING` | There is no Hub database at the configured path. |
| `HUB_SCHEMA_UPGRADE_REQUIRED` | The database has an older format. Stop the Hub, then start it with the current release. |
| `HUB_DATABASE_INVALID` | The database is damaged, unsupported, does not match the key or has another hard link. |

Suspend a Worker before removing it from the configuration. Removing the entry alone does not stop a running Hub, and it does not lift a suspension.

While a Worker is suspended:

| Who | What they see |
| --- | --- |
| The Worker | Every task tool and event method fails with `Worker access is suspended.` This includes repeating a result that was already accepted. Connecting and listing tools still work. |
| Task owners | A new submission fails with `WORKER_SUSPENDED` and leaves nothing in the queue. Moving a task to the Worker fails with the same code and leaves the task as it was. Repeating a submission or reassignment that the Hub already accepted still returns its receipt. Reminders and instructions for work that the Worker already holds still succeed. Existing work stays `queued` with its last reported progress and no lease. New notices are `disabled` with `Notification suppressed while Worker access was suspended.` |
| Other Workers | Nothing changes. |

Suspending also closes the Worker's open notices. A `pending` notice becomes `disabled`, and so does a `sending` notice without a delivery attempt. An attempt that was still open becomes `uncertain`. A `sending` notice with such an attempt becomes `accepted` if another of its attempts was acknowledged, otherwise `uncertain`. A `sending` notice whose attempts had all ended becomes `accepted`, `uncertain` or `failed`, in that order of precedence. Check the attempts of each notice to find every send with an unknown outcome. A closed notice of [expired](#protected-hub-storage-and-retention) work is removed unless it or one of its attempts is `uncertain`. Accepted answers stay available to their owner. An owner can reassign held work to another Worker. The Hub never does that on its own.

Before resuming, complete the [account recovery steps](../skills/setup-babojubus-hub/references/operations.md#worker-access). Then lift the suspension:

```sh
babojubus --config /absolute/private/hub.json hub workers resume WORKER_ID
```

After `resume`, the Worker claims its unfinished work again with a new token and subscribes again for MCP Events. Old claim tokens, subscriptions and notices never come back, and the Hub does not announce waiting work. Send a reminder with a new request ID if the Worker needs one.

### Audit a Worker's access

Use `hub audit` to see when the Hub gave a Worker access. Run it on the Hub host with the Hub key, while the Hub is running or stopped. No node, Worker or network route can read this history.

```sh
babojubus --config /absolute/private/hub.json hub audit --worker WORKER_ID \
  --from 2026-01-02T09:00:00Z --until 2026-01-02T10:00:00Z
```

The window, `--limit` and `--cursor` work as in [`results`](#results). The Worker may already be missing from the configuration.

```json
{
  "worker": "personal-dot",
  "from_utc": "2026-01-02T09:00:00Z",
  "until_utc": "2026-01-02T10:00:00Z",
  "events": [
    {"sequence": 41, "at": "2026-01-02T09:12:30Z", "kind": "claim_granted", "worker": "personal-dot", "subject": "batch-0123456789abcdef0123456789abcdef:1", "expires_at": null}
  ],
  "coverage": {"complete": true, "reasons": [], "age_seconds": 2592000, "max_rows": 10000},
  "next_cursor": null
}
```

| `kind` | `subject` | What happened |
| --- | --- | --- |
| `claim_granted` | Hub task ID | The Worker claimed the task. This does not show that it read any content. |
| `subscription_added`, `subscription_renewed`, `subscription_rotated` | Subscription ID | A webhook subscription was verified and stays valid until `expires_at` unless a later event ends it. |
| `subscription_removed` | Subscription ID | The Worker removed a live subscription. |
| `worker_suspended`, `worker_resumed` | `null` | An operator changed the [suspension](#suspend-a-worker). Suspending ends every claim and subscription without a separate event for each. |

The history holds no task content, answers, tokens, webhook addresses, signing secrets or batch names. It does not record reads, progress, failed sign-ins or empty claims. For what a Worker submitted, each owner uses [`results`](#results).

The Hub keeps events for 30 days and at most 10,000 events across all Workers. Neither limit is configurable, and `completed_retention` does not affect them. `complete` is `false` when part of the window may be missing.

| Reason | Meaning |
| --- | --- |
| `before_tracking` | The window starts before this database began recording. |
| `restored_history` | The window starts before a restored database went back into service. |
| `age_limit` | The window starts more than 30 days ago. |
| `row_loss` | Events from the window or later were removed or were never recorded, for example by the row limit or a standalone import. |

### `remote`

Use `mode: "remote"` and a private credential directory (`0700`). Check the printed HTTPS origin before entering the invitation. Use system trust or a configured CA. Redirects, certificate errors and identity mismatches stop enrollment.

| Command | Effect |
| --- | --- |
| `remote connect [--restore-node NODE_ID --expect-hub-id HUB_ID]` | Read hidden input or protected stdin. Confirm identity through `whoami` before storing a `0600` credential bound to the config path, origin, Hub and node. The two restore options must be used together and apply only to the operator stale-restore ceremony; see [recovery](../skills/setup-babojubus-hub/references/recovery.md#stale-hub-backup-restore). See [enrollment recovery](#hub) if interrupted. |
| `remote maintain [--summary]` | Reconcile an interrupted renewal or renew this node credential once, then report the credential and verified peer-certificate expiry report. Exit codes and report fields are below. |
| `remote credential-health [--summary]` | Return the same report read-only, without locking, writing, renewing or sending work. It still requests one verified live `whoami` and peer-certificate observation. |
| `remote status` | Show local credential state separately with exactly the seven fields (`origin`, `local_credential`, `hub_id`, `node_id`, `protocol_version`, `server_confirmed`, `error`). Exit 0 only for fresh server confirmation, otherwise 1. It writes a fixed redacted warning to stderr where known and performs no batch lookup. It is unchanged by the health report. |
| `remote disconnect` | Remove only the bound local credential and renewal state. Leave config, mode and Hub data intact. Removal failure returns a nonzero exit. Revoke lost devices on the Hub. |

### Credential and certificate health

`remote maintain`, `remote credential-health`, `hub credential-health` and remote stdio MCP `bridge_connection_health()` share one report format.

A legacy Dispatcher credential upgrades on its first live exchange when both sides support managed leases. Managed credentials renew when one third of their lifetime remains. The default lifetime is 90 days, so renewal opens at 30 days remaining. Only one credential is valid at a time. Expiry, revocation or a finished exchange invalidates the old credential. An offline managed node whose credential expired cannot self-renew. The operator confirms it is active and runs `hub rotate`. A compromised node is revoked instead.

The report has these exact fields:

```json
{
  "version": 1,
  "role": "dispatcher",
  "outcome": "warning",
  "checks": [
    {
      "subject": "node",
      "code": "NODE_DUE",
      "severity": "warning",
      "days_left": 29,
      "node_id": "node.example",
      "generation": 3
    },
    {
      "subject": "peer_tls",
      "code": "TLS_EXPIRING",
      "severity": "warning",
      "days_left": 20
    }
  ],
  "last_unused_invite_expires_at": null
}
```

- `version` is `1`. `role` is `hub` or `dispatcher`.
- `outcome` is the worst severity in `ok`, `warning`, `unverified`, `failed` order. Severity order is `ok < warning < unverified < failed`.
- Each check has `subject` (`node`, `peer_tls`, `hub_tls`, `public_tls`), `code`, `severity` (`ok`, `warning`, `unverified`, `failed`) and non-negative integer `days_left` or `null`.
- A `node` check also has the confirmed `node_id` and `generation` where available. `bridge_connection_health()` returns only this Dispatcher's own confirmed node data, never Hub inventory.
- `last_unused_invite_expires_at` is a Unix timestamp or `null`. Hub reports include the authenticated maximum over unused invitations. Dispatcher reports use `null`.
- `days_left` is `max(0, ceil(remaining seconds / 86400))`. Node days use the verified Hub server time and lease decision. Certificate days use trusted system UTC.
- Certificate checks fail at zero or past expiry. They fail at 7 days or less, warn at 30 days or less, and otherwise pass.
- A node lease due at the Hub's one-third threshold warns early. It fails within 7 days remaining.
- A legacy node warns until exchanged. A revoked node reports `NODE_REVOKED` with severity `ok`.
- With `--summary`, standard output is the redacted summary: `{"version":1,"role":"hub|dispatcher","outcome":"...","checks":[{"code":"...","severity":"...","days_left":null,"count":1}]}` with checks sorted by code. It omits node IDs, paths, URLs, configuration and certificate data.
- Without `--summary`, fixed guidance lines go to stderr. `remote maintain` also writes `RENEWED generation=N` to stderr after a successful renewal, including with `--summary`.
- `remote credential-health` is read-only. It creates no directory, lock, state file or renewal. It changes no credential.
- `remote maintain` renews only when legacy or due. It reports after reconciliation.
- `bridge_connection_health()` is exposed only by remote mode stdio `babojubus dispatcher`. It takes no parameters, is annotated read-only and never renews. Standalone Dispatcher and Worker servers do not expose it.
- `doctor`, `prepare`, dry runs and `hub status` stay offline. They never create or change credential state.
- Other JSON contracts stay unchanged. `remote status` keeps its seven fields and success rule. Work request and response JSON, `doctor --json`, `hub status`, `hub nodes` and MCP mutation and status receipts keep their shapes.

| Code | Severity | Meaning and next action |
| --- | --- | --- |
| `OK` | `ok` | Check passed. No action. |
| `NODE_DUE` | `warning` or `failed` | Node credential is nearing expiry. Bring the private path online and run `remote maintain`. Failed when 7 days or less remain. |
| `NODE_LEGACY` | `warning` | Automatic expiry is not verified. Upgrade both the Hub and this Dispatcher, then run `remote maintain`. Finish this first exchange before switching between releases; the Dispatcher switch probe refuses an unmanaged credential. |
| `RENEWAL_PENDING` | `unverified` | Renewal was interrupted. Keep the credential files; restore the original private path and run `remote maintain`. |
| `NODE_AUTH_REQUIRED` | `failed` | Node access was rejected. Check `hub nodes` with the operator. If active, issue a same-node replacement with `hub rotate NODE_ID --output FILE` and use `remote connect`. If revoked, stop. |
| `NODE_EXPIRED` | `failed` | The recorded expiry has passed; confirm with the operator. |
| `GENERATION_CONFLICT` | `failed` | The recorded node generation changed unexpectedly. Stop and verify it with the operator; revoke the node and tunnel if compromise is suspected. |
| `TLS_EXPIRING` | `warning` or `failed` | The checked certificate expires in `days_left` days. Renew it at its terminator, reload it, and repeat the verified check. Failed at 7 days or less or expired. |
| `TLS_UNVERIFIED` | `unverified` | The certificate or hostname could not be verified. Check the original hostname, CA, clock and tunnel. Do not disable verification. |
| `CERT_NOT_CHECKED` | `unverified` | No verified certificate date is available. Check the configured terminator certificate before relying on this report. |
| `DESTINATION_CHANGED` | `failed` | The Hub or node is not the approved destination. Restore the original binding; no work was sent. |
| `NODE_REVOKED` | `ok` | The node is revoked. |
| `NODE_CREDENTIAL_MISSING` | `failed` | No local node credential is available. Restore the approved private binding. |
| `NODE_STATE_UNVERIFIED` | `unverified` | Local credential files or their lock could not be verified. Keep them; check owner, mode and directory, then repeat. |
| `HUB_UNREACHABLE` | `unverified` | The Hub could not be reached over verified HTTPS. Check the private path, tunnel and Hub, then retry. |
| `HUB_BUSY` | `unverified` | The credential lock or Hub is busy. Retry later. |
| `HUB_RESPONSE_INVALID` | `unverified` | The Hub returned an invalid response. Check the Hub and tunnel, then retry. |
| `HUB_STORAGE_UNVERIFIED` | `unverified` | The Hub storage inventory could not be verified. Check the database, key and WAL state without changing them. |

The health commands use these exit codes:

| Exit | Meaning |
| --- | --- |
| `0` | Checked OK; `remote maintain` completed without actionable warning. |
| `1` | Actionable failure, expired credential or certificate, or critical result (`outcome: failed`). |
| `2` | CLI misuse or invalid command configuration (normal argument/config error). |
| `3` | Warning: expiring certificate within 30 days, node lease due at the Hub renewal threshold (including 30 days or less), legacy node or advisory result. |
| `4` | Unverified result other than the retryable codes below, including a missing certificate date or missing ingress public certificate evidence. Takes precedence over a warning. |
| `5` | Retryable busy or outage with no work sent (`HUB_UNREACHABLE` or `HUB_BUSY`). Also takes precedence over a warning. |

When several checks exist, a `failed` check gives exit `1`. Otherwise any `unverified` check gives exit `5` when a check code is `HUB_UNREACHABLE` or `HUB_BUSY`, and exit `4` otherwise. Otherwise a `warning` gives exit `3`. Otherwise the exit is `0`. `remote status` keeps its separate success criterion and JSON fields.

### `prepare`

For [one task](../README.md#quick-test) supply `--project`, one selector, `--instruction-file` and at least one `--include`. Default output is local v2 task JSON. On POSIX, `--output-workspace` saves private numbered files and prints `work` and `task` (ordered `tasks` for batches).

| Input | Contract |
| --- | --- |
| `--repo` | Exact Git worktree root |
| `--at REF` | Single existing commit, equivalent to equal base and head pins |
| `--base A [--head B]` | Comparison with head defaulting to `HEAD`. Choose this or `--at`. |
| `--include PATH` | Distinct literal paths to committed regular files. Unchanged files come from head. Deleted files appear in the patch. Directories, symlinks and submodules are excluded. |
| `--artifact "PATH=FILE"` | Add a local UTF-8 attachment at a distinct relative destination. |
| `--indexed` | Force indexed artifact reads even when artifacts fit 512 KiB. Larger prepared snapshots are indexed automatically. For indexed tasks, `get_task` returns an `artifact_index` (exact path and UTF-8 byte size) with `artifacts={}`; the parent alone reads bounded UTF-8 byte ranges with `bridge_read_artifact`. |
| `--instruction-file` | UTF-8, 1–16,000 characters after trimming |

Check the commit pins and use up to 100 normalized repository-relative POSIX paths without `..`, backslashes or control characters.

- Above 512 KiB of combined UTF-8 artifacts, including attachments and `.dot-bridge/diff.patch` with both commit SHAs, preparation selects indexed reads. Omitting `indexed` or setting it to `false` keeps this automatic behavior. Set it to `true` to force indexing.
- Preparation stops collecting artifacts above 2 MiB. Indexed and workspace tasks must also fit 2 MiB after serialization, including metadata and JSON escaping.

For 1–6 ordered tasks, use `--tasks-file` with `--output-workspace`. Share one worktree and source pair. Set per-task options only in the spec. Choose `profile` or `model` with optional `effort` per entry. Omit nulls and extra fields. Use unique keys. Relative instruction and attachment files resolve beside the spec.

Save this as `tasks.json` alongside the two requests and draft notes.

```json
[
  {
    "project": "my-project",
    "model": "gpt-6.3-astra",
    "effort": "high",
    "instruction_file": "app-review.md",
    "include": ["src/app.py"]
  },
  {
    "project": "my-project",
    "profile": "design-checker",
    "instruction_file": "test-review.md",
    "include": ["tests/test_app.py"],
    "artifacts": [{"path": "test-notes.md", "file": "draft-test-notes.md"}]
  }
]
```

<a name="review-access"></a>

### Task access

Use the supplied snapshot as the primary source, including when tasks start automatically. `allowed_paths` limits payload keys. `committed_paths` lists candidates for supplementary checks. Independent verification requires a trusted basis outside task declarations and patch headers.

| Situation | Source policy |
| --- | --- |
| Default or snapshot-only request | Snapshot only |
| Independent verification of repository, pinned SHAs and exact `committed_paths` | Snapshot + read-only connected GitHub |
| Missing paths, uncertain origin, pins or access | Snapshot only, report limitation |
| Uncommitted changes, attachments or `.dot-bridge/diff.patch` | Snapshot only |
| Conflicting versions | Keep separate, preserve snapshot |

When the task allows supplementary checks and a GitHub read is necessary, use the same repository and pinned commits. Read removals at base and additions or changes at head. Clear delegation covers these checks. Unpushed commits, unsupported pins and missing private access all require using only the supplied snapshot. Report conflicting versions, limitations and any need for a new snapshot.

The approved scope stays fixed across instructions and updates. Dot must treat task materials as read-only. Do not run project commands, make changes or request credentials. See [data boundaries](architecture.md#data-boundaries).

### Worker selection

`dispatch`, `manifest` and a raw `bridge_batch_send` choose the first of these that applies as the Worker for new work:

| Worker | `reason` |
| --- | --- |
| The ID you pass | `explicit` |
| [`remote.default_worker`](#fields), in remote mode | `remote_default` |
| [`default_worker`](#fields), in standalone mode | `standalone_default` |
| The only registered Worker, in the standalone config or on the enrolled Hub | `sole_registered` |

`workers resolve`, or `bridge_resolve_worker` over MCP, shows the choice without `--worker` before you share anything. It stores and sends no work.

```sh
babojubus --config "$config" workers resolve
```

```json
{"worker": "personal-dot", "reason": "sole_registered"}
```

This shows which ID would be used, not whether the Worker is available. An offline or suspended Worker still counts as registered, and a default is returned even if it is not registered. The choice never moves to another Worker because one is unavailable. It does not use earlier batches or task content.

| Error | What to do |
| --- | --- |
| `WORKER_REQUIRED` | Several Workers are registered and nothing selects one. [List them](#list-workers) and pass the exact ID of one. |
| `WORKER_RESOLUTION_UNSUPPORTED` | The Hub is an earlier release without this lookup. Pass an explicit ID, set `remote.default_worker` or upgrade the Hub. |
| `WORKER_DISCOVERY_UNSUPPORTED` | The Hub does not offer the Worker list. Ask its operator for the exact ID or upgrade the Hub. Work with an explicit ID, a default or a single registered Worker does not need the list. |
| `UNKNOWN_WORKER` | The selected ID is not registered. The queue accepted no work. If it is the default, correct or clear the default. |
| `WORKER_SUSPENDED` | The Hub operator [suspended](#suspend-a-worker) the selected Worker. The queue accepted no work. Wait for the operator or approve another Worker. A Hub from an earlier release accepts and holds the work instead. |

A submission returns the `worker` it was sent to with the batch ID and notice.

Of these choices only `sole_registered` on a remote node contacts the Hub. Connection, credential and destination errors keep their own codes, and none of them switches queues. Reminders and reassignments always need an explicit ID.

#### List Workers

`workers list`, or `bridge_list_workers` over MCP, shows the Workers you can choose from. It opens no queue, sends no work and changes nothing.

```sh
babojubus --config "$config" workers list
```

```text
Configured default: personal-dot
personal-dot [registered, not suspended] [default]
  Display name: "Personal"
work-dot [suspended, unavailable]
  Display name: "Work"
```

`workers list --json` and the MCP tool return the same document:

```json
{
  "workers": [
    {"worker_id": "personal-dot", "display_name": "Personal", "suspended": false, "is_default": true},
    {"worker_id": "work-dot", "display_name": "Work", "suspended": true, "is_default": false}
  ],
  "default_worker": "personal-dot",
  "default_missing": false
}
```

- The list holds the Workers in the running configuration of the standalone queue or the enrolled Hub, sorted by ID. The order carries no preference. A Worker that is not suspended can still be offline.
- Choose by `worker_id`. A `display_name` is text from the registry owner. It can be missing or repeated.
- `default_worker` and `is_default` come from your own config, never from the Hub. A single registered Worker is not marked as default unless you configured it.
- `default_missing: true` means that the default is not registered. Correct it or pass an explicit ID.
- A Worker can be suspended or removed after you list it. The queue checks again at submission.

A Hub reply with missing, unexpected or invalid list fields fails with `REMOTE_HUB_ERROR`. An interrupted lookup or a reply that cannot be read as a JSON object fails with `REMOTE_UNAVAILABLE`, and you can repeat it.

#### Set a default

Each config keeps its own default, and no command changes it. `--worker` and the `worker` parameter apply to one submission and leave the default as it is.

1. Edit the config. In standalone mode set the top-level `default_worker`. On a remote node set `remote.default_worker`. To clear it, remove the key or set it to `null`.
2. Restart a running standalone Dispatcher.
3. Run `doctor --json`, then `workers list`. A default you set must be registered and not suspended. After clearing it, the list shows `Configured default: (none)`.
4. Run `workers resolve`. With a default, compare the ID and `reason`. Without one, expect `sole_registered` for a single registered Worker and `WORKER_REQUIRED` for several.

```json
{
  "default_worker": "personal-dot",
  "workers": {
    "personal-dot": {"display_name": "Personal", "token_env": "PERSONAL_DOT_TOKEN"},
    "work-dot": {"display_name": "Work", "token_env": "WORK_DOT_TOKEN"}
  }
}
```

### `dispatch`, `manifest`, and `submit`

`dispatch` and `manifest` accept `--worker ID` or [select the Worker](#worker-selection). `submit` uses the Worker in the manifest.

Use the spec above with a repository containing the selected paths and two commits. Replace the paths and choose an unused batch ID.

```bash
cli="/absolute/path/to/babojubus"
config="/absolute/private/path/to/config.json"
repo="/path/to/repo"
spec="/path/to/private/requests/tasks.json"

"$cli" --config "$config" prepare --repo "$repo" --base 'HEAD~1' --head HEAD \
  --tasks-file "$spec" --output-workspace
```

Set `work` to the printed directory. Record the destination and task order locally.

```bash
"$cli" --config "$config" manifest --work "$work" --cli "$cli" \
  --batch-id "review-round-1" --worker "personal-dot" --channel "auto" \
  --task "$work/task-1.json" --task "$work/task-2.json"
```

Check the selected Worker ID in `manifest.json`. Inspect the manifest and both tasks for scope, destination and secrets. Set `manifest_sha256` to the printed digest. The next command shares both tasks.

```bash
"$cli" --config "$config" submit "review-round-1" --worker "personal-dot" \
  --channel "auto" --cli "$cli" --work "$work" \
  --approved-sha256 "$manifest_sha256"
```

Both dry-run and live `submit` keep the approved Worker, even if the default or the registered Workers changed since. `--worker` is optional here and must match the manifest exactly. The queue checks at submission that the Worker is still registered and not suspended. For a different Worker, confirm delegation and approve a new manifest with a fresh batch ID.

- `manifest` requires a private user-owned POSIX directory with 1–6 distinct regular task files directly inside it. Use absolute CLI, config and work paths. Existing manifests are preserved.
- `submit` verifies the digest, bindings, paths and exact task bytes. Use a readable regular config file with unique JSON keys (1 MiB maximum). Preserve the approved files for retries.
- For MCP, use `submit --dry-run` offline and pass the entire returned `send_args` unchanged to `bridge_batch_send`. Live `submit` passes the same values. The Dispatcher checks `destination` before accepting work and refuses a `destination` without its `worker` as `INVALID_SUBMISSION`. Omitting `destination` makes a raw submission without that approval check.
- For direct submission use `babojubus --config PATH dispatch BATCH_ID [--worker ID] [--channel auto] --task FILE`. Repeat `--task` in order. Omit it or use `-` for one task on stdin. Inspect and retain the original payloads yourself.
- Raw tasks require `task_version: 2`, project, instruction, explicit model and effort, allowed paths and artifacts. Use `prepare` output as a template. Duplicate keys, unknown fields, `role` and author selectors such as `profile` are rejected.

### Approval versions

| Dispatcher mode | Task | Manifest | Destination check |
| --- | --- | --- | --- |
| Standalone | v2 | v3 | Manifest binds the config path and identifies the canonical config path and resolved database path by digest. |
| Remote | v2 | v3 | Manifest binds the config path and `origin`, `hub_id`, `node_id` and `protocol_version` from the local enrollment. |

Standalone also accepts v2 manifests from earlier releases. They bind the config path only.

Confirm the queue separately. A running standalone Dispatcher keeps its resolved path even if an alias changes. Replacing the database at that same path cannot be detected by path checks.

Rotating credentials for the same remote identity preserves the binding. Routine managed renewal also preserves the node ID and owner. A changed destination or v2 remote manifest fails before sending. Preserve the original approval and follow [troubleshooting](#troubleshooting).

### `status`

Inspect task states, progress, results, and notification delivery attempts. Like MCP `bridge_batch_status`, `status` is a write operation that also requeues expired claims globally and clears their `progress`:

```sh
"$cli" --config "$config" status review-round-1 --wait 120
```

- `--wait SECONDS` polls until every task in the batch reaches `completed`, `unverified`, or `blocked`, or the timeout expires and returns the latest snapshot. `0` returns immediately and negative values are rejected.
- Remote Hub status includes the latest 100 notifications for the resolved batch in chronological order, with the latest 20 delivery attempts per notification; older history is omitted from that projection but retained in the store for delivery and replay. Task states, progress and complete results are always returned within the remote response limit. Responses exceeding those cardinalities or containing invalid progress, result or receipt text are rejected as invalid Hub responses; valid multiline progress is preserved. Standalone status keeps the full notification history.
- In remote mode, a lookup without a readable reply fails with `REMOTE_UNAVAILABLE`, and you can repeat it. This also ends `--wait` early. An invalid status document fails with `REMOTE_HUB_ERROR`.
- Completed status results include the reported `model`, `effort` and `run_reference`; incomplete completed projections are rejected as invalid Hub responses.

- Every task has a `review` field, and `review_support` shows whether the queue can report it. Check both before relying on an answer.

| `review_support` | `review` | Meaning |
| --- | --- | --- |
| `available` | `{"flagged": true, "generation": 1, "epoch": "..."}` | The owner [set this answer aside](#results). Do not act on it. |
| `available` | `{"flagged": false, "generation": 0, "epoch": "..."}` | No mark is set. This does not verify the answer. |
| `available` | `null` | The task has no answer. |
| `unavailable` | `null` | The Hub runs a release without this feature. Marks are unknown. |

### `results`

Use `results` when a Worker's account or token may have been compromised. It finds your answers from that Worker and sets them aside without changing them. Each owner sees only its own work. The operator can [audit access](#audit-a-workers-access) but has no command to set or clear these marks.

```sh
"$cli" --config "$config" results find --worker WORKER_ID \
  --from 2026-01-02T09:00:00Z --until 2026-01-02T10:00:00Z
"$cli" --config "$config" results flag TASK_ID --expected-generation 0 --expected-epoch EPOCH
"$cli" --config "$config" results clear TASK_ID --expected-generation 1 --expected-epoch EPOCH
```

`find` lists `completed`, `unverified` and `blocked` answers by the time the queue first accepted them. It names the Worker that submitted the answer, not one that held the task earlier.

```json
{
  "worker": "personal-dot",
  "from_utc": "2026-01-02T09:00:00Z",
  "until_utc": "2026-01-02T10:00:00Z",
  "results": [
    {
      "batch_id": "review-round-1",
      "task_id": "batch-0123456789abcdef0123456789abcdef:1",
      "worker": "personal-dot",
      "state": "completed",
      "submitted_at": "2026-01-02T09:20:00Z",
      "review": {"flagged": false, "generation": 0, "epoch": "0123456789abcdef0123456789abcdef"}
    }
  ],
  "coverage": {"complete": true, "reasons": [], "completed_retention_seconds": 604800},
  "next_cursor": null
}
```

- Write times exactly as `YYYY-MM-DDTHH:MM:SSZ`. `--from` is included and `--until` is not. The window must have ended by the queue's own clock.
- `--limit` takes 1 to 100 and defaults to 50. While `next_cursor` is not `null`, repeat the command with the same window and `--cursor TOKEN`. Each page shows the queue at that moment, so repeat the whole window after a restore or other large change.
- `completed_retention_seconds` is the configured [retention](#protected-hub-storage-and-retention), or `null` when answers do not expire.

`complete` is `false` when answers from the window may be missing. An empty or complete list never proves that nothing was compromised.

| Reason | Meaning |
| --- | --- |
| `before_tracking` | The window starts before this database began recording submission times. |
| `restored_history` | The window starts before a restored database went back into service. |
| `unknown_submission_time` | One of your answers from this Worker has no recorded time and may belong here. Find it through `status` of your batches. |
| `result_expired` | One of your answers from this window has expired. |

`flag` and `clear` take `generation` and `epoch` from the latest `status` or `find`. They return the task ID and its new `review`. The original answer, its evidence and the task state stay as they were, and nobody is notified. Clearing removes the mark. It does not approve the answer.

After a lost response, read the status first, then repeat the identical command if needed. A repeat that already took effect returns the same receipt. An answer still expires on schedule while it is flagged.

| Error | What to do |
| --- | --- |
| `INVALID_INCIDENT_WINDOW`, `INVALID_INCIDENT_PAGE`, `INVALID_REVIEW_REQUEST` | Correct the times, the page arguments or the review values. |
| `UNKNOWN_RESULT` | Check the task ID and the node. Another owner's task gives the same error as one that never existed. |
| `RESULT_NOT_READY` | The task has no answer yet. |
| `RESULT_EXPIRED` | The answer is gone. This says nothing about whether it was sound. |
| `REVIEW_CONFLICT` | The mark or the database changed since you read it. Read the status again and decide again. |
| `REVIEW_LIMIT` | This answer's mark cannot change any more. |
| `REVIEW_CLIENT_REQUIRED` | Upgrade this node. Its release cannot show that an answer in the batch is set aside. An older node reports only `Hub rejected the request.` |
| `REVIEW_UNAVAILABLE` | The Hub release has no result review. Upgrade the Hub. |

Upgrade the Hub before its nodes. An older node keeps working until an answer in the batch is set aside.

### `dispatcher` and `worker`

- `babojubus [--config PATH] dispatcher`: runs the local dispatcher MCP server on stdio after the bounded regular-file, unique-key config read.

- `worker [--host HOST] [--port PORT] [--oauth]` serves Streamable HTTP at `/mcp`. Default `127.0.0.1:8731`. Bearer mode accepts only `127.0.0.1`, `::1` or `localhost`. All other binds require OAuth.
- Pass a bare IP or ASCII DNS name, including bare IPv6 like `--host ::1`. Omit brackets, ports, zones and URL schemes. IPv4-mapped IPv6 and ambiguous numeric hosts are invalid.
- Terminate HTTPS at the proxy, restrict the plain HTTP port and forward both `/mcp` and `/.well-known/oauth-protected-resource/mcp`. For a remote proxy select a reachable bind and forward the configured resource authority as `Host`.
- Maximum request body 1 MiB. OAuth tokens up to 16 KiB must meet the [authentication checks](#troubleshooting).


## Backup, restore and standalone migration

For a running Hub migrating to restricted service and ingress access, mirrored ciphertext backups and separate recovery keys, follow the [staged least-privilege migration guide](../skills/setup-babojubus-hub/references/phase1-migration.md).

These local operator commands are deliberately offline. They verify protected records with the separately held Hub key, validate exact schemas, integrity and foreign keys before publication, and print redacted inventories. They do not start a sender, contact a remote host or overwrite an existing output.

Use a filesystem with atomic no-replace directory publication and directory sync support, such as Linux with `renameat2`. Use Python 3.12+ with SQLite `SQLITE_DBCONFIG_NO_CKPT_ON_CLOSE` for an existing WAL. If the runtime cannot preserve the WAL, maintenance refuses to proceed. Keep the database and all sidecars together and retry with a supported runtime. Migration hashes committed database images in memory. Allow room for the largest database and its serialized copy.

### Prepare and back up

1. Stop all Hub writers, standalone writers, Workers that can claim work, and notification senders on both sides. Keep the Hub stopped. `--stopped` is an explicit operator confirmation, not a substitute for stopping services. Backup and migration also take SQLite writer locks and check the Hub instance lock.
2. Run `hub backup --out NEW --stopped` with the Hub config. Add `--config-out NEW` to write the matching configuration separately as an owner-only file. The database bundle contains only the SQLite image and its redacted private manifest. Keep the Hub master key, credential-bearing configuration and TLS or service keys outside the bundle. The key is never copied into it.
3. Inspect the reported active claims, uncertain or sending deliveries, pending notifications and retention-due tasks in the backup report. A pending notice is never-started. `sending` or `uncertain` means delivery may have occurred. Reconcile every entry of `uncertain_deliveries` outside these commands before the next Hub start, which [settles](#retries) what is `sending`. An entry can be an `accepted` notice, so check its `attempt_states` too. Once nothing in an entry is `sending`, it stays as it is and can appear in every later report. Such an entry does not hold up the [scheduled backup](../skills/setup-babojubus-hub/references/recovery.md#install-on-the-hub-host) of a hardened Hub.

```sh
babojubus --config /absolute/private/hub.json hub backup --out /absolute/private/backups/snap-1 \
  --config-out /absolute/private/backups/snap-1-config.json --stopped
```

Use database paths without `..` components or symbolic links for both Hub and standalone maintenance. Choose separate destinations for `--out` and `--config-out`. Neither path may be inside the other.

If you see `MAINTENANCE_PARTIAL_OUTPUT`, the protected configuration copy was published but the database bundle could not be confirmed. Keep the copy private and leave the original Hub stopped. Retry with a fresh `--out` directory. Use a new `--config-out` path or omit it if the saved configuration still matches. Verify the new bundle with `hub restore --check-only` before relying on it.

The backup includes committed WAL content. The Hub key authenticates the manifest, including the Hub ID, origin, capture time, image digest, configuration binding and inventory. Check the identity against independent records. Keep the key separate and retain both the backup and the key. Historical snapshots can contain content that has expired on the live Hub. Backups exclude the material listed under [backup exclusions](../skills/setup-babojubus-hub/references/recovery.md#backup-exclusions). Restoring an older Hub backup does not establish current authorization; follow [stale Hub backup restore](../skills/setup-babojubus-hub/references/recovery.md#stale-hub-backup-restore).

Standalone databases, their sidecars, configuration and backups are plaintext and contain task content and claim tokens. Protect them with owner-only permissions and encrypted storage, and delete or securely treat them as retained plaintext after a verified migration. Hub encryption does not protect the original standalone files.

### Test restore and reconciliation

```sh
babojubus --config /absolute/private/hub.json hub restore --from /absolute/private/backups/snap-1 \
  --stage /absolute/private/restored/snap-1 --expected-hub-id HUB_ID --expected-origin https://hub.example.com --check-only
```

`--check-only` validates and inventories without creating the stage. Without it, restore writes a new private directory containing `hub.sqlite3` and a protected receipt (`maintenance.json`), refuses existing unknown or conflicting destinations, and leaves the snapshot, backup, live database and configuration unchanged. A missing or wrong key, tampered manifest or ciphertext, changed configuration binding, corrupt image, backup from an earlier storage version, incompatible standalone or legacy database, sidecar alias or unexpected snapshot content fails closed without replacing existing data. An identical retry validates the receipt and existing generation without appending. Changed or unknown inputs fail closed.

A restored Hub preserves its Hub ID, node IDs/owners/generations/invitations, ownership mappings, task work, claim verifiers and terminal replay state, changes, tombstones, subscriptions and delivery attempts as of the snapshot. Validation never prunes the original snapshot or backup. Reading a stopped Hub database can leave empty `-wal` and `-shm` files owned by the Hub user. Before reopening access, reconcile state using independent records; restoring an older snapshot follows [stale Hub backup restore](../skills/setup-babojubus-hub/references/recovery.md#stale-hub-backup-restore).

- Apply credential revocations or rotations that happened after the snapshot before activating. `--revoke-node NODE_ID` applies a known revocation to the staged copy only. Review `hub nodes` and other audit records for later changes.
- Suspend every Worker whose account or token was compromised or replaced after the snapshot, even if it is active again today. The snapshot can still hold its old claims, result tokens and subscriptions. Repeat `--suspend-worker WORKER_ID` for each one. It changes only the staged copy and also accepts an ID that is no longer configured. The report lists `suspended_workers` for the staged copy, `snapshot_suspended_workers` for the backup and `requested_suspend_workers` for this command.
- Compare the marks on answers and the access history with independent records. Both end at the snapshot. A restored database gets a new review epoch, so requests prepared before the restore fail with `REVIEW_CONFLICT`. Ask each owner to set aside again what it had flagged later.
- Reconcile work accepted, instructions/reassignments, deliveries, invites and other side effects that happened after the snapshot. Staging starts no service or sender. Until reconciliation is complete, keep writers and senders stopped.
- Review `retention_due_tasks` and notification delivery states. `--apply-retention` applies normal completion expiry to the staged copy only. Otherwise the first normal Hub open under its retention clock applies expiry. A restored backup cannot contain later writes and cannot resolve those differences.

Obtain explicit operator approval after [cutover verification](#verify-cutover-and-roll-back). Activate only by pointing a stopped, fenced Hub configuration at the staged database after verification. Keep only one sender active. Reconcile every entry of `uncertain_deliveries`, including its `attempt_states`, with its external transport before the first Hub start on the staged database, which [settles](#retries) what is `sending`. The list is in the output of the staging command and under `inventory` in the stage's `maintenance.json`. Never blindly resend a notice with an unknown outcome.

### Migrate a stopped standalone queue

[Prepare and back up](#prepare-and-back-up) both sides first. Preserve the stopped standalone config, database and sidecars together.

Create an owners map JSON object whose keys are exactly every standalone batch ID and whose values are active registered destination node IDs. No ownership is inferred from the task worker or a default node, and missing, duplicate, extra, revoked or uncredentialed owners block the whole migration.

```sh
babojubus --config /absolute/private/hub.json hub migrate-standalone \
  --source-config /absolute/private/standalone.json \
  --owners /absolute/private/owners.json \
  --stage /absolute/private/migrated/legacy-1 --stopped --missing-timestamp-policy block
```

Use an existing Hub and distinct input and output paths without aliases or hardlinks. Migration stages a clone and leaves both originals unchanged. Resolve conflicting IDs, ownership or request keys before retrying. Drain live claims first. Expired claims return to the queue without a token or progress. If the source names a Worker that is [suspended](#suspend-a-worker) on the Hub, migration stops with `MAINTENANCE_WORKER_SUSPENDED` and creates no stage. Do not resume the Worker only to get past this check.

Check the private receipt for new Hub references and any remapped notification IDs. Migration verifies the original submission and preserves assignments, revisions, changes, retained content and delivery history. The Hub protects imported content and replaces supported terminal claim tokens with keyed verifiers.

A standalone v3 queue records when each answer was submitted. Migration keeps those times and any [set-aside marks](#results), and a `--completed-at` entry that disagrees stops it. Standalone v2 lacks these times, and so do answers that a v3 queue already held when it was upgraded from v2. Choose a policy for those terminal tasks even if Hub retention is disabled. A supplied time sets expiry only. `results find` still reports `unknown_submission_time` for them.

| Option | Result |
| --- | --- |
| Default (`block`) | Stop if any terminal task lacks a trustworthy time. |
| `--completed-at FILE` | Supply a protected JSON map from terminal task IDs to Unix completion times. Normal expiry applies. |
| `--missing-timestamp-policy expire` | Discard terminal content with missing times in the staged copy. Preserve replay protection, unfinished siblings and receipts for sending or uncertain attempts. |

Store-bound standalone subscriptions are converted with the Hub key, preserving scopes, expiry timestamps and secret rotation overlap, or migration fails on a conflict. Live subscription verification rows are not migrated. Let them expire or re-register after cutover. If a pending standalone notice has an uncertain or unfinished attempt, migration marks it uncertain and keeps its attempt history. A Hub image with that inconsistent pending state fails validation. A pending never-started notice remains pending for the single active sender after reconciliation.

`--check-only` prints the redacted source, destination and planned inventory without staging. A successful stage contains the Hub database and private receipt. Identical retries validate and return the existing generation without appending, while changed inputs fail closed.

### Verify cutover and roll back

Before accepting writes, verify the staged generation on a disposable copy. Block outbound delivery at the network level before starting a test Hub. Startup can drain pending notices even if test submissions use a disabled channel. It also settles `sending` notices, so compare delivery receipts before the start.

1. Compare source and staged inventories, task revisions, assignments, results, instructions, delivery receipts and expiry/tombstone state.
2. Using the existing remote node binding, confirm the assigned owner sees its migrated local batches and task results through the remote CLI. Confirm a second node is denied for the owner's local IDs and Hub-wide references while overlapping local IDs remain isolated.
3. Verify Worker routing (claim, read latest instruction and submit) and notification routing without live delivery. Use a recording transport or disabled channel for any deliberate new notice. Old receipts and uncertain deliveries must produce no new sends.
4. Confirm the destination Hub ID/origin, node states, credential revocations, subscription scope/expiry/rotation and unresolved deliveries are reconciled.

Keep the originals protected and stopped. Obtain operator approval to activate the verified stage with one sender. Protect or securely dispose of the standalone plaintext according to retention policy.

- **Rollback before any new writes or external effects** — stop and isolate both sides, restore the original configuration and start only the original queue and sender.
- **Rollback after activity** — isolate both sides and reconcile new work, deliveries, credential changes and expiry first. A stale snapshot can lose work, restore revoked access or duplicate delivery.

Verify live routing, DNS and TLS separately. Offline checks cannot establish that all other senders have stopped.

## Protected Hub storage and retention

Keep a separate backup of the original 32-byte Hub key. A missing or wrong key or a plaintext database prevents Hub startup. See [key initialization](#hub) for a fresh installation.

Opening a standalone v2 queue upgrades it to v3 in place. Earlier releases refuse a v3 queue. Stop every CLI, Dispatcher and Worker process of the earlier release and copy the database with its sidecars first. A process that is already running does not notice the change.

Set top-level `completed_retention` in the Hub config to positive whole seconds (default 604800, seven days) or `null` to disable expiry. The clock starts at first terminal submission. Identical retries do not reset it. Opening the store and writing can remove eligible content.

Expired tasks show `expired` without a result. Unfinished tasks remain available. The notices of expired work are removed too, except those that are `sending` or `uncertain` or have such an attempt. A notice that settles later without an unknown outcome is removed then. Reusing an expired batch ID cannot enqueue another task. Use a fresh ID for new work. Historical backups have their own lifetime. See [Hub storage](architecture.md) for exposed metadata, encryption, recovery and retry details.

## MCP tools

An error with a stable code starts its message with that code, as in `WORKER_REQUIRED: ...`. The codes match those of the CLI. Decide on the code, not the wording, which can differ between a standalone queue and a Hub.

These codes refuse a reminder, instruction or reassignment before anything changes. For `UNKNOWN_WORKER` see [retries](#retries), because a pending notice can also cause it.

| Code | Meaning |
| --- | --- |
| `REQUEST_CONFLICT` | The `request_id` was already used with other arguments. |
| `REQUEST_EXPIRED` | The request or its task has expired. |
| `BATCH_EXPIRED` | The batch of a reminder has expired. |
| `NO_ACTIVE_TASKS` | The Worker has no queued or claimed task in this batch. |
| `TASK_UNAVAILABLE` | The task is unknown, finished or not yours. |
| `WORKER_SUSPENDED` | The Hub operator [suspended](#suspend-a-worker) the Worker that a reassignment names. The task keeps its Worker. Wait for the operator or choose another authorized Worker. A Hub from an earlier release moves the task and holds it instead. |
| `REQUEST_REJECTED` | Any other refusal, such as reassigning to the current Worker. |

### Dispatcher (`babojubus dispatcher`, stdio)

| Tool | Purpose |
| --- | --- |
| `bridge_resolve_worker` | Name the Worker for new work without an explicit ID, and the reason. Takes no parameters and sends nothing. See [Worker selection](#worker-selection). |
| `bridge_list_workers` | List the registered Workers with label, suspension and this Dispatcher's default. Takes no parameters and sends nothing. See [List Workers](#list-workers). |
| `bridge_batch_send` | Queue ordered tasks for a worker and request a notice (default `auto`). `worker` is optional for raw submissions and required with `destination`. Standalone and remote stdio accept an optional approved `destination` (remote tuple or SHA-256-bound standalone identity) and reject a mismatch with the selected Dispatcher before opening or storing work. |
| `bridge_ring_doorbell` | Notify a worker about active tasks without creating work. |
| `bridge_add_instruction` | Append in-scope guidance to an active task and increment its revision. Expanded scope requires a new task. |
| `bridge_reassign_task` | Requeue for another worker, invalidate the claim, increment revision and notify affected workers. Share only with the named worker or authorized pool. Clarify any new destination first. |
| `bridge_batch_status` | Read a batch and expire stale claims across the queue. |
| `bridge_find_results` | List retained answers that one Worker submitted in a closed UTC window, without their bodies. Takes `worker`, `from_utc`, `until_utc` and optional `limit` and `cursor`. See [`results`](#results). |
| `bridge_set_result_review` | Set one answer aside or remove the mark without changing the answer. Takes `task_id`, `flagged`, `expected_generation` and `expected_epoch`. |
| `bridge_connection_health` | Remote mode only. Return this Dispatcher's credential and verified peer-certificate expiry report with no parameters and no renewal. Absent in standalone mode and on Worker servers. |

### Worker (`babojubus worker`, Streamable HTTP)

| Tool | Purpose |
| --- | --- |
| `bridge_claim_tasks` | Lease up to 6 queued v2 tasks (optionally filtered by `batch_id`), subject to the 6-active-lease cap per worker. Non-idempotent: repeating a lost response can claim additional tasks. |
| `bridge_get_task` | Read a live claim's v2 task: approved instruction, ordered updates, requested `model`/`effort`, optional informational `profile_id`, `allowed_paths`, `committed_paths`, supplied artifacts, `revision`, and lease expiry without renewing the lease. For indexed tasks, returns `indexed: true`, `artifact_index` entries with `path` and UTF-8 `bytes`, and `artifacts: {}` instead of raw content. Missing artifacts are not permission to fetch them; connected GitHub reads are limited to `committed_paths` at the same repository and pinned commit SHAs. |
| `bridge_read_artifact` | For a live indexed claim at the reviewed `revision`, read an exact supplied `path`. `offset` and `limit` are UTF-8 byte counts; `limit` is 1–16384 bytes (16 KiB maximum) and offsets align to UTF-8 character boundaries. Without renewing the lease, returns `path`, `offset`, `next_offset` (the next byte offset, or unchanged at `eof`), `eof`, and `content`. The parent alone uses its `claim_token`; never share it with a subagent. |
| `bridge_report_progress` | Replace progress text and renew the live claim lease by `lease_seconds`. Compare the returned `revision` against the reviewed revision. |
| `bridge_submit_result` | Submit `completed`, `unverified`, or `blocked` for the reviewed `revision` (`body` up to 100,000 chars). Report run start, answer, sources used, conflicts or limits, and evidence verification separately in `body`. Identical `(claim_token, revision, result)` replays are idempotent until the Worker is suspended. |

On a Hub, all of these tools fail while the Worker is [suspended](#suspend-a-worker).

## Task states and notification channels

Tasks move from `queued` to `claimed`, then to `completed`, `unverified`, or `blocked`. Claiming requeues expired work for that worker. Status does so globally. Expiration clears progress. All three terminal outcomes release lease capacity immediately and are immutable. Repeating a task requires a new authorized batch. Read `result.body` for every terminal result after checking its [review state](#status).

### Result validation

| Outcome | Required report | Metadata accepted for a new submission |
| --- | --- | --- |
| `completed` | Substantive answer with independently verified matching actual model, effort, and completed-run reference. | Complete match only. |
| `unverified` | Substantive answer with missing, partial, or mismatched execution evidence. This includes answers that find no defects or identify a design blocker. | Missing, partial, or mismatched metadata. A complete match is rejected. |
| `blocked` | Unable to produce the requested answer. Include the blocker and any partial findings. | Any schema-valid combination, including a complete match. |

Keep `claim_token` secret. Never copy it into a result, run reference, log or handoff. For an answer without an independently verifiable completed-run reference, use `unverified`.

A complete match requires the requested `model` and `effort` and a `run_reference` identifying a completed run. Report actual values only. Omit unknown fields and explain gaps in `body`. Do not substitute models, downgrade or run through Codex as a fallback. The bridge checks reported consistency. Independent verification needs runtime records.

### Notification channels

| Channel | Behavior | `disabled` detail (zero attempts) |
| --- | --- | --- |
| `auto` | Use Dot Mail via SMTP when configured for the worker, otherwise use MCP Events. No failover after an attempt. | `SMTP is not configured for this worker and no MCP Events subscription is active.` |
| `smtp` | Use Dot Mail via SMTP only. | `SMTP notification is disabled.` |
| `events` | Use active MCP Events subscriptions only. | `No active MCP Events subscription.` |
| `none` | Suppress this notice and queue the tasks. | `Notification suppressed by channel=none.` |

On a Hub, a new notice for a [suspended Worker](#suspend-a-worker) is `disabled` on every channel.

SMTP is configured for a worker when global `smtp`, `dot_email`, and `owner_email` are present. A missing sender mapping or a missing or empty password records one failed `smtp` attempt, with zero SMTP connections and no MCP Events failover.

`bridge_add_instruction` and `bridge_reassign_task` use `auto` for each recipient, independent of the original batch channel. A reassignment can route the new assignment and a live former claimant's revocation through different transports.

Notices move from `pending` to `sending`, then `accepted`, `failed`, `uncertain` or `disabled`. Acceptance confirms a transport receipt only. A failed notice leaves the task queued. SMTP makes one attempt. Check `smtp` or `mcp-events` in attempts to identify the actual channel.

MCP Events supports eight active subscriptions per worker, renewal at capacity, a 24-hour maximum lifetime and a five-minute key overlap during rotation. Unsubscribe cancels pending verification too. Use public HTTPS callbacks without credentials or fragments and see [webhook destinations](#webhook-destinations) for the limits. Verify Standard Webhooks HMAC-SHA256 signatures and the `X-MCP-Subscription-Id` header. Expect up to three attempts per subscription on retryable failures. Across attempts, acceptance takes precedence over uncertainty, then failure.

### Webhook destinations

Every subscription check, delivery and retry resolves the callback host again and connects only to an address checked for that attempt. One disallowed address rejects the whole destination before any connection. TLS verifies the original host, and redirects are never followed. This rule does not apply to connections between a node and its Hub.

| Limit | Value |
| --- | --- |
| IPv4 | Public addresses only. Private, shared, loopback, link-local, multicast, documentation and other reserved ranges are refused, as are `192.0.0.0/24`, `192.88.99.0/24` and the Azure platform address `168.63.129.16`. |
| IPv6 | `2000::/3` only, without `2001::/23`, `2001:db8::/32`, `2002::/16` and `3fff::/20`. IPv4-mapped and NAT64 addresses are refused. |
| Time | Five seconds for DNS, connecting, TLS and the response together. |
| Challenge response | 4096 bytes. |
| Response data read | 64 KiB per connection, including headers. The body of a delivery response is not needed and is not read to the end. |

A blocked destination fails a subscription check with `challenge_failed` and leaves existing subscriptions as they were. During delivery the attempt is `failed` with `MCP event destination failed validation.` and is not retried. The task stays on its queue.

Earlier versions accepted some of these addresses, depending on the Python release. They include the Azure platform address and parts of `192.0.0.0/24`, `192.88.99.0/24`, `2001::/23` and `3fff::/20`. If a callback host resolves to one, publish only allowed addresses for it, or subscribe with another URL and unsubscribe the old one. A challenge response over 4096 bytes used to be cut off and is now refused. Return only the challenge JSON.

Custom ports, IP literals and single-label host names remain accepted. The [MCP Events guide](https://developers.openai.com/plugins/build/mcp-events) requires HTTPS, address checks, TLS verification and no redirects, but guarantees no port or host name format, and it is unknown which formats existing callbacks use. Before narrowing the format, record a provider guarantee and evidence that supported deployments comply, and give affected users a migration plan.

### Residual work reminders

The Hub enables reminders by default, including for existing configurations that omit this setting. To disable them, set `"residual_reminder": false` or `"residual_reminder": {"enabled": false}` in the Hub config. Standalone ignores it and remote configs reject it.

The Hub can send one extra notice per batch and Worker. It neither resubmits nor claims work. All conditions must hold.

- The initial notice was accepted. Reuse the accepting transport even if `auto` would now choose another.
- The Worker has a terminal result and work still queued in that batch. Expired claims count as queued. No claim for that Worker in the batch is live and the Worker has fewer than six live claims overall.
- At least five minutes have passed since the latest completion, claim, notification update, change or delivery attempt.
- The Worker is not [suspended](#suspend-a-worker).
- There is no earlier reminder, suppressed channel (`none`), or pending, sending or uncertain notice or attempt for this batch and Worker.

The Hub rechecks before sending, including after restart. Disabling the setting or losing eligibility cancels pending reminders. A canceled or failed reminder still uses the allowance. Explicit reminders remain available and suppress later automatic reminders. Check status before requesting one.

### Retries

If submission may have succeeded, check status on the original queue first. Never switch queues or issue a new ID to resolve uncertainty.

Retry with the explicit ID of the original Worker. The manifest, `send_args` and every submission receipt record it. An uncertain remote submission names it in the error, also with `--json-errors`. Status shows it too, unless the task was reassigned. If you cannot establish the original Worker, stop and report the outcome as unknown.

Never omit the ID on a retry, because the automatic choice can differ by then. If the queue accepted the first request, the retry creates no second assignment or notice. It returns the same receipt ID with the current delivery state when the choice is unchanged, `BATCH_CONFLICT` when it changed, or a [selection error](#worker-selection) when no Worker can be selected. If the first request never arrived, the retry is new work and goes to the Worker selected now.

- **Approved submission** — replay only through the original interface with the same destination, manifest, approved digest and exact task files. Preserve the batch ID, worker, channel and task order.
- **Raw CLI or MCP submission** — direct `dispatch` and raw `bridge_batch_send` require no approval digest. Replay only on the same queue and interface with the original batch ID, worker, channel and identical ordered payloads. Preserve any supplied destination.
- **Accepted work** — delivery is separate. The Hub drains pending notices, including after restart. It does not automatically resend sending, uncertain or failed attempts. Reconcile delivery before a fresh reminder. Never resubmit for a failed notice.
- **Interrupted delivery** — a stopped process or a failed write can leave a notice in `sending`. The next Hub start settles it and sends nothing again. An open attempt becomes `uncertain`. The notice becomes `accepted` if one of its attempts was acknowledged, otherwise `uncertain` if the message may have been sent, otherwise `failed`. After a failed write, a running Hub leaves the notice in `sending` until its next start. Standalone Dispatchers can share a database, so none of them can tell that a sender has stopped. Their interrupted notices stay `sending`, and their work never expires.
- Retry a reminder or change with the same `request_id` and arguments. It creates no new notice and returns the same receipt ID with the current delivery state, even if the named Worker is no longer registered. Once the Hub's [retention](#protected-hub-storage-and-retention) has expired the batch or request, the retry is refused with `BATCH_EXPIRED` or `REQUEST_EXPIRED`. Other arguments under that ID are refused. Instructions and reassignments share an ID namespace.
- If the recipient of a pending notice was removed, the result depends on the mode. A standalone Dispatcher reports `UNKNOWN_WORKER` and keeps the notice pending, so restore the Worker and replay. A Hub marks the notice `failed` when it tries to deliver it, not when the Worker is removed. Restoring the Worker after that does not send it again. Reconcile delivery before a fresh reminder.
- A repeated claim can reserve additional work. A repeated identical result with the same token and revision returns its receipt even after lease expiry. A different terminal result conflicts. Suspending the Worker invalidates its old tokens, so repeating a result then fails too.

## Running in the background

Keep both `babojubus worker` and your HTTPS reverse proxy or tunnel running whenever Dot claims tasks or submits results.

### Linux (`systemd --user`)

Create `$HOME/.config/systemd/user/babojubus-worker.service` with literal absolute paths for both the `babojubus` launcher (tool install or checkout `.venv/bin/babojubus`) and `--config` (quote any path containing spaces using systemd quoting rules):

```ini
[Unit]
Description=BaboJUBus MCP Worker
After=network-online.target
Wants=network-online.target

[Service]
Type=simple
UMask=0077
ExecStart=/absolute/path/to/babojubus --config /absolute/private/path/to/config.json worker --oauth --port 8731
Restart=on-failure
RestartSec=5

[Install]
WantedBy=default.target
```

No `WorkingDirectory` is required because both paths are absolute and relative `database` paths resolve next to `config.json`. Do not place SMTP credentials on the worker service—SMTP secrets belong only on the dispatch/stdio side. If you run in bearer mode instead of `--oauth`, add `EnvironmentFile=/absolute/private/path/to/worker.env` (mode `0600`) with the worker token environment variables.

Enable a companion service for your proxy or tunnel. For the worker, run the following commands.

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

- **macOS:** Register `babojubus worker --oauth` (using literal absolute launcher and `--config` paths) and your tunnel/proxy client as `launchd` user agents in `$HOME/Library/LaunchAgents/` with `RunAtLoad` and `KeepAlive`.
- **Windows:** Register both commands with literal absolute paths in Task Scheduler ("At log on" or "At startup") or run them through a local service manager.

## Troubleshooting

- **Legacy task or manifest definitively rejected.** Preserve the original files. Prepare and approve a new batch with a fresh ID using the [versions for your mode](#approval-versions). Never rewrite an approval or switch queues. For uncertain acceptance, follow [retries](#retries) first.
- **Notification remains in `sending`.** Delivery was claimed and may have been interrupted. A Hub [settles](#retries) an interrupted notice at its next start, a standalone Dispatcher never does. Check your webhook or mail server logs before calling `bridge_ring_doorbell` with a new `request_id`.
- **Task finishes as `unverified`.** Read `result.body` for the answer and the worker's explanation of missing or mismatched execution evidence.
- **Task finishes as `blocked` and includes a partial answer.** Read `result.body` for the blocker and any partial findings.
- **`bridge_submit_result` rejects the evidence for `completed` or `unverified`.** Use `completed` for an answer with independently verified matching evidence. If you produced an answer with incomplete or mismatched evidence, use `unverified`, omit unverifiable fields, and explain the gap in `body`.
- **`bridge_submit_result` fails with `Task revision changed`.** Use `bridge_get_task` to read the latest `updates`. Reassess the answer within the approved scope and submit only for the revision you reviewed. Stop if you lost the claim.
- **`bridge_claim_tasks` returns `[]` even though tasks are queued.** Check the worker ID, batch filter and six-lease limit across all batches. Submit results or wait for leases to expire before claiming more.
- **OAuth token rejected (`401`).** Verify the token uses `RS256`, `iss` matches `oauth.issuer`, `aud` matches `oauth.resource_url`, `scope` includes `oauth.scope`, `exp` is valid, and `sub` matches a worker's `oauth_subject`.
- **Reverse proxy or tunnel returns `421` / invalid `Host` error.** DNS rebinding protection only allows `127.0.0.1:<port>`, `localhost:<port>`, the canonical authority of a concrete non-wildcard `--host` (IPv6 bracketed, for example `[::1]:<port>` for `--host ::1`), and in OAuth mode the configured `resource_url` authority including any explicit port. A wildcard `--host` (`0.0.0.0` or `::`) does not authorize wildcard Host headers. Ensure your proxy forwards one of those `Host` authorities (for a remote proxy, the configured `resource_url` authority), terminates TLS at the proxy, and restricts access to the plain-HTTP worker port.
- **SMTP notification fails with `No SMTP credential is configured`.** Confirm the environment variable named in `smtp.password_env_by_sender` is set and non-empty in the process that runs `dispatch` or `dispatcher` (for stdio MCP, set it in the client's `env` block).

## Removal

Unsubscribe from events, disconnect the plugin and dispatcher, disable worker and proxy services and remove installed skills. Run `uv tool uninstall babojubus` or `pipx uninstall babojubus`. For a checkout, move private state and local work outside it before deletion. Tool removal leaves user configuration and queue data in place.
