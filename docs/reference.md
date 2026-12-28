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

### Fields

| Field | Required | Default | Notes |
| --- | --- | --- | --- |
| `database` | No | `"state.sqlite3"` | Use an absolute path or a path relative to the config directory. Omit in remote mode. |
| `lease_seconds` | No | `1800` | Claim lease duration in seconds (`60`–`86400`). |
| `completed_retention` | No | 7 days (`604800`) | Hub completed-task retention in positive whole seconds, or `null` to disable automatic content expiry. |
| `residual_reminder` | No | `true` | [Remind a Worker about remaining tasks](#residual-work-reminders) on a Hub. Omit in remote mode. |
| `workers` | Standalone or Hub | — | Map of worker IDs (`1`–`80` chars: `[A-Za-z0-9][A-Za-z0-9_.-]*`) to worker definitions. At least one worker is required. |
| `default_worker` | No | `null` | Standalone only. ID of the Worker for new work that [names no Worker](#worker-selection). Omit or set to `null` for no default. |
| `oauth` | For `--oauth` | `null` | OAuth 2.1 verifier settings (`issuer`, `jwks_url`, `resource_url`, optional `scope` defaulting to `"bridge:worker"`). All URLs must use HTTPS without credentials, queries, or fragments; `resource_url` path must be `/mcp`. |
| `smtp` | For Dot Mail | `null` | Outbound SMTP settings (`host`, `port` default `465`, `implicit_tls` default `true`, `password_env_by_sender` map of sender email → env var name). |
| `mode` | No | `"standalone"` | Explicit `"standalone"`, `"hub"` or `"remote"`. Contradictory combinations of `hub`, `remote`, local storage or Worker/notification settings are rejected. |
| `hub` | For `mode: "hub"` | `null` | Required Hub settings: canonical HTTPS `origin`, separate protected `key_file`, and `listen` (`direct-tls` with `tls.cert_file`/`tls.key_file`, or `ingress` with `trusted_upstream: true` and a loopback `host` or `unix_socket`). Paths resolve relative to the config file. |
| `hub.node_credential_lifetime_days` | No | `90` | Hub only. Lifetime of newly issued or renewed node credentials, from `30` to `365` whole days. |
| `remote` | For `mode: "remote"` | `null` | Required remote node settings: canonical HTTPS `origin`, optional `ca_file`, and protected local `credential_file`. Remote configs forbid Hub database, key, local `workers`, OAuth, SMTP and lease settings. Paths resolve relative to the config file. |
| `remote.default_worker` | No | `null` | Remote only. ID of the Worker for new work that [names no Worker](#worker-selection). Omit or set to `null` for no default. |

Each entry under `workers.<worker_id>` accepts:

| Field | Notes |
| --- | --- |
| `token_env` | Environment variable name holding a static bearer token (at least 32 chars). Used in default bearer mode. Must be unique per worker. |
| `oauth_subject` | Stable JWT `sub` claim for that worker in `--oauth` mode. Must be unique per worker. |
| `dot_email` | Dot Mail inbox address (`dotmail.com` or `*.dotmail.com`). Must be paired with `owner_email` and unique per worker. |
| `owner_email` | ChatGPT account email that owns the Dot and authenticates to SMTP. Must be paired with `dot_email`. |
| `display_name` | Optional label shown beside the Worker ID, 1–80 characters. Labels may repeat and never select a Worker. Every enrolled node can read them, so use an alias such as `Work` instead of personal data. `@` and control characters are rejected. |

Restart a standalone Dispatcher, a Worker service or a Hub after changing `workers`, a label or the standalone default. Never reassign an existing Worker ID to a different principal.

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

Remote listing and batches with a local miss fetch the shared catalog once. Only the destination is sent. A required lookup fails if the Hub is unreachable, incompatible or returns invalid data.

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

- `version` must be `2`; `profiles` is required. Unknown fields are rejected.
- Profile IDs use the same case-sensitive 1–80 character ASCII ID syntax as workers. `model` is a required opaque ID matching `[A-Za-z0-9][A-Za-z0-9._-]{0,127}`; `effort` defaults to `high` and uses the bounded lowercase effort-ID syntax `[a-z][a-z0-9_-]{0,31}`.
- The private profile catalog must be a regular file with no symlink or `..` traversal. On POSIX the current user must own the parent directory (`0700`) and the file (`0600`).

Custom profiles can request hidden models. Known models require supported efforts. Unknown model IDs in custom profiles or raw tasks remain unverified requests. Preparation freezes the selected values. `profile_id` records the preset name only. Later catalog changes cannot alter submission.

## CLI commands

Place global options before the subcommand. Use `--config PATH` (overrides `BABOJUBUS_CONFIG` and the platform per-user default) and `--profiles-file PATH` (explicit absolute profiles catalog path; defaults to `profiles.json` beside the selected config path).

Use the global `--json-errors` flag before the subcommand for machine-readable argument and command errors on stderr (exit 2). The envelope is `{"error":{"code":"UNKNOWN_BATCH","retryable":false}}`. A submission that ends in `REMOTE_OUTCOME_UNKNOWN` adds `worker`, the ID it was sent to. Codes include `INVALID_ARGUMENTS`, `CONFIG_INVALID`, `INVALID_INPUT`, `INVALID_SUBMISSION`, `WORKER_REQUIRED`, `WORKER_RESOLUTION_UNSUPPORTED`, `WORKER_DISCOVERY_UNSUPPORTED`, `UNKNOWN_WORKER`, `WORKER_SUSPENDED`, `UNKNOWN_BATCH`, `BATCH_CONFLICT`, `DATABASE_ERROR`, `IO_ERROR` and `GIT_TIMEOUT`. Repeat the same command when `retryable` is `true`. Stop on any other error. A lost response needs separate recovery. Delivery outcomes remain part of successful submission responses.

### `doctor`

Run `babojubus doctor` for text or `babojubus --config "$config" doctor --json` for a report with `ok`, `config`, `workers`, `oauth_workers` and `checks`. Exit 1 indicates failed checks and still writes the report to stdout. Exit 0 means all performed checks passed.

The command checks the config path, POSIX ownership and permissions, schema, OAuth subject availability and configured SMTP sender credentials in the current environment.

`oauth_workers` lists IDs with both global OAuth configuration and a subject. Mixed authentication passes with `OAUTH_PARTIAL`. Check the target ID even on exit 0. Use a canonical path without symlinks or parent traversal.

Add `--profiles` to also validate the profiles catalog. It reports `PROFILES_VALID` with a profile count, `PROFILES_INVALID`, or `PROFILES` skipped when the optional default catalog is absent.

The JSON report shows the configured default as `remote_default_worker` or `standalone_default_worker`. In standalone mode an ID that is not registered fails with `DEFAULT_WORKER_NOT_REGISTERED`. In remote mode check it with [`workers list`](#list-workers).

The check opens no database and makes no network requests. Service health, HTTPS and delivery remain unverified. Windows ACLs require separate inspection. A missing SMTP password in the current shell does not establish what a running dispatcher inherited.

### `models`

`babojubus models [--json] [--include-hidden]` lists the bundled catalog version, IDs and supported efforts offline. Hidden models remain unavailable for direct selection. Check actual availability with the runtime.

### `hub`

Use `mode: "hub"` and an owner-only key file. Only one Hub can serve a database. `hub status` reports `configured`, `reachable`, `ready` and `origin` without opening the database. Verify public HTTPS separately.

Opening a compatible Hub database with its original key upgrades it in place and preserves the Hub ID and data. Stop every Hub process and [back up](#prepare-and-back-up) before upgrading, because an earlier release cannot open the upgraded database. A stopped standalone queue requires a separate [staged import](#migrate-a-stopped-standalone-queue).

- `hub init-key` creates a random 32-byte key at `hub.key_file` for a fresh database. Use a dedicated owner-only directory. Existing databases require their original key.
- `hub start` serves the Worker endpoint and node access and sends notifications. Direct TLS requires certificate and key; ingress mode requires explicit `trusted_upstream` and a loopback or Unix-socket upstream.
- `hub invite --output FILE [--ttl SECONDS]` writes a single-use invitation to a new private file (`0600` in a `0700` directory). Transfer it securely. Standard output contains metadata only.
- `hub rotate NODE_ID --output FILE [--ttl SECONDS]` issues a replacement invitation for the same node. Use it for an active node that needs manual replacement, such as an expired offline node or lost local credential; routine renewal is automatic. A revoked node cannot be rotated. For compromise, revoke immediately.
- `hub credential-health [--public-cert FILE] [--summary]` [reports](#credential-and-certificate-health) node credential and certificate expiry without changing the database. Use `--public-cert` to check the certificate of an ingress terminator.

```sh
babojubus --config /absolute/private/hub.json hub invite --output /absolute/private/invite.txt
babojubus --config /absolute/private/remote.json remote connect < /absolute/private/invite.txt
```

- `hub nodes` lists node IDs, state, generation, timestamps and pending invitation expiry without secrets.
- `hub revoke NODE_ID` immediately denies the node and invalidates its outstanding invitations. Accepted tasks and ownership stay intact.

If enrollment loses its response or the credential cannot be saved, inspect `hub nodes` and rotate or revoke. Never replay the invitation.

For offline operations follow [hub backup](#prepare-and-back-up), [hub restore](#test-restore-and-reconciliation), [hub migrate-standalone](#migrate-a-stopped-standalone-queue) or [encrypted environment backups](../skills/setup-babojubus-hub/references/recovery.md#encrypted-environment-backups).

### Suspend a Worker

Suspend a Worker when its account or token may be compromised. Run these commands on the Hub host, with the Hub key. The Hub can be running or stopped, and no restart is needed.

```sh
babojubus --config /absolute/private/hub.json hub workers suspend WORKER_ID
babojubus --config /absolute/private/hub.json hub workers list
```

`hub workers list` includes suspended Workers that are no longer in the configuration. Dispatchers use [`workers list`](#list-workers) instead.

```json
[{"worker_id": "personal-dot", "configured": true, "state": "suspended"}]
```

`state` is `active` or `suspended`. `active` means only that the Worker is not suspended, not that it can sign in.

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
| The Worker | Every task tool and event method fails with `Worker access is suspended.` |
| Task owners | New submissions and reassignments to the Worker fail with `WORKER_SUSPENDED`. Existing work stays `queued` with its last reported progress, and an owner can reassign it to another Worker. New notices are `disabled`. Accepted answers stay available. |
| Other Workers | Nothing changes. |

Suspending also closes the Worker's open notices. An attempt that was still open becomes `uncertain`. Check the attempts of each notice to find every send with an unknown outcome.

Before resuming, complete the [account recovery steps](../skills/setup-babojubus-hub/references/operations.md#worker-access). Then lift the suspension:

```sh
babojubus --config /absolute/private/hub.json hub workers resume WORKER_ID
```

After `resume`, the Worker claims its unfinished work again with a new token and subscribes again for MCP Events. The Hub does not announce waiting work. Send a reminder with a new request ID if the Worker needs one.

### Audit a Worker's access

Use `hub audit` to see when the Hub gave a Worker access. Run it on the Hub host with the Hub key, while the Hub is running or stopped.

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

The Hub keeps events for 30 days and at most 10,000 events across all Workers. `complete` is `false` when part of the window may be missing.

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
| `remote connect [--restore-node NODE_ID --expect-hub-id HUB_ID]` | Read the invitation from hidden input or protected stdin, confirm the Hub and store a private credential bound to the config path, origin, Hub and node. Use the two restore options together, only for a [stale Hub restore](../skills/setup-babojubus-hub/references/recovery.md#stale-hub-backup-restore). See [enrollment recovery](#hub) if interrupted. |
| `remote maintain [--summary]` | Finish an interrupted renewal or renew this node credential if it is due, then [report](#credential-and-certificate-health) credential and certificate expiry. |
| `remote credential-health [--summary]` | Return the same report without changing anything. |
| `remote status` | Show local credential state. Exit 0 only for fresh server confirmation, otherwise 1. No batch lookup. |
| `remote disconnect` | Remove only the bound local credential and renewal state. Leave config, mode and Hub data intact. Removal failure returns a nonzero exit. Revoke lost devices on the Hub. |

### Credential and certificate health

`remote maintain`, `remote credential-health`, `hub credential-health` and the MCP tool `bridge_connection_health` share one report format.

Managed credentials renew when one third of their lifetime remains. An offline node whose credential expired cannot renew itself. The operator confirms that it is active and runs `hub rotate`. A compromised node is revoked instead.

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

- `outcome` is the worst severity among the checks: `ok`, `warning`, `unverified` or `failed`, in that order.
- `subject` is `node`, `peer_tls`, `hub_tls` or `public_tls`. `days_left` counts whole days, rounded up, or is `null`.
- Certificates warn at 30 days or less. A node credential warns when its renewal is due. Both fail at 7 days or less.
- `last_unused_invite_expires_at` is a Unix timestamp in Hub reports and `null` in Dispatcher reports.
- `--summary` omits node IDs and counts the checks by code.

| Code | Severity | Meaning and next action |
| --- | --- | --- |
| `OK` | `ok` | Check passed. No action. |
| `NODE_DUE` | `warning` or `failed` | The node credential is nearing expiry. Bring the private path online and run `remote maintain`. |
| `NODE_LEGACY` | `warning` | The node credential has no managed expiry. Upgrade the Hub and this Dispatcher, then run `remote maintain`. |
| `RENEWAL_PENDING` | `unverified` | Renewal was interrupted. Keep the credential files; restore the original private path and run `remote maintain`. |
| `NODE_AUTH_REQUIRED` | `failed` | Node access was rejected. Check `hub nodes` with the operator. If active, issue a same-node replacement with `hub rotate NODE_ID --output FILE` and use `remote connect`. If revoked, stop. |
| `NODE_EXPIRED` | `failed` | The recorded expiry has passed; confirm with the operator. |
| `GENERATION_CONFLICT` | `failed` | The recorded node generation changed unexpectedly. Stop and verify it with the operator; revoke the node and tunnel if compromise is suspected. |
| `TLS_EXPIRING` | `warning` or `failed` | The checked certificate expires in `days_left` days. Renew it at its terminator, reload it, and repeat the verified check. |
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
| `0` | `ok` |
| `1` | `failed` |
| `2` | Invalid arguments or configuration |
| `3` | `warning` |
| `4` | `unverified` |
| `5` | `unverified` with `HUB_UNREACHABLE` or `HUB_BUSY`. No work was sent. Retry later. |

### `prepare`

For [one task](../README.md#quick-test) supply `--project`, one selector, `--instruction-file` and at least one `--include`. Default output is local v2 task JSON. On POSIX, `--output-workspace` saves private numbered files and prints `work` and `task` (ordered `tasks` for batches).

| Input | Contract |
| --- | --- |
| `--repo` | Exact Git worktree root |
| `--at REF` | Single existing commit, equivalent to equal base and head pins |
| `--base A [--head B]` | Comparison with head defaulting to `HEAD`. Choose this or `--at`. |
| `--include PATH` | Distinct literal paths to committed regular files. Unchanged files come from head. Deleted files appear in the patch. Directories, symlinks and submodules are excluded. |
| `--artifact "PATH=FILE"` | Add a local UTF-8 attachment at a distinct relative destination. |
| `--indexed` | Force [indexed reads](#worker-babojubus-worker-streamable-http). Snapshots above 512 KiB are indexed automatically. |
| `--instruction-file` | UTF-8, 1–16,000 characters after trimming |

Check the commit pins and use up to 100 normalized repository-relative POSIX paths without `..`, backslashes or control characters.

- The 512 KiB limit counts all UTF-8 artifacts, including attachments and `.dot-bridge/diff.patch` with both commit SHAs.
- Preparation stops collecting artifacts above 2 MiB. Indexed and workspace tasks must also fit 2 MiB after serialization.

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

This shows which ID would be used, not whether the Worker is available. The choice never moves to another Worker because one is unavailable.

| Error | What to do |
| --- | --- |
| `WORKER_REQUIRED` | Several Workers are registered and nothing selects one. [List them](#list-workers) and pass the exact ID of one. |
| `WORKER_RESOLUTION_UNSUPPORTED` | The Hub does not offer this lookup. Pass an explicit ID, set `remote.default_worker` or upgrade the Hub. |
| `WORKER_DISCOVERY_UNSUPPORTED` | The Hub does not offer the Worker list. Ask its operator for the exact ID or upgrade the Hub. |
| `UNKNOWN_WORKER` | The selected ID is not registered. The queue accepted no work. If it is the default, correct or clear the default. |
| `WORKER_SUSPENDED` | The Hub operator [suspended](#suspend-a-worker) the selected Worker. The queue accepted no work. Wait for the operator or approve another Worker. |

Reminders and reassignments always need an explicit ID.

#### List Workers

`workers list [--json]`, or `bridge_list_workers` over MCP, shows the Workers you can choose from.

```sh
babojubus --config "$config" workers list --json
```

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

- A Worker that is not suspended can still be offline.
- Choose by `worker_id`. A `display_name` can be missing or repeated.
- `default_worker` and `is_default` come from your own config, never from the Hub.
- `default_missing: true` means that the default is not registered. Correct it or pass an explicit ID.

#### Set a default

Each config keeps its own default. `--worker` and the `worker` parameter apply to one submission and leave the default as it is.

1. Edit the config. In standalone mode set the top-level `default_worker`. On a remote node set `remote.default_worker`. To clear it, remove the key or set it to `null`.
2. Restart a running standalone Dispatcher.
3. Run `doctor --json`, then `workers list`. A default you set must be registered and not suspended.
4. Run `workers resolve` and check the ID and `reason`.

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

`submit` keeps the approved Worker, even if the default or the registered Workers changed since. For a different Worker, confirm delegation and approve a new manifest with a fresh batch ID.

- `manifest` requires a private user-owned POSIX directory with 1–6 distinct regular task files directly inside it. Use absolute CLI, config and work paths. Existing manifests are preserved.
- `submit` verifies the digest, bindings, paths and exact task bytes. Preserve the approved files for retries.
- For MCP, use `submit --dry-run` offline and pass the entire returned `send_args` unchanged to `bridge_batch_send`. The Dispatcher checks `destination` before accepting work. Omitting it makes a raw submission without that approval check.
- For direct submission use `babojubus --config PATH dispatch BATCH_ID [--worker ID] [--channel auto] --task FILE`. Repeat `--task` in order. Omit it or use `-` for one task on stdin. Inspect and retain the original payloads yourself.
- Raw tasks require `task_version: 2`, project, instruction, explicit model and effort, allowed paths and artifacts. Use `prepare` output as a template. Unknown fields and author selectors such as `profile` are rejected.

### Approval versions

| Dispatcher mode | Task | Manifest | Destination check |
| --- | --- | --- | --- |
| Standalone | v2 | v3 | Manifest binds the config path and identifies the canonical config path and resolved database path by digest. |
| Remote | v2 | v3 | Manifest binds the config path and `origin`, `hub_id`, `node_id` and `protocol_version` from the local enrollment. |

Confirm the queue separately. A running standalone Dispatcher keeps its resolved path even if an alias changes. Replacing the database at that same path cannot be detected by path checks.

Rotating or renewing credentials for the same remote identity preserves the binding. A changed destination fails before sending. Preserve the original approval and follow [troubleshooting](#troubleshooting).

### `status`

Inspect task states, progress, results, and notification delivery attempts. Like MCP `bridge_batch_status`, `status` is a write operation that also requeues expired claims globally and clears their `progress`:

```sh
"$cli" --config "$config" status review-round-1 --wait 120
```

- `--wait SECONDS` polls until every task in the batch reaches `completed`, `unverified`, or `blocked`, or the timeout expires and returns the latest snapshot. `0` returns immediately and negative values are rejected.
- Remote status includes the latest 100 notifications for the batch, with the latest 20 delivery attempts for each. Standalone status keeps the full history.
- In remote mode, a lookup without a readable reply fails with `REMOTE_UNAVAILABLE`, and you can repeat it.
- Completed results include the reported `model`, `effort` and `run_reference`.
- Every task has a `review` field, and `review_support` shows whether the queue can report it. Check both before relying on an answer.

| `review_support` | `review` | Meaning |
| --- | --- | --- |
| `available` | `{"flagged": true, "generation": 1, "epoch": "..."}` | The owner [set this answer aside](#results). Do not act on it. |
| `available` | `{"flagged": false, "generation": 0, "epoch": "..."}` | No mark is set. This does not verify the answer. |
| `available` | `null` | The task has no answer. |
| `unavailable` | `null` | The Hub does not offer result review. Marks are unknown. |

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
- `--limit` takes 1 to 100 and defaults to 50. While `next_cursor` is not `null`, repeat the command with the same window and `--cursor TOKEN`.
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
| `UNKNOWN_RESULT` | Check the task ID and the node. |
| `RESULT_NOT_READY` | The task has no answer yet. |
| `RESULT_EXPIRED` | The answer is gone. This says nothing about whether it was sound. |
| `REVIEW_CONFLICT` | The mark or the database changed since you read it. Read the status again and decide again. |
| `REVIEW_LIMIT` | This answer's mark cannot change any more. |
| `REVIEW_CLIENT_REQUIRED` | An answer in the batch is set aside and this node cannot show it. Upgrade this node. |
| `REVIEW_UNAVAILABLE` | The Hub does not offer result review. Upgrade the Hub. |

### `dispatcher` and `worker`

- `babojubus [--config PATH] dispatcher` runs the local Dispatcher MCP server on stdio.
- `worker [--host HOST] [--port PORT] [--oauth]` serves Streamable HTTP at `/mcp`. Default `127.0.0.1:8731`. Bearer mode accepts only `127.0.0.1`, `::1` or `localhost`. All other binds require OAuth.
- Pass a bare IP or ASCII DNS name, including bare IPv6 like `--host ::1`. Omit brackets, ports, zones and URL schemes. IPv4-mapped IPv6 and ambiguous numeric hosts are invalid.
- Terminate HTTPS at the proxy, restrict the plain HTTP port and forward both `/mcp` and `/.well-known/oauth-protected-resource/mcp`. For a remote proxy select a reachable bind and forward the configured resource authority as `Host`.
- Maximum request body 1 MiB. OAuth tokens up to 16 KiB must meet the [authentication checks](#troubleshooting).

## Backup, restore and standalone migration

These operator commands run offline on the Hub host with the Hub key. They do not start a sender, contact a remote host or overwrite an existing output.

Use a filesystem with atomic no-replace directory publication, such as Linux with `renameat2`, and Python 3.12+ for a database with an existing WAL. Keep the database and all sidecars together. Allow room for the largest database and its serialized copy.

### Prepare and back up

1. Stop all Hub writers, standalone writers, Workers that can claim work, and notification senders on both sides. Keep the Hub stopped. `--stopped` confirms that you did this. It does not stop services.
2. Run `hub backup --out NEW --stopped` with the Hub config. Add `--config-out NEW` to write the matching configuration separately. Keep the Hub master key, credential-bearing configuration and TLS or service keys outside the bundle. The key is never copied into it.
3. Inspect the reported active claims, uncertain or sending deliveries, pending notifications and retention-due tasks. `sending` or `uncertain` means delivery may have occurred. Reconcile every entry of `uncertain_deliveries`, including its `attempt_states`, outside these commands before the next Hub start.

```sh
babojubus --config /absolute/private/hub.json hub backup --out /absolute/private/backups/snap-1 \
  --config-out /absolute/private/backups/snap-1-config.json --stopped
```

Use database paths without `..` components or symbolic links for both Hub and standalone maintenance. Choose separate destinations for `--out` and `--config-out`. Neither path may be inside the other.

If you see `MAINTENANCE_PARTIAL_OUTPUT`, the configuration copy was written but the database bundle could not be confirmed. Leave the original Hub stopped and retry with a fresh `--out` directory. Use a new `--config-out` path or omit it if the saved configuration still matches. Verify the new bundle with `hub restore --check-only` before relying on it.

Check the reported Hub ID and origin against independent records. Keep the key separate and retain both the backup and the key. Historical snapshots can contain content that has expired on the live Hub. Backups exclude the material listed under [backup exclusions](../skills/setup-babojubus-hub/references/recovery.md#backup-exclusions).

Standalone databases, their sidecars, configuration and backups are plaintext and contain task content and claim tokens. Protect them with owner-only permissions and encrypted storage. Hub encryption does not protect them after a migration.

### Test restore and reconciliation

```sh
babojubus --config /absolute/private/hub.json hub restore --from /absolute/private/backups/snap-1 \
  --stage /absolute/private/restored/snap-1 --expected-hub-id HUB_ID --expected-origin https://hub.example.com --check-only
```

`--check-only` validates and inventories without creating the stage. Without it, restore writes a new private directory containing `hub.sqlite3` and a receipt (`maintenance.json`). The backup, live database and configuration stay unchanged. A wrong key or a changed or damaged backup fails without replacing existing data.

A restored Hub has the state of the snapshot. Before reopening access, reconcile later changes using independent records. For an older snapshot, follow [stale Hub backup restore](../skills/setup-babojubus-hub/references/recovery.md#stale-hub-backup-restore).

- Apply credential revocations or rotations that happened after the snapshot before activating. `--revoke-node NODE_ID` applies a known revocation to the staged copy only. Review `hub nodes` and other audit records for later changes.
- Suspend every Worker whose account or token was compromised or replaced after the snapshot, even if it is active again today. Repeat `--suspend-worker WORKER_ID` for each one. It changes only the staged copy.
- Compare the marks on answers and the access history with independent records. Both end at the snapshot. Ask each owner to set aside again what it had flagged later.
- Reconcile work accepted, instructions/reassignments, deliveries, invites and other side effects that happened after the snapshot. Until reconciliation is complete, keep writers and senders stopped.
- Review `retention_due_tasks` and notification delivery states. `--apply-retention` applies normal completion expiry to the staged copy only. Otherwise the first Hub start applies it.

Obtain explicit operator approval after [cutover verification](#verify-cutover-and-roll-back). Activate only by pointing a stopped Hub configuration at the staged database. Keep only one sender active. Reconcile every entry of `uncertain_deliveries`, including its `attempt_states`, with its external transport before the first Hub start. Never blindly resend a notice with an unknown outcome.

### Migrate a stopped standalone queue

[Prepare and back up](#prepare-and-back-up) both sides first. Preserve the stopped standalone config, database and sidecars together.

Create an owners map JSON object whose keys are exactly every standalone batch ID and whose values are active registered destination node IDs.

```sh
babojubus --config /absolute/private/hub.json hub migrate-standalone \
  --source-config /absolute/private/standalone.json \
  --owners /absolute/private/owners.json \
  --stage /absolute/private/migrated/legacy-1 --stopped --missing-timestamp-policy block
```

Use an existing Hub and distinct input and output paths without aliases or hardlinks. Migration stages a clone and leaves both originals unchanged. Resolve conflicting IDs, ownership or request keys before retrying. Drain live claims first. Expired claims return to the queue without a token or progress. If the source names a Worker that is [suspended](#suspend-a-worker) on the Hub, migration stops with `MAINTENANCE_WORKER_SUSPENDED` and creates no stage. Do not resume the Worker only to get past this check.

Check the private receipt for new Hub references and any remapped notification IDs. Assignments, revisions, changes, retained content and delivery history are preserved.

Choose a policy for terminal tasks without a recorded completion time, even if Hub retention is disabled. A supplied time sets expiry only. `results find` still reports `unknown_submission_time` for them.

| Option | Result |
| --- | --- |
| Default (`block`) | Stop if any terminal task lacks a trustworthy time. |
| `--completed-at FILE` | Supply a protected JSON map from terminal task IDs to Unix completion times. Normal expiry applies. |
| `--missing-timestamp-policy expire` | Discard terminal content with missing times in the staged copy. Preserve replay protection, unfinished siblings and receipts for sending or uncertain attempts. |

Subscriptions keep their scope, expiry and secret rotation. Unfinished subscription checks are not migrated. Let them expire or re-register after cutover.

`--check-only` prints the redacted source, destination and planned inventory without staging.

### Verify cutover and roll back

Before accepting writes, verify the staged generation on a disposable copy. Block outbound delivery at the network level before starting a test Hub. Startup can drain pending notices even if test submissions use a disabled channel. Compare delivery receipts before the start.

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

Opening a standalone queue with a newer release can upgrade it in place. Stop every CLI, Dispatcher and Worker process and copy the database with its sidecars before upgrading, because an earlier release cannot open the upgraded queue.

Set top-level `completed_retention` in the Hub config to positive whole seconds (default 604800, seven days) or `null` to disable expiry. The clock starts at first terminal submission. Identical retries do not reset it.

Expired tasks show `expired` without a result. Unfinished tasks remain available. Reusing an expired batch ID cannot enqueue another task. Use a fresh ID for new work. Historical backups have their own lifetime. See [Hub storage](architecture.md) for exposed metadata, encryption, recovery and retry details.

## MCP tools

An error with a stable code starts its message with that code, as in `WORKER_REQUIRED: ...`. The codes match those of the CLI. Decide on the code, not the wording.

These codes refuse a reminder, instruction or reassignment before anything changes.

| Code | Meaning |
| --- | --- |
| `REQUEST_CONFLICT` | The `request_id` was already used with other arguments. |
| `REQUEST_EXPIRED` | The request or its task has expired. |
| `BATCH_EXPIRED` | The batch of a reminder has expired. |
| `NO_ACTIVE_TASKS` | The Worker has no queued or claimed task in this batch. |
| `TASK_UNAVAILABLE` | The task is unknown, finished or not yours. |
| `WORKER_SUSPENDED` | The Hub operator [suspended](#suspend-a-worker) the Worker that a reassignment names. The task keeps its Worker. Wait for the operator or choose another authorized Worker. |
| `REQUEST_REJECTED` | Any other refusal, such as reassigning to the current Worker. |

### Dispatcher (`babojubus dispatcher`, stdio)

| Tool | Purpose |
| --- | --- |
| `bridge_resolve_worker` | Name the Worker for new work without an explicit ID, and the reason. See [Worker selection](#worker-selection). |
| `bridge_list_workers` | List the registered Workers with label, suspension and this Dispatcher's default. See [List Workers](#list-workers). |
| `bridge_batch_send` | Queue ordered tasks for a worker and request a notice (default `auto`). `worker` is optional for raw submissions and required with an approved `destination`. A `destination` that does not match the selected Dispatcher is rejected before any work is stored. |
| `bridge_ring_doorbell` | Notify a worker about active tasks without creating work. |
| `bridge_add_instruction` | Append in-scope guidance to an active task and increment its revision. Expanded scope requires a new task. |
| `bridge_reassign_task` | Requeue for another worker, invalidate the claim, increment revision and notify affected workers. Share only with the named worker or authorized pool. Clarify any new destination first. |
| `bridge_batch_status` | Read a batch and expire stale claims across the queue. |
| `bridge_find_results` | List retained answers that one Worker submitted in a closed UTC window, without their bodies. Takes `worker`, `from_utc`, `until_utc` and optional `limit` and `cursor`. See [`results`](#results). |
| `bridge_set_result_review` | Set one answer aside or remove the mark without changing the answer. Takes `task_id`, `flagged`, `expected_generation` and `expected_epoch`. |
| `bridge_connection_health` | Remote mode only. Return this Dispatcher's [credential and certificate report](#credential-and-certificate-health). |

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

`bridge_add_instruction` and `bridge_reassign_task` use `auto` for each recipient, independent of the original batch channel.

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
| Response data read | 64 KiB per connection, including headers. |

A blocked destination fails a subscription check with `challenge_failed` and leaves existing subscriptions as they were. During delivery the attempt is `failed` with `MCP event destination failed validation.` and is not retried. The task stays on its queue.

Custom ports, IP literals and single-label host names are accepted.

### Residual work reminders

The Hub enables reminders by default. To disable them, set `"residual_reminder": false` in the Hub config. Standalone ignores the setting and remote configs reject it.

The Hub can send one extra notice per batch and Worker. It neither resubmits nor claims work. All conditions must hold.

- The initial notice was accepted. Reuse the accepting transport even if `auto` would now choose another.
- The Worker has a terminal result and work still queued in that batch. Expired claims count as queued. No claim for that Worker in the batch is live and the Worker has fewer than six live claims overall.
- At least five minutes have passed since the latest completion, claim, notification update, change or delivery attempt.
- The Worker is not [suspended](#suspend-a-worker).
- There is no earlier reminder, suppressed channel (`none`), or pending, sending or uncertain notice or attempt for this batch and Worker.

The Hub rechecks before sending, including after restart. Disabling the setting or losing eligibility cancels pending reminders. A canceled or failed reminder still uses the allowance. Explicit reminders remain available and suppress later automatic reminders. Check status before requesting one.

### Retries

If submission may have succeeded, check status on the original queue first. Never switch queues or issue a new ID to resolve uncertainty.

Retry with the explicit ID of the original Worker. The manifest, `send_args`, every submission receipt and the error of an uncertain remote submission name it. If you cannot establish the original Worker, stop and report the outcome as unknown.

Never omit the ID on a retry, because the automatic choice can differ by then. Retrying accepted work creates no second assignment or notice and returns the same receipt ID with the current delivery state. A changed request fails with `BATCH_CONFLICT`.

- **Approved submission** — replay only through the original interface with the same destination, manifest, approved digest and exact task files. Preserve the batch ID, worker, channel and task order.
- **Raw CLI or MCP submission** — direct `dispatch` and raw `bridge_batch_send` require no approval digest. Replay only on the same queue and interface with the original batch ID, worker, channel and identical ordered payloads. Preserve any supplied destination.
- **Accepted work** — delivery is separate. The Hub drains pending notices, including after restart. It does not automatically resend sending, uncertain or failed attempts. Reconcile delivery before a fresh reminder. Never resubmit for a failed notice.
- **Interrupted delivery** — a stopped process can leave a notice in `sending`. The next Hub start marks it `accepted`, `uncertain` or `failed` and sends nothing again. A standalone Dispatcher leaves it in `sending`.
- Retry a reminder or change with the same `request_id` and arguments. It creates no new notice and returns the same receipt ID with the current delivery state. Other arguments under that ID are refused. Instructions and reassignments share an ID namespace.
- If the recipient of a pending notice was removed, a standalone Dispatcher reports `UNKNOWN_WORKER`. Restore the Worker and replay. A Hub marks the notice `failed` and does not send it again. Reconcile delivery before a fresh reminder.
- A repeated claim can reserve additional work. A repeated identical result with the same token and revision returns its receipt even after lease expiry. A different terminal result conflicts.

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

- **Task or manifest definitively rejected.** Preserve the original files. Prepare and approve a new batch with a fresh ID. Never rewrite an approval or switch queues. For uncertain acceptance, follow [retries](#retries) first.
- **Notification remains in `sending`.** Delivery was claimed and may have been interrupted. Check your webhook or mail server logs before calling `bridge_ring_doorbell` with a new `request_id`.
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
