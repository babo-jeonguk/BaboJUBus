# Configuration, CLI, and MCP Reference

Start with the [first review](../README.md#quick-test). Use `babojubus COMMAND --help` for syntax.

## Configuration (`config.json`)

Keep your configuration private (POSIX owner-only directory `0700` and file `0600`, no symlinks). Check Windows ACLs separately. Use absolute paths for services, manifests and approved submissions. Config lookup order is:

1. Explicit global `--config PATH` (before the subcommand). Relative paths start in the current directory.
2. `BABOJUBUS_CONFIG` environment variable (must be an absolute path after optional current-user `~` expansion; no `~user` expansion, blank values, or shell interpolation).
3. Platform per-user default:

| Platform | Default path | Notes |
| --- | --- | --- |
| Linux / WSL / POSIX | `$XDG_CONFIG_HOME/babojubus/config.json` or `~/.config/babojubus/config.json` | Empty or relative `XDG_CONFIG_HOME` falls back to `~/.config`. |
| macOS | `~/Library/Application Support/babojubus/config.json` | Always under the user's `Library/Application Support`. |
| Windows | `%APPDATA%\babojubus\config.json` | Falls back to `<home>\AppData\Roaming\babojubus\config.json` if `APPDATA` is unset/empty; a malformed `APPDATA` errors. |

Relative database paths start beside the selected config. Commands do not search the checkout or fall back when a selected file is invalid. For older databases see [cutover](#rolling-upgrade-and-v2-cutover).

### Upgrading from a checkout-local setup

Older versions defaulted bare commands to `./.babojubus/config.json`. Before upgrading:

- Pin `--config /path/to/BaboJUBus/.babojubus/config.json` (or `BABOJUBUS_CONFIG`) in scripts, `dot-bridge-dispatcher` MCP registrations, and background service units; **or**
- Stop all writers (`worker`, `dispatcher`, CLI runs), back up `config.json` and SQLite state (including any `-wal`/`-shm` sidecars), and move them together (or keep an absolute `database` path) to the new location. Never reassign an existing worker ID to a different principal.

### Fields

| Field | Required | Default | Notes |
| --- | --- | --- | --- |
| `database` | No | `"state.sqlite3"` | SQLite database filename or relative path (drive/root-free, resolved against `config.json`'s lexical parent) or explicit absolute path. Blank, NUL, and ambiguous Windows drive-relative/rooted-without-drive paths are rejected. A standalone Dispatcher resolves the database path once at selection and uses that same resolved path for its destination identity and store connections; retargeting a filesystem alias afterward does not redirect that running Dispatcher, while replacing the database at the resolved canonical path itself is not detected (queue identity remains path-based, with no persistent UUID or schema change). |
| `lease_seconds` | No | `1800` | Claim lease duration in seconds (`60`–`86400`). |
| `workers` | Yes | — | Map of worker IDs (`1`–`80` chars: `[A-Za-z0-9][A-Za-z0-9_.-]*`) to worker definitions. At least one worker is required. |
| `oauth` | For `--oauth` | `null` | OAuth 2.1 verifier settings (`issuer`, `jwks_url`, `resource_url`, optional `scope` defaulting to `"bridge:worker"`). All URLs must use HTTPS without credentials, queries, or fragments; `resource_url` path must be `/mcp`. |
| `smtp` | For Dot Mail | `null` | Outbound SMTP settings (`host`, `port` default `465`, `implicit_tls` default `true`, `password_env_by_sender` map of sender email → env var name). |
| `mode` | No | `"standalone"` | Explicit `"standalone"`, `"hub"` or `"remote"`. Contradictory combinations of `hub`, `remote`, local storage or Worker/notification settings are rejected. |
| `hub` | For `mode: "hub"` | `null` | Required Hub settings: canonical HTTPS `origin`, separate protected `key_file`, and `listen` (`direct-tls` with `tls.cert_file`/`tls.key_file`, or `ingress` with `trusted_upstream: true` and a loopback `host` or `unix_socket`). Paths resolve relative to the config file. |
| `remote` | For `mode: "remote"` | `null` | Required remote node settings: canonical HTTPS `origin`, optional `ca_file`, and protected local `credential_file`. Remote configs forbid Hub database, key, Worker, OAuth, SMTP and lease settings. Paths resolve relative to the config file. |

Each entry under `workers.<worker_id>` accepts:

| Field | Notes |
| --- | --- |
| `token_env` | Environment variable name holding a static bearer token (at least 32 chars). Used in default bearer mode. Must be unique per worker. |
| `oauth_subject` | Stable JWT `sub` claim for that worker in `--oauth` mode. Must be unique per worker. |
| `dot_email` | Dot Mail inbox address (`dotmail.com` or `*.dotmail.com`). Must be paired with `owner_email` and unique per worker. |
| `owner_email` | ChatGPT account email that owns the Dot and authenticates to SMTP. Must be paired with `dot_email`. |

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

Standalone remains the default when `mode` is omitted. Hub mode keeps the existing Worker MCP tools, OAuth audience/scopes/subject mapping and central notification settings, and adds protected node identity routes on the same HTTPS service. Generate a separate 32-byte Hub key with `babojubus._hub_storage.generate_hub_key` and keep it owner-only (`0600`). HTTP/Hub state is stored in the protected `database`; its root key is never in config, database or logs.

```json
{
  "mode": "hub",
  "database": "hub.sqlite3",
  "workers": {"personal-dot": {"oauth_subject": "user-subject-id"}},
  "oauth": {
    "issuer": "https://login.example.com",
    "jwks_url": "https://login.example.com/jwks",
    "resource_url": "https://hub.example.com/mcp"
  },
  "hub": {
    "origin": "https://hub.example.com",
    "key_file": "hub.key",
    "listen": {
      "mode": "direct-tls",
      "host": "0.0.0.0",
      "port": 8743,
      "tls": {"cert_file": "tls.crt", "key_file": "tls.key"}
    }
  }
}
```

Use `listen.mode: "ingress"` with `trusted_upstream: true` only behind an HTTPS ingress that forwards the canonical Host header to an isolated loopback port or Unix socket; do not expose a plaintext credential-bearing listener on a non-loopback address. The canonical origin always comes from config, never forwarded headers.

```json
{
  "mode": "remote",
  "remote": {
    "origin": "https://hub.example.com",
    "ca_file": "hub-ca.crt",
    "credential_file": "hub-node-credential.json"
  }
}
```

Remote mode stores no Hub database or key and no Worker/SMTP secrets. `remote connect` verifies system or explicit CA trust, reads the invitation from hidden input or protected stdin redirection, checks `whoami` identity, and saves an owner-only credential file bound to the config path, origin, Hub ID and node ID. One fixed owner-only lock file per verified physical credential directory serializes connect and disconnect across preflight, enrollment and install; first creation uses no-clobber creation and replacement requires revalidating the existing bound credential before atomic replacement. POSIX `0700` directory/`0600` files are verified; if protection cannot be assured, no credential is persisted. Existing config, CA or unrelated files and other configs' credentials are never overwritten or removed. Recovery guidance is generic until authenticated `whoami` confirms the node; only a verified node ID is named after local persistence failure, and unvalidated response text is never reflected. If terminal echo cannot be disabled, connect refuses before reading the invitation and requires protected stdin redirection. `remote status` separates local credential state from fresh server confirmation and never reads work batches. `remote disconnect` removes only local credentials, keeps remote mode and Hub data, and reports failure. Remote mode runs Dispatcher work only through the Hub's authenticated HTTPS work API: `dispatch`, `submit`, `status` and stdio `dispatcher` pin the enrolled node identity without opening local SQLite, events, SMTP, a listener or a Worker. Each remote operation reloads the current configuration through the bounded regular-file, unique-key verified loader, requires remote mode, compares its resolved destination to the pinned tuple and uses that verified snapshot for transport. Approved remote manifests (version 3) digest-bind the destination tuple `(origin, hub_id, node_id, protocol_version)` resolved offline from the protected path-bound credential; rotation for the same Hub/node keeps the destination valid, while reenrollment under another ID, same-path destination changes or legacy v2 remote manifests fail before sending content. Dry runs and preparation stay local and offline; approved dry-run `send_args` include the explicit `destination` (remote tuple or SHA-256 identity derived from the canonical config path and resolved standalone database path, never the raw paths); standalone and remote `bridge_batch_send` accept that optional `destination` and reject a mismatch before opening or storing work, while raw CLI/stdio submissions without a destination remain valid selected-Dispatcher operations without claiming manifest approval. Verification resolves the selected config with a bounded 1 MiB regular-file read and unique-key JSON validation, rejecting Hub, invalid, indeterminate or ambiguous configurations without exposing their contents; legacy standalone v2 approvals remain valid. Hub work responses commit accepted work and reserve notices before acknowledgement, report delivery state separately, and never treat accepted as delivered. Definite pre-send failures, authoritative rejections, accepted work with pending delivery, and unknown outcomes (where a committed response may be lost, truncated or invalid) are reported distinctly; unknown outcomes preserve the original batch or request ID and direct status reconciliation or identical replay rather than a fresh ID. Delivery drains never-started pending reservations in a background loop started on Hub startup and on periodic scans without delaying readiness for pending delivery, and never resends sending, completed, failed or uncertain attempts; a fresh explicit reminder can retry delivery. Missing-worker reservations settle as failed with a safe detail so they cannot starve later pending notices, while transient storage failures leave reservations pending for retry. Hub exact retries and owner-scoped replay, conflict and expiry outcomes are resolved inside the authenticated transaction before current worker-registration policy is applied to new effects, and malformed terminal status projections, unencodable mutation acknowledgments, unencodable or oversized status projections or invalid follow-up receipt counts cannot be reported as accepted success.

## Profiles (`profiles.json`)

Choose one selector per task. Put the objective and reporting requirements in the instruction file.

| Selector | Request |
| --- | --- |
| `--model ID [--effort LEVEL]` | Listed model and supported effort. Defaults to that model’s catalog default. |
| `--profile NAME` | Preset model and effort. Built-ins `reviewer`, `design-checker` and `analyst` request `gpt-6.3-astra` with `high` effort. |

Use global `--profiles-file /absolute/path/to/profiles.json` or save `profiles.json` beside the selected config. Validate with `doctor --profiles`. Use strict UTF-8 JSON with unique keys, up to 64 KiB and 100 profiles.

```json
{
  "version": 2,
  "profiles": {
    "fast-review": {"model": "gpt-6.3-astra", "effort": "medium"},
    "paper-compare": {"model": "example-model-v2", "effort": "high"}
  }
}
```

- `version` must be `2`; `profiles` is required. Unknown fields, wrong types, explicit nulls, blank values, and reserved built-in IDs (`reviewer`, `design-checker`, `analyst`) are rejected. `role` is rejected even when null.
- Version 1 catalogs are rejected with a redacted migration diagnostic: retain each wanted `model`/`effort` tuple (default `effort` `high`), remove `role`, move any intended framing into task instructions, bump `version` to `2`, and validate.
- Profile IDs use the same case-sensitive 1–80 character ASCII ID syntax as workers. `model` is a required opaque ID matching `[A-Za-z0-9][A-Za-z0-9._-]{0,127}`; `effort` defaults to `high` and uses the bounded lowercase effort-ID syntax `[a-z][a-z0-9_-]{0,31}`.
- The private profile catalog must be a regular file with no symlink or `..` traversal. On POSIX the parent directory must be owned by the current user with mode `0700` and the file owned by the current user with mode `0600`; other platforms do not claim POSIX or Windows ACL verification.


Custom profiles can request hidden models. Known models require supported efforts. Unknown model IDs in custom profiles or raw tasks remain unverified requests. Preparation freezes the selected values. `profile_id` records the preset name only. Later catalog changes cannot alter submission.

## CLI commands

Place global options before the subcommand. Use `--config PATH` (overrides `BABOJUBUS_CONFIG` and the platform per-user default) and `--profiles-file PATH` (explicit absolute profiles catalog path; defaults to `profiles.json` beside the selected config path).

Use the global `--json-errors` flag before the subcommand for machine-readable argument and command errors on stderr (exit 2). The envelope is `{"error":{"code":"UNKNOWN_BATCH","retryable":false}}`. Codes include `INVALID_ARGUMENTS`, `CONFIG_INVALID`, `INVALID_INPUT`, `INVALID_SUBMISSION`, `UNKNOWN_WORKER`, `UNKNOWN_BATCH`, `BATCH_CONFLICT`, `DATABASE_ERROR`, `IO_ERROR` and `GIT_TIMEOUT`. Stop on these errors. A lost response needs separate recovery. Delivery outcomes remain part of successful submission responses.

### `doctor`

Run `babojubus doctor` for text or `babojubus --config "$config" doctor --json` for a report with `ok`, `config`, `workers`, `oauth_workers` and `checks`. Exit 1 indicates failed checks and still writes the report to stdout. Exit 0 means all performed checks passed. The command checks the config path, POSIX ownership and permissions, schema, OAuth subject availability and configured SMTP sender credentials in the current environment. Unsafe POSIX permissions or ownership stop inspection before loading the config. `oauth_workers` lists IDs with both global OAuth configuration and a subject. Mixed authentication passes with `OAUTH_PARTIAL`. Check the target ID even on exit 0. Use a canonical path without symlinks or parent traversal.

Add `--profiles` to also validate the profiles catalog locally. It reports `PROFILES_VALID` with a profile count, `PROFILES_INVALID` on a malformed, legacy-version, or unsafe catalog, or `PROFILES` skipped when the optional default catalog is absent. Values and raw validation errors are not printed; an explicit `--profiles-file PATH` must exist and be valid.

The check opens no database and makes no network requests. Service health, HTTPS and delivery remain unverified. Windows ACLs require separate inspection. A missing SMTP password in the current shell does not establish what a running dispatcher inherited.

### `models`

`babojubus models [--json] [--include-hidden]` lists the bundled catalog version, IDs and supported efforts offline. Hidden models remain unavailable for direct selection. Check actual availability with the runtime.

### `hub`

All `hub` commands require `mode: "hub"`. `hub status` reads config, checks the stable owner-only POSIX `flock` lock state and instance marker, and probes listener reachability without opening or creating the store or probing PIDs; it reports `configured`, `reachable`, `ready` and `origin` and does not claim external TLS verification. Only one Hub instance can own a database at a time; readiness is published after listener startup and cleaned up only by the owning instance. Local operator key protection is verified on POSIX and fails closed when it cannot be verified.

- `hub start` opens the protected Hub store, reuses the existing Worker MCP/OAuth and notification wiring, and serves the versioned node identity routes (`/hub/v1/nodes/enroll`, `/hub/v1/nodes/whoami`) beside `/mcp`. Direct TLS requires certificate and key; ingress mode requires explicit `trusted_upstream` and a loopback or Unix-socket upstream. Access logging is disabled and unexpected errors return fixed messages.
- `hub invite --output FILE [--ttl SECONDS]` issues one expiring single-use invitation. `--output` is required and creates a new owner-only protected file (`0600` in a `0700` directory) containing only the raw invitation line plus newline for protected stdin redirection. The secret is never printed; stdout carries metadata (`invite_ref`, `node_id`, `expires_at`, `mode`, `invitation_file`). Protected output publication happens before the issuance transaction commits, so output failure leaves no invitation or pending rotation. `hub rotate NODE_ID --output FILE [--ttl SECONDS]` issues a replacement tied to the node's current generation, adds `status: "rotation_pending"` and completes only when redeemed.

```sh
babojubus --config /absolute/private/hub.json hub invite --output /absolute/private/invite.txt
babojubus --config /absolute/private/remote.json remote connect < /absolute/private/invite.txt
```
- `hub nodes` lists node IDs, state, generation, timestamps and pending invitation expiry without secrets. `hub revoke NODE_ID` immediately denies the node, removes its verifier and invalidates outstanding recovery invitations across restarts while leaving accepted tasks and ownership mappings intact.

Local operator commands require an owner-only Hub key file. Enrollment consumes an invitation atomically; concurrent redemption has one winner, expired/reused invitations fail, and a rotation invalidates the previous credential without changing the node ID or other nodes. If an enrollment response or local save fails, do not replay the invitation: inspect `hub nodes`, then rotate or revoke the node. Use `hub revoke` for compromise; remove a lost device's node server-side.

### `remote`

All `remote` commands require `mode: "remote"`. `remote connect` prints the canonical destination and trust boundary before taking the invitation from hidden input or a protected stdin redirection, rejects redirects, origin changes, invalid certificates, URL credentials/query/fragments and identity mismatches, then confirms identity through authenticated `whoami` before saving the local credential. Failures report incomplete enrollment and recovery rather than automatically replaying. `remote status` exits `0` only when the destination and current node identity are freshly server-confirmed (local credential state is shown separately); otherwise it prints the report and exits `1`. `remote disconnect` validates that the file is a credential bound to this config before removing it, leaves config and Hub data untouched, and returns a nonzero exit if removal fails.

### `prepare`

For [one task](../README.md#quick-test) supply `--project`, one selector, `--instruction-file` and at least one `--include`. Default output is local v2 task JSON. On POSIX, `--output-workspace` saves private numbered files and prints `work` and `task` (ordered `tasks` for batches).

| Input | Contract |
| --- | --- |
| `--repo` | Exact Git worktree root |
| `--at REF` | Single existing commit, equivalent to equal base and head pins |
| `--base A [--head B]` | Comparison with head defaulting to `HEAD`. Choose this or `--at`. |
| `--include PATH` | Distinct literal paths to committed regular files. Unchanged files come from head. Deleted files appear in the patch. Directories, symlinks and submodules are excluded. |
| `--artifact "PATH=FILE"` | Add a local UTF-8 attachment at a distinct relative destination. |
| `--instruction-file` | UTF-8, 1–16,000 characters after trimming |

Use normalized repository-relative POSIX paths without `..`, backslashes or control characters. Each task allows 100 paths and 512 KiB including attachments and the reserved `.dot-bridge/diff.patch` with both commit SHAs. A serialized workspace task must fit 2 MiB. Check the pins against the requested comparison.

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

### Review access

Use the supplied snapshot as the primary source, including for automatic reviews. `allowed_paths` limits payload keys. `committed_paths` lists candidates for supplementary checks. Independent verification requires a trusted basis outside task declarations and patch headers.

| Situation | Source policy |
| --- | --- |
| Default or snapshot-only request | Snapshot only |
| Independent verification of repository, pinned SHAs and exact `committed_paths` | Snapshot + read-only connected GitHub |
| Missing paths, uncertain origin, pins or access | Snapshot only, report limitation |
| Uncommitted changes, attachments or `.dot-bridge/diff.patch` | Snapshot only |
| Conflicting versions | Keep separate, preserve snapshot |

When the task allows supplementary checks and a GitHub read is necessary, use the same repository and pinned commits. Read removals at base and additions or changes at head. Clear delegation covers these checks. Unpushed commits, unsupported pins and missing private access all require snapshot-only review. Report conflicting versions, limitations and any need for a new snapshot.

The approved scope stays fixed across instructions and updates. Review is read-only. Keep project commands, writes and credential requests out of the review. See [data boundaries](architecture.md#data-boundaries).

### `dispatch`, `manifest`, and `submit`

Use the spec above with a repository containing the selected paths and two commits. Replace the paths and choose an unused batch ID.

```bash
cli="/absolute/path/to/babojubus"
config="/absolute/private/path/to/config.json"
repo="/path/to/repo"
spec="/path/to/private/requests/tasks.json"

"$cli" prepare --repo "$repo" --base 'HEAD~1' --head HEAD \
  --tasks-file "$spec" --output-workspace
```

Set `work` to the printed directory. Record the destination and task order locally.

```bash
"$cli" --config "$config" manifest --work "$work" --cli "$cli" \
  --batch-id "review-round-1" --worker "personal-dot" --channel "auto" \
  --task "$work/task-1.json" --task "$work/task-2.json"
```

Inspect both tasks and `manifest.json` for scope, destination and secrets. Set `manifest_sha256` to the printed digest. The next command shares both tasks.

```bash
"$cli" --config "$config" submit "review-round-1" --worker "personal-dot" \
  --channel "auto" --cli "$cli" --work "$work" \
  --approved-sha256 "$manifest_sha256"
```

- `manifest` requires a private user-owned POSIX directory with 1–6 distinct regular task files directly inside it. Use absolute CLI, config and work paths. Existing manifests are preserved.
- `submit` checks the approved manifest digest, bindings, paths and exact file bytes before sharing. Standalone manifests remain version 2 with their existing bytes and bind the config path; remote manifests are version 3 and additionally bind the enrolled Hub destination tuple. Verification resolves the selected config from a bounded regular-file read (1 MiB limit, unique JSON keys) before reporting success, rejecting unreadable, oversized, malformed, ambiguous/duplicate-key or Hub configurations without exposing their contents. The final direct-submit read also uses this verified loader before any queue write. Confirm queue identity and authorization separately. Files remain available for retries.
- For MCP, add `--dry-run` to `submit` and pass the returned `send_args` unchanged to `bridge_batch_send` on the verified queue. Dry-run does not submit. Dry runs include the approved `destination` in `send_args`: remote uses its destination tuple, while standalone uses a SHA-256 identity derived from the canonical config path and resolved database path (no raw path is sent). Standalone Dispatcher selection resolves the database path once and binds both this identity and the store connection to it, so retargeting a configured filesystem alias later keeps using the originally selected queue; replacing the database at the resolved canonical path itself is not detected. The standalone Dispatcher checks that identity before enqueueing work; remote rejects a mismatch with its pinned tuple. Omitting the destination is a separate raw operation scoped to the selected Dispatcher, not manifest approval.
- For direct submission use `babojubus --config PATH dispatch BATCH_ID --worker ID [--channel auto] --task FILE`. Repeat `--task` in order. Omit it or use `-` for one task on stdin. Inspect and retain the original payloads yourself.
- Raw tasks require `task_version: 2`, project, instruction, explicit model and effort, allowed paths and artifacts. Use `prepare` output as a template. Duplicate keys, unknown fields, `role` and author selectors such as `profile` are rejected.

### `status`

Inspect task states, progress, results, and notification delivery attempts. Like MCP `bridge_batch_status`, `status` is a write operation that also requeues expired claims globally and clears their `progress`:

```sh
"$cli" --config "$config" status review-round-1 --wait 120
```

- `--wait SECONDS` polls until every task in the batch reaches `completed`, `unverified`, or `blocked`, or the timeout expires and returns the latest snapshot. `0` returns immediately and negative values are rejected.
- Remote Hub status includes the latest 100 notifications for the resolved batch in chronological order, with the latest 20 delivery attempts per notification; older history is omitted from that projection but retained in the store for delivery and replay. Task states, progress and complete results are always returned within the remote response limit. Responses exceeding those cardinalities or containing invalid progress, result or receipt text are rejected as invalid Hub responses; valid multiline progress is preserved. Standalone status keeps the full notification history.
- Completed status results include the reported `model`, `effort` and `run_reference`; incomplete completed projections are rejected as invalid Hub responses.

### `dispatcher` and `worker`

- `babojubus [--config PATH] dispatcher`: runs the local dispatcher MCP server on stdio after the bounded regular-file, unique-key config read.

- `worker [--host HOST] [--port PORT] [--oauth]` serves Streamable HTTP at `/mcp`. Default `127.0.0.1:8731`. Bearer mode accepts only `127.0.0.1`, `::1` or `localhost`. All other binds require OAuth.
- Pass a bare IP or ASCII DNS name, including bare IPv6 like `--host ::1`. Omit brackets, ports, zones and URL schemes. IPv4-mapped IPv6 and ambiguous numeric hosts are invalid.
- Terminate HTTPS at the proxy, restrict the plain HTTP port and forward both `/mcp` and `/.well-known/oauth-protected-resource/mcp`. For a remote proxy select a reachable bind and forward the configured resource authority as `Host`.
- Maximum request body 1 MiB. OAuth tokens up to 16 KiB must meet the [authentication checks](#troubleshooting).


## Protected Hub storage and retention

Open the Hub store with `babojubus._storage.open_hub(database, key_source=key_path, completed_retention=604800)`. Provide the path to a separately stored 32-byte random key. Back it up independently. A missing key, wrong key or plaintext Hub database prevents startup. Standalone queues need no key.

The default retention period is seven days. Supply a positive number of whole seconds or `None` to disable expiry. Time starts at the first terminal submission. Requests prioritize their own batch when removing expired content. The store also sweeps on open and during writes. For an idle Hub, schedule `store.prune_completed(limit=100)` periodically. Each call returns the number of tasks cleared.

Expired tasks show `expired` without a result. Unfinished tasks remain available. Reusing an expired batch ID cannot enqueue another review. Use a fresh ID for new work. Historical backups have their own lifetime. See [Hub storage](architecture.md) for exposed metadata, encryption, recovery and retry details.

## MCP tools

### Dispatcher (`babojubus dispatcher`, stdio)

| Tool | Purpose |
| --- | --- |
| `bridge_batch_send` | Queue ordered tasks for a worker and request a notice (default `auto`). Standalone and remote stdio accept an optional approved `destination` (remote tuple or SHA-256-bound standalone identity) and reject a mismatch with the selected Dispatcher before opening or storing work. |
| `bridge_ring_doorbell` | Notify a worker about active tasks without creating work. |
| `bridge_add_instruction` | Append in-scope guidance to an active task and increment its revision. Expanded scope requires a new task. |
| `bridge_reassign_task` | Requeue for another worker, invalidate the claim, increment revision and notify affected workers. Share only with the named worker or authorized pool. Clarify any new destination first. |
| `bridge_batch_status` | Read a batch and expire stale claims across the queue. |

### Worker (`babojubus worker`, Streamable HTTP)

| Tool | Purpose |
| --- | --- |
| `bridge_claim_tasks` | Lease up to 6 queued v2 tasks (optionally filtered by `batch_id`), subject to the 6-active-lease cap per worker. Non-idempotent: repeating a lost response can claim additional tasks. |
| `bridge_get_task` | Read a live claim's v2 task: approved instruction, ordered updates, requested `model`/`effort`, optional informational `profile_id`, `allowed_paths`, `committed_paths`, supplied artifacts, `revision`, and lease expiry without renewing the lease. Missing artifacts are not permission to fetch them; connected GitHub reads are limited to `committed_paths` at the same repository and pinned commit SHAs. |
| `bridge_report_progress` | Replace progress text and renew the live claim lease by `lease_seconds`. Compare the returned `revision` against the reviewed revision. |
| `bridge_submit_result` | Submit `completed`, `unverified`, or `blocked` for the reviewed `revision` (`body` up to 100,000 chars). Report run start, answer, sources used, conflicts or limits, and evidence verification separately in `body`. Identical `(claim_token, revision, result)` replays are idempotent. |

## Task states and notification channels

Tasks move from `queued` to `claimed`, then to `completed`, `unverified`, or `blocked`. Claiming requeues expired work for that worker. Status does so globally. Expiration clears progress. All three terminal outcomes release lease capacity immediately and are immutable. A fresh review requires a new authorized batch. Read `result.body` for every terminal result.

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

SMTP is configured for a worker when global `smtp`, `dot_email`, and `owner_email` are present. A missing sender mapping or a missing or empty password records one failed `smtp` attempt, with zero SMTP connections and no MCP Events failover.

`bridge_add_instruction` and `bridge_reassign_task` use `auto` for each recipient, independent of the original batch channel. A reassignment can route the new assignment and a live former claimant's revocation through different transports.

Notices move from `pending` to `sending`, then `accepted`, `failed`, `uncertain` or `disabled`. Acceptance confirms a transport receipt only. A failed notice leaves the task queued. SMTP makes one attempt. Check `smtp` or `mcp-events` in attempts to identify the actual channel.

MCP Events supports eight active subscriptions per worker, renewal at capacity, a 24-hour maximum lifetime and a five-minute key overlap during rotation. Unsubscribe cancels pending verification too. Use public HTTPS callbacks without credentials or fragments. Verify Standard Webhooks HMAC-SHA256 signatures and the `X-MCP-Subscription-Id` header. Expect up to three attempts per subscription on retryable failures. Across attempts, acceptance takes precedence over uncertainty, then failure.

### Retries

- Lost submission response? Check status on the original queue. Replay only with the original batch ID, worker, ordered payloads and channel. Keep the exact approved files. For changed inputs, inspect a new workspace and use a fresh ID.
- Retry a reminder or change with the same `request_id` and arguments. Instructions and reassignments share an ID namespace. If a pending recipient was removed, restore its configuration before replaying.
- A repeated claim can reserve additional work. A repeated identical result with the same token and revision returns its receipt even after lease expiry. A different terminal result conflicts.

## Running in the background

Keep both `babojubus worker` and your HTTPS reverse proxy or tunnel running whenever Dot claims tasks or submits results.

### Linux (`systemd --user`)

Create `~/.config/systemd/user/babojubus-worker.service` with literal absolute paths for both the `babojubus` launcher (tool install or checkout `.venv/bin/babojubus`) and `--config` (quote any path containing spaces using systemd quoting rules):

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

- **macOS:** Register `babojubus worker --oauth` (using literal absolute launcher and `--config` paths) and your tunnel/proxy client as `launchd` user agents in `~/Library/LaunchAgents/` with `RunAtLoad` and `KeepAlive`.
- **Windows:** Register both commands with literal absolute paths in Task Scheduler ("At log on" or "At startup") or run them through a local service manager.

## Troubleshooting

- **Legacy task or manifest rejected.** Reprepare and approve a fresh v2 task/manifest with a fresh `batch_id`; never rewrite, strip, or downgrade an old approved payload.
- **Notification remains in `sending`.** Delivery was claimed and may have been interrupted. Check your webhook or mail server logs before calling `bridge_ring_doorbell` with a new `request_id`.
- **Task finishes as `unverified`.** Read `result.body` for the answer and the worker's explanation of missing or mismatched execution evidence.
- **Task finishes as `blocked` and includes review findings.** Read `result.body` for the available findings. Legacy `blocked` results may contain full answers because older workers used that state when they lacked matching execution evidence.
- **`bridge_submit_result` rejects the evidence for `completed` or `unverified`.** Use `completed` for an answer with independently verified matching evidence. If you produced an answer with incomplete or mismatched evidence, use `unverified`, omit unverifiable fields, and explain the gap in `body`.
- **`bridge_submit_result` fails with `Task revision changed`.** Use `bridge_get_task` to read the latest `updates`. Reassess the answer within the approved scope and submit only for the revision you reviewed. Stop if you lost the claim.
- **`bridge_claim_tasks` returns `[]` even though tasks are queued.** Check the worker ID, batch filter and six-lease limit across all batches. Submit results or wait for leases to expire before claiming more.
- **OAuth token rejected (`401`).** Verify the token uses `RS256`, `iss` matches `oauth.issuer`, `aud` matches `oauth.resource_url`, `scope` includes `oauth.scope`, `exp` is valid, and `sub` matches a worker's `oauth_subject`.
- **Reverse proxy or tunnel returns `421` / invalid `Host` error.** DNS rebinding protection only allows `127.0.0.1:<port>`, `localhost:<port>`, the canonical authority of a concrete non-wildcard `--host` (IPv6 bracketed, for example `[::1]:<port>` for `--host ::1`), and in OAuth mode the configured `resource_url` authority including any explicit port. A wildcard `--host` (`0.0.0.0` or `::`) does not authorize wildcard Host headers. Ensure your proxy forwards one of those `Host` authorities (for a remote proxy, the configured `resource_url` authority), terminates TLS at the proxy, and restricts access to the plain-HTTP worker port.
- **SMTP notification fails with `No SMTP credential is configured`.** Confirm the environment variable named in `smtp.password_env_by_sender` is set and non-empty in the process that runs `dispatch` or `dispatcher` (for stdio MCP, set it in the client's `env` block).

## Rolling upgrade and v2 cutover

1. Stop admitting v1 work. Drain active tasks and reconcile uncertain submissions and deliveries. Review outstanding sensitive work separately. Existing tasks retain their original scope.
2. Stop old writers. Archive the private config and consistent database together. Preserve legacy `blocked` results, which may contain answers.
3. Use separate service bindings, a fresh database and new IDs. Never copy old tasks, leases, attempts or subscriptions, auto-requeue old work or point v1 at the v2 database.
4. Update CLI, worker, dispatcher sessions, skills, plugin and saved Dot instructions together. Reconnect and renew subscriptions. During mixed or uncertain rollout, use supplied snapshots only.
5. Run the [manual test](../README.md#quick-test) with nonsensitive data before enabling notices. Test optional pinned GitHub access separately with nonsensitive files.

## Removal

Unsubscribe from events, disconnect the plugin and dispatcher, disable worker and proxy services and remove installed skills. Run `uv tool uninstall babojubus` or `pipx uninstall babojubus`. For a checkout, move private state and local work outside it before deletion. Tool removal leaves user configuration and queue data in place.
