# Configuration, CLI, and MCP Reference

This document covers configuration options, local bearer-token mode, CLI commands, MCP tools, notification channels, and troubleshooting for BaboJUBus.

## Configuration (`config.json`)

Except for `submit`, which requires an explicit literal absolute `--config` matching the approved manifest, config path resolution follows one deterministic order across `doctor`, `dispatcher`, `worker`, `dispatch`, and `status` (`prepare`, `manifest`, and `--help` do not load a config):

1. Explicit global `--config PATH` (before the subcommand). Relative paths are anchored once to the caller's working directory without dereferencing symlinks.
2. `BABOJUBUS_CONFIG` environment variable (must be an absolute path after optional current-user `~` expansion; no `~user` expansion, blank values, or shell interpolation).
3. Platform per-user default:

| Platform | Default path | Notes |
| --- | --- | --- |
| Linux / WSL / POSIX | `$XDG_CONFIG_HOME/babojubus/config.json` or `~/.config/babojubus/config.json` | Empty or relative `XDG_CONFIG_HOME` falls back to `~/.config`. |
| macOS | `~/Library/Application Support/babojubus/config.json` | Always under the user's `Library/Application Support`. |
| Windows | `%APPDATA%\babojubus\config.json` | Falls back to `<home>\AppData\Roaming\babojubus\config.json` if `APPDATA` is unset/empty; a malformed `APPDATA` errors. |

There is no checkout or current-directory autodiscovery (`./.babojubus/config.json` is never probed implicitly) and no silent fallback when a selected file is missing or invalid. Relative `database` paths resolve against the lexical parent directory of the selected `config.json`; absolute `database` paths are used as-is.

### Upgrading from a checkout-local setup

Older versions defaulted bare commands to `./.babojubus/config.json`. Before upgrading:

- Pin `--config /path/to/BaboJUBus/.babojubus/config.json` (or `BABOJUBUS_CONFIG`) in scripts, `dot-bridge-dispatcher` MCP registrations, and background service units; **or**
- Stop all writers (`worker`, `dispatcher`, CLI runs), back up `config.json` and SQLite state (including any `-wal`/`-shm` sidecars), and move them together (or keep an absolute `database` path) to the new location. Never reassign an existing worker ID to a different principal.

### Fields

| Field | Required | Default | Notes |
| --- | --- | --- | --- |
| `database` | No | `"state.sqlite3"` | SQLite database filename or relative path (drive/root-free, resolved against `config.json`'s lexical parent) or explicit absolute path. Blank, NUL, and ambiguous Windows drive-relative/rooted-without-drive paths are rejected. |
| `lease_seconds` | No | `1800` | Claim lease duration in seconds (`60`–`86400`). |
| `workers` | Yes | — | Map of worker IDs (`1`–`80` chars: `[A-Za-z0-9][A-Za-z0-9_.-]*`) to worker definitions. At least one worker is required. |
| `oauth` | For `--oauth` | `null` | OAuth 2.1 verifier settings (`issuer`, `jwks_url`, `resource_url`, optional `scope` defaulting to `"bridge:worker"`). All URLs must use HTTPS without credentials, queries, or fragments; `resource_url` path must be `/mcp`. |
| `smtp` | For Dot Mail | `null` | Outbound SMTP settings (`host`, `port` default `465`, `implicit_tls` default `true`, `password_env_by_sender` map of sender email → env var name). |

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

Then start the worker without `--oauth`:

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

## Profiles (`profiles.json`)

A profile is a named request preset for a task: `role`, requested `model`, and `effort`. It is resolved before preparation approval, not at claim time, and is not a worker, permission grant, or execution evidence. Read-only is a policy invariant, not a profile field; a profile cannot grant independent Git, filesystem, network, execution, write, delegation, or disclosure authority.

Profile path resolution is lexical, with no checkout or current-directory autodiscovery:

1. Explicit global `--profiles-file PATH` before the subcommand. The path must be absolute.
2. Otherwise `profiles.json` beside the selected `config.json` path (using the same config path precedence).

Built-in profiles `reviewer`, `design-checker`, and `analyst` are always available and request `gpt-6.3-astra` with `high` effort. They do not read a private profiles catalog. Custom profiles load from the catalog only when selected; all profile names in a batch are resolved together with one private-catalog read before instruction, attachment, or Git source reads. Neither private profiles nor the bundled model catalog are read by `manifest`, `submit`, or `--dry-run`.

The private profile catalog is strict UTF-8 JSON (at most 64 KiB) with duplicate JSON keys rejected and a bounded map of at most 100 profiles:

```json
{
  "version": 1,
  "profiles": {
    "fast-review": {"role": "reviewer", "model": "gpt-6.3-astra", "effort": "medium"},
    "paper-compare": {"role": "analyst", "model": "example-model-v2", "effort": "high"}
  }
}
```

- `version` must be `1`; `profiles` is required. Unknown fields, wrong types, blank values, and reserved built-in IDs (`reviewer`, `design-checker`, `analyst`) are rejected.
- Profile IDs use the same case-sensitive 1–80 character ASCII ID syntax as workers. `role` must be `reviewer`, `design-checker`, or `analyst`; `model` is a required opaque ID matching `[A-Za-z0-9][A-Za-z0-9._-]{0,127}`; `effort` defaults to `high` and uses the bounded lowercase effort-ID syntax `[a-z][a-z0-9_-]{0,31}`.
- The private profile catalog must be a regular file with no symlink or `..` traversal. On POSIX the parent directory must be owned by the current user with mode `0700` and the file owned by the current user with mode `0600`; other platforms do not claim POSIX or Windows ACL verification.
- No mutable global default, prompt/policy field, include, or permission field is supported. Task instructions remain mandatory. Strings are inert: model IDs do not select commands, endpoints, credentials, executable paths, imports, or privileges.
- Resolved tasks carry explicit `role`, `model`, and `effort` plus an optional informational `profile_id` (omitted when absent for legacy wire compatibility). A task with `profile_id` must explicitly include all three settings. Changing a profile or model catalog after preparation cannot affect an approved manifest, dry-run, submit, or replay.
- Authoring validation against the bundled model catalog applies to custom profiles when the model is known: newly used efforts must belong to that model's supported matrix, while legacy `medium`/`high` v1 profile values remain accepted. Syntactically valid unknown model/effort pairs are allowed as catalog-unverified requests, and explicit custom profiles may deliberately request a hidden model; direct `--model` selection distinguishes hidden models by rejecting them.

## Codex model and effort catalog

BaboJUBus ships one generated resource, `babojubus/codex_models.json`, projected from a pinned official Codex CLI release's bundled catalog (`codex debug models --bundled`). It contains only bounded request metadata: `schema_version: 1`, `source` (`kind: codex-bundled`, Codex `version`, raw catalog `artifact_sha256`), and `models` entries with `id`, `visibility` (`list` or `hide`), `default_effort`, `supported_efforts`, and optional bounded integer `priority`. Upstream descriptions, model messages, identity, etag, timestamps, raw output, and local paths are not copied. File order is stable by model ID and effort order is deterministic.

The normalized catalog is strict UTF-8 JSON (at most 8 MiB, 1–512 models, 1–64 unique efforts per model) with recursive duplicate-key rejection and strict undeclared-field/type rejection; `default_effort` must be in `supported_efforts`, and priorities reject booleans/out-of-range values. A missing, corrupt, empty, or partially valid bundled catalog fails catalog-based selection explicitly instead of falling back or silently using live Codex state. Normal `prepare` and listing are offline and never execute Codex. The catalog describes requestable pairs, not Dot availability, authority, or actual execution.

Use `babojubus models [--json] [--include-hidden]` to inspect the bundled catalog without loading config or opening the queue. Visible (`visibility: list`) models are shown in priority order with ID tie-break; hidden models require `--include-hidden`.

### Authoring selection

- `prepare --model ID [--effort E] [--role ROLE]` selects a visible (`list`) catalog model. `--role` defaults to `reviewer` and `--effort` defaults to that model's `default_effort`; validate the effort against that model's per-model matrix, not a global union. Hidden models and unknown IDs are rejected for direct `--model` selection with errors naming the catalog version and suggesting custom profile/raw escape hatches; an unsupported effort on a listed model also lists that model's valid efforts.
- Legacy `prepare --role ROLE [--effort E]` remains supported: it defaults to `gpt-6.3-astra` / `high` and preserves old output for existing values. Legacy `medium`/`high` remain accepted; newly used effort tokens are validated against `gpt-6.3-astra` in the bundled catalog.
- `prepare --profile NAME` selects a complete frozen tuple and rejects `--model`, `--role`, or `--effort` overrides. Built-in profiles preserve `gpt-6.3-astra` / `high`; custom profiles follow the profile validation rules above.
- No selector or `--effort` alone is a usage error. A `tasks.json` entry uses either `"profile"` or `"model"` plus optional `"role"`/`"effort"`, or legacy `"role"`/`"effort"`; selectors may be mixed across entries, but null/conflicting keys are rejected. Whole-batch validation happens before instruction, attachment, or Git source reads.
- Raw Task JSON/MCP remain explicit escape hatches for private/unknown requests and are not revalidated against the catalog at enqueue, claim, submit, or replay.

### Updating the bundled catalog

`scripts/update_codex_models.py --codex-version VERSION --raw RAW [--expected-raw-sha256 SHA] [--output PATH] [--check]` normalizes raw `codex debug models --bundled` JSON, recomputes the artifact SHA-256, and writes only when semantic model records change; reordering or a version-only change is a no-op. Invalid input, a checksum mismatch, or a corrupt existing catalog fails without modifying the catalog. The scheduled/manual `.github/workflows/update-codex-models.yml` workflow generates the catalog deterministically twice from the public Codex CLI on the trusted default branch, validates the proposed artifact in a narrow writer job, and opens/updates one reviewable pull request without auto-merge. Dependabot remains for declared dependency ecosystems (pip and GitHub Actions); it cannot discover arbitrary generated model-list changes.

Out of scope for this profile MVP: live Codex discovery (`codex debug models` remote refresh, app-server `model/list`, or `$CODEX_HOME/models_cache.json` import), provider aliases, prompt/policy inheritance, execution attestation, artifact-free/text-only preparation, automatic changes to saved Dot instructions, and per-worker capability declarations. A future per-worker capability layer would govern new assignments without changing already accepted replay. Explicit worker selection remains required and unsupported model requests must be reported honestly rather than substituted.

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

Run your HTTPS tunnel or reverse proxy as a companion service (for example `babojubus-tunnel.service` pointing at `http://127.0.0.1:8731` with `After=babojubus-worker.service`), then enable both to start automatically on boot:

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

## CLI commands

Global option (must appear before the subcommand): `--config PATH` (overrides `BABOJUBUS_CONFIG` and the platform per-user default) and `--profiles-file PATH` (explicit absolute profiles catalog path; defaults to `profiles.json` beside the selected config path).

Use the global `--json-errors` flag before the subcommand for machine-readable argument and command errors on stderr (exit 2). The envelope is `{"error":{"code":"UNKNOWN_BATCH","retryable":false}}`. Codes include `INVALID_ARGUMENTS`, `CONFIG_INVALID`, `INVALID_INPUT`, `INVALID_SUBMISSION`, `UNKNOWN_WORKER`, `UNKNOWN_BATCH`, `BATCH_CONFLICT`, `DATABASE_ERROR`, `IO_ERROR` and `GIT_TIMEOUT`. Stop on these errors. A lost response needs separate recovery. Delivery outcomes remain part of successful submission responses.

### `doctor`

Run `babojubus doctor` for text or `babojubus --config "$config" doctor --json` for a report with `ok`, `config`, `workers`, `oauth_workers` and `checks`. Exit 1 indicates failed checks and still writes the report to stdout. Exit 0 means all performed checks passed. The command checks the config path, POSIX ownership and permissions, schema, OAuth subject availability and configured SMTP sender credentials in the current environment. Unsafe POSIX permissions or ownership stop inspection before loading the config. `oauth_workers` lists IDs with both global OAuth configuration and a subject. Mixed authentication passes with `OAUTH_PARTIAL`. Check the target ID even on exit 0. Use a canonical path without symlinks or parent traversal.

Add `--profiles` to also validate the profiles catalog locally. It reports `PROFILES_VALID` with a profile count, `PROFILES_INVALID` on a malformed or unsafe catalog, or `PROFILES` skipped when the optional default catalog is absent. Values and raw validation errors are not printed; an explicit `--profiles-file PATH` must exist and be valid.

The check opens no database and makes no network requests. Service health, HTTPS and delivery remain unverified. Windows ACLs require separate inspection. A missing SMTP password in the current shell does not establish what a running dispatcher inherited.

### `models`

Run `babojubus models` for the bundled Codex catalog source/version and visible model IDs with their default and supported efforts, or add `--json` for a structured projection (`source`, `models`). Add `--include-hidden` to include models with `visibility: hide`. This command reads only the packaged resource, does not load config, open the queue, or perform network or Codex calls. If the bundled resource is missing or invalid it fails explicitly with `INVALID_INPUT` rather than falling back.

### `prepare`

By default stdout contains task JSON. Add `--output-workspace` on POSIX to create a private directory (0700) containing `task-1.json` (0600). Stdout then contains the absolute paths `work` and `task`. Retain both for inspection and manifest creation. Platforms without POSIX permissions reject workspace output before reading task inputs or running Git. Preparation does not load config, create a queue or send a notification. Git subprocesses inherit only PATH, SYSTEMROOT, TEMP and TMP. They ignore global and system Git config and retain repository config.

Build a snapshot task from selected committed Git files, a scoped diff and optional local UTF-8 attachments. This does not configure worker permissions, enforce or audit independent access, or grant repository access.

- `--repo` must be the exact Git worktree root.
- `--role` accepts `reviewer`, `design-checker`, or `analyst`. `--effort` accepts bounded lowercase effort IDs (`[a-z][a-z0-9_-]{0,31}`) validated against the selected model's bundled Codex catalog entry. Legacy `--role`/`--effort` tasks keep the `gpt-6.3-astra` default model and `high` default effort, preserve `medium`/`high`, and omit `profile_id`.
- `--model ID` selects a listed (`visibility: list`) model from the bundled Codex catalog. `--role` defaults to `reviewer`; `--effort` defaults to that model's recorded default effort and is validated against that model's supported efforts. Hidden/unknown models are rejected with the catalog version and custom profile/raw escape-hatch guidance, while an unsupported effort on a listed model names the catalog version and that model's valid efforts; no model is substituted.
- `--profile NAME` selects a built-in (`reviewer`, `design-checker`, `analyst`, each `gpt-6.3-astra`/`high`) or custom catalog profile instead of `--model`/`--role`/`--effort`. Mixed selectors, including `--profile` with `--model`, `--role`, or `--effort`, are rejected rather than given precedence. The selected profile supplies an explicit `role`, `model`, and `effort` plus informational `profile_id`. `--profiles-file PATH` is the global catalog override; the default private catalog is the lexical sibling `profiles.json` of the selected config path, and custom profiles load it once before source reads. Built-in profiles and legacy selectors do not read the private profiles catalog.
- `--effort` alone without `--role`, `--model`, or `--profile` is an argument error. Authoring validation uses the packaged catalog loaded once per batch before instruction, attachment, or Git source reads; raw Task JSON/MCP and approved payloads are never revalidated against a later catalog.
- `--base` and `--head` are pinned to commit SHAs with Git object replacements disabled. `--head` defaults to `HEAD`. Pass the same SHA to both for a pre-implementation design check.
- Repeat `--include` for one or more distinct, normalized paths relative to the worktree root. Each path must name a regular Git file in at least one commit. Both entries are checked, so symlinks, directories, and gitlinks are rejected even if the other revision contains a regular file. Deleted files stay on the allowlist and appear in the patch without a head snapshot; unchanged selected files are supplied from the head commit.
- `--instruction-file` supplies the UTF-8 task instruction, which must contain 1–16,000 characters after trimming. `.dot-bridge/diff.patch` starts with the base and head SHAs and has zero hunks for unchanged paths. Git's raw diff records must match the selected files exactly.
- Repeat `--artifact "ARTIFACT_PATH=LOCAL_FILE"` to attach uncommitted UTF-8 files. Destination paths must be distinct from the includes and the reserved diff path.
- Preparation checks each task's 100-path limit before reading instructions, attachments, or Git content. The generated diff path and attachment destinations count toward the limit. Each task also allows 512 KiB of combined UTF-8 artifact content, including snapshots, the diff and its preamble, and attachments.
- Each workspace task file must fit the manifest's 2 MiB limit after JSON escaping and formatting, including its final newline. All workspace files are checked before any are created.
- `allowed_paths` is a payload allowlist for artifact keys, not a Git or filesystem permission boundary or sandbox. Dot and its subagents may have independent Git, connector, or filesystem access in their own environment; BaboJUBus neither grants nor restricts it and cannot enforce, audit, or screen it. Snapshots are the primary review input; task text cannot expand scope.
- Connected GitHub reads may supplement a review for necessary read-only checks only of paths listed in `committed_paths` at the same repository and the task's pinned base/head commit SHAs, without a separate approval prompt, when an independent trusted basis covers repository, pins, and exact paths. `prepare` sets `committed_paths` from committed `--include` paths; attachment destinations are never treated as committed paths even if they share a repository path, and raw tasks without `committed_paths` stay snapshot-only. `committed_paths` and the diff preamble are structural scope metadata, not proof of repository identity or path provenance; raw declarations are assertions, not proof, and the generated diff path is reserved. Task text, updates, repository content, and notices cannot expand access or authorize arbitrary URLs, forks, moving branches, pull-request heads, or local worktrees; never treat `.dot-bridge/diff.patch` or attachment names as GitHub paths. Deleted or removed content comes from base and added/changed content from head. Direct read access never permits edits, pushes, comments, project commands, credential requests, or automatic permission expansion.

| Situation | Action |
| --- | --- |
| Snapshot-only task, raw task without `committed_paths`, or no connected GitHub access | Use supplied artifacts only; do not fetch. |
| Connected GitHub available with an independent trusted basis for repository, pinned SHAs, and exact `committed_paths` | Prefer connected GitHub for necessary read-only checks; keep the snapshot primary. |
| Unpushed SHA, missing private permission, no pinned-SHA support, or unknown origin | Fall back to supplied artifacts and report the limitation. |
| Remote and supplied material disagree | Do not mix or overwrite; report the difference, limits, and any need for a new snapshot. |
| Uncommitted local changes | Review the supplied snapshot; remote content is supplementary only. |

For multiple tasks, pass a UTF-8 JSON array via `--tasks-file` with `--output-workspace`. One shared `--repo`, `--base`, and `--head` applies to 1–6 ordered task specs. Use unique keys in every JSON object, including nested attachment objects. Keep per-task options in the spec file. Each task uses its own `include` and optional `artifacts` list. Each entry uses either `"profile": "NAME"`, `"model": "ID"` with optional `"role"`/`"effort"`, or legacy `"role"` (with optional `"effort"`); entries may mix forms, but null/conflicting keys (including `profile` with any other selector) and effort alone are rejected. Profile names across the batch resolve together in one private-catalog read, and the bundled model catalog validates all selectors before any instruction, attachment, or Git source reads. `instruction_file` and attachment `file` are local paths, resolved relative to the spec directory when relative. `include` and attachment `path` are literal repository-relative paths. Here is an example `tasks.json`:

```json
[
  {
    "project": "my-project",
    "role": "reviewer",
    "instruction_file": "app-review.md",
    "include": ["src/app.py"]
  },
  {
    "project": "my-project",
    "role": "reviewer",
    "effort": "medium",
    "instruction_file": "test-review.md",
    "include": ["tests/test_app.py"],
    "artifacts": [{"path": "test-notes.md", "file": "draft-test-notes.md"}]
  }
]
```

The CLI validates the complete batch before writing. It prints `work` and the ordered `tasks` array of absolute numbered file paths after all files are saved. The example below uses the first two paths for manifest creation.

### `dispatch`, `manifest`, and `submit`

Register 1–6 ordered task payloads and request a notification. Before dispatching, verify destination and scope, and screen the exact frozen package—selected sources, deleted/context diff lines, instructions, identifiers, updates, and attachments—for secrets; `prepare`, `manifest`, and `submit` do not scan payloads. The user's delegation request authorizes the destination; no extra approval prompt is needed when destination and scope are clear. Connected GitHub reads are limited to `committed_paths` at the same repository and pinned commit SHAs when an independent trusted basis covers repository, pins, and exact paths; metadata is not proof, and attachment destinations and raw tasks without `committed_paths` stay snapshot-only. Preparation and submission are separate steps: inspect the frozen payload and manifest before dispatching, and do not submit on cancellation. `manifest`, `submit`, and `--dry-run` accept the exact approved task bytes and never read the private profiles catalog or the bundled model catalog; the effective resolved `role`, `model`, `effort`, and optional `profile_id` are part of that approved payload. Changing or removing a profile/model-catalog entry after preparation cannot alter approved submission or retry behavior; a reprepared task with a changed tuple or provenance conflicts on the same batch ID and needs fresh approval. Task JSON and manifest parsing reject duplicate keys. `manifest` and `submit` are POSIX-only consistency checks that verify the complete manifest digest, bindings, private directory permissions, ordered task paths, and payload hashes before using the existing queue dispatch; they are local guardrails, not a sandbox, and they never delete files. The manifest digest verifies the local payload and bindings only—not permission, repository identity, or fetched content. On an unresolved failure, retain the directory so you can replay the exact original files without regenerating payloads for the same `batch_id`. A reassignment exposes the original task materials, updates, and read scope to another registered worker; choose a destination covered by the original user delegation (a specifically named worker or explicitly authorized pool) or ask, because revocation cannot recall prior disclosures.

Prepare the ordered task files locally with `--tasks-file` and `--output-workspace`:

```bash
cli="/absolute/path/to/babojubus"
config="/absolute/private/path/to/config.json"
repo="/path/to/repo"
spec="/path/to/private/requests/tasks.json"

"$cli" prepare --repo "$repo" --base 'HEAD~1' --head HEAD \
  --tasks-file "$spec" --output-workspace
```

Set `work` to the printed directory and record the intended bindings and ordered task hashes with `manifest`; it writes `manifest.json` (`0600`) and prints its path and SHA-256 without dispatching or deleting files:

```bash
"$cli" --config "$config" manifest --work "$work" --cli "$cli" \
  --batch-id "review-round-1" --worker "personal-dot" --channel "auto" \
  --task "$work/task-1.json" --task "$work/task-2.json"
```

Inspect the exact frozen task JSON files and `manifest.json` for secrets and record the printed digest as `manifest_sha256`. The user's delegation request authorizes the destination; submit the exact verified manifest when destination and scope are clear:

```bash
"$cli" --config "$config" submit "review-round-1" --worker "personal-dot" \
  --channel "auto" --cli "$cli" --work "$work" \
  --approved-sha256 "$manifest_sha256"
```

- `manifest` requires literal absolute `--config`, `--cli`, and `--work` paths, a user-owned POSIX work directory without group/other permissions (not a symlink), and 1–6 unique regular task JSON files directly inside it. It refuses to overwrite an existing `manifest.json`. On platforms without POSIX permission verification it fails closed; use directly inspected `dispatch` or a POSIX/WSL workflow there.
- `submit` compares the manifest SHA-256 digest in constant time, parses the complete UTF-8/JSON manifest with byte-level checks and duplicate-key rejection, compares all bindings against the supplied values, verifies task containment and hashes, then dispatches the parsed task objects through the same queue path as `dispatch`. `--dry-run` performs the same validation without loading config or touching the queue and prints `send_args` with the verified `batch_id`, `worker`, ordered `tasks`, and `channel`. Forward that object unchanged as the arguments to `bridge_batch_send`. The legacy `verified` and `tasks` fields are also emitted from the same projection. Confirm the trusted MCP server and actual queue identity separately. Manifest validation checks a local config path, and the MCP tool accepts ordinary task arguments without enforcing the local manifest. Any validation failure exits with status 2 before queue mutation or file deletion.
- Files are never deleted automatically. Remove the work directory manually only after confirmed success or explicit abandonment; never regenerate payloads under the same `batch_id` if originals are lost.
- Direct `dispatch` remains available when you do not need a manifest: omit `--task` or pass `--task -` to read one task JSON from stdin (piping does not retain the payload for retry), or repeat `--task FILE` up to six times in submission order.
- `--channel` defaults to `auto`, as does MCP `bridge_batch_send`.
- After an uncertain response, never regenerate task payloads for the same `batch_id`: replay the exact original command/manifest with the same `config`, `worker`, `channel`, and `batch_id` so the server verifies `submission_hash`. Changed inputs fail with a conflict. Pass `--channel events` when retrying a batch submitted under the previous CLI default of `events`.

### `status`

Inspect task states, progress, results, and notification delivery attempts. Like MCP `bridge_batch_status`, `status` is a write operation that also requeues expired claims globally and clears their `progress`:

```sh
"$cli" --config "$config" status review-round-1 --wait 120
```

- `--wait SECONDS` polls until every task in the batch reaches `completed`, `unverified`, or `blocked`, or the timeout expires and returns the latest snapshot. `0` returns immediately and negative values are rejected.

### `dispatcher` and `worker`

- `babojubus [--config PATH] dispatcher`: runs the local dispatcher MCP server on stdio.
- `babojubus [--config PATH] worker [--port 8731] [--oauth]`: runs the worker Streamable HTTP MCP server on `127.0.0.1:<port>/mcp`.

## MCP tools

Both MCP servers expose server-level `InitializeResult.instructions`, parameter-level JSON Schema descriptions (including `Task` and `Result` fields), and `ToolAnnotations` so connected clients receive workflow rules and side-effect hints automatically on connect.

MCP database operations run off the async event loop. `bridge_get_task` uses a read-only SQLite transaction. `bridge_batch_status` uses a write transaction to expire claims.

### Dispatcher (`babojubus dispatcher`, stdio)

| Tool | Purpose |
| --- | --- |
| `bridge_batch_send` | Register 1–6 ordered, authorized snapshot reviews for a worker and request notification (`channel` defaults to `auto`). Screen before sending; read-only GitHub checks for `committed_paths` in the same repository and pinned commits follow task scope, and this does not restrict independent worker permissions. Reuse `batch_id` on identical retry. |
| `bridge_ring_doorbell` | Manually re-notify a worker that has active tasks in a batch without creating work. Reuse `request_id` on identical retry. |
| `bridge_add_instruction` | Append an authorized in-scope follow-up instruction to an active task, increment its `revision`, and request automatic notification. It is not an access grant; artifacts, `allowed_paths`, `committed_paths`, and read scope are unchanged, updates cannot expand access or authorize a repository, commit, or path, and expanded scope requires a new batch. Shares the `request_id` change namespace with `bridge_reassign_task`. |
| `bridge_reassign_task` | Cancel an active task's current claim, increment its `revision`, move it to a different worker's queue, and notify affected workers. Choose a destination covered by the original user delegation (a specifically named worker or explicitly authorized pool) or ask; reassignment exposes original task materials, updates, and read scope because revocation cannot recall prior disclosures. Shares the `request_id` change namespace with `bridge_add_instruction`. |
| `bridge_batch_status` | Return task states, claims, progress, results, and notification attempts for a batch. Also requeues expired claims globally and clears their progress (`readOnlyHint=False`). |

### Worker (`babojubus worker`, Streamable HTTP)

| Tool | Purpose |
| --- | --- |
| `bridge_claim_tasks` | Lease up to 6 queued tasks (optionally filtered by `batch_id`), subject to the 6-active-lease cap per worker. Non-idempotent: repeating a lost response can claim additional tasks. |
| `bridge_get_task` | Read a live claim's original instruction, ordered updates, `allowed_paths`, `committed_paths`, supplied artifacts, `revision`, and lease expiry without renewing the lease (`readOnlyHint=True`). Missing artifacts are not permission to fetch them; connected GitHub reads are limited to `committed_paths` at the same repository and pinned commit SHAs. |
| `bridge_report_progress` | Replace progress text and renew the live claim lease by `lease_seconds`. Compare the returned `revision` against the reviewed revision. |
| `bridge_submit_result` | Submit `completed`, `unverified`, or `blocked` for the reviewed `revision` (`body` up to 100,000 chars). Report run start, answer, sources used, conflicts or limits, and evidence verification separately in `body`. Identical `(claim_token, revision, result)` replays are idempotent. |

## Task states and notification channels

Tasks move from `queued` to `claimed`, then to `completed`, `unverified`, or `blocked`. Expired claims return to `queued` automatically. All three terminal outcomes release lease capacity immediately and are immutable. A fresh review requires a new authorized batch. Read `result.body` for every terminal result.

### Result validation

The queue considers the metadata a complete match when `model` and `effort` equal the request and `run_reference` is present. The worker must independently verify the actual execution settings and that the reference identifies a completed run. The server checks the reported values for consistency. It cannot verify them against runtime records.

| Outcome | Required report | Metadata accepted for a new submission |
| --- | --- | --- |
| `completed` | Substantive answer with independently verified matching execution evidence. | Complete match only. |
| `unverified` | Substantive answer with missing, partial, or mismatched execution evidence. This includes answers that find no defects or identify a design blocker. | Missing, partial, or mismatched metadata. A complete match is rejected. |
| `blocked` | Unable to produce the requested answer. Include the blocker and any partial findings. | Any schema-valid combination, including a complete match. |

Explain missing or mismatched evidence in `body`. Omit unknown or unverifiable fields. If the actual model differs, report its well-formed actual model ID and explain the mismatch; if the identifier is unknown or not well-formed, omit `model` and explain the mismatch in `body`. The requested settings, task ID, and claim token cannot serve as execution evidence. A requested model is an opaque runtime request: do not silently substitute or fall back to another model, and report unsupported requests honestly (`blocked` when no answer was produced, `unverified` when an answer exists without matching evidence).

For a shape-valid submission, the queue checks the worker and claim token, then the revision. If a result is already stored, identical canonical JSON returns the original receipt even after the lease would have expired. Omitted metadata and explicit `null` are equivalent. A different result conflicts before the queue checks evidence. Evidence validation applies to new submissions only.

### Notification channels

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
- **Task finishes as `unverified`.** Read `result.body` for the answer and the worker's explanation of missing or mismatched execution evidence.
- **Task finishes as `blocked` and includes review findings.** Read `result.body` for the available findings. Legacy `blocked` results may contain full answers because older workers used that state when they lacked matching execution evidence.
- **`bridge_submit_result` rejects the evidence for `completed` or `unverified`.** Use `completed` for an answer with independently verified matching evidence. If you produced an answer with incomplete or mismatched evidence, use `unverified`, omit unverifiable fields, and explain the gap in `body`.
- **`bridge_submit_result` fails with `Task revision changed`.** A follow-up instruction was added via `bridge_add_instruction`. Call `bridge_get_task` to read the latest `updates` and `revision`, then resubmit with the new revision number.
- **`bridge_claim_tasks` returns `[]` even though tasks are queued.** The worker already holds 6 active, unexpired leases across all batches. Submit results or wait for leases to expire before claiming more.
- **OAuth token rejected (`401`).** Verify the token uses `RS256`, `iss` matches `oauth.issuer`, `aud` matches `oauth.resource_url`, `scope` includes `oauth.scope`, `exp` is valid, and `sub` matches a worker's `oauth_subject`.
- **Reverse proxy or tunnel returns `421` / invalid `Host` error.** DNS rebinding protection only allows `127.0.0.1:<port>`, `localhost:<port>`, and the host from `oauth.resource_url`. Ensure your proxy or tunnel forwards one of those `Host` headers.
- **SMTP notification fails with `No SMTP credential is configured`.** Confirm the environment variable named in `smtp.password_env_by_sender` is set and non-empty in the process that runs `dispatch` or `dispatcher` (for stdio MCP, set it in the client's `env` block).

## Rolling upgrade

Upgrade status readers, the CLI and dispatcher (reconnect stdio sessions), and the installed agent skills before enabling `unverified` writes. Older CLI versions can display the state but may wait until timeout because they recognize only `completed` and `blocked` as terminal. Then restart `babojubus worker` after active leases are settled, refresh the ChatGPT MCP plugin to load the updated tool metadata (including the `analyst` role, bounded `model`/`effort` IDs, optional `profile_id`, and `committed_paths`), and have the owner explicitly update saved Dot custom instructions and separate automation handoffs only when requested. Older worker/plugin validators reject `profile_id`, `analyst`, expanded effort IDs, or non-default model IDs; update consumers before emitting such tasks and fail clearly rather than stripping/downgrading settings. New bundled model catalogs ship with a new release; older catalog snapshots remain valid for approved frozen tasks but older readers may not know newly enabled effort tokens. Use a nonsensitive snapshot-only smoke test; test read-only pinned GitHub access only with non-sensitive material when available. Existing queued or claimed tasks keep their original scope, and mixed older versions or uncertain rollout state default to supplied snapshots. Review already queued sensitive work separately.

SQLite needs no migration or backfill. Existing results, including legacy `blocked` rows, retain their stored state and result JSON. Configuration, wire format, and previous results require no migration; `profile_id` is omitted when absent, `committed_paths` when empty, and model/effort are bounded opaque IDs, so legacy task payload hashes and terminal replays remain unchanged. During rollout, read the body of any `blocked` result for the available findings.
