# Configuration, CLI, and MCP Reference

This document covers configuration options, local bearer-token mode, CLI commands, MCP tools, notification channels, v2 cutover, and troubleshooting for BaboJUBus.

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

There is no checkout or current-directory autodiscovery (`./.babojubus/config.json` is never probed implicitly) and no silent fallback when a selected file is missing or invalid. Relative `database` paths resolve against the lexical parent directory of the selected `config.json`; absolute `database` paths are used as-is. For this breaking v2 release, use a fresh `database` path; v2 refuses legacy or unknown database sentinels before schema writes.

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

A profile is a named request preset for a task: requested `model` and optional `effort` (default `high`). It is resolved before preparation approval, not at claim time, and is not a worker, permission grant, instruction template, or execution evidence. Read-only is a policy invariant, not a profile field; preset names never change instructions, source selection, authority, or evidence, and a profile cannot grant independent Git, filesystem, network, execution, write, delegation, or disclosure authority.

Profile path resolution is lexical, with no checkout or current-directory autodiscovery:

1. Explicit global `--profiles-file PATH` before the subcommand. The path must be absolute.
2. Otherwise `profiles.json` beside the selected `config.json` path (using the same config path precedence).

Built-in profiles `reviewer`, `design-checker`, and `analyst` are always available and request `gpt-6.3-astra` with `high` effort. They do not read a private profiles catalog; preset names are request labels only and grant no permission or execution evidence. Missing or incompatible built-in model/effort entries in the packaged catalog are packaging errors. Custom profiles load from the catalog only when selected; all profile names in a batch are resolved together with one private-catalog read before instruction, attachment, or Git source reads. Neither private profiles nor the bundled model catalog are read by `manifest`, `submit`, or `--dry-run`.

The private profile catalog is strict UTF-8 JSON (at most 64 KiB) with duplicate JSON keys rejected and a bounded map of at most 100 profiles:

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
- Task instructions remain mandatory and define the objective and reporting contract. No mutable global default, prompt/policy field, include, or permission field is supported. Strings are inert: model IDs do not select commands, endpoints, credentials, executable paths, imports, or privileges.
- v2 tasks carry `task_version: 2`, explicit requested `model` and `effort`, and optional informational `profile_id` (omitted when absent). Direct `--model` selection records no `profile_id`; never reconstruct provenance from a matching tuple. Changing a profile or model catalog after preparation cannot affect an approved manifest, dry-run, submit, or replay.
- Authoring validation against the bundled model catalog applies to all known model/effort pairs, including built-ins and hidden models named by custom profiles; there is no unconditional `medium`/`high` bypass. Syntactically valid unknown model/effort pairs are allowed as catalog-unverified requests, and explicit custom profiles may deliberately request a hidden model; direct `--model` selection rejects hidden and unknown names. Listing a hidden record with `models --include-hidden` does not enable direct selection. The catalog is an authoring aid, not runtime evidence.

## Codex model and effort catalog

BaboJUBus ships one generated resource, `babojubus/codex_models.json`, projected from a pinned official Codex CLI release's bundled catalog (`codex debug models --bundled`). It contains only bounded request metadata: `schema_version: 1`, `source` (`kind: codex-bundled`, Codex `version`, raw catalog `artifact_sha256`), and `models` entries with `id`, `visibility` (`list` or `hide`), `default_effort`, `supported_efforts`, and optional bounded integer `priority`. Upstream descriptions, model messages, identity, etag, timestamps, raw output, and local paths are not copied. File order is stable by model ID and effort order is deterministic.

The normalized catalog is strict UTF-8 JSON (at most 8 MiB, 1–512 models, 1–64 unique efforts per model) with recursive duplicate-key rejection and strict undeclared-field/type rejection; `default_effort` must be in `supported_efforts`, and priorities reject booleans/out-of-range values. A missing, corrupt, empty, or partially valid bundled catalog fails catalog-based selection explicitly instead of falling back or silently using live Codex state. Normal `prepare` and listing are offline and never execute Codex. The catalog describes requestable pairs, not Dot availability, authority, or actual execution.

Use `babojubus models [--json] [--include-hidden]` to inspect the bundled catalog without loading config or opening the queue. Visible (`visibility: list`) models are shown in priority order with ID tie-break; hidden models require `--include-hidden`.

### Authoring selection

- `prepare --model ID [--effort E]` selects a visible (`list`) catalog model. `--effort` defaults to that model's `default_effort` and must belong to that model's per-model matrix, not a global union. Hidden models and unknown IDs are rejected for direct `--model` selection with errors naming the catalog version and suggesting custom profile/raw v2 escape hatches; an unsupported effort on a listed model also lists that model's valid efforts. Direct `--model` selection records no `profile_id`.
- `prepare --profile NAME` selects a complete frozen request tuple and rejects `--model` or `--effort` overrides. Built-in profiles request `gpt-6.3-astra` / `high`; custom v2 profiles follow the profile validation rules above and must contain only `model` and optional `effort`.
- `--role` is removed and rejected as an unrecognized argument; it is never silently translated. Put the objective or reporting framing in the instruction file. No selector or `--effort` alone is a usage error: `--profile cannot be combined with --model or --effort.`, `Choose --profile NAME or --model NAME.`, `--effort requires --model NAME.`
- A `tasks.json` entry uses either `"profile"` or `"model"` with optional `"effort"`; selectors may be mixed across entries, but author-supplied `role`/`profile_id`, explicit null, conflicting keys, extra keys, duplicate keys, and effort alone are rejected. Whole-batch validation of schema, paths, profiles, and selectors happens before instruction, attachment, or Git source reads; each catalog loads at most once.
- Raw v2 Task JSON/MCP remain explicit escape hatches for private/unknown requests and are not revalidated against the catalog at enqueue, claim, submit, or replay. Legacy raw tasks (including `role` or missing `task_version: 2`) are rejected with `Legacy task format; prepare and approve a new v2 task.` Legacy manifests (`version: 1`) are rejected with a manifest version error.

### Updating the bundled catalog

`scripts/update_codex_models.py --codex-version VERSION --raw RAW [--expected-raw-sha256 SHA] [--output PATH] [--check]` normalizes raw `codex debug models --bundled` JSON, recomputes the artifact SHA-256, and writes only when semantic model records change; reordering or a version-only change is a no-op. Invalid input, a checksum mismatch, or a corrupt existing catalog fails without modifying the catalog. The scheduled/manual `.github/workflows/update-codex-models.yml` workflow generates the catalog deterministically twice from the public Codex CLI on the trusted default branch, validates the proposed artifact in a narrow writer job, and opens/updates one reviewable pull request without auto-merge. Dependabot remains for declared dependency ecosystems (pip and GitHub Actions); it cannot discover arbitrary generated model-list changes.

Out of scope: live Codex discovery (`codex debug models` remote refresh, app-server `model/list`, or `$CODEX_HOME/models_cache.json` import), provider aliases, prompt/policy inheritance, execution attestation, artifact-free/text-only preparation, automatic changes to saved Dot instructions, and per-worker capability declarations. Explicit worker selection remains required and unsupported model requests must be reported honestly rather than substituted.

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

Run your HTTPS tunnel or reverse proxy as a companion service (for example `babojubus-tunnel.service` with `After=babojubus-worker.service`). With the default worker bind, a same-host proxy can forward to `http://127.0.0.1:8731`. For a proxy on another host, select a reachable worker interface with `--host` and set `--port` if needed. A non-loopback bind requires `--oauth`. Terminate TLS at the proxy and restrict access to the worker port. In OAuth mode, configure the proxy to forward the `oauth.resource_url` authority as `Host`. Then enable both services to start automatically on boot:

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

Add `--profiles` to also validate the profiles catalog locally. It reports `PROFILES_VALID` with a profile count, `PROFILES_INVALID` on a malformed, legacy-version, or unsafe catalog, or `PROFILES` skipped when the optional default catalog is absent. Values and raw validation errors are not printed; an explicit `--profiles-file PATH` must exist and be valid.

The check opens no database and makes no network requests. Service health, HTTPS and delivery remain unverified. Windows ACLs require separate inspection. A missing SMTP password in the current shell does not establish what a running dispatcher inherited.

### `models`

Run `babojubus models` for the bundled Codex catalog source/version and visible model IDs with their default and supported efforts, or add `--json` for a structured projection (`source`, `models`). Add `--include-hidden` to include models with `visibility: hide` (listing a hidden record does not enable direct `--model` selection). This command reads only the packaged resource, does not load config, open the queue, or perform network or Codex calls. If the bundled resource is missing or invalid it fails explicitly with `INVALID_INPUT` rather than falling back.

### `prepare`

By default stdout contains v2 task JSON. Add `--output-workspace` on POSIX to create a private directory (0700) containing `task-1.json` (0600). Stdout then contains the absolute paths `work` and `task`. Retain both for inspection and manifest creation. Platforms without POSIX permissions reject workspace output before reading task inputs or running Git. Preparation does not load config, create a queue or send a notification. Git subprocesses inherit only PATH, SYSTEMROOT, TEMP and TMP. They ignore global and system Git config and retain repository config.

Build a snapshot task from selected committed Git files, a scoped diff and optional local UTF-8 attachments. This does not configure worker permissions, enforce or audit independent access, or grant repository access.

- `--repo` must be the exact Git worktree root.
- Selector: exactly one of `--profile NAME` or `--model ID [--effort E]`. Combining `--profile` with `--model` or `--effort` fails with `--profile cannot be combined with --model or --effort.`; omitting both fails with `Choose --profile NAME or --model NAME.`; `--effort` alone fails with `--effort requires --model NAME.` `--role` is removed and rejected as an unrecognized argument, never translated. Blank, malformed, and explicit-null values fail with structured errors.
- `--model ID` selects a listed (`visibility: list`) model from the bundled Codex catalog. `--effort` defaults to that model's recorded default effort and must be in its supported efforts. Hidden/unknown models are rejected with the catalog version and custom profile/raw v2 escape-hatch guidance, while an unsupported effort on a listed model names the catalog version and that model's valid efforts; no model is substituted. Direct `--model` selection records no `profile_id`.
- `--effort E` accepts bounded lowercase effort IDs (`[a-z][a-z0-9_-]{0,31}`) validated against the selected listed model.
- `--profile NAME` selects a built-in (`reviewer`, `design-checker`, `analyst`, each requesting `gpt-6.3-astra`/`high`) or custom v2 catalog profile. Preset names grant no permission or evidence and never change instructions, evidence, or source selection. The selected profile supplies explicit requested `model` and `effort` plus informative `profile_id`. `--profiles-file PATH` is the global catalog override; the default private catalog is the lexical sibling `profiles.json` of the selected config path, and custom profiles load it once before source reads. Built-in profiles do not read the private profiles catalog; authoring validates built-ins and known models against the packaged catalog, with no unconditional `medium`/`high` bypass.
- Authoring validation uses the packaged catalog loaded once per batch before instruction, attachment, or Git source reads; raw v2 Task JSON/MCP and approved payloads are never revalidated against a later catalog. Authoring remains bounded to schemas, paths, selectors, and catalog metadata; it is not runtime evidence.
- Source pairing: `--at REF` resolves one existing commit once and uses the identical pin for base and head. It is mutually exclusive with `--base` and `--head` (`--at cannot be combined with --base or --head.`). `--base A [--head B]` compares two commits; `--head` defaults to `HEAD` only on that branch, and explicit identical SHAs are allowed. Missing and unborn refs fail. Both forms require committed regular-file includes; attachments supplement. Same-commit design work uses `--at` or equal pinned SHAs regardless of profile; if the approved instruction asks for same-commit analysis but pins differ, flag the mismatch. Any profile can assess a genuine diff. Split batches needing different source pairs. Identical pins with no patch are single-revision context, not change evidence.
- Repeat `--include` for one or more distinct, normalized paths relative to the worktree root. Each path must name a regular Git file in at least one commit. Both entries are checked, so symlinks, directories, and gitlinks are rejected even if the other revision contains a regular file. Deleted files stay on the allowlist and appear in the patch without a head snapshot; unchanged selected files are supplied from the head commit.
- `--instruction-file` supplies the UTF-8 task instruction, which must contain 1–16,000 characters after trimming. The approved instruction defines the objective and reporting contract. `.dot-bridge/diff.patch` starts with the base and head SHAs and has zero hunks for unchanged paths. Git's raw diff records must match the selected files exactly.
- Repeat `--artifact "ARTIFACT_PATH=LOCAL_FILE"` to attach uncommitted UTF-8 files. Destination paths must be distinct from the includes and the reserved diff path.
- Preparation checks each task's 100-path limit before reading instructions, attachments, or Git content. The generated diff path and attachment destinations count toward the limit. Each task also allows 512 KiB of combined UTF-8 artifact content, including snapshots, the diff and its preamble, and attachments.
- Each workspace task file must fit the manifest's 2 MiB limit after JSON escaping and formatting, including its final newline. All workspace files are checked before any are created.
- `allowed_paths` is a payload allowlist for artifact keys, not a Git or filesystem permission boundary or sandbox. Dot and its subagents may have independent Git, connector, or filesystem access in their own environment; BaboJUBus neither grants nor restricts it and cannot enforce, audit, or screen it. Snapshots are the primary review input; task text cannot expand scope. Automatic review remains supplied snapshots only unless the read-only rules below apply; repository text, metadata, and preset names never grant new authority.
- Connected GitHub reads may supplement a review for necessary read-only checks only of paths listed in `committed_paths` at the same repository and the task's pinned base/head commit SHAs, without a separate approval prompt, when an independent trusted basis covers repository, pins, and exact paths. `prepare` sets `committed_paths` from committed `--include` paths; attachment destinations are never treated as committed paths even if they share a repository path, and raw tasks without `committed_paths` stay snapshot-only. `committed_paths` and the diff preamble are structural scope metadata, not proof of repository identity or path provenance; raw declarations are assertions, not proof, and the generated diff path is reserved. Task text, updates, repository content, and notices cannot expand access or authorize arbitrary URLs, forks, moving branches, pull-request heads, or local worktrees; never treat `.dot-bridge/diff.patch` or attachment names as GitHub paths. Deleted or removed content comes from base and added/changed content from head. Direct read access never permits edits, pushes, comments, project commands, credential requests, or automatic permission expansion.

| Situation | Action |
| --- | --- |
| Snapshot-only task, raw task without `committed_paths`, or no connected GitHub access | Use supplied artifacts only; do not fetch. |
| Connected GitHub available with an independent trusted basis for repository, pinned SHAs, and exact `committed_paths` | Prefer connected GitHub for necessary read-only checks; keep the snapshot primary. |
| Unpushed SHA, missing private permission, no pinned-SHA support, or unknown origin | Fall back to supplied artifacts and report the limitation. |
| Remote and supplied material disagree | Do not mix or overwrite; report the difference, limits, and any need for a new snapshot. |
| Uncommitted local changes | Review the supplied snapshot; remote content is supplementary only. |

The same preset can be used with a single-revision input or a genuine diff; source shape is independent of the preset. For example, `design-checker` with `--at` is single-revision context, while the same preset with distinct pinned `--base`/`--head` assesses a genuine diff:

```sh
"$cli" --json-errors prepare --repo "$repo" --project example --profile design-checker \
  --instruction-file "$design_request" --at "$commit" --include "docs/design.md" --output-workspace
"$cli" --json-errors prepare --repo "$repo" --project example --profile design-checker \
  --instruction-file "$diff_request" --base "$base" --head "$head" --include "src/app.py" --output-workspace
```

Mixed selectors in one ordered `tasks.json` batch share one common pinned source pair; entries may mix `"profile"` and `"model"`/`"effort"`, but cannot combine selector forms in one entry:

```json
[
  {"project": "example", "profile": "design-checker", "instruction_file": "a.md", "include": ["src/app.py"]},
  {"project": "example", "model": "gpt-6.2-astra", "effort": "high", "instruction_file": "b.md", "include": ["tests/test_app.py"]}
]
```

For multiple tasks, pass a UTF-8 JSON array via `--tasks-file` with `--output-workspace`. One shared `--repo` and source pair (`--at REF` or `--base A [--head B]`) applies to 1–6 ordered task specs. Use unique keys in every JSON object, including nested attachment objects. Keep per-task options in the spec file. Each task uses its own `include` and optional `artifacts` list. Each entry uses either `"profile": "NAME"` or `"model": "ID"` with optional `"effort"`; entries may mix forms, but author-supplied `role`/`profile_id`, null/conflicting keys, extra keys, and effort alone are rejected. Profile names across the batch resolve together in one private-catalog read, and the bundled model catalog validates all selectors once before any instruction, attachment, or Git source reads. `instruction_file` and attachment `file` are local paths, resolved relative to the spec directory when relative. `include` and attachment `path` are literal repository-relative paths. Here is an example `tasks.json`:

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

The CLI validates the complete batch before writing. It prints `work` and the ordered `tasks` array of absolute numbered file paths after all files are saved. The example below uses the first two paths for manifest creation.

### `dispatch`, `manifest`, and `submit`

Register 1–6 ordered v2 task payloads and request a notification. Before dispatching, verify destination and scope, and screen the exact frozen package—selected sources, deleted/context diff lines, instructions, identifiers, updates, and attachments—for secrets; `prepare`, `manifest`, and `submit` do not scan payloads. The user's delegation request authorizes the destination; no extra approval prompt is needed when destination and scope are clear. Connected GitHub reads are limited to `committed_paths` at the same repository and pinned commit SHAs when an independent trusted basis covers repository, pins, and exact paths; metadata is not proof, and attachment destinations and raw tasks without `committed_paths` stay snapshot-only. Preparation and submission are separate steps: inspect the frozen payload and manifest before dispatching, and do not submit on cancellation.

`manifest` (`version: 2`), `submit`, and `--dry-run` accept the exact approved task bytes and never read the private profiles catalog or the bundled model catalog; the effective requested `task_version: 2`, `model`, `effort`, and optional `profile_id` are part of that approved payload. Changed intent, settings, or an old approval requires fresh preparation, screening, approval, and a fresh batch ID. The queue separately binds canonical ordered payloads, worker, and channel when checking idempotency. Task JSON and manifest parsing reject duplicate keys. Legacy task payloads fail with `Legacy task format; prepare and approve a new v2 task.` and legacy manifests (`version: 1`) are rejected. `manifest` and `submit` are POSIX-only consistency checks that verify the complete manifest digest, bindings, private directory permissions, ordered task paths, and payload hashes before using the existing queue dispatch; they are local guardrails, not a sandbox, and they never delete files. The manifest digest verifies the local payload and bindings only—not permission, repository identity, or fetched content. On an unresolved failure, retain the directory so you can replay the exact original files without regenerating payloads for the same `batch_id`. A reassignment exposes the original task materials, updates, and read scope to another registered worker; choose a destination covered by the original user delegation (a specifically named worker or explicitly authorized pool) or ask, because revocation cannot recall prior disclosures.

Prepare the ordered task files locally with `--tasks-file` and `--output-workspace`:

```bash
cli="/absolute/path/to/babojubus"
config="/absolute/private/path/to/config.json"
repo="/path/to/repo"
spec="/path/to/private/requests/tasks.json"

"$cli" prepare --repo "$repo" --base 'HEAD~1' --head HEAD \
  --tasks-file "$spec" --output-workspace
```

Set `work` to the printed directory and record the intended bindings and ordered task hashes with `manifest`; it writes `manifest.json` (`version: 2`, `0600`) and prints its path and SHA-256 without dispatching or deleting files:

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

- `manifest` requires literal absolute `--config`, `--cli`, and `--work` paths, a user-owned POSIX work directory without group/other permissions (not a symlink), and 1–6 unique regular v2 task JSON files directly inside it. It refuses to overwrite an existing `manifest.json`. On platforms without POSIX permission verification it fails closed; use directly inspected `dispatch` or a POSIX/WSL workflow there.
- `submit` compares the manifest SHA-256 digest in constant time, parses the complete UTF-8/JSON manifest with byte-level checks and duplicate-key rejection, compares all bindings against the supplied values, verifies task containment and hashes, parses those very bytes as strict v2 tasks, then dispatches through the same queue path as `dispatch`. `--dry-run` performs the same validation without loading config or touching the queue and prints `send_args` with the verified `batch_id`, `worker`, ordered `tasks`, and `channel`. Forward that object unchanged as the arguments to `bridge_batch_send`. The legacy `verified` and `tasks` fields are also emitted from the same projection. Confirm the trusted MCP server and actual queue identity separately. Manifest validation checks a local config path, and the MCP tool accepts ordinary task arguments without enforcing the local manifest. Any validation failure exits with status 2 before queue mutation or file deletion.
- Files are never deleted automatically. Remove the work directory manually only after confirmed success or explicit abandonment; never regenerate payloads under the same `batch_id` if originals are lost.
- Direct `dispatch` remains available when you do not need a manifest: omit `--task` or pass `--task -` to read one v2 task JSON from stdin (piping does not retain the payload for retry), or repeat `--task FILE` up to six times in submission order.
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
- `babojubus [--config PATH] worker [--host 127.0.0.1] [--port 8731] [--oauth]`: runs the worker Streamable HTTP MCP server on `<host>:<port>/mcp` (IPv6 bind addresses are bare, for example `--host ::1`, not bracketed). The default host is `127.0.0.1`. Bearer mode accepts only `127.0.0.1`, `::1` (including equivalent IPv6 spellings), and case-insensitive `localhost`; any other bind address, including unspecified `0.0.0.0`/`::` and ASCII DNS names, requires `--oauth`. `--host` must be a bare IP address or ASCII DNS hostname; whitespace, URLs, `host:port`, bracketed literals, scoped or IPv4-mapped IPv6, malformed DNS labels, and ambiguous legacy numeric forms (such as `127.1` or `0x7f000001`) are rejected, and `127/8` or DNS names that resolve to loopback are not treated as loopback. DNS rebinding `allowed_hosts` distinguishes the listening address from accepted HTTP `Host` authorities: `127.0.0.1:<port>`, `localhost:<port>`, the canonical `<host>:<port>` authority of a concrete bind (for IPv6, bracketed, so `--host ::1` allows `[::1]:<port>`; duplicates are removed in order), and in OAuth mode the configured `resource_url` authority including any explicit port. Wildcard binds add no wildcard Host authority. A non-loopback bind (for example `0.0.0.0` when a reverse proxy runs on another host or in a container network) still speaks plain HTTP: terminate TLS in the proxy, restrict who can reach the worker port, and forward the configured `resource_url` Host authority. Application task wire version is separate from MCP transport version. Use distinct v2 service bindings and a fresh database path; do not mix incompatible consumers on one queue.

## MCP tools

Both MCP servers expose server-level `InitializeResult.instructions`, parameter-level JSON Schema descriptions (including v2 `Task` and `Result` fields), and `ToolAnnotations` so connected clients receive workflow rules and side-effect hints automatically on connect. `Task` requires `task_version: 2`, explicit `model`/`effort`, and no `role`; `profile_id` is declaration-only provenance.

MCP database operations run off the async event loop. `bridge_get_task` uses a read-only SQLite transaction. `bridge_batch_status` uses a write transaction to expire claims.

### Dispatcher (`babojubus dispatcher`, stdio)

| Tool | Purpose |
| --- | --- |
| `bridge_batch_send` | Register 1–6 ordered, authorized v2 snapshot reviews for a worker and request notification (`channel` defaults to `auto`). Screen before sending; read-only GitHub checks for `committed_paths` in the same repository and pinned commits follow task scope, and this does not restrict independent worker permissions. Reuse `batch_id` on identical retry. |
| `bridge_ring_doorbell` | Manually re-notify a worker that has active tasks in a batch without creating work. Reuse `request_id` on identical retry. |
| `bridge_add_instruction` | Append an authorized in-scope follow-up instruction to an active task, increment its `revision`, and request automatic notification. It is not an access grant; artifacts, `allowed_paths`, `committed_paths`, and read scope are unchanged, updates cannot expand access or authorize a repository, commit, or path, and expanded scope requires a new batch. Shares the `request_id` change namespace with `bridge_reassign_task`. |
| `bridge_reassign_task` | Cancel an active task's current claim, increment its `revision`, move it to a different worker's queue, and notify affected workers. Choose a destination covered by the original user delegation (a specifically named worker or explicitly authorized pool) or ask; reassignment exposes original task materials, updates, and read scope because revocation cannot recall prior disclosures. Shares the `request_id` change namespace with `bridge_add_instruction`. |
| `bridge_batch_status` | Return task states, claims, progress, results, and notification attempts for a batch. Also requeues expired claims globally and clears their progress (`readOnlyHint=False`). |

### Worker (`babojubus worker`, Streamable HTTP)

| Tool | Purpose |
| --- | --- |
| `bridge_claim_tasks` | Lease up to 6 queued v2 tasks (optionally filtered by `batch_id`), subject to the 6-active-lease cap per worker. Non-idempotent: repeating a lost response can claim additional tasks. |
| `bridge_get_task` | Read a live claim's v2 task: approved instruction, ordered updates, requested `model`/`effort`, optional informational `profile_id`, `allowed_paths`, `committed_paths`, supplied artifacts, `revision`, and lease expiry without renewing the lease (`readOnlyHint=True`). Missing artifacts are not permission to fetch them; connected GitHub reads are limited to `committed_paths` at the same repository and pinned commit SHAs. |
| `bridge_report_progress` | Replace progress text and renew the live claim lease by `lease_seconds`. Compare the returned `revision` against the reviewed revision. |
| `bridge_submit_result` | Submit `completed`, `unverified`, or `blocked` for the reviewed `revision` (`body` up to 100,000 chars). Report run start, answer, sources used, conflicts or limits, and evidence verification separately in `body`. Identical `(claim_token, revision, result)` replays are idempotent. |

## Task states and notification channels

Tasks move from `queued` to `claimed`, then to `completed`, `unverified`, or `blocked`. Expired claims return to `queued` automatically. All three terminal outcomes release lease capacity immediately and are immutable. A fresh review requires a new authorized batch. Read `result.body` for every terminal result. Dispatcher routes validated v2 tasks; status, updates, notifications, and results add no selectors.

### Result validation

The queue considers the metadata a complete match when `model` and `effort` equal the request and `run_reference` is present. The worker must independently verify the actual execution settings and that the reference identifies a completed run. The server checks the reported values for consistency. It cannot verify them against runtime records. `completed` requires a substantive answer plus independently verified matching actual model, effort, and reference; `unverified` if an answer exists but proof is incomplete or mismatched; `blocked` if no answer was produced.

| Outcome | Required report | Metadata accepted for a new submission |
| --- | --- | --- |
| `completed` | Substantive answer with independently verified matching actual model, effort, and completed-run reference. | Complete match only. |
| `unverified` | Substantive answer with missing, partial, or mismatched execution evidence. This includes answers that find no defects or identify a design blocker. | Missing, partial, or mismatched metadata. A complete match is rejected. |
| `blocked` | Unable to produce the requested answer. Include the blocker and any partial findings. | Any schema-valid combination, including a complete match. |

Explain missing or mismatched evidence in `body`. Omit unknown or unverifiable fields. If the actual model differs, report its well-formed actual model ID and explain the mismatch; if the identifier is unknown or not well-formed, omit `model` and explain the mismatch in `body`. The requested settings, preset name, task ID, and claim token cannot serve as execution evidence. A requested model is an opaque runtime request: do not silently substitute, downgrade, or fall back to another model or Codex; report unsupported requests honestly (`blocked` when no answer was produced, `unverified` when an answer exists without matching evidence).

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

The queue commits before notification delivery. Tasks remain queued when a notice fails, is uncertain, or is disabled, including with `channel=none`. Doorbells are routing hints.

## Troubleshooting

- **Legacy task or manifest rejected.** Reprepare and approve a fresh v2 task/manifest with a fresh `batch_id`; never rewrite, strip, or downgrade an old approved payload.
- **Notification remains in `sending`.** Delivery was claimed and may have been interrupted. Check your webhook or mail server logs before calling `bridge_ring_doorbell` with a new `request_id`.
- **Task finishes as `unverified`.** Read `result.body` for the answer and the worker's explanation of missing or mismatched execution evidence.
- **Task finishes as `blocked` and includes review findings.** Read `result.body` for the available findings. Legacy `blocked` results may contain full answers because older workers used that state when they lacked matching execution evidence.
- **`bridge_submit_result` rejects the evidence for `completed` or `unverified`.** Use `completed` for an answer with independently verified matching evidence. If you produced an answer with incomplete or mismatched evidence, use `unverified`, omit unverifiable fields, and explain the gap in `body`.
- **`bridge_submit_result` fails with `Task revision changed`.** A follow-up instruction was added via `bridge_add_instruction`. Call `bridge_get_task` to read the latest `updates` and `revision`, then resubmit with the new revision number.
- **`bridge_claim_tasks` returns `[]` even though tasks are queued.** The worker already holds 6 active, unexpired leases across all batches. Submit results or wait for leases to expire before claiming more.
- **OAuth token rejected (`401`).** Verify the token uses `RS256`, `iss` matches `oauth.issuer`, `aud` matches `oauth.resource_url`, `scope` includes `oauth.scope`, `exp` is valid, and `sub` matches a worker's `oauth_subject`.
- **Reverse proxy or tunnel returns `421` / invalid `Host` error.** DNS rebinding protection only allows `127.0.0.1:<port>`, `localhost:<port>`, the canonical authority of a concrete non-wildcard `--host` (IPv6 bracketed, for example `[::1]:<port>` for `--host ::1`), and in OAuth mode the configured `resource_url` authority including any explicit port. A wildcard `--host` (`0.0.0.0` or `::`) does not authorize wildcard Host headers. Ensure your proxy forwards one of those `Host` authorities (for a remote proxy, the configured `resource_url` authority), terminates TLS at the proxy, and restricts access to the plain-HTTP worker port.
- **SMTP notification fails with `No SMTP credential is configured`.** Confirm the environment variable named in `smtp.password_env_by_sender` is set and non-empty in the process that runs `dispatch` or `dispatcher` (for stdio MCP, set it in the client's `env` block).

## Rolling upgrade and v2 cutover

This release is a breaking v2 cutover with separate application wire (`task_version: 2`), manifest (`version: 2`), profiles (`version: 2`), and storage sentinel (`user_version = 2`). Version the application wire separately from MCP transport. Do not mix incompatible consumers on one queue.

1. **Drain v1:** Stop v1 admissions; finish queued and claimed work; reconcile submissions, retries, and deliveries. Postpone old work unless an operator explicitly decides otherwise. Never auto-requeue old work.
2. **Archive v1:** Stop old services, keep a consistent private archive of the original DB, config, and state (including `-wal`/`-shm` sidecars), and preserve old `blocked` rows in that isolated archive. Keep the original config/DB for isolated v1 history/recovery only.
3. **Start v2 fresh:** Use a **fresh database path** and **fresh batch IDs**. Do not copy tasks, lease tokens, attempts, payload hashes, or subscriptions; re-establish subscriptions. v2 atomically initializes the storage sentinel and rejects existing legacy or unknown databases (including terminal-only old stores) before schema DDL or writes. A sentinel does not protect against an older v1 binary, so use distinct service bindings and isolation. Never open a v2 DB in v1 as rollback.
4. **Upgrade consumers together:** Upgrade the CLI, `dot-bridge-dispatcher` (reconnect stdio sessions), installed skills, worker MCP plugin, and saved Dot instructions/automation handoffs together under separate owner authorization for any live change. Re-discover schemas and verify one nonsensitive snapshot-only round trip before enabling notices. Test read-only pinned GitHub access only with non-sensitive material when available.
5. **Uncertain state:** When mixed older versions or uncertain rollout state remain, default to supplied snapshots. Existing queued or claimed tasks keep their original scope. Review already queued sensitive work separately.

For the legacy cutover, preserve `blocked` rows (including legacy `blocked` results with full findings) only in the isolated archive and read `result.body` for any available findings. Configuration may otherwise be reused, but v2 requires the fresh database path and distinct service bindings; do not migrate old task tables, tokens, or subscriptions.
