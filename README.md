# BaboJUBus

An MCP task bridge and doorbell for read-only code reviews and design checks between local coding agents and ChatGPT Dot.

BaboJUBus delivers selected snapshots, a scoped diff, and optional attachments. Snapshots are primary; task text cannot expand review scope, and BaboJUBus is not a sandbox. Read-only GitHub checks for `committed_paths` in the same repository and pinned commits may supplement a review when needed; see [repository access policy](docs/reference.md#prepare).

## Requirements

- **Local host:** Python 3.11 or later and Git.
- **ChatGPT Dot connection:** A public HTTPS endpoint (TLS reverse proxy or supported Secure MCP Tunnel) and an OAuth 2.1 provider supporting authorization code + PKCE with RS256 access tokens.
- **Current task format:** v2 tasks (`task_version: 2`) with an approved instruction that defines the objective and reporting contract, explicit requested `model` and `effort`, and read-only policy. `--role` is removed. Model and per-model reasoning-effort choices come from a bundled Codex catalog (`babojubus models`); built-in profiles `reviewer`, `design-checker`, and `analyst` request `gpt-6.3-astra` / `high` but grant no permission, execute nothing, and change no instructions or evidence. Profiles and raw v2 tasks may request syntactically valid unknown model/effort pairs as catalog-unverified requests. Legacy task JSON and legacy databases are rejected; follow the [v2 cutover checklist](skills/babojubus/references/recovery.md).

## Install

Choose one installation lane, then follow the shared setup below.

### Option A: Install without cloning (recommended)

Install the `babojubus` CLI from Git using `uv` or `pipx` (no persistent checkout required; BaboJUBus is not published on PyPI):

```sh
uv tool install git+https://github.com/babo-jeonguk/BaboJUBus.git
```

Or with `pipx`:

```sh
pipx install git+https://github.com/babo-jeonguk/BaboJUBus.git
```

For reproducible installs, pin a reviewed Git commit or tag by appending `@<commit-or-tag>` to the URL. Ensure your tool `bin` directory is on `PATH`, then verify and note the stable absolute launcher path (`command -v babojubus` on POSIX, `where.exe babojubus` or `(Get-Command babojubus -CommandType Application).Source` in Windows PowerShell).

### Option B: Install from a local checkout (source / development)

Clone the repository and install BaboJUBus in editable mode inside a virtual environment:

```sh
git clone https://github.com/babo-jeonguk/BaboJUBus.git
cd BaboJUBus
python3 -m venv .venv
.venv/bin/pip install -e .
```

On Windows PowerShell, use `.venv\Scripts\pip install -e .` and `.venv\Scripts\babojubus.exe` as the launcher.

### Pin your CLI and config paths

Config precedence is `--config PATH` → `BABOJUBUS_CONFIG` → platform user default (`~/.config/babojubus/config.json` or `$XDG_CONFIG_HOME/babojubus/config.json` on Linux/WSL, `~/Library/Application Support/babojubus/config.json` on macOS, `%APPDATA%\babojubus\config.json` on Windows). Relative `database` paths resolve next to `config.json`.

Before continuing, set `cli` and `config` to trusted absolute paths for your chosen lane:

```bash
# Option A (tool install — explicit Linux path; adjust for XDG_CONFIG_HOME, macOS, or Windows)
cli="$(command -v babojubus)"
config="$HOME/.config/babojubus/config.json"

# Option B (source checkout — keep checkout-local config or use the per-user default path above)
# cli="/path/to/BaboJUBus/.venv/bin/babojubus"
# config="/path/to/BaboJUBus/.babojubus/config.json"
```

## Connect ChatGPT Dot

### 1. Configure OAuth and start the worker

ChatGPT custom MCP servers use OAuth 2.1 ([Connecting custom MCP servers in ChatGPT](https://help.openai.com/en/articles/12584461-connecting-custom-mcp-servers-in-chatgpt) · [OpenAI plugin auth](https://developers.openai.com/plugins/build/auth)). Create a private user-owned config directory (`0700`) and file (`0600`) without overwriting an existing config (on Windows, restrict directory and file ACLs to your user account):

```bash
(
  set -euC
  umask 077
  mkdir -p "$(dirname "$config")"
  chmod 700 "$(dirname "$config")"
  cat > "$config" <<'JSON'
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
JSON
)
```

Replace the placeholders with your OAuth provider details and your ChatGPT account's stable `sub` claim. For this breaking v2 release, start on a fresh `database` path; a legacy or unknown database sentinel is refused before schema writes. Edit existing configs explicitly rather than overwriting them, and avoid shared directories or symlinked destinations. (`config.example.json` in the repo is a local bearer-token example for offline testing, not an OAuth template—see [Local bearer-token mode](docs/reference.md#local-bearer-token-mode-without-oauth--dot).)

Start the worker in OAuth mode. It listens on `http://127.0.0.1:8731` by default (change with `--port`); a non-loopback `--host` requires `--oauth`:

```sh
"$cli" --config "$config" worker --oauth
```

Forward `/mcp` and `/.well-known/oauth-protected-resource/mcp` on your public HTTPS reverse proxy or tunnel to `http://127.0.0.1:8731`, then install the custom MCP plugin in ChatGPT with OAuth selected. For a remote proxy, forward the configured `resource_url` Host authority, terminate TLS at the proxy, and restrict access to the plain-HTTP worker port.

### 2. Add Dot custom instructions

Copy the prompt in [Dot Instructions](dot-instructions.md) into your Dot's custom instructions. Existing plugin permissions are shared with Dot and may still prompt for confirmation during a run ([Dot privacy, security, and safety FAQs](https://help.openai.com/en/articles/20001529-dots-privacy-security-and-safety-faqs)).

### 3. Configure notifications

**Dot Mail (SMTP) is recommended when available.** Availability depends on your ChatGPT plan. Pro and Business are examples with Dot Mail access. Accounts without Dot Mail yet, such as Plus, can use MCP Events. [Set up and use your Dot's email](https://help.openai.com/en/articles/20001732-set-up-and-use-your-dots-email)

Add the following settings to your existing `config.json`, keeping your `oauth` block and the worker's `oauth_subject`:

```json
{
  "smtp": {
    "host": "smtp.example.com",
    "password_env_by_sender": {"owner@example.com": "BABOJUBUS_SMTP_PASSWORD"}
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

Use the ChatGPT account owner's address as the SMTP sender and provide `BABOJUBUS_SMTP_PASSWORD` only to the process that runs `dispatch` or `dispatcher` (in your shell environment for CLI runs, or in the `dot-bridge-dispatcher` MCP server's `env` block)—the `worker` service does not need SMTP credentials. SMTP defaults to implicit TLS on port 465; `auto` uses SMTP when configured for the worker and MCP Events otherwise, with no failover after an SMTP attempt. [SMTP settings](docs/reference.md#dot-mail-smtp-recommended)

**MCP Events (`bridge.work_available`) is the fallback for workers without Dot Mail configured.** Refresh the `dot-bridge` plugin in ChatGPT and ask Dot to subscribe to `bridge.work_available`. Ask Dot to unsubscribe when you want to stop receiving events. [OpenAI MCP Events](https://developers.openai.com/plugins/build/mcp-events)

With either notification channel, Dot reads tasks through the OAuth-authenticated `/mcp` endpoint. Subscriptions are not copied across the v2 cutover; re-establish them on the fresh database.

## Connect a local coding agent (optional)

### Register the MCP dispatcher

To let a local coding agent dispatch and manage batches over MCP instead of CLI commands, register `dot-bridge-dispatcher` as a stdio MCP server using literal absolute paths for both the launcher and `config.json` (no shell expansion, `~`, or working-directory assumptions):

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

Use the verified absolute path from Option A (for example `/home/you/.local/bin/babojubus`) or Option B (`/path/to/BaboJUBus/.venv/bin/babojubus`). Both MCP servers include built-in MCP `instructions` and tool schemas for connected agents.

### Install the Agent Skills

To teach local coding agents in any repository the scoped `prepare` → dispatch → status workflow, install the self-contained operational [Agent Skill](skills/babojubus/SKILL.md):

```sh
npx skills add babo-jeonguk/BaboJUBus --skill babojubus
```

For guided installation, OAuth/HTTPS wiring, notification setup, layered connection tests, background services, upgrades, migration, or removal, you can also install the optional [Setup Agent Skill](skills/setup-babojubus/SKILL.md):

```sh
npx skills add babo-jeonguk/BaboJUBus --skill setup-babojubus
```

For read-only help, troubleshooting, and workflow selection, install [Ask Babo](skills/ask-babo/SKILL.md).

```sh
npx skills add babo-jeonguk/BaboJUBus --skill ask-babo
```

In Claude Code and Codex, invoke `ask-babo` and `setup-babojubus` explicitly. The operational `babojubus` skill supports explicit and automatic selection. Use `babojubus doctor --json` for local diagnostics without opening the queue. For one prepared task, add `--output-workspace` to `prepare` on POSIX to save a private file and print its paths.

Alternatively, copy each desired directory under `skills/` into your coding agent's skills directory. Installing a skill provides workflow guidance only—it does not install the `babojubus` CLI, register the MCP server, or grant permissions.

## Quick test

### 1. Check the MCP connection without notifications

In Bash, set the worktree, request file, and refs to the inputs authorized for this review. The user's request defines the review scope; connected GitHub read-only checks for `committed_paths` in the same repository and pinned commits need no separate approval. Screen the request, selected files, deleted/context diff lines, and attachments for secrets. `prepare` reads exact committed regular files and includes the pinned commit SHAs in `.dot-bridge/diff.patch`; `prepare`, `manifest`, and `submit` do not scan payloads or enforce independent permissions. Use `--output-workspace` to save the task in a private directory. Local preparation needs only the CLI executable:

```bash
repo="/path/to/your-repo"
request="/path/to/review-request.md"

"$cli" prepare --repo "$repo" --project your-project \
  --model gpt-6.2-astra --instruction-file "$request" \
  --base 'HEAD~1' --head HEAD --include="path/to/changed-file.py" --output-workspace
```

Set `work` to the returned directory and record the intended bindings in a manifest. For a single pinned revision (for design checks or same-commit work), use `--at HEAD` instead of `--base`/`--head`. For multiple tasks, use the [ordered spec example](docs/reference.md#prepare). The Python CLI writes `manifest.json` (`version: 2`) inside `work` and prints its SHA-256 without dispatching or deleting files:

```bash
"$cli" --config "$config" manifest --work "$work" --cli "$cli" \
  --batch-id "test-none-1" --worker "personal-dot" --channel "none" \
  --task "$work/task-1.json"
```

Inspect the frozen task JSON and `manifest.json` for secrets and record the printed SHA-256 as `manifest_sha256`. The user's delegation request authorizes the destination; no extra approval prompt is needed when destination and scope are clear. Submit the exact verified manifest. The CLI verifies the manifest digest, bindings, POSIX private directory permissions, ordered task paths, and payload hashes before using the existing queue dispatch, and exits without dispatch or file deletion on any mismatch:

```bash
"$cli" --config "$config" submit "test-none-1" --worker "personal-dot" \
  --channel "none" --cli "$cli" --work "$work" \
  --approved-sha256 "$manifest_sha256"
```

These checks are local consistency guardrails, not a sandbox. Files are never deleted automatically; remove the directory manually after confirmed success if desired.

`--channel none` suppresses notification delivery only, not disclosure: the queued payload is still retrievable by the authorized worker. Ask Dot directly to claim and process that batch over MCP, then check that the task moves from `queued` to `claimed` and reaches `completed`, `unverified`, or `blocked`.

```bash
"$cli" --config "$config" status "test-none-1"
```

### 2. Test automatic notification delivery

Once the manual check works, repeat the prepare, manifest, and submit steps above with a fresh `batch_id="test-auto-1"` and `channel="auto"` against the same `config` and `worker`, then wait for completion:

```bash
"$cli" --config "$config" status "test-auto-1" --wait 120
```

In `status`, check the notification attempts for `smtp` or `mcp-events`. An `accepted` attempt records a transport receipt. Check `tasks` for the terminal state and read `result.body` for the answer or blocker. Use a new `batch_id` for each new test and reuse an ID only for a genuine retry with the exact original task payloads, order, worker, and channel (never regenerate payloads after an uncertain response). See [dispatch](docs/reference.md#dispatch) for the multi-task workflow.

## Run in the background

Both `babojubus worker` and your HTTPS reverse proxy or tunnel must stay running whenever Dot claims tasks or submits results. Once the quick test succeeds, run both as background services that start automatically on boot (`systemd --user` with `loginctl enable-linger` on Linux, a `launchd` user agent on macOS, or Task Scheduler on Windows) with literal absolute paths for the launcher and `--config`.

See [Running in the background](docs/reference.md#running-in-the-background) for a complete `systemd --user` service template (`UMask=0077`, no `WorkingDirectory` dependency), secret handling, and log commands.

## Everyday use

- **From another repository with an AI coding agent:** Ask your agent to send a code review or design check through BaboJUBus (the installed `babojubus` skill guides `prepare`, dispatch, and status polling using your registered `dot-bridge-dispatcher` MCP server or installed `babojubus` CLI).
- **Code reviews:** Run `babojubus models` to see available models and per-model efforts, then `babojubus prepare --model <id> [--effort <id>]` with `--base`, `--head`, and `--include` for each file to inspect. `--role` is removed; put the objective in `--instruction-file`. `--effort` requires `--model` and defaults to that listed model's catalog default. Any listed model or preset can assess a genuine diff.
- **Design checks:** Use `--at REF` (or the same existing commit SHA for `--base` and `--head`, never an unborn `HEAD`) when no code changes are committed, include at least one committed regular file with `--include`, and attach uncommitted docs with `--artifact "design.md=/path/to/design.md"`. `--at` resolves one existing commit once and is mutually exclusive with `--base`/`--head`. If the approved instruction asks for same-commit analysis while pins differ, flag the mismatch rather than misrepresent what was read.
- **Profiles:** Create a private `profiles.json` (`version: 2`) beside your `config.json` (or pass an absolute `--profiles-file PATH` before the subcommand) and select a named preset with `babojubus prepare --profile NAME`. Built-in profiles `reviewer`, `design-checker`, and `analyst` request `gpt-6.3-astra` / `high` and need no private catalog. A profile selects requested `model` and `effort` only, resolved into the task before approval; preset names grant no permission or execution evidence and never change instructions, source selection, or authority. `manifest`, `submit`, and `--dry-run` do not re-read the profile or model catalog, so later edits cannot change an approved request.
- **Before dispatch:** Screen the frozen payload for secrets; `allowed_paths` limits supplied payload keys, not what a Git-capable worker could read. Snapshots are primary, and connected GitHub read-only checks are limited to `committed_paths` in the same repository and pinned commits. `prepare` records committed paths from `--include`; attachment destinations and raw tasks without `committed_paths` stay snapshot-only. `committed_paths` and the diff preamble are structural scope metadata, not proof; raw declarations are assertions, and connected GitHub reads need an independent trusted basis covering repository, pins, and exact paths. The generated diff path is reserved. No separate approval prompt is required when the user's request and destination are clear; fall back to supplied snapshots when repository identity, pinning, or access is uncertain.
- **Batching and follow-ups:** Pass `--task` up to 6 times per batch (or call `bridge_batch_send` over MCP). `bridge_add_instruction` only appends in-scope guidance and cannot broaden artifacts, `allowed_paths`, `committed_paths`, or read scope; use a new task or batch for expanded scope. `bridge_reassign_task` moves an active task to another registered worker and exposes the original task materials, updates, and read scope; choose a destination covered by the original user delegation (a specifically named worker or explicitly authorized pool) or ask, because revocation cannot recall prior disclosures.

All CLI flags, config precedence rules, MCP tools, notification channels, background service templates, and troubleshooting steps are in [Configuration and reference](docs/reference.md).

## Profiles (`profiles.json`)

A profile is a named **request preset** containing requested `model` and optional `effort` (default `high`). It is not a worker, permission grant, instruction template, or execution attestation. Define custom profiles in a private `profiles.json` alongside the selected `config.json` (directory `0700`, file `0600` on POSIX; no symlinks or `..` traversal; bounded to 100 profiles and 64 KiB):

```json
{
  "version": 2,
  "profiles": {
    "fast-review": {"model": "gpt-6.3-astra", "effort": "medium"},
    "paper-compare": {"model": "example-model-v2", "effort": "high"}
  }
}
```

- Built-in profiles `reviewer`, `design-checker`, and `analyst` always request `gpt-6.3-astra` with `high` effort and cannot be shadowed in the catalog. Their names are request labels only and grant no permission, evidence, or source-selection authority. Missing or incompatible built-in catalog entries are packaging errors.
- Profile IDs use the same 1–80 character ASCII ID syntax as workers. `model` is required (`[A-Za-z0-9][A-Za-z0-9._-]{0,127}`), `effort` defaults to `high` and uses the bounded lowercase effort syntax, and `role` is rejected even when null. Version 1 profiles are rejected with a redacted migration diagnostic: retain the wanted tuple, remove `role`, move intended framing into instructions, bump to `version: 2`, and validate.
- Use `prepare --profile NAME` for one task or `prepare --model ID [--effort E]` for a listed Codex model. Selectors are exclusive: never combine `--profile` with `--model`/`--effort`, and `--effort` alone is an error. A `tasks.json` entry uses either `"profile"` or `"model"` with optional `"effort"`; entries may mix forms, but null/conflicting keys are rejected. Direct `--model` selection records no `profile_id`; never reconstruct provenance from a matching tuple.
- Resolution happens once at preparation time before source files are read, and the bundled catalog validates known model/effort pairs including built-ins and hidden models named by custom profiles; there is no unconditional `medium`/`high` bypass. Syntactically valid unknown model/effort pairs remain catalog-unverified requests through custom profiles or raw v2 tasks. Listing a hidden record with `models --include-hidden` does not enable direct selection.
- The bundled Codex catalog is generated from a pinned Codex release (`codex-bundled` version in `babojubus models`). Known model/effort pairs are validated per model, hidden models are excluded from direct `--model` selection/normal listing, and a scheduled update workflow regenerates the catalog and opens a reviewable PR only on semantic model/effort changes; Dependabot is not used for arbitrary generated files.
- No specific model is assumed to be available in Dot: pass the requested model and effort to the runtime explicitly, never silently substitute, downgrade, fall back through Codex, or execute through Codex as a substitute. Report unsupported requests honestly (`blocked` without an answer, `unverified` with an answer and missing matching evidence).

## Update and remove

- **Upgrading from an older checkout setup:** Bare `babojubus` commands without `--config` now use the per-user default path instead of `./.babojubus/config.json`. Pin `--config /path/to/BaboJUBus/.babojubus/config.json` (or `BABOJUBUS_CONFIG`) in scripts, MCP registrations, and service units before upgrading, or stop all writers and migrate config and SQLite state together. See [Migration and config precedence](docs/reference.md#configuration-configjson).
- **Update:**
  - With **Option A** (tool install), run `uv tool upgrade babojubus` or `pipx upgrade babojubus` (for pinned Git refs, reinstall with the new `@<commit-or-tag>` via `uv tool install --reinstall ...` or `pipx install --force ...`, and verify the installed revision even if the package version did not change).
  - With **Option B** (source checkout), fast-forward your checkout (`git pull --ff-only`) and reinstall with `.venv/bin/pip install -e .`.
- **Rollout order (breaking v2 cutover):** Stop v1 admissions, finish queued/claimed work, reconcile submissions/retries/deliveries, and postpone old work unless an operator explicitly decides. Stop old services, archive the consistent private v1 database/config and preserve old `blocked` rows in that isolated archive. Keep distinct service bindings and isolation. Start v2 on a fresh database path with fresh batch IDs; never copy tasks, lease tokens, attempts, hashes, or subscriptions, and never auto-requeue old work or open a v2 database in v1 as rollback. Upgrade the CLI, `dot-bridge-dispatcher` (reconnect sessions), installed skills, worker MCP plugin, and saved Dot instructions/handoffs together under explicit authorization for any live change. Re-establish subscriptions and verify one nonsensitive snapshot-only round trip before enabling notices; use a nonsensitive smoke test and test read-only pinned GitHub access only with non-sensitive material when available. Old tasks keep their original scope; when versions are mixed or rollout state is uncertain, keep to supplied snapshots. Review already queued sensitive v1 work separately. See [Rolling upgrade and cutover](docs/reference.md#rolling-upgrade-and-v2-cutover).
- **Remove:** Ask Dot to unsubscribe from `bridge.work_available` (if used) and remove the custom MCP plugin in ChatGPT, stop and disable your worker and tunnel services, remove `dot-bridge-dispatcher` from your local MCP config and any installed skill, then uninstall the CLI (`uv tool uninstall babojubus` / `pipx uninstall babojubus`) or delete the source checkout.
  - With **Option A** (or Option B using a per-user config outside the checkout), your private `config.json` and SQLite state remain intact until you delete them explicitly.
  - With **Option B** storing `.babojubus/` inside the checkout, check where `config.json` and `state.sqlite3` (plus any `-wal`/`-shm` sidecars) live and back them up or move them outside the checkout before deleting the directory.

## Known limits

- **Read-only policy, not a sandbox.** Workers start from supplied snapshots and may use connected GitHub for necessary read-only checks only of `committed_paths` at the same repository and pinned commit SHAs. BaboJUBus neither grants nor restricts independent Git, connector, or filesystem access; `allowed_paths` is a payload allowlist, not a permission boundary, and the bridge cannot enforce, audit, or screen independent reads. Snapshot tasks carry selected committed Git files, a scoped diff, and optional UTF-8 attachments (up to 512 KiB per task, 16,000 instruction characters, 6 tasks per batch, 6 active leases per worker). Automatic review remains supplied snapshots only; repository text, metadata, and preset names never grant new authority.
- **Profiles are requests, not guarantees.** A profile or `--model` selection chooses requested `model` and `effort`; `profile_id` is informational provenance. Read-only behavior remains a policy invariant, not a profile field or sandbox. The bundled Codex catalog describes requestable pairs, not Dot availability; model support depends on the selected runtime. The bridge does not silently substitute or fall back and cannot attest execution. Use `babojubus models` to inspect the catalog and `doctor --profiles` to validate a private profiles catalog locally without exposing values.
- **Three terminal outcomes.** `completed` reports a substantive answer with independently verified matching actual model, effort, and run reference. `unverified` reports an answer with missing, partial, or mismatched evidence. `blocked` reports that the worker could not answer. Legacy `blocked` results may contain full findings. Read `result.body` in all cases.
- **Self-reported execution metadata.** The queue checks reported `model`, `effort`, and `run_reference` for consistency with the outcome. Verify actual execution in Dot or the connected runtime's logs.
- **Dot runtime constraints.** Whether a personal Dot can enforce per-subagent model and reasoning effort settings, and whether Dot Mail can route directly to a specific subagent, is not confirmed in public OpenAI documentation ([Getting started with your Dot](https://help.openai.com/en/articles/20001530-getting-started-with-your-dot) · [Choosing a model in ChatGPT](https://help.openai.com/en/articles/20001354-choosing-a-model-in-chatgpt)).

## Documentation

- [Dot Instructions](dot-instructions.md) — custom instructions to save in ChatGPT Dot.
- [Agent Skill (`babojubus`)](skills/babojubus/SKILL.md) — self-contained operational skill guide for local coding agents that prepare, dispatch, and inspect tasks.
- [Setup Agent Skill (`setup-babojubus`)](skills/setup-babojubus/SKILL.md) — self-contained skill guide for installation, configuration, diagnostics, services, upgrades, v2 cutover, and removal.
- [Configuration and reference](docs/reference.md) — config precedence, platform paths, local bearer mode, Dot Mail SMTP setup, background services, CLI & MCP reference, and troubleshooting.
- [Architecture and security](docs/architecture.md) — queue/lease design, v2 wire/storage boundaries, data boundaries, OAuth & webhook security controls, repository layout, and running tests.

## License

[MIT](LICENSE)
