---
name: setup-babojubus
description: Install, configure, connect, diagnose, upgrade, migrate, or remove BaboJUBus, and perform explicitly authorized connection tests. Do not use for ordinary review submissions or batch management.
---

Install, configure, connect, diagnose, upgrade, migrate, or remove a BaboJUBus bridge environment, and run explicitly authorized connection checks.

## Principles

- **Setup-only scope & explicit approvals:** Handle installation, configuration, OAuth/HTTPS wiring, notifications, optional MCP/skill integration, diagnostics, background services, upgrades, migrations, and removal. Obtain explicit user approval before changing authentication, public network exposure, access permissions, or existing Dot custom instructions, before restarting running services, and before running live connection tests. Hand ordinary review submissions or batch management off separately—never auto-invoke another skill.
- **Private permissions & secret hygiene:** Create new dedicated private directories and files (`umask 077`, `0700` dirs / `0600` files on POSIX; user-only ACLs on Windows), refusing symlinked paths, non-regular destinations, and broad existing parent directories without altering existing directory permissions. Edit existing configs explicitly instead of overwriting them, never reuse an existing worker ID for a different principal, and never place secrets or tokens into chat, logs, or manifests. Keep SMTP credentials strictly on `dispatch` / `dispatcher` (never on `worker`).
- **Pinned absolute paths & deterministic config:** Use literal absolute paths for both the `babojubus` launcher and `--config` in services and MCP registrations. Runtime config precedence is `--config` > `BABOJUBUS_CONFIG` > platform per-user default (`./.babojubus/config.json` is never probed implicitly); relative `--config` anchors lexically to caller CWD, relative `database` resolves against `config.json`'s lexical parent, and missing or invalid configs never fall back.
- **Layered, honest verification:** Separate read-only static inspection from stateful checks (starting `worker` may create the SQLite DB/schema; `channel="none"` queues a real task, not a dry-run; `status` expires stale claims globally; service restarts affect active runs). Verify account feature availability (such as Dot Mail) in the user's account rather than assuming from plan names, and report end-to-end connectivity as **unverified** unless explicitly authorized live checks ran.

## 1. Confirm goal and pre-change state

1. **Classify the request:** First-time install/connect, notification/MCP/skill addition, diagnosis/repair, background service setup, upgrade/migration, or removal.
   - If the user mixes setup with an ordinary review, complete and verify setup first, then hand off the review separately.
   - For notification delays, separate batch-level diagnosis (operational batch checks) from environment repair (offline worker/tunnel, broken auth, missing credentials, or unsubscribed events).
2. **Inspect before changing anything (zero writes, zero secret output):**
   - Check Python 3.11+ and Git availability, OS/shell flavor (treat Windows and WSL home directories and `PATH` separately), existing `babojubus` launchers, `BABOJUBUS_CONFIG` / platform default config path, existing `config.json` structure (top-level and `workers` keys only—never print credentials), and any running worker or proxy/tunnel services.

**Done when:** The lifecycle goal, OS/shell environment, existing install/config state, and required user approvals are confirmed.

## 2. Install CLI and pin absolute paths

Read [references/installation.md](references/installation.md) for lane commands, commit/tag pinning, Windows/WSL rules, and OS config precedence.

- Choose one lane:
  - **Option A (tool install, recommended):** Install from Git with `uv tool` or `pipx`, pinning a reviewed tag or commit (`@<commit-or-tag>`) and verifying the installed revision.
  - **Option B (source checkout):** Clone, check out the reviewed commit/tag (aborting if checkout fails), verify `HEAD` matches the reviewed SHA, and install editable into a dedicated virtual environment.
- Pin verified literal absolute `$cli` and `$config` paths for all downstream commands, MCP entries, and services. Never overwrite an existing `config.json`.

**Done when:** `$cli` executes from its pinned absolute path at the verified revision, `$config` is chosen without clobbering existing state, and parent/file permissions are user-private.

## 3. Configure OAuth worker, HTTPS exposure, and Dot instructions

Read [references/connection.md](references/connection.md) for OAuth 2.1 vs local bearer-mode configs and HTTPS forwarding, and [references/dot-instructions.md](references/dot-instructions.md) for the bundled Dot custom instructions template.

- **OAuth 2.1 (required for ChatGPT Dot):** Configure HTTPS-only `oauth.issuer`, `oauth.jwks_url`, `oauth.resource_url` (exact `/mcp` path), `oauth.scope` (default `bridge:worker`), and a unique per-worker `oauth_subject` matching the account's stable `sub` claim (authorization code + PKCE, `RS256` access tokens). Keep this distinct from local bearer-token mode (`token_env` without `--oauth`), which is for offline/local testing only.
- **Loopback worker & HTTPS proxy/tunnel:** Start `"$cli" --config "$config" worker --oauth` on `127.0.0.1:8731` (or chosen `--port`) only when no worker service is already running for that config. Only with explicit user approval for public exposure, forward `/mcp` and `/.well-known/oauth-protected-resource/mcp` over HTTPS and connect the custom MCP plugin in ChatGPT with OAuth selected.
- **Dot custom instructions:** Preserve any existing Dot instructions; apply or merge [references/dot-instructions.md](references/dot-instructions.md) only with explicit user approval.

**Done when:** Validated config exists with private permissions, the worker is running on loopback without duplicate instances, OAuth/HTTPS routing is confirmed, and Dot instructions are applied or explicitly deferred.

## 4. Configure notifications and optional local-agent integrations

Read [references/connection.md](references/connection.md) for Dot Mail SMTP, MCP Events, stdio MCP registration, and optional Agent Skill installation.

- **Notification channel:** Confirm Dot Mail availability directly in the user's account rather than guessing by plan tier.
  - **Dot Mail (SMTP, recommended when available):** Add `smtp` plus paired `dot_email` and `owner_email` to the existing config while preserving `oauth` and `oauth_subject`. Supply the password env var only to the `dispatch` / `dispatcher` process (never to `worker`).
  - **MCP Events (`bridge.work_available`, fallback):** Refresh the `dot-bridge` plugin in ChatGPT and separately confirm Dot's subscription to `bridge.work_available`.
  - `auto` chooses SMTP when configured for the worker and MCP Events otherwise, with no cross-channel failover after an attempt.
- **Optional local-agent integration (independent of each other):**
  - Register `dot-bridge-dispatcher` as a stdio MCP server using literal absolute launcher and `--config` paths (and SMTP env vars in its `env` block if using Dot Mail).
  - Install the operational `babojubus` Agent Skill if requested (workflow guidance only—does not install the CLI or grant permissions).

**Done when:** Chosen notification transport is configured and any requested optional MCP registration or Agent Skill installation is verified with absolute paths.

## 5. Verify in layers

Read [references/verification.md](references/verification.md) for layer-by-layer recipes, pre-dispatch secret checks, and failure diagnostics (`401`, `421`, `disabled`, `sending`, SMTP errors).

1. **Layer 1a — Static inspection & CLI check:** Inspect config schema/precedence, canonical symlink-free private permissions (`0700`/`0600` or Windows user-only ACL), secret isolation, and existing worker/proxy services (zero writes), then verify the pinned launcher revision (`PYTHONDONTWRITEBYTECODE=1 "$cli" --help`).
2. **Layer 1b — Local worker startup check (stateful):** Only if no worker service is already running and DB/schema initialization is intended, verify `"$cli" --config "$config" worker --oauth` starts cleanly on loopback without duplicating an existing service.
3. **Layer 2 — Authorized `channel="none"` check:** Only with explicit user approval, prepare one test batch with `channel="none"` and a fresh `batch_id`, inspect the generated task JSON and bindings for secrets before dispatching, confirm `disabled` / zero transport attempts, and have Dot claim it manually over MCP.
4. **Layer 3 — Authorized `channel="auto"` check:** Only after Layer 2 succeeds and with explicit approval, submit a **fresh** `batch_id` with `channel="auto"` and confirm the expected notification transport attempt (`smtp` or `mcp-events`) and terminal task completion.
5. **Layer 4 — Service restart check:** If background services are configured, restart them only with approval when safe for active leases and confirm clean recovery.

If the user does not authorize live tests, skip Layers 2–3 and state explicitly that end-to-end connectivity is **unverified**.

**Done when:** All authorized layers pass (or failures are isolated by symptom) and any unverified layers are stated explicitly.

## 6. Background services, upgrades, migrations, and removal (on demand)

Read [references/maintenance.md](references/maintenance.md) for OS service templates, rolling upgrade order, checkout-local migration, and clean removal.

- **Background services:** Keep **both** `babojubus worker` and the HTTPS reverse proxy/tunnel running (`systemd --user` + linger on Linux, `launchd` on macOS, Task Scheduler on Windows) with literal absolute paths, private permissions/logs, and awareness of restart impact on active leases.
- **Upgrades & migrations:** Only migrate when actually needed (existing users do not need to recreate configs or databases). Inspect config/DB/workers first, pin literal absolute `--config`, stop all writers before backing up `config.json` and SQLite state plus any `-wal`/`-shm` sidecars, verify reviewed revisions (including detached-HEAD source checkouts), and roll out readers (`CLI`, `dispatcher`, operational skill) before restarting `worker`, refreshing the ChatGPT plugin, and updating approved Dot instructions. Preserve legacy `blocked` rows and unresolved batch channels.
- **Removal:** Protect state before removing binaries—inspect active config/DB paths and uncommitted work, stop all writers (unsubscribe MCP Events, remove ChatGPT plugin, stop/disable services), back up `config.json` + DB + `-wal`/`-shm` outside any checkout and verify backups, then remove MCP/skill entries and uninstall only the CLI tool or dedicated `.venv` (preserve source checkouts by default; delete private state or checkouts only with explicit user approval).

**Done when:** Requested service or lifecycle action is completed cleanly and verified without clobbering user state.

## 7. Report status and hand off

Present a secret-free status summary covering:
- Installation lane, verified revision, and pinned literal absolute `$cli` and `$config` paths
- Registered worker IDs (names only), auth mode (`--oauth` vs local bearer), and notification mode
- Verification results per layer (explicitly calling out any **unverified** layers)
- Remaining manual user steps, if any

Hand ordinary code reviews, design checks, or batch management off to the operational workflow (`babojubus`) as a separate step without auto-invoking it.

**Done when:** The user has a complete, secret-free summary of environment state and clear next steps.

## Disclosed reference

Read the matching reference file for the active branch:
- [references/installation.md](references/installation.md) — Prerequisites, pinned `uv tool`/`pipx` vs source checkout `.venv`, Windows/WSL path separation, OS config precedence, and private permissions/ACLs
- [references/connection.md](references/connection.md) — OAuth 2.1 vs local bearer configs, HTTPS forwarding, Dot Mail SMTP vs MCP Events, stdio MCP registration, and optional Agent Skill install
- [references/verification.md](references/verification.md) — Static vs stateful checks, parameterized authorized `channel="none"` / `channel="auto"` verification recipes, and `401`/`421`/`disabled`/`sending` diagnostics
- [references/maintenance.md](references/maintenance.md) — Background service templates (`systemd --user`, `launchd`, Task Scheduler), rolling upgrades, checkout-local config/DB+WAL/SHM migration, and state-first clean removal
- [references/dot-instructions.md](references/dot-instructions.md) — Bundled Dot custom instructions template to apply or merge only with explicit user approval
