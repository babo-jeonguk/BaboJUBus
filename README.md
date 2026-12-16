# BaboJUBus

An MCP task bridge and doorbell for read-only code reviews and design checks between local coding agents and ChatGPT Dot.

BaboJUBus delivers selected snapshots, a scoped diff and optional attachments. It neither grants nor restricts independent Git, connector or filesystem access. Dot and its subagents may have such access through their own environment. For BaboJUBus reviews, policy permits using only the supplied task materials; it is not a sandbox.

## Requirements

- **Local host:** Python 3.11 or later and Git.
- **ChatGPT Dot connection:** A public HTTPS endpoint (TLS reverse proxy or supported Secure MCP Tunnel) and an OAuth 2.1 provider supporting authorization code + PKCE with RS256 access tokens.
- **Current scope:** `reviewer` and `design-checker` roles (read-only by policy) targeting `gpt-6.3-astra` (`medium` or `high` effort).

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

Replace the placeholders with your OAuth provider details and your ChatGPT account's stable `sub` claim. Edit existing configs explicitly rather than overwriting them, and avoid shared directories or symlinked destinations. (`config.example.json` in the repo is a local bearer-token example for offline testing, not an OAuth template—see [Local bearer-token mode](docs/reference.md#local-bearer-token-mode-without-oauth--dot).)

Start the worker in OAuth mode. It listens locally on `http://127.0.0.1:8731` (change with `--port`):

```sh
"$cli" --config "$config" worker --oauth
```

Forward `/mcp` and `/.well-known/oauth-protected-resource/mcp` on your public HTTPS reverse proxy or tunnel to `http://127.0.0.1:8731`, then install the custom MCP plugin in ChatGPT with OAuth selected.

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

With either notification channel, Dot reads tasks through the OAuth-authenticated `/mcp` endpoint.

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

Or copy `skills/babojubus/` (and optionally `skills/setup-babojubus/`) into your coding agent's skills directory. Installing a skill provides workflow guidance only—it does not install the `babojubus` CLI, register the MCP server, or grant permissions.

## Quick test

### 1. Check the MCP connection without notifications

In Bash, set the worktree, request file, and refs to the inputs authorized for this review. Before preparing, confirm whether Dot or its subagents can independently access the repository or other connectors, and screen the request, selected files, deleted/context diff lines, and attachments for secrets. `prepare` reads exact committed regular files and includes the pinned commit SHAs in `.dot-bridge/diff.patch`; it and `dispatch` do not scan payloads or restrict independent worker permissions. Write the prepared JSON and submission bindings into a private directory (`umask 077`, `chmod 700`) and inspect the frozen task JSON and `bindings.txt` before submitting.

```bash
(
  set -euo pipefail
  umask 077
  hash_file() {
    if command -v sha256sum >/dev/null 2>&1; then
      sha256sum "$1" | awk '{print $1}'
    elif command -v shasum >/dev/null 2>&1; then
      shasum -a 256 "$1" | awk '{print $1}'
    else
      echo "No SHA-256 tool available (need sha256sum or shasum)." >&2
      return 1
    fi
  }
  work="$(mktemp -d "${TMPDIR:-/tmp}/babojubus.XXXXXXXX")"
  chmod 700 "$work"
  work="$(cd -P -- "$work" && pwd -P)"
  echo "Prepared task directory: $work" >&2

  repo="/path/to/your-repo"
  request="/path/to/review-request.md"
  worker="personal-dot"
  batch_id="test-none-1"
  channel="none"
  base="$(git --no-replace-objects -C "$repo" rev-parse --verify --end-of-options 'HEAD~1^{commit}')"
  head="$(git --no-replace-objects -C "$repo" rev-parse --verify --end-of-options 'HEAD^{commit}')"

  "$cli" prepare --repo "$repo" --project your-project \
    --role reviewer --effort high --instruction-file "$request" \
    --base "$base" --head "$head" --include="path/to/changed-file.py" > "$work/task-1.json"
  task_sha256="$(hash_file "$work/task-1.json")"
  printf 'cli=%s\nconfig=%s\nbatch_id=%s\nworker=%s\nchannel=%s\nwork=%s\ntask_count=1\ntask=%s\ntask_sha256=%s\n' \
    "$cli" "$config" "$batch_id" "$worker" "$channel" "$work" "$work/task-1.json" "$task_sha256" > "$work/bindings.txt"
)
```

Stop here to inspect the exact frozen task JSON and bindings for secrets and confirm destination approval; do not dispatch if anything is wrong. After approval, use the validated Step 2 submit recipe in the [workflow reference](skills/babojubus/references/workflow.md) with `work` set to the printed directory and `cli`, `config`, `batch_id`, `worker`, and `channel` set to the approved values. It verifies the private directory identity, approved manifest bindings, ordered task count/paths, and SHA-256 payload digests before dispatching with the trusted CLI/config, refuses mismatches without dispatch or deletion, and removes the directory only after confirmed success.

`--channel none` suppresses notification delivery only, not disclosure: the queued payload is still retrievable by the authorized worker. Ask Dot directly to claim and process that batch over MCP, then check that the task moves from `queued` to `claimed` and reaches `completed`, `unverified`, or `blocked`.

```bash
"$cli" --config "$config" status "test-none-1"
```

### 2. Test automatic notification delivery

Once the manual check works, repeat the prepare step and validated submit recipe above with a fresh `batch_id="test-auto-1"` and `channel="auto"` against the same `config` and `worker`, then wait for completion:

```bash
"$cli" --config "$config" status "test-auto-1" --wait 120
```

In `status`, check the notification attempts for `smtp` or `mcp-events`. An `accepted` attempt records a transport receipt. Check `tasks` for the terminal state and read `result.body` for the answer or blocker. Use a new `batch_id` for each new test and reuse an ID only for a genuine retry with the exact original task payloads, order, worker, and channel (never regenerate payloads after an uncertain response). See [dispatch](docs/reference.md#dispatch) for the multi-task workflow.

## Run in the background

Both `babojubus worker` and your HTTPS reverse proxy or tunnel must stay running whenever Dot claims tasks or submits results. Once the quick test succeeds, run both as background services that start automatically on boot (`systemd --user` with `loginctl enable-linger` on Linux, a `launchd` user agent on macOS, or Task Scheduler on Windows) with literal absolute paths for the launcher and `--config`.

See [Running in the background](docs/reference.md#running-in-the-background) for a complete `systemd --user` service template (`UMask=0077`, no `WorkingDirectory` dependency), secret handling, and log commands.

## Everyday use

- **From another repository with an AI coding agent:** Ask your agent to send a code review or design check through BaboJUBus (the installed `babojubus` skill guides `prepare`, dispatch, and status polling using your registered `dot-bridge-dispatcher` MCP server or installed `babojubus` CLI).
- **Code reviews:** Run `babojubus prepare --role reviewer` with `--base`, `--head`, and `--include` for each file to inspect.
- **Design checks:** Run `babojubus prepare --role design-checker`, pass an existing commit SHA (not an unborn `HEAD`) to both `--base` and `--head` when no code changes are committed yet, include at least one committed regular file with `--include`, and attach uncommitted docs with `--artifact "design.md=/path/to/design.md"`.
- **Before dispatch:** Confirm independent permissions in the worker's environment, screen the frozen payload for secrets, and remember that `allowed_paths` limits supplied payload keys rather than what a Git-capable worker could read.
- **Batching and follow-ups:** Pass `--task` up to 6 times per batch (or call `bridge_batch_send` over MCP). `bridge_add_instruction` only appends in-scope guidance and cannot broaden artifacts or `allowed_paths`; use a new task or batch for expanded scope. `bridge_reassign_task` requires separate approval for the destination worker because revocation cannot recall prior disclosures.

All CLI flags, config precedence rules, MCP tools, notification channels, background service templates, and troubleshooting steps are in [Configuration and reference](docs/reference.md).

## Update and remove

- **Upgrading from an older checkout setup:** Bare `babojubus` commands without `--config` now use the per-user default path instead of `./.babojubus/config.json`. Pin `--config /path/to/BaboJUBus/.babojubus/config.json` (or `BABOJUBUS_CONFIG`) in scripts, MCP registrations, and service units before upgrading, or stop all writers and migrate config and SQLite state together. See [Migration and config precedence](docs/reference.md#configuration-configjson).
- **Update:**
  - With **Option A** (tool install), run `uv tool upgrade babojubus` or `pipx upgrade babojubus` (for pinned Git refs, reinstall with the new `@<commit-or-tag>` via `uv tool install --reinstall ...` or `pipx install --force ...`, and verify the installed revision even if the package version did not change).
  - With **Option B** (source checkout), fast-forward your checkout (`git pull --ff-only`) and reinstall with `.venv/bin/pip install -e .`.
- **Rollout order:** Upgrade readers, including the CLI and dispatcher, reconnect stdio `dot-bridge-dispatcher` sessions, and update the installed Agent Skills first. Then restart `babojubus worker`, refresh the BaboJUBus MCP plugin in ChatGPT to reload tool metadata, and have the owner update saved Dot custom instructions and separate automation handoffs. Use a nonsensitive smoke test. See [Rolling upgrade](docs/reference.md#rolling-upgrade).
- **Remove:** Ask Dot to unsubscribe from `bridge.work_available` (if used) and remove the custom MCP plugin in ChatGPT, stop and disable your worker and tunnel services, remove `dot-bridge-dispatcher` from your local MCP config and any installed skill, then uninstall the CLI (`uv tool uninstall babojubus` / `pipx uninstall babojubus`) or delete the source checkout.
  - With **Option A** (or Option B using a per-user config outside the checkout), your private `config.json` and SQLite state remain intact until you delete them explicitly.
  - With **Option B** storing `.babojubus/` inside the checkout, check where `config.json` and `state.sqlite3` (plus any `-wal`/`-shm` sidecars) live and back them up or move them outside the checkout before deleting the directory.

## Known limits

- **Read-only roles by policy, not a sandbox.** Workers are instructed to inspect only the supplied task materials, but Dot and its subagents may have independent Git, connector, or filesystem access; `allowed_paths` is a payload allowlist, not a permission boundary. Snapshot tasks carry selected committed Git files, a scoped diff, and optional UTF-8 attachments (up to 512 KiB per task, 16,000 instruction characters, 6 tasks per batch, 6 active leases per worker).
- **Three terminal outcomes.** `completed` reports a substantive answer with verified matching execution evidence. `unverified` reports an answer with missing, partial, or mismatched evidence. `blocked` reports that the worker could not answer. Legacy `blocked` results may contain full findings. Read `result.body` in all cases.
- **Self-reported execution metadata.** The queue checks reported `model`, `effort`, and `run_reference` for consistency with the outcome. Verify actual execution in Dot or the connected runtime's logs.
- **Dot runtime constraints.** Whether a personal Dot can enforce per-subagent model and reasoning effort settings, and whether Dot Mail can route directly to a specific subagent, is not confirmed in public OpenAI documentation ([Getting started with your Dot](https://help.openai.com/en/articles/20001530-getting-started-with-your-dot) · [Choosing a model in ChatGPT](https://help.openai.com/en/articles/20001354-choosing-a-model-in-chatgpt)).

## Documentation

- [Dot Instructions](dot-instructions.md) — custom instructions to save in ChatGPT Dot.
- [Agent Skill (`babojubus`)](skills/babojubus/SKILL.md) — self-contained operational skill guide for local coding agents that prepare, dispatch, and inspect tasks.
- [Setup Agent Skill (`setup-babojubus`)](skills/setup-babojubus/SKILL.md) — self-contained skill guide for installation, configuration, diagnostics, services, upgrades, migration, and removal.
- [Configuration and reference](docs/reference.md) — config precedence, platform paths, local bearer mode, Dot Mail SMTP setup, background services, CLI & MCP reference, and troubleshooting.
- [Architecture and security](docs/architecture.md) — queue/lease design, data boundaries, OAuth & webhook security controls, repository layout, and running tests.

## License

[MIT](LICENSE)
