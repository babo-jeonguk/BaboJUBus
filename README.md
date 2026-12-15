# BaboJUBus

A read-only MCP task bridge and doorbell between local coding agents and ChatGPT Dot.

Pack selected Git files, diffs, and review documents from a local repository, wake ChatGPT Dot over Dot Mail or MCP Events, and collect structured findings without giving the remote worker direct access to your workspace.

## Requirements

- **Local host:** Python 3.11 or later and Git.
- **ChatGPT Dot connection:** A public HTTPS endpoint (TLS reverse proxy or supported Secure MCP Tunnel) and an OAuth 2.1 provider supporting authorization code + PKCE with RS256 access tokens.
- **Current scope:** Read-only `reviewer` and `design-checker` roles targeting `gpt-6.3-astra` (`medium` or `high` effort).

## Install

Clone the repository and install BaboJUBus into a virtual environment:

```sh
git clone https://github.com/babo-jeonguk/BaboJUBus.git
cd BaboJUBus
python3 -m venv .venv
.venv/bin/pip install -e .
(umask 077 && mkdir -p .babojubus && cp config.example.json .babojubus/config.json)
```

If you want your local coding agent to submit tasks through MCP instead of the CLI, register the dispatcher as a stdio MCP server (use absolute paths so it works from any repository). Both MCP servers include built-in MCP `instructions` and tool schemas for connected agents:

```json
{
  "mcpServers": {
    "dot-bridge-dispatcher": {
      "command": "/path/to/BaboJUBus/.venv/bin/babojubus",
      "args": ["--config", "/path/to/BaboJUBus/.babojubus/config.json", "dispatcher"]
    }
  }
}
```

To teach local coding agents in other repositories the full `prepare` → dispatch → status workflow, install the bundled [Agent Skill](skills/babojubus/SKILL.md):

```sh
npx skills add babo-jeonguk/BaboJUBus
```

Or copy/symlink `skills/babojubus/` into your coding agent's skills directory.

## Connect ChatGPT Dot

### 1. Configure OAuth and start the worker

ChatGPT custom MCP servers use OAuth 2.1 ([Connecting custom MCP servers in ChatGPT](https://help.openai.com/en/articles/12584461-connecting-custom-mcp-servers-in-chatgpt) · [OpenAI plugin auth](https://developers.openai.com/plugins/build/auth)). Update `.babojubus/config.json` with your OAuth provider details and your ChatGPT account's stable `sub` claim:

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

Start the worker in OAuth mode. It listens locally on `http://127.0.0.1:8731` (change with `--port`):

```sh
.venv/bin/babojubus --config .babojubus/config.json worker --oauth
```

Forward `/mcp` and `/.well-known/oauth-protected-resource/mcp` on your public HTTPS reverse proxy or tunnel to `http://127.0.0.1:8731`, then install the custom MCP plugin in ChatGPT with OAuth selected.

### 2. Add Dot custom instructions

Copy the prompt in [Dot Instructions](dot-instructions.md) into your Dot's custom instructions. Existing plugin permissions are shared with Dot and may still prompt for confirmation during a run ([Dot privacy, security, and safety FAQs](https://help.openai.com/en/articles/20001529-dots-privacy-security-and-safety-faqs)).

### 3. Configure notifications

**Dot Mail (SMTP) is recommended when available.** Availability depends on your ChatGPT plan. Pro and Business are examples with Dot Mail access. Accounts without Dot Mail yet, such as Plus, can use MCP Events. [Set up and use your Dot's email](https://help.openai.com/en/articles/20001732-set-up-and-use-your-dots-email)

Add the following settings to your existing configuration, keeping your OAuth settings and the worker's `oauth_subject`.

```json
{
  "smtp": {
    "host": "smtp.example.com",
    "password_env_by_sender": {"owner@example.com": "BABOJUBUS_SMTP_PASSWORD"}
  },
  "workers": {
    "personal-dot": {
      "dot_email": "your-dot@dotmail.com",
      "owner_email": "owner@example.com"
    }
  }
}
```

Use the ChatGPT account owner's address as the SMTP sender and provide `BABOJUBUS_SMTP_PASSWORD` in your shell environment (for CLI runs) or in the MCP server's `env` block (for `dot-bridge-dispatcher`). SMTP defaults to implicit TLS on port 465. [SMTP settings](docs/reference.md#dot-mail-smtp-recommended)

**MCP Events (`bridge.work_available`) is the fallback for workers without Dot Mail configured.** Refresh the `dot-bridge` plugin in ChatGPT and ask Dot to subscribe to `bridge.work_available`. Ask Dot to unsubscribe when you want to stop receiving events. [OpenAI MCP Events](https://developers.openai.com/plugins/build/mcp-events)

With either notification channel, Dot reads tasks through the OAuth-authenticated `/mcp` endpoint.

## Quick test

### 1. Check the MCP connection without notifications

In Bash, set the worktree, request file, and refs to the inputs authorized for this review. `prepare` reads exact committed regular files and includes the pinned commit SHAs in `.dot-bridge/diff.patch`. The UTF-8 request becomes the task instruction after trimming.

```bash
set -e -o pipefail
repo="/path/to/your-repo"
request="/path/to/review-request.md"
config=".babojubus/config.json"
worker="personal-dot"
base="$(git --no-replace-objects -C "$repo" rev-parse --verify 'HEAD~1^{commit}')"
head="$(git --no-replace-objects -C "$repo" rev-parse --verify 'HEAD^{commit}')"
batch_id="test-none-1"

.venv/bin/babojubus prepare --repo "$repo" --project your-project \
  --role reviewer --effort high --instruction-file "$request" \
  --base "$base" --head "$head" --include "path/to/changed-file.py" |
  .venv/bin/babojubus --config "$config" dispatch "$batch_id" --worker "$worker" --channel none
```

Ask Dot directly to claim and process that batch over MCP, then check for `queued → claimed → completed` (or `blocked`).

```bash
.venv/bin/babojubus --config "$config" status "$batch_id"
```

### 2. Test automatic notification delivery

Once the manual check works, use a fresh batch ID with `auto`. It uses Dot Mail via SMTP when configured for the worker and MCP Events otherwise.

```bash
batch_id="test-auto-1"
.venv/bin/babojubus prepare --repo "$repo" --project your-project \
  --role reviewer --effort high --instruction-file "$request" \
  --base "$base" --head "$head" --include "path/to/changed-file.py" |
  .venv/bin/babojubus --config "$config" dispatch "$batch_id" --worker "$worker" --channel auto

.venv/bin/babojubus --config "$config" status "$batch_id" --wait 120
```

In `status`, check the notification attempts for `smtp` or `mcp-events`. An `accepted` attempt means the transport acknowledged the notice. Check the task state separately for completion. Use a new `batch_id` for each new test and reuse an ID only for a genuine retry with the original task payloads, worker, and channel. See the [private multi-task workflow](docs/reference.md#dispatch) for keeping generated payloads available during a retry.

## Run in the background

Both `babojubus worker` and your HTTPS reverse proxy or tunnel must stay running whenever Dot claims tasks or submits results. Once the quick test succeeds, run both as background services that start automatically on boot (for example, `systemd --user` services with `loginctl enable-linger` on Linux, a `launchd` user agent on macOS, or Task Scheduler on Windows).

See [Running in the background](docs/reference.md#running-in-the-background) for a complete `systemd --user` service template, secret handling, and log commands.

## Everyday use

- **From another repository with an AI coding agent:** Ask your agent to send a code review or design check through BaboJUBus (the installed `babojubus` skill guides `prepare`, dispatch, and status polling, and uses your local `dot-bridge-dispatcher` MCP configuration when registered).
- **Code reviews:** Run `babojubus prepare --role reviewer` with `--base`, `--head`, and `--include` for each file to inspect.
- **Design checks:** Run `babojubus prepare --role design-checker`, pass `--base HEAD --head HEAD` if no code has been committed yet, and attach uncommitted docs with `--artifact "design.md=/path/to/design.md"`.
- **Batching and follow-ups:** Pass `--task` up to 6 times per batch (or call `bridge_batch_send` over MCP). Use `bridge_add_instruction` to send follow-up guidance mid-review, or `bridge_reassign_task` to move a task to another worker.

All CLI flags, MCP tools, notification channels, background service templates, and troubleshooting steps are in [Configuration and reference](docs/reference.md).

## Update and remove

- **Update:** Pull the latest commit, reinstall with `.venv/bin/pip install -e .`, and restart your `babojubus worker` background service. Refresh the BaboJUBus connection in ChatGPT if tools or events changed.
- **Remove:** Ask Dot to unsubscribe from `bridge.work_available` (if used) and remove the custom MCP plugin in ChatGPT, stop and disable your worker and tunnel services, remove `dot-bridge-dispatcher` from your local MCP config and any installed skill, then delete the checkout (including `.babojubus/`).

## Known limits

- **Read-only roles only.** Workers can only inspect the selected Git snapshots, diff, and attached UTF-8 files (up to 512 KiB per task, 16,000 instruction characters, 6 tasks per batch, 6 active leases per worker).
- **Self-reported model metadata.** Completed results must include `model`, `effort`, and a `run_reference`, but those values are reported by the worker—verify actual execution in Dot or the connected runtime's logs.
- **Dot runtime constraints.** Whether a personal Dot can enforce per-subagent model and reasoning effort settings, and whether Dot Mail can route directly to a specific subagent, is not confirmed in public OpenAI documentation ([Getting started with your Dot](https://help.openai.com/en/articles/20001530-getting-started-with-your-dot) · [Choosing a model in ChatGPT](https://help.openai.com/en/articles/20001354-choosing-a-model-in-chatgpt)).

## Documentation

- [Dot Instructions](dot-instructions.md) — custom instructions to save in ChatGPT Dot.
- [Agent Skill](skills/babojubus/SKILL.md) — skill guide for local coding agents that prepare and dispatch tasks.
- [Configuration and reference](docs/reference.md) — `config.json` options, local bearer mode, Dot Mail SMTP setup, background services, CLI & MCP reference, and troubleshooting.
- [Architecture and security](docs/architecture.md) — queue/lease design, data boundaries, OAuth & webhook security controls, repository layout, and running tests.

## License

[MIT](LICENSE)
