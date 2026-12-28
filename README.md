# BaboJUBus

BaboJUBus lets you delegate tasks to ChatGPT Dot, track progress, and retrieve results from your terminal or a local coding agent.

You define the task and choose which files from your Git repository to share. For example, you can ask Dot to explain how a feature works, review a code change, or evaluate a design.

Choose where the queue will run.

- **One machine** — [install the CLI](#install), [connect Dot](#connect-chatgpt-dot) and [send a test](#quick-test).
- **Existing Hub** — [install the CLI](#install) and [join as a Dispatcher](skills/setup-babojubus/references/remote.md).
- **New Hub** — [install the CLI](#install) and [deploy the service](skills/setup-babojubus-hub/references/deploy.md).

On a managed (unattended) Hub or Dispatcher host, install only an independently approved, verified release as described in [release approval and offline install](skills/setup-babojubus-hub/references/releases.md). The local tool and checkout installs below are for a single machine and development use; they are not sufficient for an unattended host, and managed hosts have no in-place upgrade.

## Requirements

The standalone walkthrough requires the following tools and services.

- Python 3.11+, Git and a Bash shell on Linux, macOS or WSL. Use the same environment throughout. The private workspace and manifest commands require POSIX permissions.
- A ChatGPT Dot with access to a [custom MCP server](https://help.openai.com/en/articles/12584461-connecting-custom-mcp-servers-in-chatgpt).
- A public HTTPS reverse proxy or tunnel and an OAuth 2.1 provider supporting authorization code with PKCE and RS256 access tokens.

## Install

### Option A: Install without cloning

Choose one installer. For a pinned local installation append `@<commit-or-tag>` to the Git URL.

```bash
uv tool install git+https://github.com/babo-jeonguk/BaboJUBus.git
```

Or run `pipx install git+https://github.com/babo-jeonguk/BaboJUBus.git`. Ensure your tool directory is on `PATH`.

```bash
cli="$(command -v babojubus)"
```

### Option B: Install from a local checkout (development only)

```bash
git clone https://github.com/babo-jeonguk/BaboJUBus.git
cd BaboJUBus
python3 -m venv .venv
.venv/bin/pip install -e .
cli="$PWD/.venv/bin/babojubus"
```

### Pin your CLI and config paths

Keep this terminal open for the test. Use a dedicated private directory. These examples set an explicit path on all platforms. See [platform defaults](docs/reference.md#configuration-configjson) for other locations.

```bash
config="$HOME/.config/babojubus/config.json"
printf '%s\n' "$cli" "$config"
"$cli" models
```

Check that both paths are absolute and the CLI lists available requests.

## Connect ChatGPT Dot

### 1. Configure OAuth

Set your provider's issuer, signing key URL, public MCP URL and the stable `sub` from the access token issued for your account. The token audience must match the public URL and its scope must include `bridge:worker`.

For a new installation, run this block and edit the placeholders in `"$config"`. If the file exists, edit it in place.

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

```bash
"$cli" --config "$config" doctor --json
```

Look for `"ok": true` and `personal-dot` in `oauth_workers`. This checks local settings. The quick test checks the live connection.

### 2. Start the worker and connect Dot

In a second terminal, set `cli` and `config` to the two absolute paths printed above. Leave this command running.

```bash
"$cli" --config "$config" worker --oauth
```

1. Forward `/mcp` and `/.well-known/oauth-protected-resource/mcp` through HTTPS to `http://127.0.0.1:8731` on the worker host. For a separate proxy host, follow the [network settings](docs/reference.md#dispatcher-and-worker).
2. Add your public `resource_url` as a custom MCP server in ChatGPT, select OAuth and sign in. Give Dot access to the connection.
3. Copy the prompt in [Dot Instructions](dot-instructions.md) into your Dot's custom instructions.

## Quick test

### 1. Prepare and submit a test batch

Back in the first terminal, choose a Git worktree with a committed, nonsensitive `README.md`. Create a UTF-8 request file outside the repository, for example with the text “Summarize this README in one sentence.” Replace both paths below. Use a fresh batch ID for each new test.

```bash
batch_id="test-none-1"
channel="none"
repo="/path/to/your-repo"
request="/path/to/task-request.md"

"$cli" --config "$config" prepare --repo "$repo" --project quick-test \
  --profile reviewer --instruction-file "$request" \
  --at HEAD --include README.md --output-workspace
```

Paste the printed `work` directory at the prompt, without JSON quotes. This records the destination and files locally.

```bash
read -r -p "work directory: " work &&
"$cli" --config "$config" manifest --work "$work" --cli "$cli" \
  --batch-id "$batch_id" --worker personal-dot --channel "$channel" \
  --task "$work/task-1.json"
```

Inspect `"$work/task-1.json"` and `"$work/manifest.json"`. Check the request, files, destination and model settings for accuracy and secrets. **Submitting shares the task with Dot even with `none`.** If ready, paste the printed `sha256` value below.

```bash
read -r -p "Approved manifest SHA-256: " manifest_sha256 &&
"$cli" --config "$config" submit "$batch_id" --worker personal-dot \
  --channel "$channel" --cli "$cli" --work "$work" \
  --approved-sha256 "$manifest_sha256"
```

### 2. Check the MCP connection manually

With `channel="none"`, expect the batch ID and a `disabled` notification. Ask Dot directly, “Claim batch test-none-1 over MCP, process it and submit your result.” Use your actual ID. Then check the result.

```bash
"$cli" --config "$config" status "$batch_id" --wait 120
```

Read `tasks` and each `result.body`. A summary confirms the round trip. `completed` means Dot reports matching execution evidence. `unverified` includes an answer with incomplete or mismatched evidence. `blocked` explains why Dot could not answer.

If still `queued` or `claimed`, check [troubleshooting](docs/reference.md#troubleshooting) and run status again. If submission was interrupted, keep the workspace and follow [retry instructions](docs/reference.md#retries).

### 3. Test automatic notification delivery

Choose one way to alert Dot.

- **MCP Events** — Refresh the connection in ChatGPT and ask Dot to subscribe to `bridge.work_available`.
- **Dot Mail** — If [Dot Mail](https://help.openai.com/en/articles/20001732-set-up-and-use-your-dots-email) is available, add the [SMTP settings](docs/reference.md#dot-mail-smtp-recommended) and supply credentials to the submitting process only.

Repeat [step 1](#1-prepare-and-submit-a-test-batch) with `batch_id="test-auto-1"` and `channel="auto"`. After `submit`, let the notification trigger Dot without a manual request. Run the `status` command from step 2 with the new batch ID.

Check the `smtp` or `mcp-events` attempt for `accepted` (transport delivery), then read `result.body` to confirm Dot processed the batch.

## Everyday use

Reuse the quick test with a new request, batch ID and file selection.

| Goal | What to change in `prepare` |
| --- | --- |
| Review changes | Replace `--at HEAD` with `--base main --head HEAD`. Repeat `--include` for each committed file. |
| Review a draft | Keep `--at HEAD` and a committed include. Add `--artifact "draft.md=/path/to/draft.md"`. |
| Choose a model | Replace `--profile reviewer` with `--model ID --effort LEVEL` from `"$cli" models`. |
| Send several requests | Use the [ordered batch example](docs/reference.md#prepare). |

Check the entire payload, including deleted diff lines and attachments, before sharing it. See [task access](docs/reference.md#task-access) for when Dot may check pinned files on GitHub.

## Connect a local coding agent (optional)

### Register the MCP dispatcher

For MCP access, add this stdio server to your agent's settings. Replace both paths with the ones printed during installation and reconnect.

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

### Install the Agent Skills

Install the workflows you want. You can also copy each [skill directory](skills/) into your agent's skills folder.

```sh
npx skills add babo-jeonguk/BaboJUBus --skill babojubus
npx skills add babo-jeonguk/BaboJUBus --skill setup-babojubus
npx skills add babo-jeonguk/BaboJUBus --skill setup-babojubus-hub
npx skills add babo-jeonguk/BaboJUBus --skill ask-babo
```

Ask your agent to “Use babojubus to have Dot review the changes to src/app.py from main to HEAD and report the findings.” Use `ask-babo` for read-only help.

## Run in the background

Keep the worker and HTTPS proxy or tunnel running while Dot works. Once the test succeeds, [set up background services](docs/reference.md#running-in-the-background) for both.

## Profiles (`profiles.json`)

`reviewer`, `design-checker` and `analyst` are built-in model and effort presets. Put the objective in the request file. Run `"$cli" --config "$config" profiles list` to see each effective model, effort and source. A node's `profiles.json` overrides the [Hub shared catalog](docs/reference.md#profiles-profilesjson), which overrides built-ins. Use the same config for `prepare`. Explicit model requests skip both catalogs.

## Update and remove

- **Managed (unattended) hosts** — do not upgrade in place and do not use `uv`, `pipx`, `git+` or a checkout as the update path. Follow [release approval and offline install](skills/setup-babojubus-hub/references/releases.md) to verify, install and switch to an independently approved release. Keep the previous release usable if a candidate is refused.
- **Local or development installs** — update with `uv tool upgrade babojubus` or `pipx upgrade babojubus`. Reinstall pinned versions at the new Git ref. For a checkout, run `git pull --ff-only` and `.venv/bin/pip install -e .`. Update the worker, agent connections, skills and Dot instructions together. Repeat the manual test.
- **Remove** by unsubscribing Dot, disconnecting both MCP servers, stopping services and removing installed skills. Back up private data before deleting a checkout. See [removal](docs/reference.md#removal).

## Known limits

- A batch holds up to six tasks. Snapshots above 512 KiB use indexed reads automatically. See [task size limits](docs/reference.md#prepare) before sending large files.
- Repository access is read-only by policy. The bridge cannot restrict Dot's independent access or scan your files for secrets.
- Model availability depends on Dot. Check runtime records for independent confirmation of execution.

## Documentation

- [Configuration and reference](docs/reference.md) — options, tools, recovery and upgrades.
- [Backup, restore and migration](docs/reference.md#backup-restore-and-standalone-migration) — offline Hub recovery and standalone queue migration.
- [Architecture and security](docs/architecture.md) — who can see what and when.
- [Development](docs/development.md) — contributor setup and checks.

## License

[MIT](LICENSE)
