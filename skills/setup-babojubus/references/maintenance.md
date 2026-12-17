# Background Services, Upgrades, Migration, and Removal

Service templates, upgrade/migration procedures, and state-first removal steps bundled with [SKILL.md](../SKILL.md).

## 1. Background services (worker + HTTPS proxy/tunnel)

Both `babojubus worker` and your HTTPS reverse proxy or tunnel must stay running whenever Dot claims tasks or submits results. Always use literal absolute paths for launchers and `--config`, keep permissions and logs user-private, and avoid restarting services mid-run when active leases are in progress (or expect lease recovery after restart).

### Linux (`systemd --user`)

Create `~/.config/systemd/user/babojubus-worker.service` (no `WorkingDirectory` needed when both paths are absolute; quote paths containing spaces per systemd rules):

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

- Never put SMTP credentials on the worker service (they belong only on `dispatch` / `dispatcher`). For local bearer mode without `--oauth`, load tokens via a mode-`0600` `EnvironmentFile`.
- Configure a companion user unit (for example `babojubus-tunnel.service` with `After=babojubus-worker.service`) for your HTTPS reverse proxy or tunnel forwarding to `http://127.0.0.1:8731`.
- Enable and inspect logs:

```sh
systemctl --user daemon-reload
systemctl --user enable --now babojubus-worker.service
loginctl enable-linger "$USER"
journalctl --user -u babojubus-worker.service -f
```

### macOS (`launchd`)

Register both `babojubus --config /absolute/private/path/to/config.json worker --oauth` and the HTTPS proxy/tunnel client as user agents in `~/Library/LaunchAgents/` with `RunAtLoad`, `KeepAlive`, `Umask` `0077`, and user-private log paths.

### Windows (Task Scheduler)

Register both the absolute `.exe` launcher with `--config` and the HTTPS proxy/tunnel client in Task Scheduler ("At log on" or "At startup") under the current user account with user-private config/log directory ACLs.

## 2. Upgrades and rollout order

Existing users do not need to recreate `config.json` or SQLite databases for routine upgrades.

1. **Upgrade binaries by lane:**
   - **Option A (`uv tool` / `pipx`):** Run `uv tool upgrade babojubus` or `pipx upgrade babojubus` (for pinned Git refs, reinstall the reviewed `@<commit-or-tag>` with `uv tool install --reinstall ...` or `pipx install --force ...` and verify the installed revision even when the package version string is unchanged).
   - **Option B (source checkout):** Check that the working tree is clean (`git status --short`), run `git fetch --tags origin`, check out the reviewed target `<commit-or-tag>` (`git checkout --detach <commit-or-tag>`, or `git pull --ff-only` only when on an explicitly tracked branch), verify `git rev-parse HEAD` matches the reviewed SHA, and abort before reinstalling editable in the dedicated venv if checkout fails.
2. **Rollout order:**
   1. Upgrade readers first: CLI, stdio `dot-bridge-dispatcher` (reconnect sessions), and the installed operational `babojubus` Agent Skill.
   2. Restart `babojubus worker` after active leases are settled, refresh the custom MCP plugin in ChatGPT, and update Dot custom instructions and separate automation handoffs only with explicit user approval. Use a nonsensitive snapshot-only smoke test; test separately approved pinned GitHub access only with separate approval.
3. **Compatibility:** SQLite, configuration, wire format, and previous results require no backfill or migration. Preserve existing `blocked` rows (including legacy `blocked` results with full findings) and preserve original channels for any unresolved batches. Existing queued or claimed tasks do not gain retroactive external-access approval; when versions are mixed or rollout state is uncertain, keep to supplied snapshots.

## 3. Migrating a checkout-local config/DB (only when needed)

Bare commands use the platform per-user default instead of `./.babojubus/config.json`. Choose one option only when migrating an older checkout-local setup:

- **Option 1 (pin in place):** Keep existing files where they are and pin literal absolute `--config` (or `BABOJUBUS_CONFIG`) in scripts, `dot-bridge-dispatcher` MCP config, and service units.
- **Option 2 (relocate safely):**
  1. Inspect `config.json`, resolved `database` path, and worker IDs first (never reassign an existing worker ID to a different principal).
  2. Stop **all** writers (`babojubus worker`, `dot-bridge-dispatcher`, active CLI `dispatch`/`status` runs).
  3. Back up `config.json`, the SQLite database file, and any existing `-wal` and `-shm` sidecar files together into a private directory (`0700`) outside the checkout and verify the backup.
  4. Move them together to the new private user directory (`0700`/`0600` or Windows user-only ACL) or keep an explicit absolute `database` path, update all pinned `--config` references, and verify before deleting backups.

## 4. Clean removal (protect state first)

1. **Inspect state first:** Locate the active `config.json`, its resolved `database` path (and any `-wal`/`-shm` sidecars), and check any source checkout for uncommitted work or checkout-local `.babojubus/` state.
2. **Stop all writers:** If using MCP Events, ask Dot to unsubscribe from `bridge.work_available`, remove the custom MCP plugin in ChatGPT, stop and disable both `babojubus worker` and the HTTPS proxy/tunnel services, and confirm no CLI or `dispatcher` processes are running.
3. **Back up private state outside any checkout:** Copy `config.json`, the SQLite DB, and any existing `-wal`/`-shm` sidecars into a private directory (`0700`) outside any source checkout, and verify the backup before deleting anything.
4. **Uninstall tooling (preserve checkouts by default):** Remove `dot-bridge-dispatcher` from local MCP client configs, remove optional Agent Skills if desired, and uninstall only the installed tool (`uv tool uninstall babojubus` / `pipx uninstall babojubus`) or remove only the dedicated `.venv` for a source checkout while preserving the checkout itself.
5. **Explicit deletion approval:** Delete private config/DB files, backups, or a source checkout directory **only** after explicit user approval confirming no needed work or state remains.
