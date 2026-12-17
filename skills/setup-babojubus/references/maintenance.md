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
- Configure a companion user unit (for example `babojubus-tunnel.service` with `After=babojubus-worker.service`) for your HTTPS reverse proxy or tunnel. The unit above binds the default loopback backend; a same-host proxy can forward to `http://127.0.0.1:8731`. For a separate host, choose an appropriate `--host`/`--port` bind, terminate TLS at the proxy, and restrict access to the worker port; see [Connection](connection.md).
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

This release is a breaking v2 cutover. Application task wire (`task_version: 2`), manifests (`version: 2`), profiles (`version: 2`), and SQLite storage sentinel (`user_version = 2`) are separate from MCP transport version and require a fresh database path.

1. **Upgrade binaries by lane:**
   - **Option A (`uv tool` / `pipx`):** Run `uv tool upgrade babojubus` or `pipx upgrade babojubus` (for pinned Git refs, reinstall the reviewed `@<commit-or-tag>` with `uv tool install --reinstall ...` or `pipx install --force ...` and verify the installed revision even when the package version string is unchanged).
   - **Option B (source checkout):** Check that the working tree is clean (`git status --short`), run `git fetch --tags origin`, check out the reviewed target `<commit-or-tag>` (`git checkout --detach <commit-or-tag>`, or `git pull --ff-only` only when on an explicitly tracked branch), verify `git rev-parse HEAD` matches the reviewed SHA, and abort before reinstalling editable in the dedicated venv if checkout fails.
2. **Rollout order (clean breaking cutover):**
   1. **Drain v1 before upgrading the queue:** stop v1 admissions; finish queued and claimed work; reconcile submissions, retries, and deliveries. Postpone old work unless an operator explicitly decides otherwise; never auto-requeue old work.
   2. **Archive v1:** stop old services and keep a consistent private archive of the original `config.json`, SQLite DB, and any `-wal`/`-shm` sidecars for isolated v1 history/recovery. Preserve legacy `blocked` rows (including legacy `blocked` results with full findings) only in that isolated archive. Keep the original config/DB for v1 recovery, never as a v2 rollback target.
   3. **Start v2 on fresh storage:** use a fresh `database` path and fresh batch IDs. Do not copy tasks, lease tokens, attempts, hashes, or subscriptions; re-establish subscriptions. Distinct service bindings and isolation are required because a v1 binary can ignore the v2 sentinel; never open a v2 database in v1.
   4. **Upgrade consumers together:** update CLI, stdio `dot-bridge-dispatcher` (reconnect sessions), installed operational Agent Skills, worker MCP plugin, and saved Dot custom instructions and separate automation handoffs together under explicit owner authorization for any live change. Re-discover schemas and verify one nonsensitive snapshot-only smoke test round trip before enabling notices. Test read-only pinned GitHub access only with non-sensitive material when available.
3. **Compatibility:** Existing queued or claimed v1 tasks keep their original scope in the isolated archive; when versions are mixed or rollout state is uncertain, keep to supplied snapshots. New work must use fresh v2 preparation, screening, approval, manifest, and batch IDs. Never rewrite, strip, downgrade, or substitute an old approved payload; legacy raw tasks fail with `Legacy task format; prepare and approve a new v2 task.`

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
