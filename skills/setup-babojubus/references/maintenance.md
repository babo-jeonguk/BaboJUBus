# Background Services, Upgrades, Migration, and Removal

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

Before replacing a running installation, pause submissions, account for active work and verify a private backup as in section 3.

- For a pinned tool install, repeat the [installation](installation.md) with the new reviewed ref and `uv tool install --reinstall` or `pipx install --force`.
- For a clean development checkout, fetch the target, detach at the reviewed SHA, verify HEAD and reinstall in its existing environment.

### Rollout order for v1 → v2

1. Drain queued and claimed work and reconcile outstanding receipts before replacing binaries. Stop all writers. Archive the v1 config, database and sidecars together. Keep legacy `blocked` findings in that archive.
2. Use a fresh v2 database path and fresh batch IDs. Keep v1 processes isolated. Prepare and approve new tasks separately. Leave old tasks and subscriptions in the archive.
3. For custom profiles retain model and effort, move role guidance into instructions and set the catalog version to 2. Verify with a local preparation.
4. Update the CLI, worker, dispatcher sessions, installed skills and authorized Dot instructions together. Reconnect clients and renew subscriptions. When versions are mixed or rollout is uncertain, keep to supplied snapshots.
5. Run an authorized [snapshot round trip](verification.md) before enabling notifications.

## 3. Migrating a checkout-local config/DB (only when needed)

Bare commands use the platform per-user default instead of `./.babojubus/config.json`. Choose one option only when migrating an older checkout-local setup:

- **Option 1 (pin in place):** Keep existing files where they are and pin literal absolute `--config` (or `BABOJUBUS_CONFIG`) in scripts, `dot-bridge-dispatcher` MCP config, and service units.
- **Option 2 (relocate safely):**
  1. Inspect `config.json`, resolved `database` path, and worker IDs first (never reassign an existing worker ID to a different principal).
  2. Stop **all** writers (`babojubus worker`, `dot-bridge-dispatcher`, active CLI `dispatch`/`status` runs).
  3. Back up `config.json`, the SQLite database file, and any existing `-wal` and `-shm` sidecar files together into a private directory (`0700`) outside the checkout and verify the backup.
  4. Move them together to the new private user directory (`0700`/`0600` or Windows user-only ACL) or keep an explicit absolute `database` path, update all pinned `--config` references, and verify before deleting backups.

## 4. Clean removal (protect state first)

1. Identify checkout changes and private state. Unsubscribe from events if used, disconnect the plugin and dispatcher, then stop and disable the worker and proxy.
2. Verify the backup in section 3 before uninstalling.
3. Remove the requested integrations. Use `uv tool uninstall babojubus` or `pipx uninstall babojubus` for tool installs. For source installs remove only the dedicated environment, preserving the checkout itself.
4. Delete private state, backups or the checkout only with explicit approval for those paths.
