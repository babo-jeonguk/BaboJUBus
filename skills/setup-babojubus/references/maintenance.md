# Background Services, Upgrades, Backup, and Removal

## 1. Background services (worker + HTTPS proxy/tunnel)

Keep the Worker and HTTPS proxy running while Dot works. Use absolute paths and private logs. Drain claims before restarting.

### Linux (`systemd --user`)

Create `$HOME/.config/systemd/user/babojubus-worker.service`. Quote paths that contain spaces.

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

- For local bearer mode load tokens via a mode-`0600` `EnvironmentFile`.
- Add a companion user unit for the HTTPS proxy or tunnel, for example `babojubus-tunnel.service` with `After=babojubus-worker.service`. Set its routes and `Host` as in [Connection](connection.md#https-reverse-proxy-or-tunnel). If it runs on another host, add `--host` to the Worker command.
- Enable and inspect logs:

```sh
systemctl --user daemon-reload
systemctl --user enable --now babojubus-worker.service
loginctl enable-linger "$USER"
journalctl --user -u babojubus-worker.service -f
```

### macOS (`launchd`)

Register both `babojubus --config /absolute/private/path/to/config.json worker --oauth` and the HTTPS proxy/tunnel client as user agents in `$HOME/Library/LaunchAgents/` with `RunAtLoad`, `KeepAlive`, `Umask` `0077`, and user-private log paths.

### Windows (Task Scheduler)

Register both the absolute `.exe` launcher with `--config` and the HTTPS proxy/tunnel client in Task Scheduler ("At log on" or "At startup") under the current user account with user-private config/log directory ACLs.

## 2. Upgrades and rollout order

Before replacing an installation, pause submissions, account for active work and [back up](maintenance.md#3-back-up). A newer release can upgrade the queue's format when it first opens it, and earlier releases then refuse it. Stop every Dispatcher, Worker and CLI process before that.

- For a pinned tool install, repeat the [installation](installation.md) with the new reviewed ref and `uv tool install --reinstall` or `pipx install --force`.
- For a clean checkout, fetch the target, detach at the reviewed SHA, verify HEAD and reinstall in its existing environment.
- Update the CLI, worker, dispatcher sessions, installed skills and authorized Dot instructions together. Reconnect clients and renew subscriptions.
- Run an authorized [snapshot round trip](verification.md) before enabling notifications.

If the database format is unsupported, finish its work on the original release, back up, then start with a separate fresh database and new batch IDs.

## 3. Back up

Stop **all** writers: the Worker, every Dispatcher and running CLI commands. Copy `config.json`, the SQLite database file, and any existing `-wal` and `-shm` sidecar files together into a private directory (`0700`) outside the checkout and verify the backup.

## 4. Clean removal (protect state first)

1. Identify checkout changes and private state. Unsubscribe from events if used, disconnect the plugin and dispatcher, then stop and disable the worker and proxy.
2. [Back up](maintenance.md#3-back-up) and verify before uninstalling.
3. Remove the requested integrations. Use `uv tool uninstall babojubus` or `pipx uninstall babojubus` for tool installs. For source installs remove only the dedicated environment, preserving the checkout itself.
4. Delete private state, backups or the checkout only with explicit approval for those paths.
