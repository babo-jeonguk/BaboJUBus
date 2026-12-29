# Encrypted backups

A daily timer on the [hardened host](hardened-host.md) stops the Hub briefly, writes an `age`-encrypted backup and starts it again. Nodes back up their settings the same way. A separate mirror machine fetches the encrypted files and cannot read them.

Install `age` on every machine. Commands run as root. Set `$kit` as for the hardened host and replace every `<placeholder>`. On a host with [signed releases](signed-releases.md), skip the copies into `/usr/local/libexec/bb`. Its links provide them.

## Keys

On an offline machine, generate one key for the Hub and another for the nodes:

```sh
umask 077
age-keygen -o /secure/offline/hub-identity.txt
age-keygen -o /secure/offline/dispatcher-identity.txt
```

Copy only the public `age1...` keys to the hosts. Keep the private keys offline and apart from each other. Restoring a Hub also needs its storage key (`hub.key_file`), so keep a separate offline copy of it.

A backup does not contain the Hub storage key, TLS keys, SMTP secrets, node credentials, tunnel keys or release approvals.

## Hub

Create `/etc/bb/backup` and save the policy there as `hub.json`, owned by `root:bb-hub` with mode `0640`:

```json
{
  "role": "hub",
  "hub_recipient": "<hub-age-recipient>",
  "dispatcher_recipient": "<dispatcher-age-recipient>",
  "config_file": "/etc/bb/hub/config.json",
  "expected_hub_id": "<hub-id>",
  "expected_origin": "<hub-origin>"
}
```

Add `"shared_profiles_file"` with its absolute path when the Hub config sets it.

Render [export.sshd.conf](../assets/hardened-host/export.sshd.conf) for a dedicated `sshd` service that lets the mirror fetch files. Give it its own port, `UsePAM no` and `AllowUsers bb-fetch-hub`. Enable and start it after the installation below. `fetch-hub.pub` is the mirror's public key for the Hub.

```sh
install -d -m 0755 /usr/local/libexec/bb /etc/ssh/bb-authorized /etc/bb/backup
install -m 0755 "$kit/assets/hardened-host/archive.py" /usr/local/libexec/bb/archive.py
install -m 0755 "$kit/assets/hardened-host/window" /usr/local/libexec/bb/window
groupadd --system bb-read-hub
useradd --system --no-create-home --shell /usr/sbin/nologin bb-fetch-hub
usermod -p '*' bb-fetch-hub
usermod -a -G bb-read-hub bb-fetch-hub
install -m 0644 /secure/keys/fetch-hub.pub /etc/ssh/bb-authorized/bb-fetch-hub
install -m 0644 <rendered-export-sshd-hub> /etc/ssh/bb-export-hub.conf
install -m 0644 "$kit/assets/hardened-host/hub-window.service" /etc/systemd/system/bb-hub-window.service
install -m 0644 "$kit/assets/hardened-host/hub-window.timer" /etc/systemd/system/bb-hub-window.timer
install -m 0644 "$kit/assets/hardened-host/capture@.service" /etc/systemd/system/bb-capture@.service
install -d -m 0755 /etc/systemd/system/bb-capture@hub-preflight.service.d
install -m 0644 "$kit/assets/hardened-host/capture@hub-preflight.conf" /etc/systemd/system/bb-capture@hub-preflight.service.d/override.conf
install -d -m 0755 /srv/bb-export/hub
install -d -m 0700 -o bb-hub -g bb-hub /srv/bb-stage/hub
install -d -m 2750 -o bb-hub -g bb-read-hub /srv/bb-export/hub/published /srv/bb-export/hub/published/objects
```

Enable the backup and run it once:

```sh
install -m 0600 /dev/null /etc/bb/backup/window-enabled
systemctl daemon-reload
systemctl enable --now bb-hub-window.timer
systemctl start bb-hub-window.service
```

Read the result with `systemctl show -p ExecMainStatus bb-hub-window.service`:

| Exit | Meaning |
| --- | --- |
| 0 | The backup is published and the Hub is ready. |
| 2 | The backup window's own files or permissions are wrong. |
| 3 | Skipped without stopping the Hub. Work or a notice is in progress, the Hub was not running, or the check in `bb-capture@hub-preflight.service` failed. |
| 4 | The backup failed. Check that the Hub is ready. |
| 6 | The Hub may not be ready. Repair the cause, run `/usr/local/libexec/bb/window resume-if-owned` and check the Hub. |

The last published backup stays available after every failure.

## Node settings

Create `/etc/bb/backup` and save the policy there as `dispatcher.json`, owned by `root:<dispatcher-group>` with mode `0640`. Leave out `profiles_file` and `ca_file` when unused:

```json
{
  "role": "dispatcher",
  "hub_recipient": "<hub-age-recipient>",
  "dispatcher_recipient": "<dispatcher-age-recipient>",
  "config_file": "/etc/bb/dispatcher/config.json",
  "known_hosts_file": "/etc/bb/tunnel/known_hosts",
  "profiles_file": "/etc/bb/dispatcher/profiles.json",
  "ca_file": "/etc/bb/dispatcher/node-ca.pem"
}
```

Render [capture@dispatcher.conf](../assets/hardened-host/capture@dispatcher.conf) with the node's user and only the files named in the policy. Render [export.sshd.conf](../assets/hardened-host/export.sshd.conf) for `bb-fetch-dispatcher` and `/srv/bb-export/dispatcher`, and run its `sshd` service as on the Hub.

```sh
install -d -m 0755 /usr/local/libexec/bb /etc/ssh/bb-authorized /etc/bb/backup
install -m 0755 "$kit/assets/hardened-host/archive.py" /usr/local/libexec/bb/archive.py
groupadd --system bb-read-dispatcher
useradd --system --no-create-home --shell /usr/sbin/nologin bb-fetch-dispatcher
usermod -p '*' bb-fetch-dispatcher
usermod -a -G bb-read-dispatcher bb-fetch-dispatcher
install -m 0644 /secure/keys/fetch-dispatcher.pub /etc/ssh/bb-authorized/bb-fetch-dispatcher
install -m 0644 <rendered-export-sshd-dispatcher> /etc/ssh/bb-export-dispatcher.conf
install -m 0644 "$kit/assets/hardened-host/capture@.service" /etc/systemd/system/bb-capture@.service
install -m 0644 "$kit/assets/hardened-host/dispatcher-capture.timer" /etc/systemd/system/bb-capture@.timer
install -d -m 0755 /etc/systemd/system/bb-capture@dispatcher.service.d
install -m 0644 <rendered-dispatcher-dropin> /etc/systemd/system/bb-capture@dispatcher.service.d/override.conf
install -d -m 0755 /srv/bb-export/dispatcher
install -d -m 0700 -o <dispatcher-user> -g <dispatcher-group> /srv/bb-stage/dispatcher
install -d -m 2750 -o <dispatcher-user> -g bb-read-dispatcher /srv/bb-export/dispatcher/published /srv/bb-export/dispatcher/published/objects
systemctl daemon-reload
systemctl enable --now bb-capture@dispatcher.timer
systemctl start bb-capture@dispatcher.service
```

Before changing a file named in the policy, stop `bb-capture@dispatcher.timer` and `bb-capture@dispatcher.service`. Afterwards run the capture once and start the timer again.

## Mirror

On a separate machine, render [mirror.ssh_config](../assets/hardened-host/mirror.ssh_config) with the source hosts and ports. Pin each source's host key, obtained separately, under `bb-export-hub` and `bb-export-dispatcher`. The policy is `{"role":"mirror"}`.

```sh
groupadd --system bb-mirror
useradd --system --no-create-home --shell /usr/sbin/nologin -g bb-mirror bb-mirror
install -d -m 0750 -g bb-mirror /etc/bb/mirror
install -m 0600 -o bb-mirror -g bb-mirror /secure/keys/mirror-hub.key /etc/bb/mirror/hub.key
install -m 0600 -o bb-mirror -g bb-mirror /secure/keys/mirror-dispatcher.key /etc/bb/mirror/dispatcher.key
install -m 0644 <rendered-known-hosts-hub> /etc/bb/mirror/hub.known_hosts
install -m 0644 <rendered-known-hosts-dispatcher> /etc/bb/mirror/dispatcher.known_hosts
install -m 0644 <rendered-mirror-ssh-config> /etc/bb/mirror/ssh_config
install -d -m 0755 /usr/local/libexec/bb /etc/bb/backup
install -m 0640 -g bb-mirror <mirror-policy> /etc/bb/backup/mirror.json
install -m 0755 "$kit/assets/hardened-host/archive.py" /usr/local/libexec/bb/archive.py
install -m 0644 "$kit/assets/hardened-host/mirror@.service" /etc/systemd/system/bb-mirror@.service
install -m 0644 "$kit/assets/hardened-host/mirror@.timer" /etc/systemd/system/bb-mirror@.timer
for role in hub dispatcher; do
  install -d -m 0700 -o bb-mirror -g bb-mirror /var/lib/bb-mirror /var/lib/bb-mirror/$role /var/lib/bb-mirror/$role/objects /var/lib/bb-mirror/$role/history
  printf 'v1\n' > /var/lib/bb-mirror/$role/empty
  chown bb-mirror:bb-mirror /var/lib/bb-mirror/$role/empty
  chmod 0600 /var/lib/bb-mirror/$role/empty
done
systemctl daemon-reload
systemctl enable --now bb-mirror@hub.timer bb-mirror@dispatcher.timer
systemctl start bb-mirror@hub.service bb-mirror@dispatcher.service
```

## Restore

Unpack on an isolated machine with the matching private key. `--out` must be a new path.

```sh
python3 -I "$kit/assets/hardened-host/archive.py" unpack hub --archive <hub-object.age> --identity /secure/offline/hub-identity.txt --out "$recovered_hub"
python3 -I "$kit/assets/hardened-host/archive.py" unpack dispatcher --archive <dispatcher-object.age> --identity /secure/offline/dispatcher-identity.txt --out "$recovered_dispatcher"
```

On exit 6 the output is complete but may not survive a power loss. Inspect it and leave the path in place.

- **Hub** — the output holds `snapshot/`, `hub-config.json` and any `shared-profiles.json`. Use a copy of the config with isolated database, key and listener paths and the separately kept storage key. Continue with [stale Hub backup restore](recovery.md#stale-hub-backup-restore).
- **Node** — put the config, pinned host keys, profiles and CA back at their original paths. Create a new [tunnel key](hardened-host.md#node-tunnels) and install its public key on the Hub, then replace the node's credential with [`hub rotate`](operations.md#node-access).

The checksum beside a backup detects transfer errors. It does not prove who made the backup, so compare the restored origin, host keys and CA with your own records before use.
