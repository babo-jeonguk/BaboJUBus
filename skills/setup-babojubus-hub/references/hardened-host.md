# Hardened host

Run the Hub under its own restricted account, publish only the Worker routes and give each node its own SSH tunnel. Commands run as root. Set `$kit` to this skill's directory, or on a host with [signed releases](signed-releases.md) to `/opt/bb/current/bundle/kit/skills/setup-babojubus-hub`. Replace every `<placeholder>` in the templates.

To move an existing Hub, start with [Move an existing Hub](hardened-host.md#move-an-existing-hub).

## Service account and files

Install the launcher where the service can read but not change it. Set `$ref` to the reviewed commit SHA or tag.

```sh
useradd --system --user-group --no-create-home --home-dir /nonexistent --shell /usr/sbin/nologin bb-hub
install -d -m 0755 /etc/bb /opt/bb /opt/bb/bin
install -d -m 0700 -o bb-hub -g bb-hub /etc/bb/hub /var/lib/bb-hub
(umask 022 && python3 -m venv /opt/bb/venv && /opt/bb/venv/bin/python -m pip install "git+https://github.com/babo-jeonguk/BaboJUBus.git@$ref")
ln -sfn /opt/bb/venv/bin/babojubus /opt/bb/bin/babojubus
```

Keep the account without sudo, administrator keys, repository tokens and backup recovery keys. It needs outbound HTTPS for OAuth and MCP Events, and SMTP when configured.

Save this as `/etc/tmpfiles.d/bb.conf` and run `systemd-tmpfiles --create /etc/tmpfiles.d/bb.conf`:

```
d /run/bb-window 0700 root root -
d /run/bb-release 0700 root root -
f /run/lock/bb-ops.lock 0600 root root -
```

On a node's machine, install the launcher in `/opt/bb` and `bb.conf` the same way. The node's expiry check and backup use them.

Create these files in `/etc/bb/hub`, owned by `bb-hub` with mode `0600`:

- `config.json` — the [Hub config](deploy.md#configure-the-service) with `database` set to `/var/lib/bb-hub/hub.sqlite3`, `hub.key_file` to `/etc/bb/hub/store.key` and `hub.listen` to `{"mode":"direct-tls","host":"127.0.0.1","port":8743,"tls":{"cert_file":"/etc/bb/hub/tls.crt","key_file":"/etc/bb/hub/tls.key"}}`.
- `tls.crt` and `tls.key` — the certificate chain and key that nodes and the public ingress verify.

Put service secrets, such as Worker tokens and SMTP passwords, in a root-owned `0600` systemd drop-in for `bb-hub.service`.

## Origins

Nodes use `hub.origin`. Workers use `oauth.resource_url`. The two hosts may differ. Keep both unchanged on an existing Hub.

| Node origin | On each node's machine | Backend certificate |
| --- | --- | --- |
| Same DNS name as the Worker URL | Map the name to `127.0.0.2` in the local resolver. Forward `127.0.0.2:<origin-port>`. | Covers the name. |
| Separate DNS name | Same, for the node name only. | Covers both the node name and the name that the ingress verifies. |
| IP address such as `https://127.0.0.1:8743` | Forward that address and port. | Covers the IP address and a DNS name for the ingress. |

## Initialize and start

For a new Hub, generate the key and create the empty store. For an existing Hub, keep its key.

```sh
runuser -u bb-hub -- /opt/bb/bin/babojubus --config /etc/bb/hub/config.json doctor --json
runuser -u bb-hub -- /opt/bb/bin/babojubus --config /etc/bb/hub/config.json hub init-key
runuser -u bb-hub -- /opt/bb/bin/babojubus --config /etc/bb/hub/config.json hub nodes
```

`SMTP_PASSWORD_MISSING` from `doctor` is expected here, because only the service has the password.

[Back up and verify the empty Hub](recovery.md#back-up) and keep a separate copy of the key. After approval, install and start the service:

```sh
install -m 0644 "$kit/assets/hardened-host/hub.service" /etc/systemd/system/bb-hub.service
systemctl daemon-reload
systemctl enable --now bb-hub.service
```

Require `ready: true` from `hub status`.

## Public ingress

Render [public.nginx.conf](../assets/hardened-host/public.nginx.conf) into the `http` context of an nginx instance that serves nothing else on that port.

| Placeholder | Value |
| --- | --- |
| `<W-host>` | Host of `oauth.resource_url`, without port |
| `<W-authority>` | The same host, with the port if it is not 443 |
| `<W-port>` | Public listen port |
| `<public-chain>`, `<public-key>` | Public certificate chain and key |
| `<verified-backend-DNS-SAN>` | DNS name in `/etc/bb/hub/tls.crt` |
| `<backend-ca>` | CA certificate for `/etc/bb/hub/tls.crt` |

Run `nginx -t`, then reload after approval for public exposure. From outside, require:

- `/.well-known/oauth-protected-resource/mcp` returns the configured resource.
- An unauthenticated request to `/mcp` returns 401 with a `WWW-Authenticate` header.
- `/hub/v1/nodes/whoami` returns 404.
- Port 8743 is unreachable over IPv4 and IPv6.

## Node tunnels

Give each node its own server account and client key, for example `bb-tun-a`. On the Hub host:

```sh
groupadd --system bb-tunnels
useradd --system --no-create-home --home-dir /nonexistent --shell /usr/sbin/nologin --user-group bb-tun-a
usermod -aG bb-tunnels bb-tun-a
usermod -p '*' bb-tun-a
install -d -m 0755 /etc/ssh/bb-authorized
```

`usermod -p '*'` keeps passwords off while allowing key login.

Save the node's public key as `/etc/ssh/bb-authorized/bb-tun-a`, owned by root with mode `0644`:

```text
restrict,port-forwarding,permitopen="127.0.0.1:8743",command="/usr/bin/false" ssh-ed25519 <public-key> node-a
```

Run a separate `sshd` service for each node so that you can cut off one node alone. Give it its own port, `UsePAM no`, `AllowUsers bb-tun-a`, `KillMode=control-group` and the rules in [tunnel.sshd.conf](../assets/hardened-host/tunnel.sshd.conf). Check it with `sshd -t -f <sshd-config>` and keep the administrator's own SSH access.

On the node's machine, create a `bb-tunnel` account and install [tunnel.ssh_config](../assets/hardened-host/tunnel.ssh_config) as `/etc/bb/tunnel/ssh_config` and [tunnel.service](../assets/hardened-host/tunnel.service) as `/etc/systemd/system/bb-tunnel.service`. Set the host, port, user and `LocalForward` for the chosen [origin](hardened-host.md#origins). Put the private key in `/etc/bb/tunnel/node-key`, owned by `bb-tunnel` with mode `0600`, and keep the directory at `0755`. Pin the server's host key, obtained separately, in `/etc/bb/tunnel/known_hosts` under the name `bb-hub-transport`. Enable and start both services, [enroll](operations.md#node-access) a new node, then require `server_confirmed: true` from `remote status`.

### Revoke a node

Do both, because removing the SSH key leaves an open tunnel running:

1. Remove its file from `/etc/ssh/bb-authorized` and stop and disable its `sshd` service.
2. Run `hub revoke` through [`hub_locked`](hardened-host.md#run-hub-commands) and check the `revoked` state.

Confirm that the other nodes still connect.

## Run Hub commands

Scheduled backups and release switches also stop or change the Hub. Run every manual Hub command through this function, which refuses while one of them is active:

```sh
hub_locked() {
  flock -n /run/lock/bb-ops.lock sh -ec '
    test ! -e /run/bb-window/owned || { echo "backup window owns the Hub" >&2; exit 1; }
    test ! -e /run/bb-window/fence || { echo "Hub backup fence is set" >&2; exit 1; }
    test ! -e /var/lib/bb-release/hold || { echo "release hold is active" >&2; exit 1; }
    test ! -e /var/lib/bb-release/transition || { echo "release transition is open" >&2; exit 1; }
    exec "$@"
  ' sh "$@"
}
hub_locked runuser -u bb-hub -- /opt/bb/bin/babojubus --config /etc/bb/hub/config.json hub nodes
```

Commands from the other guides work the same way with `$cli` set to `/opt/bb/bin/babojubus` and `$config` to `/etc/bb/hub/config.json`. Output files need a private directory that `bb-hub` can write to. Create restore stages under `/var/lib/bb-hub`, because the service can write only there.

## Daily expiry check

Render [expiry@.service](../assets/hardened-host/expiry@.service) and [expiry@.timer](../assets/hardened-host/expiry@.timer) with the lines given in their comments. `<public-leaf-copy>` is a readable copy of the public certificate.

On the Hub:

```sh
install -m 0644 "$kit/assets/hardened-host/expiry-hub-guard.service" /etc/systemd/system/bb-expiry-hub-guard.service
install -m 0644 <rendered-expiry-service> /etc/systemd/system/bb-expiry@.service
install -m 0644 <rendered-expiry-timer> /etc/systemd/system/bb-expiry@.timer
systemctl daemon-reload
systemctl enable --now bb-expiry@hub.timer
```

On a node's machine, install the service and timer without the guard and enable `bb-expiry@dispatcher.timer`.

Alert when `bb-expiry-hub-guard.service`, `bb-expiry@hub.service` or a node's `bb-expiry@dispatcher.service` fails. The guard exits 5 when a backup or another operation is running and 4 when `/run/bb-window` is missing or unsafe. For the check itself, read `systemctl show -p ExecMainStatus bb-expiry@hub.service`.

## Move an existing Hub

Keep the Hub ID, origins, key and enrolled nodes. Agree on a maintenance window and get approval for the switch.

1. **Record** `hub nodes`, `hub workers list`, the Hub ID, origins, listeners, each node's route, and every service or timer of the old Hub with its startup setting.
2. **Prepare** the account, files, `bb-hub.service`, ingress and tunnels above without starting them. Copy the config, and any `shared_profiles_file` it names, to `/etc/bb/hub` and set the new paths.
3. **Stop** the old Hub and its public ingress and disable their automatic start. [Back up and check it](recovery.md#back-up).
4. **Copy** the stopped database, with its `-wal` and `-shm` files if present, to `/var/lib/bb-hub` and the key to `/etc/bb/hub/store.key`. Set owner `bb-hub` and mode `0600`. Leave the originals unchanged.
5. **Check** `doctor --json`, then compare `hub nodes` and `hub workers list` with the record.
6. **Enable and start** `bb-hub.service`, check it, then do the same with the ingress.
7. **Switch each node** by enabling and starting its `sshd` service and its tunnel. Keep its config and credential. Require `server_confirmed: true` with the same Hub ID and node ID.
8. **Remove** the old listener, routes and SSH access after every node and Worker works. Keep the old files until the operator approves deletion.

If a check fails before step 8 and before any new writes or notices, return to the old Hub:

1. Stop and disable the new Hub, its ingress, and the tunnel and `sshd` service of each switched node.
2. Restore the recorded startup settings and start the old Hub and its ingress.
3. Restore the former route of each switched node and require `server_confirmed: true`.

Otherwise keep the new database, because the old one may lack new work and node credentials, and repair the new Hub.
