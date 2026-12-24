# Deploy a fresh Hub

The running Hub reads review content and hosts the encrypted queue, Worker MCP and notification sender. Give only its service account and trusted operators access to state. Nodes submit over HTTPS, including a Dispatcher on this host.

## Private storage

Set `umask 077` before creating files. Verify owner-only directories (`0700`) and regular state files (`0600`) after ACLs apply. Use the same service account and working directory throughout setup.

## Install

**Managed (unattended) hosts:** install only an independently approved, verified release through [release approval and offline install](releases.md). `pipx`, `uv`, `git+` and a checkout at a pinned ref are not enough for managed operation and there is no in-place upgrade. Use the stable verified launcher `/opt/bb/bin/babojubus` and the verified kit files from that release.

**Local or development install (not managed):** use an always-on Linux host with Git, Python 3.12+ and SQLite supporting WAL preservation for offline maintenance. Enter a new private directory. Set `ref` to a locally reviewed commit SHA or tag.

```sh
python3 -m venv hub-env
hub-env/bin/python -m pip install "git+https://github.com/babo-jeonguk/BaboJUBus.git@$ref"
cli="$PWD/hub-env/bin/babojubus"
"$cli" hub --help
```

## Configure the service

Save as `hub.json` and set `config="$PWD/hub.json"`. Substitute the public origin, certificate paths, OAuth provider and stable account subject.

```json
{
  "mode": "hub",
  "database": "hub.sqlite3",
  "workers": {"personal-dot": {"oauth_subject": "user-subject-id"}},
  "oauth": {
    "issuer": "https://login.example.com",
    "jwks_url": "https://login.example.com/jwks",
    "resource_url": "https://hub.example.com/mcp",
    "scope": "bridge:worker"
  },
  "hub": {
    "origin": "https://hub.example.com",
    "key_file": "hub.key",
    "listen": {
      "mode": "direct-tls",
      "host": "0.0.0.0",
      "port": 8743,
      "tls": {"cert_file": "tls.crt", "key_file": "tls.key"}
    }
  }
}
```

The example above and the listeners below forward all route families, including `/hub/v1/*`. Treat them as private or legacy only. For public Worker access, use the hardened deployment profile below.

- **Direct TLS (private or legacy only)** — forward private TCP 443 to 8743 and serve a trusted certificate chain for the origin. Do not expose this listener publicly. Use a separate TLS private key.
- **HTTPS ingress (private or legacy only)** — replace `hub.listen` with `{"mode":"ingress","trusted_upstream":true,"host":"127.0.0.1","port":8743}`. Isolate the upstream. This forwards all route families, including `/hub/v1/*`; use it only on a private or legacy path. Preserve the canonical Host and Authorization header for `/mcp`, `/.well-known/oauth-protected-resource/mcp` and `/hub/v1/*`. Keep headers and bodies out of logs.
- **Worker** — configure OAuth 2.1 authorization code with PKCE and RS256 access tokens. Match issuer, audience (resource URL), scope and subject to the config.
- **Notifications** — for MCP Events subscribe Dot to `bridge.work_available` after connection. For SMTP add Worker fields `dot_email` (Dot Mail address) and `owner_email` (account sender). Merge this top-level setting and supply the named secret to the Hub service.

```json
{
  "smtp": {
    "host": "smtp.example.com",
    "port": 465,
    "implicit_tls": true,
    "password_env_by_sender": {"owner@example.com": "BABOJUBUS_SMTP_PASSWORD"}
  }
}
```

## Hardened deployment profile

Use this profile for public Worker access. It keeps one loopback Hub backend and separates public Worker ingress from private node access. Existing installations keep their canonical origin, protocol and node identities.

### Service account and ownership

Create the nonlogin `bb-hub:bb-hub` service account with an inaccessible home and no supplementary human or administrator groups. The namespace read-only sandbox is not root-owned integrity: treat same-UID processes as one trust domain, never interpret a file, path or command from `/etc/bb/hub` as privileged input, and let only fixed root-owned units, policy and fences authorize transitions. Give the service only outbound HTTPS for Worker OAuth/JWKS and approved notification transports, plus SMTP variables when configured; do not grant Git tokens, administrator keys, forwarded agents, sudo or polkit, backup recovery keys or a login home, and keep no standing access to Dispatcher files. Use fixed absolute paths: set `database` to `/var/lib/bb-hub/hub.sqlite3` and `hub.key_file` to `/etc/bb/hub/store.key`.

| Path | Owner | Mode | Contents |
| --- | --- | --- | --- |
| `/etc/bb` | `root:root` | `0755` | Root-owned parent of the service configuration directory. |
| `/opt/bb`, launcher, unit files, controller, environment files and backup policy | `root:root` | `0755` directories and executables; no service write | Root-owned reviewed launcher and administrative policy. |
| `/etc/bb/hub` | `bb-hub:bb-hub` | `0700` | Service-owned configuration and private TLS directory; never root-trusted policy or trust anchors. |
| `/etc/bb/hub/config.json` | `bb-hub:bb-hub` | regular `0600` | Hub configuration. |
| `/etc/bb/hub/store.key` | `bb-hub:bb-hub` | regular `0600` | Live store key. |
| `/etc/bb/hub/tls.crt`, `/etc/bb/hub/tls.key` | `bb-hub:bb-hub` | regular `0600` | Direct-TLS certificate and private key; no CA issuing key. |
| `/var/lib/bb-hub` | `bb-hub:bb-hub` | `0700` | Hub state directory. |
| `/var/lib/bb-hub/hub.sqlite3`, sidecars, lock and readiness marker | `bb-hub:bb-hub` | regular `0600`; no ACLs for others | Database, sidecars, lock and readiness marker. |
| Optional SMTP environment drop-in | `root:root` | regular `0600` | Only needed SMTP variables; omit for Events-only delivery. |

Run doctor as `bb-hub` against the original absolute config path. It must succeed before exposure and reject a wrong owner, parent `0750`, file `0640`, symlink or wrong projected parent.

```sh
runuser -u bb-hub -- /opt/bb/bin/babojubus --config /etc/bb/hub/config.json doctor --json
```

### Boot prerequisites

Provision the root-owned runtime directories and operation lock before the services or guard run. These paths are boot-volatile; use literal systemd-tmpfiles entries so a reboot recreates only safe empty directories and the lock inode, never replacing or deleting an existing lock inode:

```
d /run/bb-window 0700 root root -
d /run/bb-release 0700 root root -
f /run/lock/bb-ops.lock 0600 root root -
```

Verify `/run/bb-window` is a root-owned `0700` directory and `/run/lock/bb-ops.lock` is a root-owned regular single-link `0600` file; neither path may be substitutable by a service or node identity. The expiry guard requires `/run/bb-window` readable and searchable and checks for the `owned` and `fence` markers inside it. Keep the lock file in place across jobs; all manual Hub changes, backup windows and release switches share `/run/lock/bb-ops.lock`.

### Live key and TLS files

Provision the Hub direct-TLS certificate and private key as a separate restricted copy readable only by the service: certificate `/etc/bb/hub/tls.crt` and key `/etc/bb/hub/tls.key` (`bb-hub:bb-hub`, `0600`), with no CA issuing key on the host. The direct Hub certificate carries the canonical DNS name and a trusted chain. Provision public-proxy TLS separately from the Hub service. Set `hub.listen` to `{"mode":"direct-tls","host":"127.0.0.1","port":8743,"tls":{"cert_file":"/etc/bb/hub/tls.crt","key_file":"/etc/bb/hub/tls.key"}}`. Do not expose port 8743 on a wildcard address, LAN or NAT; check IPv4, IPv6 and other ingress. Use a dedicated machine or trusted local principals only.

Keep an existing live store key unchanged. For a new installation only, before the first start, run init-key once as `bb-hub` outside the unit. `hub init-key` writes to `hub.key_file` from the configuration, so with `/etc/bb/hub` owned `bb-hub:bb-hub` (`0700`) it creates `/etc/bb/hub/store.key` in place as an exclusive regular `0600` file owned by `bb-hub`; no temporary directory is needed. It rejects an existing key or conflicting path, and refuses with `HUB_DATABASE_EXISTS` when the database or sidecars already exist, so recover the original key for existing state instead of generating a replacement. Keep an independent offline escrow copy separately from database backups. Do not pass `store.key` through `LoadCredential=`: systemd may set an ownership or mode the CLI's operator-key check rejects. The service opens the encrypted store with its live key and needs no backup recovery keys.

```sh
runuser -u bb-hub -- /opt/bb/bin/babojubus --config /etc/bb/hub/config.json hub init-key
```

### Initialize the store

With the service still stopped, create the empty store once as `bb-hub`.

```sh
runuser -u bb-hub -- /opt/bb/bin/babojubus --config /etc/bb/hub/config.json hub nodes
```

Expect an empty node list. While still stopped, [back up and verify the empty Hub](recovery.md#back-up). Keep the verified `hub_id` and origin as the operator record for enrollment.

### Pin both authorities

Pin N, the canonical enrolled `hub.origin`, and independently pin W, the exact HTTPS `oauth.resource_url` ending in `/mcp`. Do not require their authorities to be equal or rewrite either value. Node Host, node identity and destination, and restore `--expected-origin` use N. OAuth audience and resource, public discovery, front certificate and public ingress use W. Keep one loopback backend on `127.0.0.1:8743`.

- **Shared DNS name** — example `N = https://hub.example.invalid` and `W = https://hub.example.invalid/mcp`, or the same enrolled nondefault port for both. On each Dispatcher machine, add a local-only resolver entry mapping N's hostname to `127.0.0.2`, scoped to the Dispatcher's resolver namespace when that machine also needs public DNS for W. Configure the tunnel to forward `127.0.0.2:<N-port>` to `127.0.0.1:8743`; leave W on public DNS. The backend certificate has the DNS SAN used for verified upstream TLS.
- **Split IP node** — example `N = https://127.0.0.1:8743` and `W = https://worker.example.invalid/mcp`. Do not add a hosts override for an IP; leave W public. Configure the tunnel to forward `127.0.0.1:8743` to `127.0.0.1:8743` across the two hosts. Provision the backend leaf with both its existing IP SAN and a backend DNS SAN (it can be W-host), reissuing under existing node trust before cutover if needed. Do not assume DNS-name verification works for an IP-only certificate or that an IP literal sends SNI.
- **Distinct DNS name** — on each Dispatcher machine, add a local-only resolver entry only for N's hostname; leave W on public DNS.

Preserve the existing SSH endpoint and host pin, node credential path, TLS verification and original IDs. Never fall back to public ingress or re-enroll on failure. For a nondefault port, keep it consistently in the socket, Host authority, client name resolution, ingress listener, certificate and config; send only the hostname in SNI and include the configured port in the literal upstream Host authority when present.

### Public ingress

Use the reviewed [public.nginx.conf](../assets/phase1/public.nginx.conf) in its own dedicated `http` context. Render the angle-bracket inputs as follows.

| Placeholder | Value |
| --- | --- |
| `<W-host>` | W hostname only, without port, for `server_name`, the certificate name and the SNI check. |
| `<W-authority>` | Literal Host authority for Host validation and the upstream `Host` header, including a configured nondefault port. |
| `<W-port>` | Public listener binding, such as `443` or `127.0.0.1:<port>` for an unprivileged local check. |
| `<public-chain>`, `<public-key>` | Public listener certificate chain and private key. |
| `<verified-backend-DNS-SAN>` | Backend DNS SAN used by `proxy_ssl_name`, independent of Host and socket address. |
| `<backend-ca>` | Pinned backend CA certificate. |

- Keep `proxy_pass` pointed at the loopback backend listener.
- Do not include the file from an auto-generated wildcard location or combine it with an alternate proxy, error-page redirect, cache or inherited auth that could bypass these rules.
- The map gates the raw request line before URI-normalized location matching and allows only exact `/mcp` and `/.well-known/oauth-protected-resource/mcp` targets without query strings. Reject all noncanonical targets, including case variants, trailing slash, encoded octets and double encoding, repeated slash, dot segments, backslash, semicolon, absolute-form and normalization ambiguity. Do not decode or prefix-match to decide public eligibility.
- The default TLS server rejects unknown SNI; the named server validates Host and SNI.
- Do not rewrite or blank the incoming browser Origin or MCP headers, so the SDK keeps enforcing its existing checks. Preserve `WWW-Authenticate`, discovery, streaming and authorization headers.
- Public node and work routes must return proxy `404` or early parser rejection with zero backend deliveries, even with a valid node credential; never rely on a backend `401`. Do not log or dump access requests upstream.
- Keep the Worker body limit at 1 MiB by setting `client_max_body_size 1m` when it is inherited differently. If offering IPv6, repeat both listen declarations with `[::]:<W-port>` and keep `default_server` only on the default server; otherwise listen on no IPv6 address.
- Validate the rendered private configuration with `nginx -t` before reload and take runtime status from the actual edge.

### Install the service unit

Install the unit and enable it only after the key, empty store and verified stopped backup exist.

Install the reviewed [hub.service](../assets/phase1/hub.service) as `/etc/systemd/system/bb-hub.service` (`root:root`, `0644`). The unit runs as `bb-hub:bb-hub` with `UMask=0077`, a fixed launcher and config path, `StateDirectory=bb-hub`, `ProtectSystem=strict` with only `/var/lib/bb-hub` writable, no capabilities, and no writable projection or remount of `/etc`. Keep generic service failure and exit status in systemd; take private, short-lived diagnostics by explicit operator action and never share raw output or request bodies.

```sh
install -o root -g root -m 0644 <skill>/assets/phase1/hub.service /etc/systemd/system/bb-hub.service
systemctl daemon-reload
systemctl enable --now bb-hub.service
```

### Install the expiry timer and guard

Render the installed verified kit templates `assets/phase1/expiry@.service` and `assets/phase1/expiry@.timer` for the exact host role. The exact lines per role are in the comments of `assets/phase1/expiry@.service` and `assets/phase1/expiry@.timer`; replace every `<angle-bracket>` placeholder with the role values below and use them as shown; never use a generic unit, shell expansion of `%i` as arguments or root for the Hub check service.

- **Hub** — `User=bb-hub`, `Group=bb-hub`, `ExecStart=/opt/bb/bin/babojubus --config /etc/bb/hub/config.json hub credential-health --public-cert <public-leaf-copy> --summary`, `ProtectHome=yes`, `PrivateNetwork=yes`. For the timer set `Unit=bb-expiry-hub-guard.service`. Install the reviewed `assets/phase1/expiry-hub-guard.service` unchanged as `/etc/systemd/system/bb-expiry-hub-guard.service`. The guard runs as root with no added capability and no arguments, holds `/run/lock/bb-ops.lock`, verifies `/run/bb-window` and checks for the `owned` and `fence` markers; it then starts only `bb-expiry@hub.service`.
- **Dispatcher** — render the exact Dispatcher copy from the installed verified operations kit: `User=<enrolled-dispatcher-user>`, `Group=<enrolled-dispatcher-group>`, `ExecStart=/opt/bb/bin/babojubus --config <absolute-node-config> remote maintain --summary`, `ProtectHome=read-only`, `ReadWritePaths=<credential-dir>`. Its timer keeps `Unit=bb-expiry@%i.service` and is enabled as `bb-expiry@dispatcher.timer`; never use root for the Dispatcher check.

Install the rendered Hub service and timer as `/etc/systemd/system/bb-expiry@.service` and `/etc/systemd/system/bb-expiry@.timer`, then enable the Hub timer instance:

```sh
install -o root -g root -m 0644 <skill>/assets/phase1/expiry-hub-guard.service /etc/systemd/system/bb-expiry-hub-guard.service
install -o root -g root -m 0644 <rendered-expiry-service> /etc/systemd/system/bb-expiry@.service
install -o root -g root -m 0644 <rendered-expiry-timer> /etc/systemd/system/bb-expiry@.timer
systemctl daemon-reload
systemctl enable --now bb-expiry@hub.timer
```

`<public-leaf-copy>` is a readable public certificate copy for the public ingress terminator; no TLS private key is read. The timer is daily, persistent across missed runs and randomized within 30 minutes. Systemd shows the guard's own status for lock or marker refusal: `5` for a busy lock or an `owned`/`fence` marker, `4` for an unavailable or unsafe `/run/bb-window` directory, and other nonzero values for setup or manager failures. A failed `systemctl start` does not reproduce the Hub check's numeric exit code. The Hub check's diagnostic `1`, `3`, `4` or `5` is the child service's `ExecMainStatus`, visible in journal output and with `systemctl show -p ExecMainStatus bb-expiry@hub.service`; use that for diagnostics and the guard status for scheduling. Never treat a busy or deferred result as success.

### What to verify

- Confirm OAuth is configured, `hub.origin` is N, `oauth.resource_url` is W ending in `/mcp`, and the operator origin is pinned; fail preflight on mismatch. An unauthenticated loopback bearer or standalone profile is not the public deployment.
- Verify the service account, ownership and modes above. Confirm the service cannot write `/etc`, including by replacement under its sandbox, and that same-UID files cannot select a privileged operation. Confirm the live key opens the store without backup recovery keys.
- With the unit enabled, poll `hub status` as `bb-hub` until `ready` is true, then complete real identity and Worker protocol checks; an active PID is not ready status. Confirm an authenticated Worker claim and report survive a restart while nodes are offline.

For an ingress terminator, set `$public_cert` to a readable public certificate copy without private key material before the check. The Hub never reads `tls.key_file` for date checks. Using the `hub_locked` guard defined under [Node access](operations.md#node-access), run the check as `bb-hub`:

```sh
hub_locked runuser -u bb-hub -- /opt/bb/bin/babojubus --config /etc/bb/hub/config.json hub status
hub_locked runuser -u bb-hub -- /opt/bb/bin/babojubus --config /etc/bb/hub/config.json hub credential-health --public-cert "$public_cert" --summary
```

- Without public certificate evidence for an ingress terminator, the `public_tls` check reports `CERT_NOT_CHECKED`.
- From the public edge verify W discovery returns the W resource, an unauthenticated `/mcp` request keeps its `401` and `WWW-Authenticate` challenge, an invalid browser `Origin` is denied, and only the two literal paths pass. Confirm every public node and work route returns `404` with zero backend deliveries, including with a valid disposable node credential. A plain `401` does not prove proxy denial.
- From the private path verify whoami over verified direct TLS with Host N returns the original Hub and node IDs; wrong Host returns `421`; wrong backend SAN (including an absent IP SAN for an IP-node layout), wrong CA or another unverified certificate prevents application data from reaching the backend. Confirm the public proxy cannot reach node routes and the intended private route is the only node path. Confirm the daily `bb-expiry@hub.timer` fires the guard outside a backup window and that a nonzero child `ExecMainStatus` or guard deferral is visible to monitoring rather than reported as OK.
- Check IPv4, IPv6 and other ingress paths, the listener address and port, and the absence of older full-route forwarding. Report only sanitized results.

## Initialize a new Hub

**Alternative for a Hub without the hardened deployment profile above.** Use this section and the next only as that alternative, never after the hardened profile: they initialize another key and store and start a second foreground Hub.

Run doctor in the service environment. Require `ok` and the intended ID in `oauth_workers`.

```sh
"$cli" --config "$config" doctor --json
```

Confirm the database and storage key paths are new. Generate the storage key once.

```sh
"$cli" --config "$config" hub init-key
```

After `created`, back up the key separately and initialize the store. Expect an empty node list.

```sh
"$cli" --config "$config" hub nodes
```

While the service is still stopped, [back up and verify the empty Hub](recovery.md#back-up). Keep the verified `hub_id` and origin as the operator record for enrollment.

## Start and verify the service

**Alternative for a Hub without the hardened deployment profile above; do not run after it.** Use the hardened [service unit and verification](deploy.md#install-the-service-unit) instead.

After approval for public exposure or restart, start one supervised Hub. Check status from a second shell with the same absolute paths.

```sh
"$cli" --config "$config" hub start
"$cli" --config "$config" hub status
```

Check local `ready` and origin. From outside, verify certificate chain and hostname, discovery metadata for the configured resource and a 401 challenge for unauthenticated MCP requests. For 421 check Host forwarding.

- **First deployment** — connect Dot to the resource URL via OAuth and [enroll a test node](operations.md#node-access).
- **Upgrade** — reuse the existing Dot connection. On a managed host, switch only through the approved [release procedure](releases.md). If an enrolled node is available, run `remote status` there and require `server_confirmed: true`. Match the origin, Hub ID and node ID to operator records. Identity confirmation proves only the current request; verify managed credential state with `remote credential-health` or `remote maintain` as well. Otherwise complete the local checks and report remote identity and delivery as unverified.

Confirm the Worker tools appear. When a node is available for an approved synthetic batch, record queue acceptance, actual notice receipt, Worker claim and returned result separately. SMTP acceptance alone leaves delivery unverified.
