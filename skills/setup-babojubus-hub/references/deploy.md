# Deploy a fresh Hub

The running Hub reads task content and hosts the encrypted queue, Worker MCP and notification sender. Give only its service account and trusted operators access to its state. Nodes submit over HTTPS, including one on this host.

## Private storage

Set `umask 077` before creating files. Keep directories at `0700` and state files at `0600`. Use the same service account and working directory throughout setup.

## Install

Use an always-on Linux host with Git and Python 3.12+, including its `venv` module. Enter a new private directory. Set `ref` to the reviewed commit SHA or tag.

```sh
python3 -m venv hub-env
hub-env/bin/python -m pip install "git+https://github.com/babo-jeonguk/BaboJUBus.git@$ref"
cli="$PWD/hub-env/bin/babojubus"
"$cli" hub --help
```

## Configure the service

Save as `hub.json` and set `config="$PWD/hub.json"`. Substitute the public origin, certificate paths, OAuth provider and stable account subject. Relative paths start at the config file.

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

- **Direct TLS** — for a private network, forward TCP 443 to 8743 and serve a trusted certificate chain for the origin. Use a separate TLS private key.
- **HTTPS ingress** — replace `hub.listen` with `{"mode":"ingress","trusted_upstream":true,"host":"127.0.0.1","port":8743}`. Isolate the upstream. Preserve the canonical Host and Authorization header for `/mcp`, `/.well-known/oauth-protected-resource/mcp` and `/hub/v1/*`. Keep headers and bodies out of logs.
- **Exposure** — publish only `/mcp` and `/.well-known/oauth-protected-resource/mcp` to the internet, through the ingress. Nodes reach `/hub/v1/*` over a private network. Tell the operator which routes the ingress must block.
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

## Initialize a new Hub

Run doctor in the service environment. Require `ok` and the intended ID in `oauth_workers`.

```sh
"$cli" --config "$config" doctor --json
```

Generate the storage key once.

```sh
"$cli" --config "$config" hub init-key
```

Back up the key separately and initialize the store. Expect an empty node list.

```sh
"$cli" --config "$config" hub nodes
```

While the service is still stopped, [back up and verify the empty Hub](recovery.md#back-up). Keep the verified `hub_id` and origin as the operator record for enrollment.

## Start and verify the service

After approval for exposure or restart, start one supervised Hub that also starts after a reboot. Check status from a second shell with the same absolute paths.

```sh
"$cli" --config "$config" hub start
"$cli" --config "$config" hub status
```

Check local `ready` and origin. From a client, verify the certificate chain and hostname, discovery metadata for the configured resource and a 401 challenge for unauthenticated MCP requests. For 421 check Host forwarding.

- **First deployment** — connect Dot to the resource URL via OAuth and [enroll a test node](operations.md#node-access).
- **Upgrade** — reuse the existing Dot connection. If an enrolled node is available, run `remote status` there, require `server_confirmed: true` and match the origin, Hub ID and node ID to operator records. Otherwise report remote identity and delivery as unverified.

Confirm the Worker tools appear. When a node is available for an approved synthetic batch, record queue acceptance, actual notice receipt, Worker claim and returned result separately. SMTP acceptance alone leaves delivery unverified.
