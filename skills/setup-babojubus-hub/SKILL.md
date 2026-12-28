---
name: setup-babojubus-hub
description: Deploy, administer, recover or remove a self-hosted BaboJUBus Hub.
disable-model-invocation: true
---

# Operate a BaboJUBus Hub

## Principles

- Preserve existing state. Inspect the host, service account, launcher, config, database, key paths, listeners and active senders before changes. Resolve conflicts with the operator.
- Get explicit approval for authentication or access changes, public exposure, saved Dot instructions, restarts, live tests and deletion. Require explicit operator approval before activating restored or migrated state.
- Keep credentials and task content private. Apply the [private storage requirements](references/deploy.md#private-storage) to all operator files.

## Workflow

1. Set `$cli` (installed launcher) and `$config` (Hub JSON) to absolute paths. Run commands as the Hub's service account.
2. Follow the guide for the request:
   - [Deploy](references/deploy.md) a fresh Hub or verify HTTPS, Worker OAuth and notifications. Use the [Dot template](references/dot-instructions.md) on owner request.
   - [Administer](references/operations.md) nodes, Workers, credentials, retention, upgrades or removal.
   - [Contain a compromised Worker account](references/operations.md#worker-access), then [review its answers](references/operations.md#suspect-answers). Revoking a node does not stop a Worker.
   - [Recover](references/recovery.md) from backup or migrate a standalone queue.
   - Run the Hub under its own restricted account on a [hardened host](references/hardened-host.md), with [encrypted backups](references/encrypted-backups.md) or [signed releases](references/signed-releases.md) on request. A Hub with its config under `/etc/bb` already runs this way, so [run its commands](references/hardened-host.md#run-hub-commands) as that guide shows.
3. Report changed paths, sanitized identities, passed checks, failures and unverified steps.
