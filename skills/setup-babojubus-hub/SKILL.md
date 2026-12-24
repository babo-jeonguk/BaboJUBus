---
name: setup-babojubus-hub
description: Deploy, administer, recover or remove a self-hosted BaboJUBus Hub.
disable-model-invocation: true
---

# Operate a BaboJUBus Hub

Inspect the host, service account, launcher, config mode, database, key paths, listeners and active senders before changes. Resolve conflicts with the operator. Use POSIX ownership and file locking on local storage. Apply the [private storage requirements](references/deploy.md#private-storage) to all operator files.

Get explicit approval for authentication or access changes, public exposure, saved Dot instructions, restarts, live tests and deletion. Require explicit operator approval before activating restored or migrated state.

Use absolute paths for `$cli` (installed launcher) and `$config` (Hub JSON). Preserve existing state.

Use the [hardened deployment profile](references/deploy.md#hardened-deployment-profile) and the phase 1 kit in `assets/phase1/` for least-privilege service and ingress deployment.

- [Deploy](references/deploy.md) a fresh Hub or verify HTTPS, Worker OAuth and notifications. Use the [Dot template](references/dot-instructions.md) on owner request.
- [Release approval and offline install](references/releases.md) independently approve, verify and stage releases.
- [Administer](references/operations.md) nodes, retention, upgrades or removal.
- [Recover](references/recovery.md) from backup or migrate a standalone queue.
- [Migrate](references/phase1-migration.md) an existing Hub in staged isolation to least-privilege access and separate recovery keys.

Report changed paths, sanitized identities, passed checks, failures and unverified steps. Repository access is independent of Worker authentication. Keep credentials and review content private.
