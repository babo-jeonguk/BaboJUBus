---
name: setup-babojubus-hub
description: Deploy, administer, recover or remove a self-hosted BaboJUBus Hub.
disable-model-invocation: true
---

# Operate a BaboJUBus Hub

Inspect the host, service account, launcher, config mode, database, key paths, listeners and active senders before changes. Resolve conflicts with the operator. Use POSIX ownership and file locking on local storage. Apply the [private storage requirements](references/deploy.md#private-storage) to all operator files.

Get explicit approval for authentication or access changes, public exposure, saved Dot instructions, restarts, live tests and deletion. Require explicit operator approval before activating restored or migrated state.

Use absolute paths for `$cli` (installed launcher) and `$config` (Hub JSON). Preserve existing state.

Use the [hardened deployment profile](references/deploy.md#hardened-deployment-profile) and the phase 1 kit from a verified release for least-privilege service and ingress deployment. On a managed or unattended host, install only independently approved, verified releases with [release approval and offline install](references/releases.md); a checkout, `pipx`, `uv` or `git+` install at a pinned ref is not enough and there is no in-place upgrade.

- [Deploy](references/deploy.md) a fresh Hub or verify HTTPS, Worker OAuth and notifications. Use the [Dot template](references/dot-instructions.md) on owner request.
- [Release approval and offline install](references/releases.md) independently approve, verify, install, switch and roll back releases for both roles.
- [Contain a compromised Worker account](references/operations.md#worker-access) by suspending it, then recover it before resuming. Revoking a node does not stop a Worker. Then [scope and set aside its answers](references/operations.md#suspect-answers) with their owners.
- [Administer](references/operations.md) nodes, Worker labels, credential lifetime, renewal, revocation, retention, timers, upgrades or removal.
- [Recover](references/recovery.md) from backup, restore an older Hub safely or migrate a standalone queue.
- [Migrate](references/phase1-migration.md) an existing Hub in staged isolation to least-privilege access and separate recovery keys.

Report changed paths, sanitized identities, passed checks, failures and unverified steps. Repository access is independent of Worker authentication. Keep credentials and review content private.
