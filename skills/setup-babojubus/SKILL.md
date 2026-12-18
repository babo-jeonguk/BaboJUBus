---
name: setup-babojubus
description: Install, connect, repair, upgrade, or remove BaboJUBus.
disable-model-invocation: true
---

# Set up BaboJUBus

## Principles

- Preserve private state and worker identities. Keep secrets out of reports.
- Obtain explicit approval for authentication or access changes, public exposure, saved Dot instructions, restarts, live tests and deletion. Repository access is independent of worker authentication.

## Workflow

1. Identify the OS, target configuration and running services. For existing installs, start with [static verification](references/verification.md).
2. Follow the requested branch.
   - [Install](references/installation.md) a pinned revision and verify the launcher.
   - [Connect](references/connection.md) the worker, dispatcher and requested integrations. Merge the [Dot template](references/dot-instructions.md) only on owner request.
   - [Maintain](references/maintenance.md) services, upgrade, move state or remove the installation.
3. [Verify](references/verification.md) through the authorized level. Report changed paths, worker IDs, authentication and notification modes, passed checks and unverified steps. Leave ordinary reviews to a separate request.
