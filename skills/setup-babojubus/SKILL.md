---
name: setup-babojubus
description: Set up a standalone BaboJUBus installation or connect a Dispatcher to an existing Hub.
disable-model-invocation: true
---

# Set up BaboJUBus

## Principles

- Preserve existing state and Worker identities. Keep secrets private.
- Obtain explicit approval for authentication or access changes, public exposure, saved Dot instructions, restarts, live tests and deletion. Repository access is independent of Worker authentication.

## Workflow

1. Identify the OS, launcher, selected config, running services and MCP registrations. Resolve conflicts with the request before changing anything.
2. Follow the requested branch.
   - **Run locally** (`standalone`, the default) — start existing installs with [static verification](references/verification.md). [Install](references/installation.md), [connect](references/connection.md) or [maintain](references/maintenance.md) the Dispatcher and Worker. Merge the [Dot template](references/dot-instructions.md) only on owner request.
   - **Join an existing Hub** (`remote`) — follow [node enrollment](references/remote.md) for setup, credential renewal, disconnect or reconnect.
   - **Deploy or administer a Hub** — hand off to `/setup-babojubus-hub`. If absent, offer to [install it](references/connection.md#install-other-agent-skills) and resume there.
3. [Verify](references/verification.md) through the approved level. Report mode, changed paths, identities, passed checks and unverified steps. Wait for a separate request before delegating user tasks.
