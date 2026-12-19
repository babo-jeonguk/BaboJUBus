---
name: setup-babojubus
description: Set up a standalone BaboJUBus installation or connect a Dispatcher to an existing Hub.
disable-model-invocation: true
---

# Set up BaboJUBus

Inspect the OS, launcher, active services, MCP registrations and selected config before changes. Compare absolute paths and mode with the request. Resolve conflicts with the owner and preserve existing state and identities.

Obtain explicit approval for authentication or access changes, public exposure, saved Dot instructions, restarts, live tests and deletion. Repository access is independent of Worker authentication. Keep secrets private.

- **Deploy or administer a Hub** — hand off to `/setup-babojubus-hub`. If absent, offer `npx skills add babo-jeonguk/BaboJUBus --skill setup-babojubus-hub` and resume there.
- **Join an existing Hub** (`remote`) — follow [node enrollment](references/remote.md) for setup, disconnect or reconnect.
- **Run locally** (`standalone`, the default) — start existing installs with [static verification](references/verification.md). [Install](references/installation.md), [connect](references/connection.md) or [maintain](references/maintenance.md) the Dispatcher and Worker. Merge the [Dot template](references/dot-instructions.md) only on owner request. Verify through the approved level.

Report mode, changed paths, identities, passed checks and unverified steps. Leave ordinary reviews to a separate request.
