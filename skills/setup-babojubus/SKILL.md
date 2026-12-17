---
name: setup-babojubus
description: Install, connect, repair, upgrade, or remove BaboJUBus.
disable-model-invocation: true
---

# Setup BaboJUBus

Configure the local dispatcher and the worker service that connects ChatGPT Dot to the same queue. Do not use for ordinary review submissions or batch management. For mixed requests, finish setup and suggest the operational workflow separately. Hand off explicitly and never auto-invoke another skill.

## Principles

- Preserve existing config and queue data. Never reuse a worker ID for another principal. Use private files and literal absolute launcher and config paths. Keep secrets out of transcripts and SMTP credentials off the worker.
- Keep optional GitHub/connector access separate from BaboJUBus worker OAuth. BaboJUBus neither grants nor restricts independent access; do not configure or broaden repository permissions automatically, and leave saved Dot instructions unchanged unless the owner explicitly requests an update.
- Obtain explicit approval before changing authentication, access, public exposure or Dot instructions, restarting services, running live tests, or deleting private state.
- Distinguish static checks, local startup, and end-to-end delivery. Report skipped checks as unverified.

## Workflow

1. Identify the requested change, OS, existing installation, config and running services. For an installed CLI start with the static checks in [verification](references/verification.md). Stop on ambiguous targets before writing.
2. Follow only the relevant branch.
   - For a missing CLI or a source checkout, follow [installation](references/installation.md) until the revision and paths are verified.
   - For OAuth, HTTPS, notifications, MCP registration or skill installation, follow [connection](references/connection.md). Merge the [Dot instructions](references/dot-instructions.md) only when requested and approved.
   - For background services, upgrades, migration or removal, follow [maintenance](references/maintenance.md) through its backup and verification steps.
3. Run the applicable authorized layers in [verification](references/verification.md). Report changed paths, worker IDs, auth and notification modes, checks passed, failures and remaining user actions without exposing credentials.
