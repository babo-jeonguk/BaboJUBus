# How work reaches Dot

A local dispatcher registers tasks in a queue. A worker service exposes that queue to Dot over authenticated HTTPS. Dot claims a task, reviews its materials and returns findings. A notification only invites Dot to claim work.

- Choose a reviewer for changes between commits. Choose a design checker for a plan, using an existing commit for context and attaching the plan explicitly.
- Local preparation creates a snapshot for inspection. Submission shares the selected files, diff, instructions and attachments with the assigned worker. Snapshots remain the primary review input. Independent Git or connector access may exist, but availability is not authorization: connected GitHub reads require separate owner approval for the exact repository, commit SHAs and minimal paths, and BaboJUBus neither grants nor restricts or audits those permissions.
- With `auto`, configured Dot Mail uses SMTP. Otherwise the dispatcher tries MCP Events. A failed attempt does not switch transports. With `none`, the task is still queued and needs a manual claim.
- Several workers can share the queue under distinct identities. Reassignment exposes original materials to the new worker and cannot recall prior access.
