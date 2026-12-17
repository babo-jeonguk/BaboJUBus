# How work reaches Dot

A local dispatcher registers tasks in a queue. A worker service exposes that queue to Dot over authenticated HTTPS. Dot claims a task, reviews its materials and returns findings. A notification only invites Dot to claim work.

- Choose a reviewer for changes between commits. Choose a design checker for a plan, using an existing commit for context and attaching the plan explicitly.
- Local preparation creates a snapshot for inspection. Submission shares the selected files, diff, instructions and attachments with the assigned worker. Independent Git or connector permissions can still exist.
- With `auto`, configured Dot Mail uses SMTP. Otherwise the dispatcher tries MCP Events. A failed attempt does not switch transports. With `none`, the task is still queued and needs a manual claim.
- Several workers can share the queue under distinct identities. Reassignment exposes original materials to the new worker and cannot recall prior access.
