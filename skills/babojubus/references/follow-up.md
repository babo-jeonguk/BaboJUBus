# Change active tasks

Confirm the [original dispatcher queue](bindings.md). These actions require MCP and a queued or claimed task. Without a connected Dispatcher, report the task state and ask the user to connect one with `/setup-babojubus`. For queued work the user can also ask Dot directly to claim the batch. Use a fresh `request_id` for each action. Reuse it only with identical arguments on retry.

| Action | Tool | Decision |
| --- | --- | --- |
| Clarify | `bridge_add_instruction(task_id, request_id, instruction)` | Screen for secrets. Stay within the approved objective and paths. Wider scope requires new work. |
| Reassign | `bridge_reassign_task(task_id, request_id, worker)` | Use a named worker or pool covered by the original delegation. Otherwise ask first. Reassignment revokes the claim and shares all materials and updates with the new worker. Prior access cannot be recalled. |
| Remind | `bridge_ring_doorbell(batch_id, worker, request_id, channel=channel)` | Check [status](status.md) for queued work and any notice still sending. Choose the channel below. |

Instructions and reassignment increment the revision and notify via `auto` even after an initial `none`. Report revision and delivery separately. For a post-change error see [recovery](recovery.md).

## Reminder channel

- For explicit `events` or `smtp`, reuse that channel.
- For `auto`, find the original notice for this worker in `notifications`. Map its `attempts[].transport` to an explicit channel (`mcp-events` → `events`, `smtp` → `smtp`). A new `auto` selection can change with configuration.
- For `none`, missing delivery evidence or a transport change, use a channel the user has authorized. Ask if unclear.
