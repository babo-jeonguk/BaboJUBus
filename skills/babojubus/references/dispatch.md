# Submit a prepared batch

Confirm [bindings](bindings.md) and [review scope](prepare.md). Choose a fresh non-sensitive batch ID and keep the same interface and queue throughout.

- `auto` uses configured SMTP, otherwise MCP Events. Select `smtp` or `events` to require a specific transport. There is no failover after an attempt.
- `none` suppresses only the initial notice. Submission still shares the task.

## Record the manifest

Use the returned work directory and repeat `--task` for every file in submission order.

```bash
"$cli" --json-errors --config "$config" manifest --work "$work" --cli "$cli" \
  --batch-id "$batch_id" --worker "$worker" --channel "$channel" \
  --task "$work/task-1.json"
```

Inspect the exact frozen task JSON files and manifest. Check destination, instructions, requested settings, pins, deleted diff lines and attachments. Screen for secrets manually. The user's delegation request authorizes the destination and scope when clear. Resolve ambiguity or suspected secrets before sharing.

Set `manifest_sha256` to the printed SHA-256 after inspection. Keep the files unchanged. For changed inputs, prepare and inspect again with a fresh ID.

## Submit once

### MCP dispatcher

```bash
"$cli" --json-errors --config "$config" submit "$batch_id" --dry-run --worker "$worker" \
  --channel "$channel" --cli "$cli" --work "$work" \
  --approved-sha256 "$manifest_sha256"
```

On success, pass the full returned `send_args` unchanged to `bridge_batch_send`. Dry runs include the approved `destination` in `send_args` (the remote tuple or a SHA-256 standalone queue/config identity); keep it so the selected Dispatcher rejects a changed or mismatched destination before opening or storing work. A running standalone Dispatcher resolves its database path once and keeps that queue binding if a filesystem alias is later retargeted; this is path-based, so replacing the database at the resolved canonical path itself is not detected. Omitting the destination is a separate raw operation scoped to the selected Dispatcher, not manifest approval.

### CLI dispatch

```bash
"$cli" --json-errors --config "$config" submit "$batch_id" --worker "$worker" \
  --channel "$channel" --cli "$cli" --work "$work" \
  --approved-sha256 "$manifest_sha256"
```

Check the batch ID and notice separately. For errors or uncertain responses use [recovery](recovery.md).
