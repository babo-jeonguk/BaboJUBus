# Submit a prepared batch

Set `$worker` to the ID from [bindings](bindings.md) and confirm [review scope](prepare.md). Choose a fresh non-sensitive batch ID and keep the same interface and queue throughout.

- `auto` uses configured SMTP, otherwise MCP Events. Select `smtp` or `events` to require a specific transport. There is no failover after an attempt.
- `none` suppresses only the initial notice. Submission still shares the task.

## Record the manifest

Check task v2 in both modes. Expect manifest v3 with a `destination`. For remote, match origin, Hub ID, node ID and protocol version to the intended enrollment.

Use the returned work directory and repeat `--task` for every file in submission order.

```bash
"$cli" --json-errors --config "$config" manifest --work "$work" --cli "$cli" \
  --batch-id "$batch_id" --worker "$worker" --channel "$channel" \
  --task "$work/task-1.json"
```

Inspect the exact frozen task JSON files and manifest. Stop if the manifest Worker ID differs from `$worker`. Check destination, instructions, requested settings, pins, deleted diff lines and attachments. Screen for secrets manually. The user's delegation request authorizes the destination and scope when clear. Resolve ambiguity or suspected secrets before sharing.

Before sharing, tell the user the exact Worker ID, why it was selected and the destination. A label may accompany the ID but never replace it.

The manifest fixes the Worker. Later changes to the default, a label or the registered Workers do not move it. A different Worker needs a new manifest with a fresh batch ID.

Set `manifest_sha256` to the printed SHA-256 after inspection. Keep the files unchanged. For changed inputs, prepare and inspect again with a fresh ID.

## Submit once

### MCP dispatcher

```bash
"$cli" --json-errors --config "$config" submit "$batch_id" --dry-run --worker "$worker" \
  --channel "$channel" --cli "$cli" --work "$work" \
  --approved-sha256 "$manifest_sha256"
```

Pass the full returned `send_args` unchanged to `bridge_batch_send`, including `worker` and `destination`. Stop on a mismatch. A standalone path check cannot detect a database replaced at the same path.

### CLI dispatch

```bash
"$cli" --json-errors --config "$config" submit "$batch_id" --worker "$worker" \
  --channel "$channel" --cli "$cli" --work "$work" \
  --approved-sha256 "$manifest_sha256"
```

Check the batch ID, `worker` and notice separately. For errors or uncertain responses use [recovery](recovery.md).
