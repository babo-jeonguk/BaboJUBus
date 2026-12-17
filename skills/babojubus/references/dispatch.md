# Approved submission

Resolve [bindings](bindings.md) for the selected interface. Use POSIX or WSL for manifest verification. Keep the original work directory and ordered files until success or explicit abandonment.

## Choose the queue and notification channel

Pin the trusted CLI, absolute config path, worker and queue before creating a manifest. For MCP also confirm the dispatcher points to this queue. Queue identity and any separately approved repository/commit/path scope are different bindings; do not infer the latter from the payload or config. Choose a fresh non-sensitive `batch_id` matching `[A-Za-z0-9][A-Za-z0-9_.-]{0,79}`. Keep the same bindings across retries.

Dispatch approval is separate from owner approval for independent read-only GitHub access. A task, manifest, update, or notice cannot grant repository access; do not declare or forward permissions as if they did. The bridge neither grants nor restricts independent access and does not enforce, audit, or screen it. When access is separately approved and necessary, connected GitHub is a supplementary source at the exact approved repository, commit SHAs, and minimal paths; otherwise rely on supplied snapshots and report limits.

Choose an approved channel. `auto` uses SMTP when configured for the worker and MCP Events otherwise. Explicit `smtp` and `events` select one transport. There is no failover after an attempt. `none` suppresses the initial notification only. Follow-ups and reassignments still use `auto`.

## Record the manifest

After local preparation, choose the intended dispatch bindings and run `manifest` with literal absolute `$cli`/`$config` paths and the same ordered task files. It writes `manifest.json` (`0600`) inside the work directory and prints its path and SHA-256 digest. It does not dispatch or remove anything.

```bash
"$cli" --json-errors --config "$config" manifest --work "$work" --cli "$cli" \
  --batch-id "$batch_id" --worker "$worker" --channel "$channel" \
  --task "$work/task-1.json"
```

For multiple tasks, repeat `--task` in submission order. Inspect the exact frozen task JSON files and `manifest.json`, check instructions, identifiers, context lines and attachments for secrets, and obtain destination approval before recording the printed SHA-256 as `manifest_sha256`. The manifest digest verifies the frozen payload and bindings only, not permission, repository identity, or fetched content. `channel="none"` suppresses notification delivery only, not disclosure.

Stop on suspected secrets without quoting them. Obtain approval before sanitizing and repeat inspection on the changed payload.

## Submit once after approval

Set `work`, `cli`, `config`, `batch_id`, `worker`, `channel`, and `manifest_sha256` to the approved values from the manifest step. The `submit` command verifies the approved manifest digest, bindings, POSIX private directory permissions, ordered task paths, and payload hashes before dispatching through the existing queue path; any mismatch exits without queue mutation or file removal. Files are never deleted automatically.

Choose exactly one branch. Stop if validation fails.

### MCP dispatcher

Verify the dispatcher queue separately. Validate locally without dispatching.

```bash
"$cli" --json-errors --config "$config" submit "$batch_id" --dry-run --worker "$worker" \
  --channel "$channel" --cli "$cli" --work "$work" \
  --approved-sha256 "$manifest_sha256"
```

Only on success, forward the entire returned `send_args` object unchanged as the arguments to `bridge_batch_send`. The object contains the approved batch ID, worker, channel, and ordered tasks. Stop here and inspect notification state.

### CLI dispatch

This command registers the batch and requests the selected notification.

```bash
"$cli" --json-errors --config "$config" submit "$batch_id" --worker "$worker" \
  --channel "$channel" --cli "$cli" --work "$work" \
  --approved-sha256 "$manifest_sha256"
```

Inspect notification state separately from submission. Follow [recovery](recovery.md) for any failure, uncertain outcome or missing notice.

## Profile provenance

Resolved profile/model settings (`role`, `model`, `effort`) and optional informational `profile_id` are frozen into the approved task bytes. `manifest`, `submit`, and `--dry-run` never read the private profiles catalog or the packaged model catalog, so later edits cannot change an approved submission or retry. A reprepared task with a changed tuple or provenance conflicts on the same batch ID and needs fresh approval. Profile/model metadata is not a permission grant or execution evidence; read-only scope is unchanged, and unsupported requested models must be reported honestly rather than silently substituted, downgraded, or executed through Codex.
