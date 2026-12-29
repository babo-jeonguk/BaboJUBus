# Verify the connection

## Layer 1a — static checks

Use the trusted absolute launcher. Omit the config option for default discovery.

`PYTHONDONTWRITEBYTECODE=1 "$cli" --json-errors --config "$config" doctor --json`

On native Windows use PowerShell `& $cli --json-errors --config $config doctor --json`. Check the Windows service configuration separately from WSL.

Check the path, permissions and schema. Exit 1 includes failed checks. For OAuth verify the target ID in `oauth_workers`. SMTP checks describe the current process. Skipped checks remain unverified.

### Several Workers

Give each Worker a `display_name`, using an alias instead of personal data. If the owner wants a default, set the top-level `default_worker`, or `remote.default_worker` on a node.

```sh
"$cli" --json-errors --config "$config" workers list --json
"$cli" --json-errors --config "$config" workers resolve
```

Require `default_missing: false` and match the resolved ID to the owner's choice. `WORKER_REQUIRED` is correct when several Workers are registered without a default. With approval, restart a running standalone Dispatcher and Worker to apply a change.

## Layer 1b — local startup

Reuse a running worker. Otherwise confirm the database path and approval to initialize it, then start the [worker](connection.md) on a free port. Verify the intended bind (default `127.0.0.1:8731`, configurable via `--host` and `--port`) and check for configuration or authentication errors. Use `--oauth` for any bind other than `127.0.0.1`, `::1` or `localhost`.

## Layers 2 and 3 — approved live tests

Use POSIX or WSL with a verified connection to the intended queue. For a Windows-only queue, report live tests as unverified. Use a nonsensitive snapshot only. Each run queues a real task. Keep the same launcher, config, worker and batch ID throughout each run.

1. Set `channel=none` for Layer 2. Choose a fresh batch ID, authorized worktree, project and committed regular file. Create a private directory with `umask 077` and `work="$(mktemp -d)"` (absolute path). Write a short read-only request to `$work/task-1.md`. Check the example request with `"$cli" models --json`. Catalog availability does not guarantee execution.

```sh
umask 077
"$cli" --json-errors prepare --repo "$repo_root" --project "$project" \
  --model gpt-6.3-astra --effort high --instruction-file "$work/task-1.md" \
  --at HEAD --include="$test_file" > "$work/task-1.json"
```

2. Set `worker` to the ID the operator names, or to the `worker` that this command returns. If it returns `WORKER_REQUIRED`, show the operator `workers list` and ask for an exact ID.

```sh
"$cli" --json-errors --config "$config" workers resolve
```

After successful preparation record the batch and task digest.

```sh
"$cli" --json-errors --config "$config" manifest --work "$work" --cli "$cli" \
  --batch-id "$batch_id" --worker "$worker" --channel "$channel" --task "$work/task-1.json"
```

Inspect the task and manifest for secrets, pins, destination and channel. Set `manifest_sha256` to the returned `sha256` after inspection. Submit once.

```sh
"$cli" --json-errors --config "$config" submit "$batch_id" --worker "$worker" \
  --channel "$channel" --cli "$cli" --work "$work" --approved-sha256 "$manifest_sha256"
```

3. For `channel="none"` expect a disabled notice. Ask Dot to claim this batch manually. On a Hub node, give Dot the reference from `tasks[0].task_id` in the status, without the final `:number`. Confirm a claim and response within a bounded wait.

```sh
"$cli" --json-errors --config "$config" status "$batch_id"
```

4. For Layer 3 after a successful manual round trip, repeat preparation, manifest inspection and submission with a fresh directory, new batch ID and `channel=auto`. Check the expected SMTP or MCP Events receipt separately from the response.

```sh
"$cli" --json-errors --config "$config" status "$batch_id" --wait 120
```

Read `result.body` for completed, unverified and blocked tasks. Report delivery, answer and execution evidence separately. A blocked model run can still confirm a successful round trip. Preserve unresolved files and check the original batch after a notice failure.

## Layer 4 — service restart

With approval and no active work, restart installed worker and proxy services. Confirm local health and HTTPS reachability.

## Failure diagnostics

| Symptom | Root cause & action |
| --- | --- |
| HTTP `401 Unauthorized` on `/mcp` | The OAuth token was rejected. Match its issuer, audience, scope and subject to `oauth.issuer`, `oauth.resource_url`, `oauth.scope` and the Worker's `oauth_subject`. It must be unexpired and signed with RS256. |
| HTTP `421` / invalid `Host` header | The proxy or tunnel forwards the wrong `Host`. [Forward the one in `oauth.resource_url`](connection.md#https-reverse-proxy-or-tunnel). |
| `notification.state == "disabled"` | Expected with `channel="none"`. Otherwise read the detail, then complete the SMTP settings (`smtp` + `dot_email` + `owner_email`), confirm Dot subscribed to `bridge.work_available` or ask the operator about a suspension. |
| `notification.state == "sending"` | Delivery may still be running or was interrupted. Check status and the mail or webhook logs before another reminder, because the notice may arrive twice. |
| `No SMTP credential is configured` | The env var named in `smtp.password_env_by_sender` is unset or empty in the process running `dispatch` or `dispatcher` (or missing from the MCP client's `env` block). |
| `Could not load config at ...` | Config path missing, invalid JSON/schema, or wrong precedence (`--config` > `BABOJUBUS_CONFIG` > platform default). |
| Tasks stay `queued` while Dot is reachable | Check whether the worker already holds 6 active unexpired leases across all batches, or whether the worker or HTTPS proxy/tunnel service stopped. |
