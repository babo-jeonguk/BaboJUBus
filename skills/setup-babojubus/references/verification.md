# Verify the connection

## Layer 1a — static checks

Use the trusted absolute launcher. Omit the config option for default discovery.

`PYTHONDONTWRITEBYTECODE=1 "$cli" --json-errors --config "$config" doctor --json`

On native Windows use PowerShell `& $cli --json-errors --config $config doctor --json`. Check the Windows service configuration separately from WSL.

Check the path, permissions and schema. Exit 1 includes failed checks. For OAuth verify the target ID in `oauth_workers`. SMTP checks describe the current process. Skipped checks remain unverified.

### Worker labels and the default

With several accounts, give each Worker a label and choose a default if the owner wants one. Edit the private config and keep its other settings, path and permissions.

```json
{
  "default_worker": "personal-dot",
  "workers": {
    "personal-dot": {"display_name": "Personal", "token_env": "PERSONAL_DOT_TOKEN"},
    "work-dot": {"display_name": "Work", "token_env": "WORK_DOT_TOKEN"}
  }
}
```

- `display_name` is optional text beside the ID. Use an alias, never an email address or other personal data. Labels never select a Worker.
- `default_worker` is for standalone configs. On a node, set [`remote.default_worker`](remote.md#connect-a-dispatcher) instead. The operator sets the labels on the Hub.
- Upgrade every program that reads this config before adding either key. Earlier releases reject both, even as `null`. Remove them before a rollback.

Check after setting, changing or clearing the default. To clear it, remove the key or set it to `null`.

```sh
"$cli" --json-errors --config "$config" doctor --json
"$cli" --json-errors --config "$config" workers list --json
"$cli" --json-errors --config "$config" workers resolve
```

`doctor` shows the ID as `standalone_default_worker` or `remote_default_worker`. `DEFAULT_WORKER_NOT_REGISTERED` means that the standalone default names no Worker in this config. `--worker` overrides the default for one submission and never changes it.

| Default | `workers list --json` | `workers resolve` |
| --- | --- | --- |
| Set or changed | `default_missing: false`, and `suspended: false` for that Worker | The ID with `standalone_default` or `remote_default` |
| Cleared, one Worker registered | `default_worker: null` | The ID with `sole_registered` |
| Cleared, several registered | `default_worker: null` | `WORKER_REQUIRED`, which is correct here |

The commands read the file as it is now. With approval, restart a running standalone Dispatcher and Worker to apply the change there. Then compare `bridge_list_workers` on that connection. A remote Dispatcher needs no restart.

## Layer 1b — local startup

Reuse a running worker. Otherwise confirm the database path and approval to initialize it, then start the [worker](connection.md) on a free port. Verify the intended bind (default `127.0.0.1:8731`, configurable via `--host` and `--port`) and check for configuration or authentication errors.

Bearer mode accepts only `127.0.0.1`, `::1` (including equivalent IPv6 forms) or case-insensitive `localhost`. Use `--oauth` for every other bind, including other loopback addresses and DNS aliases.

## Layers 2 and 3 — approved live tests

Use POSIX or WSL with a verified connection to the intended queue. For a Windows-only queue, report live tests as unverified. Use a nonsensitive snapshot only. Each run queues a real task. Status expires stale claims globally. Keep the same launcher, config, worker and batch ID throughout each run.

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

3. For `channel="none"` expect a disabled notice. Ask Dot to claim this batch manually. Confirm a claim and response within a bounded wait.

```sh
"$cli" --json-errors --config "$config" status "$batch_id"
```

4. For Layer 3 after a successful manual round trip, repeat preparation, manifest inspection and submission with a fresh directory, new batch ID and `channel=auto`. Check the expected SMTP or MCP Events receipt separately from the response.

```sh
"$cli" --json-errors --config "$config" status "$batch_id" --wait 120
```

Read `result.body` for completed, unverified and blocked tasks. Report delivery, answer and execution evidence separately. A blocked model run can still confirm a successful round trip. Preserve unresolved files and check the original batch after a notice failure.

### Two accounts

This checks that two Dot accounts stay apart. It needs approval, a test queue and two Workers that sign in with different ChatGPT accounts. Two Worker IDs for one account prove nothing. On a Hub, use a second enrolled node as well.

1. Confirm with the operator that each Worker ID belongs to its own account and has a working notification channel. Set the default to the first account and verify it [as above](verification.md#worker-labels-and-the-default). On a second node, check that its own default did not change.
2. Prepare three nonsensitive tasks with different markers and a fresh batch ID each. Before every submission show the exact Worker ID and destination.

   | Batch | Worker | Expected `worker` in the receipt |
   | --- | --- | --- |
   | 1 | Omit `--worker` when recording the manifest | First account |
   | 2 | `--worker` with the ID of the second account | Second account |
   | 3 | Omit `--worker` again | First account |

3. After batch 2 confirm that the config file and `workers resolve` are unchanged.
4. For each batch, record in both accounts whether a notice arrived. Only the assigned account may receive one.
5. Read `status` and take the batch reference from `task_id`, the part before the last `:`. Before the assigned account claims, ask the other account to claim that reference. It must receive no task. Then let the assigned account claim and answer.
6. Read `status` for all three batches from the submitting config. On a second node the same batch IDs must be unknown.

Record receipts, notices, claims and answers separately. If an account, a notice or a claim could not be checked, report this test as unverified.

## Layer 4 — service restart

With approval and no active work, restart installed worker and proxy services. Confirm local health and HTTPS reachability.

## Failure diagnostics

| Symptom | Root cause & action |
| --- | --- |
| HTTP `401 Unauthorized` on `/mcp` | OAuth token verification failed. Verify `RS256` signature, `iss == oauth.issuer`, `aud == oauth.resource_url`, `scope` includes `oauth.scope`, unexpired `exp`, token size `<= 16 KiB`, and `sub == workers.<id>.oauth_subject`. |
| HTTP `421` / invalid `Host` header | Worker DNS rebinding protection rejects a `Host` header (including port) that is not one of the allowed authorities. Compare the forwarded `Host` and port with the allowed authorities in [the Connection guide](connection.md). A wildcard listener (`0.0.0.0` or `::`) does not authorize a wildcard `Host` authority. Configure the HTTPS reverse proxy or tunnel to forward an allowed authority. |
| `notification.state == "disabled"` | Zero transport attempts: `channel="none"` was requested, the Hub operator suspended the worker, or neither SMTP (`smtp` + `dot_email` + `owner_email`) nor an active MCP Events subscription exists for the worker. Read the detail. Fix configuration, confirm Dot subscribed to `bridge.work_available` or ask the operator about the suspension. |
| `notification.state == "sending"` | Delivery was claimed and may still be in flight or was interrupted (duplicate-delivery risk). Inspect status and webhook/mail server logs before ringing with a new `request_id`. |
| `No SMTP credential is configured` | The env var named in `smtp.password_env_by_sender` is unset or empty in the process running `dispatch` or `dispatcher` (or missing from the MCP client's `env` block). |
| `Could not load config at ...` | Config path missing, invalid JSON/schema, or wrong precedence (`--config` > `BABOJUBUS_CONFIG` > platform default). No silent fallback occurs. |
| Tasks stay `queued` while Dot is reachable | Check whether the worker already holds 6 active unexpired leases across all batches, or whether the worker or HTTPS proxy/tunnel service stopped. |
