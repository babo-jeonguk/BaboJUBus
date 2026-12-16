# BaboJUBus Workflow & Recovery Reference

Concrete recipes, OS config paths, and diagnostics bundled with [SKILL.md](../SKILL.md).

## 1. Retry-safe CLI recipe (single or multi-task)

Save every prepared task JSON (including single-task runs) into a private directory (`umask 077`, `chmod 700`), announce its path immediately on stderr (so even an early interrupt reveals where files live), and write a recovery manifest (`bindings.txt`) before dispatching. Remove the directory **only after `dispatch` succeeds**. On an explicit conflict, signal interruption, or unresolved failure, preserve the private directory so you can reconcile or replay the exact original payloads without regenerating them.

```bash
(
  set -euo pipefail
  umask 077
  work="$(mktemp -d "${TMPDIR:-/tmp}/babojubus.XXXXXXXX")"
  chmod 700 "$work"
  echo "Prepared task directory: $work" >&2

  repo_root="$(git -C "$target_dir" rev-parse --show-toplevel)"
  base="$(git --no-replace-objects -C "$repo_root" rev-parse --verify --end-of-options "${base_ref}^{commit}")"
  head="$(git --no-replace-objects -C "$repo_root" rev-parse --verify --end-of-options "${head_ref}^{commit}")"

  # Prepare 1–6 tasks in order (single-task runs write task-1.json; append more for multi-task batches).
  printf '%s\n' "$first_instruction" > "$work/task-1.md"
  "$cli" prepare --repo "$repo_root" \
    --project "$project" --role reviewer --effort high --instruction-file "$work/task-1.md" \
    --base "$base" --head "$head" --include="$first_file" > "$work/task-1.json"

  task_files=("$work/task-1.json")
  if [ -n "${second_file:-}" ]; then
    printf '%s\n' "$second_instruction" > "$work/task-2.md"
    "$cli" prepare --repo "$repo_root" \
      --project "$project" --role reviewer --effort high --instruction-file "$work/task-2.md" \
      --base "$base" --head "$head" --include="$second_file" > "$work/task-2.json"
    task_files+=("$work/task-2.json")
  fi

  # Write recovery manifest (launcher, config, batch, worker, channel, ordered task files) before dispatch.
  channel="${channel:-auto}"
  {
    printf 'cli=%s\nconfig=%s\nbatch_id=%s\nworker=%s\nchannel=%s\n' \
      "$cli" "$config" "$batch_id" "$worker" "$channel"
    for f in "${task_files[@]}"; do
      printf 'task=%s\n' "$f"
    done
  } > "$work/bindings.txt"

  task_args=()
  for f in "${task_files[@]}"; do
    task_args+=(--task "$f")
  done

  attempt=1
  max_attempts=2
  while true; do
    if "$cli" --config "$config" dispatch "$batch_id" --worker "$worker" \
      --channel "$channel" "${task_args[@]}" > "$work/dispatch.out" 2> "$work/dispatch.err"; then
      cat "$work/dispatch.out"
      rm -rf "$work"
      exit 0
    fi

    # Command substitution strips trailing newlines (use cmp for byte-exact matching if needed).
    err="$(cat "$work/dispatch.err")"
    printf '%s\n' "$err" >&2

    # Never treat status existence as proof of this submission; fail immediately on conflicts.
    if [ "$err" = "This batch ID was already used for a different submission." ]; then
      echo "Batch ID conflict for $batch_id; preserved payloads and manifest in $work for inspection or explicit cleanup." >&2
      exit 1
    fi

    if [ "$attempt" -ge "$max_attempts" ]; then
      echo "Dispatch unresolved after $attempt attempts; preserved original payloads and manifest in $work." >&2
      echo "Replay the exact same dispatch arguments or remove $work after confirming/abandoning $batch_id." >&2
      exit 1
    fi

    # Identical replay lets the server verify submission_hash against the exact original payloads.
    attempt=$((attempt + 1))
    sleep 2
  done
)
```

- **Why replay `dispatch` instead of treating `status` as success:** `dispatch` verifies `submission_hash` over `(worker, tasks, channel)`. A succeeding `status "$batch_id"` only proves *some* batch with that ID exists—it can belong to a different payload.
- **Checking `status` as an auxiliary diagnostic:** Never use `grep -qx` on stderr (a mixed multi-line error containing `Unknown batch.` on one line would falsely match). Compare the full stderr output (`[ "$(cat "$work/status.err")" = "Unknown batch." ]`, noting `$(...)` strips trailing newlines; use `cmp` if byte-exact checking is needed). Remember `status` expires stale claims globally and clears their `progress`.

## 2. MCP payload preparation (`bridge_batch_send`)

1. Create a private directory (`umask 077`, `chmod 700`), announce its path immediately, and run `"$cli" prepare ... > "$work/task-1.json"` (1–6 tasks, using `--end-of-options` for dynamic refs and `--include="$path"`).
2. Write a recovery manifest (`$work/bindings.txt`) recording the trusted MCP server identity (`dot-bridge-dispatcher`), `batch_id`, `worker`, `channel`, and ordered task JSON paths before submitting.
3. Parse each file into a JSON object, keeping the parsed list and `$work` intact until submission succeeds or is explicitly abandoned.
4. Call `bridge_batch_send(batch_id=..., worker=..., tasks=[obj1, obj2, ...], channel="auto")` with the exact parsed objects in order.
5. On an explicit conflict (`This batch ID was already used for a different submission.`), stop immediately and do not treat `bridge_batch_status(batch_id)` as success.
6. On an uncertain error or timeout, replay `bridge_batch_send` on the **same MCP server** with the identical `batch_id`, `worker`, `channel`, and exact original objects so the server verifies `submission_hash` (do not fall back to CLI).
7. Delete `$work` only after submission succeeds or the user explicitly abandons it.

## 3. Platform config precedence and discovery

CLI runtime precedence (`dispatcher`, `worker`, `dispatch`, `status`; `prepare` needs no config):

| Priority | Source | Notes |
| --- | --- | --- |
| 1 | Global `--config PATH` (before subcommand) | Relative paths anchor lexically to caller CWD. |
| 2 | `BABOJUBUS_CONFIG` env var | Must be an absolute path after optional current-user `~` expansion. |
| 3 (Linux/WSL) | `$XDG_CONFIG_HOME/babojubus/config.json` or `~/.config/babojubus/config.json` | Empty or relative `XDG_CONFIG_HOME` falls back to `~/.config`. |
| 3 (macOS) | `~/Library/Application Support/babojubus/config.json` | User Application Support directory. |
| 3 (Windows) | `%APPDATA%\babojubus\config.json` | Falls back to `<home>\AppData\Roaming\babojubus\config.json` if `APPDATA` is unset/empty. |

- `./.babojubus/config.json` is never probed implicitly, and missing or invalid configs never fall back.
- For MCP (`dot-bridge-dispatcher`), auto-accept **only** a literal **absolute** `--config` (ahead of a literal **absolute** `BABOJUBUS_CONFIG`) from authorized registration metadata. Ask the user if the server config is relative, `~`-prefixed, hidden, wrapped, or conflicting, because the live server's CWD/home may differ from your shell.

## 4. Delivery states and error recovery

| Symptom / State | Meaning & Safe Action |
| --- | --- |
| `notification.state == "accepted"` | Transport acknowledged the notice. The answer is reported separately. Poll task `state` until `completed`, `unverified`, or `blocked`, within the wait bound. |
| `notification.state == "sending"` | Delivery was claimed and may still be in flight or interrupted. Inspect status or delivery/webhook/mail logs before calling `bridge_ring_doorbell` with a new `request_id`. |
| `notification.state == "uncertain"` | Transport timed out or returned an ambiguous result. Tasks remain `queued`. Check status; ring with a fresh `request_id` only if tasks remain unclaimed. |
| `notification.state == "failed"` | Transport attempt failed (e.g., missing SMTP credential or webhook error). Tasks remain `queued`. Fix transport config/env and ring with a fresh `request_id`. |
| `notification.state == "disabled"` | Zero transport attempts (`channel="none"`, or neither SMTP nor an active MCP Events subscription exists). For `channel="none"`, ask Dot directly to claim—do not ring implicitly or poll indefinitely. |
| Task `state == "completed"` | Worker reports an answer with verified matching execution evidence. Read `result.body` for findings. |
| Task `state == "unverified"` | Worker produced an answer with missing, partial, or mismatched execution evidence. Read `result.body` for both the answer and the evidence gaps. |
| Task `state == "blocked"` | Worker could not produce the requested answer. Read `result.body` for the blocker and any partial findings. Legacy `blocked` results may contain full findings. |
| `Unknown worker.` after `add_instruction` / `reassign_task` | Task change and notice IDs already committed, but the worker entry was removed. Have the operator restore the original worker binding and reload the dispatcher, then replay the identical `request_id` and arguments. Note both follow-up tools notify via `auto` regardless of the batch's original channel. |
| Tasks stay `queued` while Dot is active | Check whether the worker already holds 6 active unexpired leases across all batches, or whether the worker service or HTTPS tunnel is offline. |
| `No SMTP credential is configured` | Set the env var named in `smtp.password_env_by_sender` to a non-empty value in the process running `dispatch` or `dispatcher` (MCP client `env` block). |

Terminal tasks are ineligible for follow-ups, reassignment, and automatic retries. A fresh review requires a new authorized batch.
