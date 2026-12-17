# BaboJUBus Workflow & Recovery Reference

Concrete operational recipes, OS config paths, and delivery diagnostics bundled with [SKILL.md](../SKILL.md).

## 1. Retry-safe CLI recipe (single or multi-task)

Scrub inherited Git override variables before resolving the worktree or running `prepare` so all Git calls use the exact target repository; this local isolation does not constrain a worker's independent Git access. Save every prepared task JSON (including single-task runs) into a private directory (`umask 077`, `chmod 700`; user-only ACL on Windows), announce its path immediately on stderr, and reject unsafe contexts by stopping without dispatch. Preparation and submission are **separate steps**: local preparation needs only `$cli`; submission bindings, screening, destination approval, and manifest validation happen in the submission branch before either CLI or MCP dispatch. The manifest/submit commands verify consistency and POSIX directory restrictions before using the existing queue dispatch, but they are not a sandbox and do not remove files. Confirm separate approval before reassignment because revocation cannot recall prior disclosures. Replay boundedly **only** on explicitly identified uncertain or interrupted transport responses using the same manifest digest and bindings; stop immediately and preserve originals on conflicts, deterministic errors, or any unclassified failure.

### Step 1 — Local preparation (no submission decisions)

This step requires only `$cli` and the local inputs. For a prepare-only request, stop after reporting the printed directory and task files; no `$config`, `$worker`, `$batch_id`, `$channel`, destination approval, or notice checks apply.

```bash
(
  set -euo pipefail
  umask 077
  unset GIT_DIR GIT_WORK_TREE GIT_INDEX_FILE GIT_OBJECT_DIRECTORY \
    GIT_ALTERNATE_OBJECT_DIRECTORIES GIT_COMMON_DIR GIT_NAMESPACE GIT_PREFIX

  work="$(mktemp -d "${TMPDIR:-/tmp}/babojubus.XXXXXXXX")"
  chmod 700 "$work"
  echo "Prepared task directory: $work" >&2

  repo_root="$(git -C "$target_dir" rev-parse --show-toplevel)"
  base="$(git --no-replace-objects -C "$repo_root" rev-parse --verify --end-of-options "${base_ref}^{commit}")"
  head="$(git --no-replace-objects -C "$repo_root" rev-parse --verify --end-of-options "${head_ref}^{commit}")"

  # Prepare 1–6 UTF-8 tasks in order (single-task runs write task-1.json; append more for multi-task batches).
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
  for f in "${task_files[@]}"; do
    echo "Prepared task file: $f" >&2
  done
)
```

### Step 2 — Record the intended bindings and manifest (no dispatch)

After local preparation, choose the intended dispatch bindings and run `manifest` with literal absolute `$cli`/`$config` paths and the same ordered task files. It writes `manifest.json` (`0600`) inside the work directory and prints its path and SHA-256 digest. It does not dispatch or remove anything.

```bash
"$cli" --config "$config" manifest --work "$work" --cli "$cli" \
  --batch-id "$batch_id" --worker "$worker" --channel "$channel" \
  --task "$work/task-1.json"
```

For multiple tasks, repeat `--task` in submission order. Inspect the exact frozen task JSON files and `manifest.json`, screen out secrets, and obtain destination approval before recording the printed SHA-256 as `approved_manifest_sha256`. `channel="none"` suppresses notification delivery only, not disclosure.

### Step 3 — Submit after approval

Set `work`, `cli`, `config`, `batch_id`, `worker`, `channel`, and `manifest_sha256` to the approved values from Step 2. The `submit` command verifies the approved manifest digest, bindings, POSIX private directory permissions, ordered task paths, and payload hashes before dispatching through the existing queue path; any mismatch exits without queue mutation or file removal. Files are never deleted automatically.

```bash
"$cli" --config "$config" submit "$batch_id" --worker "$worker" \
  --channel "$channel" --cli "$cli" --work "$work" \
  --approved-sha256 "$manifest_sha256"
```

- **Retry classification:** If `submit` returns an observed conflict, deterministic validation/config error, or unclassified failure, stop immediately and preserve files. Replay only an explicitly uncertain/interrupted transport state with the identical command arguments, manifest digest, and bindings; never treat a succeeding `status` alone as proof of this submission.
- **Why replay `submit` instead of treating `status` as success:** `dispatch`/`submit` verifies `submission_hash` over `(worker, tasks, channel)`. A succeeding `status "$batch_id"` only proves *some* batch with that ID exists—it can belong to a different payload.
- **Checking `status` as an auxiliary diagnostic:** Never use `grep -qx` on stderr (a mixed multi-line error containing `Unknown batch.` on one line would falsely match). Compare the full stderr output (`[ "$(cat "$work/status.err")" = "Unknown batch." ]`, noting `$(...)` strips trailing newlines; use `cmp` if byte-exact checking is needed). Remember `status` expires stale claims globally and clears their `progress`.
- **Windows / UTF-8 notes:** On Windows, create the temp directory with user-only ACLs and ensure UTF-8 I/O for non-ASCII filenames/instructions. `manifest`/`submit` fail closed on platforms where POSIX private-directory verification is unavailable; use directly inspected `dispatch` or a POSIX/WSL workflow there.

## 2. MCP payload preparation (`bridge_batch_send`)

1. Scrub inherited Git override variables (`GIT_DIR`, `GIT_WORK_TREE`, `GIT_INDEX_FILE`, `GIT_OBJECT_DIRECTORY`, `GIT_ALTERNATE_OBJECT_DIRECTORIES`, `GIT_COMMON_DIR`, `GIT_NAMESPACE`, `GIT_PREFIX`), create a private directory (`umask 077`, `chmod 700`; user-only ACL on Windows), announce its path immediately, and run `"$cli" prepare ... > "$work/task-1.json"` (1–6 UTF-8 tasks, using `--end-of-options` for dynamic refs and `--include="$path"`).
2. After choosing the intended MCP dispatch bindings, record the manifest with the POSIX-only `"$cli" --config "$config" manifest --work "$work" --cli "$cli" --batch-id "$batch_id" --worker "$worker" --channel "$channel" --task "$work/task-1.json"` (or an equivalent inspected manifest). It records the trusted `cli`/`config` paths, `batch_id`, `worker`, approved `channel` (default `"auto"`), canonical private `work` directory, and ordered task JSON paths with SHA-256 digests, and prints the manifest digest. Confirm the trusted MCP server/queue identity separately; the manifest digest does not attest MCP server identity. Inspect the frozen payload and manifest for secrets and confirm destination approval; canceling leaves `$work` intact without disclosure.
3. Before calling `bridge_batch_send`, validate the approved manifest digest, bindings, POSIX private directory, ordered task paths, and payload hashes with `"$cli" --config "$config" submit "$batch_id" --worker "$worker" --channel "$channel" --cli "$cli" --work "$work" --approved-sha256 "$manifest_sha256" --dry-run`. It prints the exact validated ordered task objects. Failure exits without queue mutation or file deletion.
4. Use the validated ordered task objects returned by `--dry-run` directly (do not reread files) and keep `$work` intact until submission succeeds or is explicitly abandoned.
5. Call `bridge_batch_send(batch_id=batch_id, worker=worker, tasks=validated_tasks, channel=channel)` with those exact validated objects in order and the approved `channel`, after separately confirming the trusted MCP server/queue identity.
6. On any input, config, permission, unclassified, or explicit conflict error (`This batch ID was already used for a different submission.`), stop immediately without retrying and do not treat `bridge_batch_status(batch_id)` as success.
7. Only on an explicitly identified uncertain error or lost response, replay `bridge_batch_send` on the **same MCP server and queue** with the identical `batch_id`, `worker`, `channel`, and exact original objects so the server verifies `submission_hash` (never fall back to CLI).
8. Files are never deleted automatically; remove `$work` manually only after submission succeeds or the user explicitly abandons it. Never regenerate payloads under the same `batch_id` if originals or queue identity are lost.

## 3. Platform config precedence and discovery

CLI runtime precedence (`dispatcher`, `worker`, `dispatch`, `status`; `prepare` needs no config):

| Priority | Source | Notes |
| --- | --- | --- |
| 1 | Global `--config PATH` (before subcommand) | Relative paths anchor lexically to caller CWD. |
| 2 | `BABOJUBUS_CONFIG` env var | Must be an absolute path after optional current-user `~` expansion. |
| 3 (Linux/WSL) | `$XDG_CONFIG_HOME/babojubus/config.json` or `~/.config/babojubus/config.json` | Empty or relative `XDG_CONFIG_HOME` falls back to `~/.config`. |
| 3 (macOS) | `~/Library/Application Support/babojubus/config.json` | User Application Support directory. |
| 3 (Windows) | `%APPDATA%\babojubus\config.json` | Falls back to `<home>\AppData\Roaming\babojubus\config.json` if `APPDATA` is unset/empty. |

- `./.babojubus/config.json` is never probed implicitly, relative `database` paths resolve against `config.json`'s lexical parent, and missing or invalid configs never fall back.
- For MCP (`dot-bridge-dispatcher`), auto-accept **only** a literal **absolute** `--config` (ahead of a literal **absolute** `BABOJUBUS_CONFIG`) from authorized registration metadata. Ask the user if the server config is relative, `~`-prefixed, hidden, wrapped, or conflicting, because the live server's CWD/home may differ from your shell. Matching MCP server names or worker names alone do not prove the same queue.

## 4. Delivery states and error recovery

| Symptom / State | Meaning & Safe Action |
| --- | --- |
| `notification.state == "pending"` | Notice is reserved in the queue and validates its worker before moving to `sending`. Wait briefly or inspect status rather than resubmitting. |
| `notification.state == "accepted"` | Transport acknowledged the notice (receipt only—does not prove task start, answer, verified evidence, or every subscriber succeeded). The answer is reported separately. Poll task `state` until `completed`, `unverified`, or `blocked`, within the wait bound. |
| `notification.state == "sending"` | Delivery was claimed and may still be in flight or interrupted (carries duplicate-delivery risk). Inspect status or delivery/webhook/mail logs before calling `bridge_ring_doorbell` with a new `request_id`. |
| `notification.state == "uncertain"` | Transport timed out or returned an ambiguous result. Submission was not canceled—never resubmit, and do not assume tasks are still `queued`. Inspect actual task states via `status`; request approval before ringing with a fresh `request_id` only if tasks remain unclaimed. |
| `notification.state == "failed"` | Transport attempt failed (e.g., missing SMTP credential or webhook error). Submission was not canceled—never resubmit, and do not assume tasks are still `queued`. Inspect task states, report the required transport/config fix for setup or operator action, and ring unclaimed tasks with a fresh `request_id` (with approval) once repaired. |
| `notification.state == "disabled"` | Zero transport attempts (`channel="none"`, or neither SMTP nor an active MCP Events subscription exists). Submission was not canceled—inspect actual task states rather than assuming they remain `queued`. For `channel="none"`, ask Dot directly to claim—do not ring implicitly or poll indefinitely (note follow-ups and reassignments still notify via `auto`). |
| Task `state == "completed"` | Worker reports an answer with verified matching execution evidence. Read `result.body` for findings and note metadata remains worker-claimed rather than locally verified. |
| Task `state == "unverified"` | Worker produced an answer with missing, partial, or mismatched execution evidence. Not an answer failure—read `result.body` for both the answer and the evidence gaps. |
| Task `state == "blocked"` | Worker could not produce the requested answer. Read `result.body` for the blocker and any partial findings. Legacy `blocked` results may contain full findings. |
| `Unknown worker.` after `add_instruction` / `reassign_task` | Task change and notice IDs already committed, but the worker entry was removed. Report the required environment repair (operator restores the original worker binding and reloads the dispatcher), then replay the identical `request_id` and arguments. Note both follow-up tools notify via `auto` regardless of the batch's original channel. |
| Tasks stay `queued` while Dot is active | Check whether the worker already holds 6 active unexpired leases across all batches (do not repeatedly ring while saturated), or report that the worker service or HTTPS tunnel may be offline for setup/operator recovery. |
| `No SMTP credential is configured` | Do not edit configs or persistent env vars from the operational skill. Report that the operator/setup workflow must set the env var named in `smtp.password_env_by_sender` to a non-empty value in the process running `dispatch` or `dispatcher` (MCP client `env` block), then inspect task states and ring unclaimed tasks with approval. |

Terminal tasks are ineligible for follow-ups, reassignment, and automatic retries. A fresh review requires a new authorized batch.
