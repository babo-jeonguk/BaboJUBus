# BaboJUBus Workflow & Recovery Reference

Concrete operational recipes, OS config paths, and delivery diagnostics bundled with [SKILL.md](../SKILL.md).

## 1. Retry-safe CLI recipe (single or multi-task)

Scrub inherited Git override variables before resolving the worktree or running `prepare` so all Git calls use the exact target repository; this local isolation does not constrain a worker's independent Git access. Save every prepared task JSON (including single-task runs) into a private directory (`umask 077`, `chmod 700`; user-only ACL on Windows), announce its path immediately on stderr, reject embedded CR/LF in manifest bindings, and write a plain-data recovery manifest (`bindings.txt`—read as data only, never `source` or execute it) during the prepare-for-submission step. Preparation and submission are **separate steps**: before dispatch, screen the exact frozen task JSON (selected sources, deleted/context diff lines, instructions, identifiers, updates, attachments) for secrets and obtain destination approval; no automatic scanner is implied. Confirm separate approval before reassignment because revocation cannot recall prior disclosures. Remove the directory **only after** validated approval and `dispatch` succeeds; canceling before approval leaves the prepared files intact. Replay boundedly **only** on explicitly identified uncertain or interrupted transport responses; stop immediately and preserve originals on conflicts, deterministic errors, or any unclassified failure.

### Step 1 — Prepare and inspect (no dispatch)

For a prepare-only request, run only the `prepare` invocations and stop without creating a submission manifest or choosing `$config`, `$worker`, `$batch_id`, or `$channel`; no destination approval or notice checks are needed. When preparing for an intended submission, set the frozen bindings and use the recipe below to also record the work directory identity, task count, ordered task paths, and SHA-256 digests.

```bash
(
  set -euo pipefail
  umask 077
  unset GIT_DIR GIT_WORK_TREE GIT_INDEX_FILE GIT_OBJECT_DIRECTORY \
    GIT_ALTERNATE_OBJECT_DIRECTORIES GIT_COMMON_DIR GIT_NAMESPACE GIT_PREFIX

  hash_file() {
    if command -v sha256sum >/dev/null 2>&1; then
      sha256sum "$1" | awk '{print $1}'
    elif command -v shasum >/dev/null 2>&1; then
      shasum -a 256 "$1" | awk '{print $1}'
    else
      echo "No SHA-256 tool available (need sha256sum or shasum)." >&2
      return 1
    fi
  }

  work="$(mktemp -d "${TMPDIR:-/tmp}/babojubus.XXXXXXXX")"
  chmod 700 "$work"
  work="$(cd -P -- "$work" && pwd -P)"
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

  task_hashes=()
  for f in "${task_files[@]}"; do
    task_hashes+=("$(hash_file "$f")")
  done

  # Validate CR/LF-free bindings and write a plain-data recovery manifest (never execute or source it).
  channel="${channel:-auto}"
  for value in "$cli" "$config" "$batch_id" "$worker" "$channel" "$work" "${task_files[@]}" "${task_hashes[@]}"; do
    case "$value" in
      *$'\n'*|*$'\r'*)
        echo "Binding contains CR or LF; preserved prepared files in $work without dispatching." >&2
        exit 1
        ;;
    esac
  done
  {
    printf 'cli=%s\nconfig=%s\nbatch_id=%s\nworker=%s\nchannel=%s\nwork=%s\ntask_count=%s\n' \
      "$cli" "$config" "$batch_id" "$worker" "$channel" "$work" "${#task_files[@]}"
    for index in "${!task_files[@]}"; do
      printf 'task=%s\ntask_sha256=%s\n' "${task_files[$index]}" "${task_hashes[$index]}"
    done
  } > "$work/bindings.txt"
)
```

Stop here to inspect the exact frozen task JSON and manifest, screen out secrets, and obtain destination approval. To cancel, do not run Step 2; preserve `$work` or remove it only with explicit approval.

### Step 2 — Submit after approval

Supply the approved bindings (`work`, `cli`, `config`, `batch_id`, `worker`, `channel`) from the inspected approval context; never trust the manifest to choose the executable, config, destination, or directory. The recipe validates the private directory and manifest before dispatch, refuses any mismatch or changed payload without dispatching or removing files, and uses the supplied trusted CLI/config for the dispatch call. Cleanup happens only after all checks pass and `dispatch` succeeds.

```bash
(
  set -euo pipefail
  fail() {
    echo "$1" >&2
    exit 1
  }
  hash_file() {
    if command -v sha256sum >/dev/null 2>&1; then
      sha256sum "$1" | awk '{print $1}'
    elif command -v shasum >/dev/null 2>&1; then
      shasum -a 256 "$1" | awk '{print $1}'
    else
      echo "No SHA-256 tool available (need sha256sum or shasum)." >&2
      return 1
    fi
  }

  work="${work:?Set work to the prepared directory from Step 1.}"
  cli="${cli:?Set cli to the trusted approved CLI path.}"
  config="${config:?Set config to the trusted approved config path.}"
  batch_id="${batch_id:?Set batch_id to the approved value.}"
  worker="${worker:?Set worker to the approved value.}"
  channel="${channel:?Set channel to the approved value.}"

  for value in "$work" "$cli" "$config" "$batch_id" "$worker" "$channel"; do
    case "$value" in
      *$'\n'*|*$'\r'*) fail "Approved binding contains CR or LF." ;;
    esac
  done
  case "$work" in /*) ;; *) fail "work must be an absolute path." ;; esac
  case "$cli" in /*) ;; *) fail "cli must be an absolute path." ;; esac
  case "$config" in /*) ;; *) fail "config must be an absolute path." ;; esac
  [ -d "$work" ] && [ ! -L "$work" ] && [ -O "$work" ] || fail "work must be a private directory owned by the current user (not a symlink)."
  [ -f "$cli" ] && [ -x "$cli" ] || fail "cli must be an executable file."
  [ -f "$config" ] || fail "config must be a regular file."
  work_real="$(cd -P -- "$work" && pwd -P)"
  [ -n "$work_real" ] && [ "$work_real" != "/" ] || fail "Refusing unsafe work directory."
  manifest="$work_real/bindings.txt"
  [ -f "$manifest" ] && [ ! -L "$manifest" ] && [ -O "$manifest" ] || fail "Missing private bindings manifest."
  [ -n "$(tail -c 1 "$manifest")" ] && fail "Manifest lacks a trailing newline (truncated record)."

  manifest_cli="" manifest_config="" manifest_batch_id="" manifest_worker="" manifest_channel=""
  manifest_work="" manifest_task_count=""
  seen_cli=0 seen_config=0 seen_batch_id=0 seen_worker=0 seen_channel=0 seen_work=0 seen_task_count=0
  task_files=() task_hashes=() pending_task=""
  while IFS= read -r line; do
    case "$line" in *=*) ;; *) fail "Malformed manifest record." ;; esac
    key="${line%%=*}"
    value="${line#*=}"
    case "$value" in *$'\r'*|*$'\n'*) fail "Manifest record contains CR or LF." ;; esac
    case "$key" in
      cli)
        [ "$seen_cli" -eq 0 ] || fail "Duplicate manifest key: cli"
        seen_cli=1; manifest_cli="$value"
        ;;
      config)
        [ "$seen_config" -eq 0 ] || fail "Duplicate manifest key: config"
        seen_config=1; manifest_config="$value"
        ;;
      batch_id)
        [ "$seen_batch_id" -eq 0 ] || fail "Duplicate manifest key: batch_id"
        seen_batch_id=1; manifest_batch_id="$value"
        ;;
      worker)
        [ "$seen_worker" -eq 0 ] || fail "Duplicate manifest key: worker"
        seen_worker=1; manifest_worker="$value"
        ;;
      channel)
        [ "$seen_channel" -eq 0 ] || fail "Duplicate manifest key: channel"
        seen_channel=1; manifest_channel="$value"
        ;;
      work)
        [ "$seen_work" -eq 0 ] || fail "Duplicate manifest key: work"
        seen_work=1; manifest_work="$value"
        ;;
      task_count)
        [ "$seen_task_count" -eq 0 ] || fail "Duplicate manifest key: task_count"
        seen_task_count=1; manifest_task_count="$value"
        ;;
      task)
        [ -z "$pending_task" ] || fail "Task record is missing its SHA-256."
        task_files+=("$value"); pending_task="$value"
        ;;
      task_sha256)
        [ -n "$pending_task" ] || fail "SHA-256 record has no preceding task."
        task_hashes+=("$value"); pending_task=""
        ;;
      *) fail "Unexpected manifest key: $key" ;;
    esac
  done < "$manifest"
  [ -z "$pending_task" ] || fail "Task record is missing its SHA-256."
  for seen in "$seen_cli" "$seen_config" "$seen_batch_id" "$seen_worker" "$seen_channel" "$seen_work" "$seen_task_count"; do
    [ "$seen" -eq 1 ] || fail "Manifest is missing a required binding key."
  done
  case "$manifest_task_count" in [1-6]) ;; *) fail "task_count must be an integer from 1 to 6." ;; esac
  [ "${#task_files[@]}" -eq "$manifest_task_count" ] || fail "Manifest task count does not match task_count."
  [ "${#task_hashes[@]}" -eq "$manifest_task_count" ] || fail "Manifest hash count does not match task_count."
  [ "$manifest_cli" = "$cli" ] || fail "Approved cli does not match the manifest."
  [ "$manifest_config" = "$config" ] || fail "Approved config does not match the manifest."
  [ "$manifest_batch_id" = "$batch_id" ] || fail "Approved batch_id does not match the manifest."
  [ "$manifest_worker" = "$worker" ] || fail "Approved worker does not match the manifest."
  [ "$manifest_channel" = "$channel" ] || fail "Approved channel does not match the manifest."
  [ "$manifest_work" = "$work_real" ] || fail "Approved work directory does not match the manifest."
  case "$channel" in auto|smtp|events|none) ;; *) fail "Approved channel is invalid." ;; esac

  seen_paths=" "
  for index in "${!task_files[@]}"; do
    task="${task_files[$index]}"
    hash="${task_hashes[$index]}"
    case "$task" in "$work_real"/*) ;; *) fail "Task path is outside the approved work directory." ;; esac
    case "$task" in *$'\n'*|*$'\r'*|*/../*|*/..|../*|..|*//*) fail "Task path is malformed." ;; esac
    case " $seen_paths " in *" $task "*) fail "Duplicate task path in manifest." ;; esac
    seen_paths="$seen_paths$task "
    case "$hash" in ''|*[!0-9a-f]*) fail "Task SHA-256 is malformed." ;; esac
    [ "${#hash}" -eq 64 ] || fail "Task SHA-256 has the wrong length."
    [ -f "$task" ] && [ ! -L "$task" ] && [ -O "$task" ] || fail "Task file is missing, symlinked, or not owned by the current user."
    parent_real="$(cd -P -- "$(dirname "$task")" && pwd -P)"
    [ "$parent_real" = "$work_real" ] || fail "Task path is outside the approved work directory."
    actual_hash="$(hash_file "$task")" || fail "Cannot hash task file."
    [ "$actual_hash" = "$hash" ] || fail "Task payload changed after approval."
  done

  task_args=()
  for f in "${task_files[@]}"; do
    task_args+=(--task "$f")
  done

  attempt=1
  max_attempts=2
  while true; do
    if "$cli" --config "$config" dispatch "$batch_id" --worker "$worker" \
      --channel "$channel" "${task_args[@]}" > "$work_real/dispatch.out" 2> "$work_real/dispatch.err"; then
      cat "$work_real/dispatch.out"
      rm -rf -- "$work_real"
      exit 0
    fi

    # Command substitution strips trailing newlines (use cmp for byte-exact matching if needed).
    err="$(cat "$work_real/dispatch.err")"
    printf '%s\n' "$err" >&2

    # Never treat status existence as proof of this submission; fail immediately on conflicts (even with warnings).
    case "$err" in
      *"This batch ID was already used for a different submission."*)
        echo "Batch ID conflict for $batch_id; preserved payloads and manifest in $work_real for inspection or explicit cleanup." >&2
        exit 1
        ;;
    esac

    # Retry ONLY on an exact, explicitly confirmed uncertain/interrupted transport diagnostic;
    # stop immediately on empty stderr, mixed diagnostics, or any unclassified error.
    if [ "$err" != "Temporary transport interruption." ]; then
      echo "Non-retryable or unclassified dispatch error for $batch_id; preserved payloads and manifest in $work_real." >&2
      exit 1
    fi

    if [ "$attempt" -ge "$max_attempts" ]; then
      echo "Dispatch unresolved after $attempt attempts; preserved original payloads and manifest in $work_real." >&2
      echo "Replay the exact same dispatch arguments or remove $work_real after confirming/abandoning $batch_id." >&2
      exit 1
    fi

    # Identical replay lets the server verify submission_hash against the exact original payloads.
    attempt=$((attempt + 1))
    sleep 2
  done
)
```

- **Retry classification:** Use structured error classification or an exact full-diagnostic match for a confirmed transport interruption; never retry on empty stderr, partial substring matches, mixed diagnostics, or unclassified errors (always preserve `$work` and stop immediately).
- **Why replay `dispatch` instead of treating `status` as success:** `dispatch` verifies `submission_hash` over `(worker, tasks, channel)`. A succeeding `status "$batch_id"` only proves *some* batch with that ID exists—it can belong to a different payload.
- **Checking `status` as an auxiliary diagnostic:** Never use `grep -qx` on stderr (a mixed multi-line error containing `Unknown batch.` on one line would falsely match). Compare the full stderr output (`[ "$(cat "$work/status.err")" = "Unknown batch." ]`, noting `$(...)` strips trailing newlines; use `cmp` if byte-exact checking is needed). Remember `status` expires stale claims globally and clears their `progress`.
- **Windows / UTF-8 notes:** On Windows, create the temp directory with user-only ACLs, ensure UTF-8 I/O for non-ASCII filenames/instructions, and read `bindings.txt` strictly as key-value data.

## 2. MCP payload preparation (`bridge_batch_send`)

1. Scrub inherited Git override variables (`GIT_DIR`, `GIT_WORK_TREE`, `GIT_INDEX_FILE`, `GIT_OBJECT_DIRECTORY`, `GIT_ALTERNATE_OBJECT_DIRECTORIES`, `GIT_COMMON_DIR`, `GIT_NAMESPACE`, `GIT_PREFIX`), create a private directory (`umask 077`, `chmod 700`; user-only ACL on Windows), announce its path immediately, and run `"$cli" prepare ... > "$work/task-1.json"` (1–6 UTF-8 tasks, using `--end-of-options` for dynamic refs and `--include="$path"`).
2. Validate bindings are CR/LF-free and write a plain-data recovery manifest (`$work/bindings.txt`—never executed) recording the trusted CLI/config or MCP server identity (`dot-bridge-dispatcher`), confirmed queue/config identity, `batch_id`, `worker`, approved `channel` (default `"auto"`), canonical private `work` directory, `task_count`, and ordered task JSON paths with SHA-256 digests before submitting. Before either dispatch mechanism, reject malformed, truncated, duplicate-key, or mismatched manifests and changed payloads without dispatching or deleting files.
3. Inspect the exact frozen task objects for secrets and confirm destination approval before submitting; canceling leaves `$work` intact without disclosure.
4. Parse each file into a JSON object (UTF-8), keeping the parsed list and `$work` intact until submission succeeds or is explicitly abandoned.
5. Call `bridge_batch_send(batch_id=batch_id, worker=worker, tasks=[obj1, obj2, ...], channel=channel)` with the exact parsed objects in order and the approved `channel`.
6. On any input, config, permission, unclassified, or explicit conflict error (`This batch ID was already used for a different submission.`), stop immediately without retrying and do not treat `bridge_batch_status(batch_id)` as success.
7. Only on an explicitly identified uncertain error or lost response, replay `bridge_batch_send` on the **same MCP server and queue** with the identical `batch_id`, `worker`, `channel`, and exact original objects so the server verifies `submission_hash` (never fall back to CLI).
8. Delete `$work` only after submission succeeds or the user explicitly abandons it. Never regenerate payloads under the same `batch_id` if originals or queue identity are lost.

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
