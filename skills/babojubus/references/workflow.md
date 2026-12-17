# Multiple tasks in a shared POSIX directory

The additional Git lookups below pin the same revisions across separate prepare calls. Use a trusted Git binary. Preparation and submission are **separate steps**. For prepare-only requests report paths and stop.

```bash
(
  set -euo pipefail
  umask 077
  git_cmd=(env -i PATH="$PATH" GIT_CONFIG_GLOBAL=/dev/null GIT_CONFIG_NOSYSTEM=1 GIT_TERMINAL_PROMPT=0 git --no-replace-objects)

  work="$(mktemp -d "${TMPDIR:-/tmp}/babojubus.XXXXXXXX")"
  chmod 700 "$work"
  echo "Prepared task directory: $work" >&2

  repo_root="$("${git_cmd[@]}" -C "$target_dir" rev-parse --show-toplevel)"
  base="$("${git_cmd[@]}" -C "$repo_root" rev-parse --verify --end-of-options "${base_ref}^{commit}")"
  head="$("${git_cmd[@]}" -C "$repo_root" rev-parse --verify --end-of-options "${head_ref}^{commit}")"

  # Prepare 1–6 UTF-8 tasks in order (single-task runs write task-1.json; append more for multi-task batches).
  printf '%s\n' "$first_instruction" > "$work/task-1.md"
  "$cli" --json-errors prepare --repo "$repo_root" \
    --project "$project" --role reviewer --effort high --instruction-file "$work/task-1.md" \
    --base "$base" --head "$head" --include="$first_file" > "$work/task-1.json"

  task_files=("$work/task-1.json")
  if [ -n "${second_file:-}" ]; then
    printf '%s\n' "$second_instruction" > "$work/task-2.md"
    "$cli" --json-errors prepare --repo "$repo_root" \
      --project "$project" --role reviewer --effort high --instruction-file "$work/task-2.md" \
      --base "$base" --head "$head" --include="$second_file" > "$work/task-2.json"
    task_files+=("$work/task-2.json")
  fi
  for f in "${task_files[@]}"; do
    echo "Prepared task file: $f" >&2
  done
)
```
