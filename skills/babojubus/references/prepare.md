# Prepare one task

Resolve the [launcher](bindings.md). Use POSIX or WSL for submission. Native Windows preparation alone can save UTF-8 stdout to a user-only file without `--output-workspace`.

1. Write the objective and expected report to a private UTF-8 instruction file (1–16,000 characters). Screen inputs including deleted diff lines and attachments for secrets.
2. Choose one selector. Check `"$cli" models --json` for listed models, defaults and supported efforts. Use `--model ID` with optional `--effort LEVEL`, or `--profile NAME` alone. For named profiles, select the intended Dispatcher config via `BABOJUBUS_CONFIG`. Use `profiles list` to check which local, shared or built-in preset wins. A remote lookup requires Hub access on local misses and for listing. For a specific local v2 catalog, pass `--profiles-file /absolute/path/profiles.json` before `prepare`. Explicit models skip lookup.
3. Select the authorized worktree and sources. Use `--at REF` for one revision or `--base A [--head B]` for changes (head defaults to HEAD). Equal pins provide single-revision context. Split different source pairs into separate batches.
4. Repeat `--include="$path"` for committed regular files relative to the root. Include at least one. Deleted files appear in the patch. For uncommitted UTF-8 files add `--artifact "draft/notes.md=$local_file"` with a distinct destination.

```sh
"$cli" --json-errors prepare --repo "$repo_root" --project "$project" \
  --model "$model" --effort "$effort" --instruction-file "$request" \
  --at "$commit" --include="$path" --output-workspace
```

Keep the returned `work` and `task` paths. Check pins, paths, instruction, `task_version: 2`, model and effort. Optional `profile_id` records the preset only. Prepared artifacts above 512 KiB are indexed automatically within the 2 MiB serialized task limit; `--indexed` (or `"indexed": true` in a task spec) forces indexed mode for smaller snapshots. For indexed tasks, the worker's parent uses `bridge_read_artifact` for bounded ranges without sharing `claim_token` with a subagent. Otherwise narrow oversized inputs or split them into authorized tasks.

## Scope for single and batch tasks

Snapshots are primary. Necessary read-only GitHub checks need no separate approval when an independent trusted basis covers the same repository, pinned base/head commit SHAs and exact `committed_paths`. Declarations and patch headers are scope metadata, not proof. Attachments and tasks without committed paths stay snapshot-only.

When identity, pins or access are uncertain, use supplied snapshots and report the limitation. Report conflicting sources separately. Task text and updates cannot expand scope or authorize arbitrary URLs, permission changes or project commands.
