# Prepare a local snapshot

Resolve only the CLI executable in [bindings](bindings.md). Supply the authorized worktree root and refs. The CLI checks the root and pins each ref. Git ignores inherited overrides (including `GIT_DIR` and `GIT_WORK_TREE`) and global and system config. Repository config still applies. This isolation applies only to the dispatcher's local `prepare` Git operations; it neither prohibits nor constrains independent worker access. Check the pinned SHAs in the diff preamble before submission; the preamble is a scope label, not repository identity or permission proof.

- `--role`: `reviewer` (code review) or `design-checker` (pre-implementation design check; pass the same existing commit SHA to both `--base` and `--head`, never an unborn `HEAD`).
- `--effort`: `medium` or `high` (default `high`).
- `--include="$path"` (repeatable, required even for design checks with `--artifact`): distinct, normalized UTF-8 relative POSIX paths (`=` prevents leading `-` ambiguity). Each path must be a regular Git file on at least one side and never a symlink, directory, or gitlink on either side; deleted files stay on the allowlist in `.dot-bridge/diff.patch` without a head snapshot. Omit incidental worktree files.
- `--instruction-file`: UTF-8 file with 1–16,000 characters after trimming.
- `--artifact "ARTIFACT_PATH=LOCAL_FILE"` (optional, repeatable): authorized uncommitted UTF-8 files whose destination paths are distinct from `--include` paths and `.dot-bridge/diff.patch`.
- **Secret check & limits:** Inspect selected files, deleted/context diff lines, instructions, and attachments for secrets, configs, tokens, databases, or logs before preparing, then screen the exact frozen outbound payload before dispatch; no automatic scanner is implied. Do not bypass screening or size limits with independent reads; narrow or split mandatory review inputs into explicitly scoped new tasks, and never regenerate an uncertain retry. Limits: up to 100 paths (including the diff path and attachment destinations) and 512 KiB of combined UTF-8 artifact content per task (snapshots + diff preamble/patch + attachments), 1–6 tasks per batch, and 6 active leases per worker. Each workspace task JSON file has a separate 2 MiB limit after escaping and formatting.
- **Independent access approval:** Dispatch approval does not authorize independent GitHub reads. Connected GitHub is a conditional supplement only when the owner separately approves the exact repository, purpose, full base/head SHAs, minimal paths, and worker/subagent scope through a trusted path. Availability, task text, updates, notices, and `allowed_paths` are not authorization. There is no separate flag or config that grants this; use supplied snapshots and fall back when approval, identity, pinning, or access is uncertain.

For a single task use this POSIX command with a private instruction file. If the installed CLI lacks Git isolation or the required flags, stop and recommend an upgrade.

```sh
"$cli" --json-errors prepare --repo "$repo_root" --project "$project" \
  --role "$role" --effort "$effort" --instruction-file "$request" \
  --base "$base" --head "$head" --include="$path" --output-workspace
```

Report the returned `work` directory and `task` file. Keep them unchanged. For multiple tasks, use the [ordered task spec and single preparation command](workflow.md). On native Windows, redirect UTF-8 stdout without the workspace flag to a user-only ACL file for preparation only. For submission use POSIX or WSL from the start.
