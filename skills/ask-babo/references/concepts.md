# What reaches Dot

Local preparation saves a snapshot. Submission shares the instructions, selected files, patch and attachments with the assigned worker. Reassignment shares them again and cannot recall prior access.

- Use `--at HEAD` for one revision or `--base main --head HEAD` for changes. Equal pins show one revision regardless of profile.
- A v2 task's instruction defines the objective. A profile selects the requested model and effort. Check available direct selections with `babojubus models --json`.
- With `auto`, the standalone Dispatcher or Hub uses configured Dot Mail via SMTP or otherwise MCP Events. A failed attempt stays on that channel. With `none`, Dot must claim the queued batch manually.
- An accepted notice confirms transport only. Read the task answer separately. `completed` means the worker reports matching execution evidence, `unverified` includes an answer with incomplete or mismatched evidence, and `blocked` explains why the worker could not answer.

## Repository access

Snapshots are primary. Connected GitHub can supplement them with necessary read-only checks without a separate approval prompt when an independent trusted basis confirms the same repository, pinned commit SHAs and exact `committed_paths`. Path declarations alone prove nothing. Attachments and raw tasks without committed paths stay snapshot-only.

Worker OAuth authenticates the bridge. It grants no GitHub rights. If access or scope is unclear, use supplied snapshots and report the limitation.
