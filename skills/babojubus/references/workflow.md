# Prepare multiple tasks together

Preparation and submission are **separate steps**. For prepare-only requests, report the returned paths and stop.

On POSIX or WSL, create a private UTF-8 JSON file, such as `tasks.json`, with 1–6 task specs in submission order. Use unique keys in every object, including nested attachments.

```json
[
  {
    "project": "example",
    "role": "reviewer",
    "instruction_file": "app-review.md",
    "include": ["src/app.py"]
  },
  {
    "project": "example",
    "role": "design-checker",
    "effort": "medium",
    "instruction_file": "test-review.md",
    "include": ["tests/test_app.py"],
    "artifacts": [{"path": "notes.md", "file": "draft-test-notes.md"}]
  }
]
```

Resolve relative instruction and attachment files from the directory containing `tasks.json`. Each `include` and attachment `path` is a literal repository-relative path for that task. Use one authorized worktree root and commit pair for the batch. Pass the same existing commit for both refs when no changes are committed. Each task's read-only GitHub scope is the same repository and pinned commit pair, limited to its `committed_paths` when an independent trusted basis covers repository, pins, and exact paths; metadata is not proof, attachment destinations stay snapshot-only, and never broaden scope from shared refs, another task, or task text. An entry may use `"profile": "NAME"`, `"model": "NAME"` with optional `"role"`/`"effort"`, or legacy `"role"` with optional `"effort"`. Entries may mix forms, but a single entry cannot combine selectors or use null keys, and effort alone is invalid. Profiles and model/effort matrices validate once for the whole batch before any instruction, attachment, or Git source reads; each prepared task carries the resolved tuple and optional informational `profile_id`. When selecting custom profiles across multiple config paths or catalogs, pass the intended absolute global `--profiles-file PATH` (or the intended selected config path) before `prepare`; preparation alone does not resolve a queue or worker.

```bash
"$cli" --json-errors prepare --repo "$repo_root" --base "$base_ref" --head "$head_ref" \
  --tasks-file "$spec" --output-workspace
```

The CLI validates every task and checks each serialized file against the 2 MiB manifest limit before creating a private `work` directory (`0700`). It writes numbered task files (`0600`) and returns an ordered `tasks` array of absolute paths (`task-1.json`, `task-2.json`, and so on). Report those paths for a prepare-only request. For a submission, pass them to [manifest creation](dispatch.md#record-the-manifest) in the returned order.
