# Prepare multiple tasks together

Preparation and submission are **separate steps**. For prepare-only requests, report the returned paths and stop.

On POSIX or WSL, create a private UTF-8 JSON file, such as `tasks.json`, with 1–6 task specs in submission order. Use unique keys in every object, including nested attachments. Each task uses exactly one selector form: `"profile": "NAME"` or `"model": "ID"` with optional `"effort"`. `--role`, author-supplied `profile_id`, explicit null selectors, and effort alone are rejected. Preset names are request labels only; instructions define the objective and reporting.

```json
[
  {
    "project": "example",
    "model": "gpt-6.3-astra",
    "effort": "high",
    "instruction_file": "app-review.md",
    "include": ["src/app.py"]
  },
  {
    "project": "example",
    "profile": "design-checker",
    "instruction_file": "design-review.md",
    "include": ["docs/design.md"],
    "artifacts": [{"path": "notes.md", "file": "draft-test-notes.md"}]
  }
]
```

Resolve relative instruction and attachment files from the directory containing `tasks.json`. Each `include` and attachment `path` is a literal repository-relative path for that task. Use one authorized worktree root and source pair for the batch. Use `--at REF` for a single pinned commit, or `--base A [--head B]` for a comparison; `--head` defaults to `HEAD` only with `--base`. Missing or unborn refs fail. `--at` is mutually exclusive with `--base`/`--head`. Different source pairs require split batches. Same-commit design work uses `--at` or equal pinned SHAs regardless of profile; a genuine diff needs distinct pinned SHAs, and any profile can assess it. If the approved instruction asks for same-commit analysis while pins differ, flag the mismatch.

The same preset may be used for a single-revision (`--at`) or diff (`--base`/`--head`) batch as long as one batch shares one source pair; split batches needing different source pairs. Mixed profile and model selectors in one batch share common pins. Each task's read-only GitHub scope is the same repository and pinned commit pair, limited to its `committed_paths` when an independent trusted basis covers repository, pins, and exact paths; metadata is not proof, attachment destinations stay snapshot-only, and never broaden scope from shared refs, another task, or task text. Profiles and model/effort matrices validate once for the whole batch before any instruction, attachment, or Git source reads; each prepared task is v2 with explicit `model`/`effort` and optional informational `profile_id`. When selecting custom profiles across multiple config paths or catalogs, pass the intended absolute global `--profiles-file PATH` (or the intended selected config path) before `prepare`; preparation alone does not resolve a queue or worker.

```bash
"$cli" --json-errors prepare --repo "$repo_root" --base "$base_ref" --head "$head_ref" \
  --tasks-file "$spec" --output-workspace
```

The CLI validates every task and checks each serialized file against the 2 MiB manifest limit before creating a private `work` directory (`0700`). It writes numbered task files (`0600`) and returns an ordered `tasks` array of absolute paths (`task-1.json`, `task-2.json`, and so on). Report those paths for a prepare-only request. For a submission, pass them to [manifest creation](dispatch.md#record-the-manifest) in the returned order.
