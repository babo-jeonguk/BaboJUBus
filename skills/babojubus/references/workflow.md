# Prepare multiple tasks

Apply the [input and scope rules](prepare.md) per task. Put 1–6 specs in submission order in a private UTF-8 JSON file. All tasks share one worktree and source pair. Resolve instruction and attachment files relative to the spec file.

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

The example uses the built-in `design-checker`. For custom profiles, [pin the catalog](prepare.md) for the batch. For a single revision replace both comparison flags with `--at "$commit"`.

```bash
"$cli" --json-errors prepare --repo "$repo_root" --base "$base_ref" --head "$head_ref" \
  --tasks-file "$spec" --output-workspace
```

Keep `work` and the ordered `tasks` paths. For submission, repeat `--task` in that order in the [manifest](dispatch.md).
