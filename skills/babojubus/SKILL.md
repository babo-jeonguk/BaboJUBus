---
name: babojubus
description: Prepare tasks locally, delegate them to ChatGPT Dot via BaboJUBus, track progress, retrieve results, or manage active tasks.
---

# Operate BaboJUBus

## Principles

- Keep preparation local. Delegate through an existing bridge only on explicit request.
- Share only the authorized snapshot with the intended worker. Keep repository access read-only and screen for secrets.
- Preserve requested settings and original files. Report the worker’s answer separately from execution evidence. Never substitute another model or run through Codex as a fallback.

## Workflow

Start at the requested operation. Existing batches skip preparation and submission.

1. For new work, [prepare a snapshot](references/prepare.md) or [prepare multiple tasks](references/workflow.md). For preparation alone, report the paths and stop without resolving a worker or queue.
2. For submission, resolve the [destination, queue and worker](references/bindings.md), then [inspect and submit](references/dispatch.md). Submit only to a Worker that the user named or the bridge resolved. Otherwise end with the prepared files and a question. Report the batch ID, Worker ID and notification state separately.
3. For progress or answers, [check status](references/status.md) and report all available results and pending tasks. If a Worker may have been compromised, [set its answers aside](references/status.md#answers-from-a-suspect-worker) before using any of them.
4. For active tasks, [update, reassign or remind](references/follow-up.md) on the original queue. Report the change and delivery outcome.

On error or uncertain delivery, [identify what failed](references/recovery.md) before retrying.
