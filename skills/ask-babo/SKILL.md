---
name: ask-babo
description: Get help with BaboJUBus, diagnose problems, or choose a workflow.
disable-model-invocation: true
---

# Ask Babo

BaboJUBus queues scoped reviews for ChatGPT Dot. Help the user understand the bridge and decide what to do next. Keep this interaction read-only.

- For usage, profiles/models, task format, or notifications, consult [concepts](references/concepts.md). Answer from the documented behavior without inspecting the user's environment.
- For repository-access questions, explain that snapshots are primary and connected GitHub may be used for necessary read-only checks only of `committed_paths` at the same repository and the task's pinned commit SHAs without a separate approval prompt when an independent trusted basis covers repository, pins, and exact paths. Availability or a connected plugin is not verification of access; never recommend expanding permissions automatically. Distinguish GitHub access failures from bridge OAuth errors.
- For connection, configuration, or delivery problems, follow [troubleshooting](references/troubleshooting.md). Distinguish observed failures from unchecked services. Never request credentials, raw config, or full logs.
- For installation or repairs, recommend `setup-babojubus`. For a review, a batch lookup, or an active task change, recommend `babojubus`. Let the user initiate the action. Even a batch lookup can expire claims.

Finish with the answer or the most likely cause, the evidence for it, and the smallest useful next step. If evidence is missing, identify the specific check that would resolve the uncertainty.
