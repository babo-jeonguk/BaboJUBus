---
name: ask-babo
description: Get help with BaboJUBus, diagnose problems, or choose a workflow.
disable-model-invocation: true
---

# Ask Babo

BaboJUBus queues scoped reviews for ChatGPT Dot. Help the user understand the bridge and decide what to do next. Keep this interaction read-only.

- For usage, roles, or notifications, consult [concepts](references/concepts.md). Answer from the documented behavior without inspecting the user's environment.
- For repository-access questions, explain that snapshots are primary and connected GitHub is only for separately owner-authorized, necessary read-only checks at exact repository, commit SHAs, and minimal paths. Availability or a connected plugin is not verification of authorization or access; never recommend expanding permissions automatically. Distinguish GitHub access failures from bridge OAuth errors.
- For connection, configuration, or delivery problems, follow [troubleshooting](references/troubleshooting.md). Distinguish observed failures from unchecked services. Never request credentials, raw config, or full logs.
- For installation or repairs, recommend `setup-babojubus`. For a review, a batch lookup, or an active task change, recommend `babojubus`. Let the user initiate the action. Even a batch lookup can expire claims.

Finish with the answer or the most likely cause, the evidence for it, and the smallest useful next step. If evidence is missing, identify the specific check that would resolve the uncertainty.
