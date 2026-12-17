---
name: ask-babo
description: Get help with BaboJUBus, diagnose problems, or choose a workflow.
disable-model-invocation: true
---

# Ask Babo

BaboJUBus queues scoped reviews for ChatGPT Dot. Help the user understand the bridge and decide what to do next. Keep this interaction read-only.

- For usage, roles, or notifications, consult [concepts](references/concepts.md). Answer from the documented behavior without inspecting the user's environment.
- For connection, configuration, or delivery problems, follow [troubleshooting](references/troubleshooting.md). Distinguish observed failures from unchecked services. Never request credentials, raw config, or full logs.
- For installation or repairs, recommend `setup-babojubus`. For a review, a batch lookup, or an active task change, recommend `babojubus`. Let the user initiate the action. Even a batch lookup can expire claims.

Finish with the answer or the most likely cause, the evidence for it, and the smallest useful next step. If evidence is missing, identify the specific check that would resolve the uncertainty.
