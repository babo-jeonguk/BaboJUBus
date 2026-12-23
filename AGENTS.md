# AGENTS.md

BaboJUBus lets users and local agents delegate tasks to ChatGPT Dot, track progress and retrieve results through the CLI or MCP.

## Invariants

- Delegate only on explicit request. Preparation alone keeps task materials local.
- Share only the authorized snapshot with the intended Worker. Keep credentials and secrets out of snapshots and public output.
- Preserve queue identity across retries. Remote work stays on its original Hub.
- Report notification delivery, the Worker's answer and verified execution separately.

## Routing

Read the documents relevant to the task before starting.

- Implementation, tests and code review → [Coding standards](CODING_STANDARDS.md)
- Architecture, ownership and data boundaries → [Architecture](docs/architecture.md)
- CLI, MCP and configuration contracts → [Reference](docs/reference.md)
- Setup, verification, documentation and maintenance → [Development](docs/development.md)
- Pull requests → [PR template](.github/PULL_REQUEST_TEMPLATE.md)
- Dot delegation and task management → [BaboJUBus skill](skills/babojubus/SKILL.md)
