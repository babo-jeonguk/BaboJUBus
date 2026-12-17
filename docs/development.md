# Development

## Prerequisites

- Python 3.11 or later.
- Git.
- Bash (for the public-content checker and commit hook; Git Bash or WSL works on Windows).

## First setup

WSL or Linux:

```bash
./scripts/setup-dev.sh
```

Windows PowerShell:

```powershell
./scripts/setup-dev.ps1
```

Both scripts set `core.hooksPath` to `.githooks` and install the package in editable mode inside `.venv`. The hook enforces the commit convention and checks commit messages for local-only references. It is a local convenience, not a server-side guarantee: a contributor who has not run setup, or who uses `--no-verify`, is not stopped by it.

If you only need the hook:

```bash
git config core.hooksPath .githooks
```

## MCP SDK pin

`pyproject.toml` pins `mcp==2.3.0` because `babojubus/mcp_events.py` wraps the SDK-owned Streamable HTTP route (the authenticated `RequireAuthMiddleware` route and its inner app) to add MCP Events request handling and `capabilities.events` advertisement for both legacy `initialize` and modern `server/discover` responses. That route shape is an SDK implementation detail, not a public extension point. Before upgrading `mcp`:

1. Inspect the new release's `MCPServer.streamable_http_app`, auth middleware, transport security, and Streamable HTTP request handling.
2. Update or replace the event adapter wrapper if the route/app structure or capability schema changed.
3. Install in clean Python 3.11 and 3.12 environments, run `pip check`, `python -B -m unittest discover -s tests -v`, and both public-content checks.
4. Verify legacy (`2025-11-25`) and default modern (`2026-07-28`) protocol negotiation plus worker CLI startup and shutdown.

The test suite uses `httpx2` for SDK client transports (it must match the SDK's HTTP client type) and `httpx` for raw ASGI event adapter requests.

## Commit convention

Commit messages use `<type>: <subject>` (optional scope, for example `fix(queue): ...`) with a subject of 50 characters or fewer. Allowed types are `feat`, `fix`, `refactor`, `docs`, `test`, `chore`, `style`, `ci`, `perf`, and `revert`.

The `commit-msg` hook also runs `scripts/check-public-content.sh` on the message after removing comments and verbose-diff scissors content. Merge, `Revert "..."`, `fixup!`, `squash!`, and `amend!` subjects skip only the format check; their messages are still scanned. The checker rejects credential-like tokens (GitHub, OpenAI, Slack, AWS, Google, JWT, private keys), local absolute/home/Windows/WSL paths, file URLs, and concrete `.scratch/` artifact paths.

## Quality gates

Run these before opening a pull request and after the final change.

WSL or Linux:

```bash
.venv/bin/python -B -m unittest discover -s tests -v
bash scripts/test-public-content.sh
bash scripts/check-public-content.sh --tracked
```

Windows PowerShell:

```powershell
.venv\Scripts\python.exe -B -m unittest discover -s tests -v
```

Run the two `bash scripts/...` checks from Git Bash or WSL on Windows.

CI runs the same checks on Linux. State what you actually verified and what you could not verify.

## Public content check

```bash
bash scripts/check-public-content.sh --tracked
```

The checker applies these rule groups: concrete `.scratch/` artifact paths, POSIX/macOS/root home paths, Windows user paths, tilde home paths, WSL UNC paths, file URLs, and credential patterns (GitHub, OpenAI, Slack, AWS, Google, JWT, private keys). In tracked mode, `README.md`, `docs/`, and `skills/` skip only the POSIX home and tilde path rules; `tests/` additionally skips the Windows user path rule. All other rules apply there. The checker's own scripts (`scripts/check-public-content.sh`, `scripts/test-public-content.sh`) are excluded from tracked-mode scanning.

To check a proposed issue, pull request, or commit message before publishing:

```bash
printf '%s\n' "<message>" | bash scripts/check-public-content.sh
```
