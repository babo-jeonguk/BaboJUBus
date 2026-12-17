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

## Updating the bundled Codex model catalog

`babojubus/codex_models.json` is generated from the bundled catalog of a pinned official Codex CLI release. The scheduled/manual `.github/workflows/update-codex-models.yml` workflow installs the public `@openai/codex` package on the trusted default branch, renders the bundled catalog twice, normalizes it with `scripts/update_codex_models.py`, and opens or updates one reviewable pull request only when semantic model records change. It does not auto-merge and does not use logged-in Codex caches or owner credentials. Dependabot remains configured for declared pip/github-actions dependencies; it cannot discover arbitrary local model-list changes.

To refresh locally from a pinned Codex executable and verified raw catalog:

```bash
codex_bin="/absolute/path/to/pinned/codex"
version="$("$codex_bin" --version | awk '{print $2}')"
if [ "$version" != "0.178.0" ]; then
  echo "Unexpected Codex version: $version" >&2
  exit 1
fi
"$codex_bin" debug models --bundled > raw-models.json
raw_sha256="REPLACE_WITH_TRUSTED_OR_RECORDED_SHA256"
python scripts/update_codex_models.py --codex-version "$version" \
  --raw raw-models.json --expected-raw-sha256 "$raw_sha256"
```

Pin the executable/package and check its version before producing JSON; `--codex-version` is caller-supplied provenance, while `source.artifact_sha256` is the digest of the raw bytes actually normalized. For independent authenticity verification, compare that digest against checksum metadata obtained separately from trusted distribution records before invoking the updater; hashing locally rendered output only measures that payload. Semantic comparison ignores model reordering and version/digest-only changes; real model, visibility, default-effort, or supported-effort changes update the source provenance and model records together. Invalid input, a checksum mismatch, or a corrupt existing catalog exits non-zero without writing. Normal tests are offline and use a frozen upstream fixture plus packaged-resource shape/selection invariants; `python -B -m unittest tests.test_model_catalog -v` covers normalization, no-op behavior, failure safety, and selection rules. The update workflow runs the test suite with the regenerated catalog before publication.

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
