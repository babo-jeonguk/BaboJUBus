# Development

## First setup

Install Python 3.11+, Git and Bash. From the repository root run `./scripts/setup-dev.sh` on Linux or WSL, or `./scripts/setup-dev.ps1` in PowerShell. This installs an editable checkout in `.venv` and enables the commit hook. For the hook alone run `git config core.hooksPath .githooks`.

## Documentation

| Document | Include |
| --- | --- |
| README | First successful review, common actions and links for variations |
| Reference | Public options, examples, limits, errors and recovery |
| Architecture | Actors, data exposure, trust and lifecycle guarantees |
| Development | Contributor commands, compatibility checks and release procedures |

Keep code structure and implementation details in source. When behavior changes, update the owning document and run the examples. Review readability, consent boundaries and recovery advice manually.

## Commit convention

Commit messages use `<type>: <subject>` (optional scope, for example `fix(queue): ...`) with a subject of 50 characters or fewer. Allowed types are `feat`, `fix`, `refactor`, `docs`, `test`, `chore`, `style`, `ci`, `perf`, and `revert`.

## Quality gates

Run before opening a PR and after the last change. Expect all tests and public content checks to pass.

```bash
.venv/bin/python -B -m unittest discover -s tests -v
bash scripts/test-public-content.sh
bash scripts/check-public-content.sh --tracked
```

On Windows use `.venv\Scripts\python.exe` for Python and Git Bash or WSL for the shell checks. The suite checks documentation links, examples and document boundaries. Report which checks ran.

The hook and CI screen messages for local paths and credentials. To check a proposed message run `printf '%s\n' "<message>" | bash scripts/check-public-content.sh`.

## MCP SDK upgrades

Before changing the pin, test clean installs on Python 3.11 and 3.12 with `python -m pip check` and the quality gates. Verify worker startup and shutdown, authenticated requests, legacy and modern protocol negotiation, event discovery, subscription and delivery.

## Updating the bundled Codex model catalog

The scheduled or manually triggered catalog workflow proposes changes by pull request. Review model IDs, visibility, default effort and supported efforts before merging.

For a local refresh, select a trusted pinned Codex executable. Verify its version against the intended release and obtain the expected raw catalog SHA-256 independently. A locally computed digest alone cannot authenticate the source.

```bash
codex_bin="/absolute/path/to/pinned/codex"
"$codex_bin" --version
```

After confirming the version, set `version` and `raw_sha256` to the verified values.

```bash
"$codex_bin" debug models --bundled > raw-models.json
.venv/bin/python scripts/update_codex_models.py --codex-version "$version" \
  --raw raw-models.json --expected-raw-sha256 "$raw_sha256"
.venv/bin/python -B -m unittest tests.test_model_catalog -v
```

Expect no change for reordering or provenance alone. Keep the raw export out of the commit and rerun the quality gates.
