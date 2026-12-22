# Development

## First setup

Install Python 3.11+, Git and Bash. From the repository root run `./scripts/setup-dev.sh` on Linux or WSL, or `./scripts/setup-dev.ps1` in PowerShell. This installs an editable checkout in `.venv` and enables the commit hook. For the hook alone run `git config core.hooksPath .githooks`.

## Documentation

| Reader’s question | Where to edit | What to check |
| --- | --- | --- |
| How do I get a first answer? | [README](../README.md) | Run the documented CLI examples with a temporary repository. Keep manual and automatic tests separate. |
| Who owns the work and sees the data? | [Architecture](architecture.md) | Trace both modes through expiry. Leave implementation details with the code. |
| Which options work and how do I recover? | [Reference](reference.md) | Check public settings, mode differences and failure decisions. Preserve existing links such as [residual reminders](residual-reminder.md). |
| How do I verify a change? | This guide | Keep contributor commands, compatibility checks and release procedures current. |
| How does an installed agent act? | [Skills](../skills/) | Keep principles and routing in each SKILL.md. Put recipes in local references and test each bundle independently. |

Edit [Dot instructions](../dot-instructions.md) at the root and synchronize both setup templates. Changing a template does not authorize changing a user's saved instructions.

Keep each rule in one public guide and link to it from the others. Split long explanations by the decision the reader needs to make. Check links and decision tables with `tests.test_public_docs`. The skill and manifest tests exercise isolated examples and approvals. Live OAuth, TLS and transport delivery need separately authorized checks.

## Module dependencies

Put each module in the folder that owns its job. From the bottom up they are `core` (shared contracts), `storage`, `notify`, `queue`, `dispatch` (destinations, profiles and Dispatchers), `prepare`, `hub` (servers and node access) and `maintenance`. Besides its own modules, a folder imports only the lower folders listed for it in `FOLDER_IMPORTS`. The package root keeps the modules that assemble and start the product.

Imports inside `babojubus` form no cycles, and lower modules never reach the ones that assemble them. `tests/test_import_boundaries.py` checks imports in every scope, including local and type-only ones, and rejects dynamic imports. From `importlib` take only `resources` or `metadata`, as in `from importlib import resources` or `from importlib.resources import files`. Keep `__init__.py` empty apart from comments and a docstring, and import each name from the module that owns it. When it fails, move the shared rule to the module that owns it. Change a listed rule only for a real second user, and say why in the commit.

Test through a module's interface. Pass a scripted work call to `RemoteDispatcher` for decoded Hub replies, and keep the HTTPS tests for identity, TLS and transport failures.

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
