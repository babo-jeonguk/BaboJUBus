# Development

Use the [coding standards](../CODING_STANDARDS.md) when implementing and reviewing changes. The [quality gates](#quality-gates) cover automated checks.

## First setup

Install Python 3.11+, Git and Bash. From the repository root run `./scripts/setup-dev.sh` on Linux or WSL, or `./scripts/setup-dev.ps1` in PowerShell. This installs an editable checkout in `.venv` and enables the commit hook. For the hook alone run `git config core.hooksPath .githooks`.

## Documentation

| Reader’s question | Where to edit | What to check |
| --- | --- | --- |
| How do I get a first answer? | [README](../README.md) | Walk from installation to the first result. Keep manual and automatic tests separate. Link to implementation details elsewhere. |
| Who owns the work and sees the data? | [Architecture](architecture.md) | Trace both modes through expiry. Leave implementation details with the code. |
| Which options work and how do I recover? | [Reference](reference.md) | Check public settings, mode differences and failure decisions. Preserve existing links such as [residual reminders](residual-reminder.md). |
| How do I verify a change? | This guide | Keep contributor commands, compatibility checks and release procedures current. |
| When should an agent use a skill? | [Skills](../skills/) | Keep scope, decisions and the workflow in each `SKILL.md`. Link to local references for commands, examples and recovery. |
| What should the Worker do? | [Dot instructions](../dot-instructions.md) | Check access limits, task handling and how the Worker reports results. |

Keep each rule in one public guide and link to it from the others. Organize longer explanations around the decisions readers face. Use tables when readers need to compare options or look up outcomes.

Each installed skill must work without the checkout. Edit Dot instructions at the root and synchronize both setup templates. Changing a template does not authorize changing a user's saved instructions.

### Review checklist

After editing, review the rendered changes against the applicable questions below and run the [automated checks](#automated-checks). Keep wording, heading order and paragraph layout flexible.

- Can the intended reader find the next step and tell whether it worked? Check navigation, tables and code blocks in the rendered guide.
- Does the change duplicate or contradict guidance elsewhere? Follow links from the affected guides.
- Are permissions, approvals and consequences clear before a command shares data or changes state?
- Can someone follow the skill with only its installed files and the documented prerequisites?

When changing access guidance, review the installed skills alongside [review access](reference.md#review-access). Walk through two upgrades separately, one with mixed versions and one with unknown rollout status. In each case the instructions must keep the review within the supplied snapshot. Also check that preparing a snapshot alone never implies approval to share it or switch workers.

### Automated checks

Run `.venv/bin/python -B -m unittest tests.test_public_docs` for links, decision tables and configuration examples. For changes to commands or skills, run the relevant modules from `tests.test_skill_bundle`, `tests.test_setup_skill_bundle` and `tests.test_setup_modes`. These exercise copied bundles and CLI examples with temporary state. Live OAuth, TLS and transport delivery need separate authorization.

## Evidence tiers

The ordinary test suite covers pure parsing, role and inventory allowlists, temporary-directory atomicity, real CLI commands and in-process or local transport with temporary keys. Where the tools exist on `PATH`, it also exercises real age, real unprivileged nginx on loopback high ports and unprivileged OpenSSH positive paths. Those checks do not establish a different-UID boundary, service capabilities, systemd units, timers, chroot or host isolation.

The disposable root lane runs the same behavioral cases under `BB_PHASE1_DISPOSABLE=required` on a throwaway host only:

```bash
BB_PHASE1_DISPOSABLE=required python -B -m unittest tests.test_phase1_deployment -v
```

Run it only from a separate manual `workflow_dispatch` on the protected default branch at the reviewed SHA, using a fresh GitHub-hosted Ubuntu VM with `permissions: {contents: read}` and checkout `persist-credentials: false`. Do not add a pull-request privileged job, self-hosted runner, production endpoint, secret, deployment environment or OIDC. Install the reviewed project plus distro age, OpenSSH and nginx, with a Python/SQLite pair whose WAL support is tested. Require working systemd as PID 1, root, local filesystem publication and isolated networking; use fixture-only identities, units, temporary authorities and networks, and block external fixture traffic after setup. Missing prerequisites or any skipped required case must fail. Bound duration, clean up, emit only redacted case statuses, tested SHA and versions, and retain no keys, logs or databases. Ordinary CI stays unchanged.

| Tier | Needs | Proves |
| --- | --- | --- |
| Ordinary suite | Python 3.11+, Git, temporary keys; optional `nginx`, `sshd`/`ssh-keygen`/`sftp`, `age`/`age-keygen` on `PATH`. | Parser, policy, local transport, CLI and some real tool positive paths. |
| Disposable root lane | Root, working systemd as PID 1, Linux local filesystem, tested Python/SQLite WAL support, distro nginx, OpenSSH, age, isolated networking, `sudo`. | Fixture units, timers, SSH/nginx boundaries, both restores and CLI/stdio on the exercised guest. |

A missing prerequisite skips with a precise reason in the ordinary suite; a skipped check is never a pass. The root lane fails preflight or a skipped required case. It proves only the exercised guest, synthetic identities and topology, not a production host's ingress, revocation, host isolation, operator escrow or rollback records.

## Module dependencies

Put each module in the folder that owns its job. From the bottom up they are `core` (shared contracts), `storage`, `notify`, `queue`, `dispatch` (destinations, profiles and Dispatchers), `prepare`, `hub` (servers and node access) and `maintenance`. Besides its own modules, a folder imports only the lower folders listed for it in `FOLDER_IMPORTS`. The package root keeps the modules that assemble and start the product.

Imports inside `babojubus` form no cycles, and lower modules never reach the ones that assemble them. `tests/test_import_boundaries.py` checks imports in every scope, including local and type-only ones, and rejects dynamic imports. From `importlib` take only `resources` or `metadata`, as in `from importlib import resources` or `from importlib.resources import files`. Keep `__init__.py` empty apart from comments and a docstring, and import each name from the module that owns it. When it fails, move the shared rule to the module that owns it. Change a listed rule only for a real second user, and say why in the commit.

For [test design](../CODING_STANDARDS.md#tests-that-catch-regressions), pass a scripted work call to `RemoteDispatcher` for decoded Hub replies, and keep the HTTPS tests for identity, TLS and transport failures.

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
