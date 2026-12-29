# Development

Use the [coding standards](../CODING_STANDARDS.md) when designing, implementing and reviewing changes. The [quality gates](#quality-gates) cover automated checks.

## First setup

Install Python 3.11+, Git and Bash. From the repository root run `./scripts/setup-dev.sh` on Linux or WSL, or `./scripts/setup-dev.ps1` in PowerShell. This installs an editable checkout in `.venv` and enables the commit hook. For the hook alone run `git config core.hooksPath .githooks`.

## Delegated design and review

When delegating architecture design or code review through BaboJUBus, include the [coding standards](../CODING_STANDARDS.md) from the revision being assessed and the `codebase-design` skill’s `SKILL.md` in the authorized snapshot. Ask the Worker to apply both. If either source cannot be shared or read, identify it and report the affected assessment as unverified.

For design, ask which module owns each decision and how callers can observe its behavior through the interface. For review, include the diff and enough surrounding code to trace that behavior. For test changes, include the production paths that determine success and failure so the reviewer can check what the tests would actually catch.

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

When changing access guidance, review the installed skills alongside [task access](reference.md#task-access). Also check that preparing a snapshot alone never implies approval to share it or switch workers.

### Automated checks

Run `.venv/bin/python -B scripts/run_unittests.py tests.test_public_docs -v` for links, decision tables and configuration examples. For changes to commands or skills, run the relevant modules from `tests.test_skill_bundle`, `tests.test_setup_skill_bundle` and `tests.test_setup_modes`. These exercise copied bundles and CLI examples with temporary state. Live OAuth, TLS and transport delivery need separate authorization.

## CI permissions and dependencies

Every workflow starts with `permissions: {}`, and every job declares only the permissions it needs. Pin each external action to a reviewed full commit SHA with a version comment. Verify the upstream owner, release contents and compatibility before changing a pin.

Dependabot does not maintain `.github/locks/catalog-publisher-cp311-linux.txt`. Update it only by reviewing the exact resolved versions and independently sourced SHA-256 hashes for CPython 3.11 on Linux, then run `tests.test_model_catalog`.

## Evidence tiers

The ordinary suite skips cases whose tools, such as `nginx`, OpenSSH and `age`, are missing from `PATH`. A skipped check is never a pass.

The disposable root lane covers service accounts, systemd units, timers and host isolation. Start `phase1-disposable.yml` manually on the default branch. Never run this lane on a machine in use.

## Module dependencies

Put each module in the folder that owns its job. From the bottom up they are `core` (shared contracts), `configuration` (settings and config files), `storage`, `notify`, `queue`, `dispatch` (destinations, profiles and Dispatchers), `prepare` (task snapshots, manifests and the bundled model catalog), `hub` (servers and node access) and `maintenance`. Besides its own modules, a folder imports only the lower folders listed for it in `FOLDER_IMPORTS`. The package root keeps the modules that assemble and start the product.

Imports inside `babojubus` form no cycles, and lower modules never reach the ones that assemble them. When `tests/test_import_boundaries.py` fails, move the shared rule to the module that owns it. Change a listed rule only for a real second user, and say why in the commit.

Pass settings and model choices inward as values. `core`, `storage` and `queue` do not import `configuration`. A stored task needs only the ID syntax in `core/_model_ids.py`, so only preparation, the `models` command and the update scripts read the catalog.

For [test design](../CODING_STANDARDS.md#tests-that-catch-regressions), pass a scripted work call to `RemoteDispatcher` for decoded Hub replies, and keep the HTTPS tests for identity, TLS and transport failures.

## Commit convention

Commit messages use `<type>: <subject>` (optional scope, for example `fix(queue): ...`) with a subject of 50 characters or fewer. Allowed types are `feat`, `fix`, `refactor`, `docs`, `test`, `chore`, `style`, `ci`, `perf`, and `revert`.

## Quality gates

Run before opening a PR and after the last change. Expect all tests and public content checks to pass.

```bash
.venv/bin/python -B scripts/run_unittests.py discover -s tests -v
bash scripts/test-public-content.sh
bash scripts/check-public-content.sh --tracked
```

For a focused run, replace `discover -s tests` with a module, class or method, such as `test_hub_remote`. The runner ends a run that reaches no test boundary for four minutes; use `python -m unittest` with the same arguments to run without that limit, for example in a debugger.

On Windows use `.venv\Scripts\python.exe` for Python and Git Bash or WSL for the shell checks. Report which checks ran.

The hook and CI screen messages for local paths and credentials. To check a proposed message run `printf '%s\n' "<message>" | bash scripts/check-public-content.sh`.

## Incident review benchmarks

Use these programs to compare a change to claims, results, status or the access history with an earlier revision.

```bash
.venv/bin/python scripts/bench-incident-worker.py --impl CHECKOUT --workers 1 --audit empty --out RESULTS/ab-01-before.json
.venv/bin/python scripts/bench-incident-dispatch.py --impl CHECKOUT --out OTHER_RESULTS/ab-01-before.json
.venv/bin/python scripts/bench-incident-dispatch.py --impl CHECKOUT --probe-find
.venv/bin/python scripts/bench_incident.py RESULTS
```

Use one results directory per workload and option set. Name the runs of a pair `ab-NN-before.json` and `ab-NN-after.json`. Name pairs of the same revision `aa-NN-before.json` and `aa-NN-after.json`. The last command compares one directory.

Run on an otherwise idle machine and alternate the order within pairs. Collect at least 10 `ab` pairs and 10 `aa` pairs per workload; the `aa` pairs measure noise and use the earlier revision. Discard a run only for a recorded host or setup failure.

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
.venv/bin/python -B scripts/run_unittests.py tests.test_model_catalog -v
```

Expect no change for reordering or provenance alone. Keep the raw export out of the commit and rerun the quality gates.
