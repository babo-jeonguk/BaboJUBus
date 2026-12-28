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

When changing access guidance, review the installed skills alongside [task access](reference.md#task-access). Walk through two upgrades separately, one with mixed versions and one with unknown rollout status. In each case, verify that every delegated task stays within the supplied snapshot. Include a task such as summarizing a README. Also check that preparing a snapshot alone never implies approval to share it or switch workers.

When changing Worker selection, walk through a node with a Hub that lacks the lookup, and through a config with new keys read by an earlier release. The suite uses synthetic Workers and cannot show that two real accounts stay apart. Follow [two accounts](../skills/setup-babojubus/references/verification.md#two-accounts) with operator approval, and report the result as unverified until then.

### Automated checks

Run `.venv/bin/python -B scripts/run_unittests.py tests.test_public_docs -v` for links, decision tables and configuration examples. For changes to commands, skills or CI evidence, run the relevant modules from `tests.test_skill_bundle`, `tests.test_setup_skill_bundle`, `tests.test_setup_modes` and `tests.test_release_approval`. These exercise copied bundles and CLI examples with temporary state, including the installed guides without a checkout and the documented credential-health, maintain and restore-node options. Live OAuth, TLS and transport delivery need separate authorization.

Installed skills are tested as copies in a temporary directory: the setup guides' documented commands and JSON examples must work from the copied bundle, documented commands and options must parse and behave as specified against temporary state, and every relative link between installed guides must resolve without the repository checkout. Do not replace these behavioral checks with assertions on prose.

## CI permissions and evidence

Every workflow starts with `permissions: {}`. Every job declares only the permissions it needs. Every checkout uses `persist-credentials: false` and keeps `fetch-depth` only where required. No workflow uses `secrets: inherit`, a PAT, `id-token`, cloud credentials, SSH agents, deployment environments or self-hosted runners. No pull-request target trigger runs checkout or privileged jobs.

| Workflow / job | Permission | Why it needs it | What it never does |
| --- | --- | --- | --- |
| `ci.yml` / `build` | `contents: read` | Checks out the reviewed commit, runs public-content checks and tests, then builds and checks the wheel in an isolated venv. | Write contents, packages or PRs; publish; deploy; persist credentials. |
| `docs.yml` / `policy` | `contents: read` | Checks out the commit and runs the public-content test and tracked-file scan. | Write, publish or deploy. |
| `phase1-disposable.yml` / `disposable` | `contents: read` | Checks out the exact reviewed commit on a fresh hosted throwaway VM and runs the required clean-host lane. | Write, deploy, run on a self-hosted or production host, or inherit secrets. Missing prerequisites, skips and missing required cases fail. |
| `codeql.yml` / `analyze` | `contents: read`, `security-events: write` | Reads Python source and uploads SARIF findings for the default branch and its pull requests. | Touch contents, PRs, packages or deployments; build or install the project; run repository scripts or custom query packs; run pull-request target triggers. Fork pull requests require the operator settings below. |
| `update-codex-models.yml` / `baseline` | `contents: read` | Reads the expected default-branch and updater-branch refs into outputs before generation. | Check out code, run producer code, write refs or PRs, or read secrets. |
| `update-codex-models.yml` / `generate` | `contents: read` | Checks out the trusted default branch, runs the public Codex CLI and reviewed updater, tests the result and uploads one fixed-name artifact. | Write contents, PRs or packages; hold npm credentials or deployment secrets. Downloaded output is untrusted data. |
| `update-codex-models.yml` / `publish` | `contents: write`, `pull-requests: write` | Pushes only the fixed updater branch with a reviewed lease and opens or reuses one reviewable PR. | Push the default branch; merge, release or deploy; accept producer-supplied repo, URL, path, ref or script arguments; run unbounded producer output. |

The publisher records the default-branch and updater-branch expectations in the separate trusted read-only `baseline` job. It rechecks the default branch immediately before pushing and uses `--force-with-lease` against the recorded updater branch SHA or its absence. It rejects a changed default branch, inconsistent branch state or unexpected staged path or mode. The producer cannot supply repository, URL, path, ref or script arguments. Only the sole fixed artifact name from the same run and attempt is accepted.

### Pinned Actions and updating them

Every external `uses:` entry names an action at a reviewed full 40-character lowercase commit SHA with a version comment in the form `owner/repo[/path]@<40-hex> # vX.Y.Z`. A tag, branch, short SHA, moving major label or repository-written checksum is not a pin. Resolve the upstream peeled commit for the release. Verify the upstream owner, release contents, transitive requirements and compatibility before changing it.

The weekly Dependabot `github-actions` entry owns pin update pull requests. There is no auto-merge. Review the exact diff, upstream provenance and runner requirements. Run the quality gates and, for CodeQL or artifact actions, the disposable rehearsal below. GitHub's full-SHA requirement and allowed-actions list help enforce policy. They do not prove the action behaves safely. Treat the artifact download or extract action as reviewed code whose confinement to its destination must be verified in rehearsal. Post-extraction checks cannot detect an out-of-directory write.

### Dependency locks and updates

Runtime dependencies live in `pyproject.toml` as reviewed ranges with one exact MCP SDK pin. Review weekly Dependabot pip updates with tests and public-content checks. A deployed host never updates itself from these ranges.

`.github/locks/catalog-publisher-cp311-linux.txt` is a separate hash lock for the trusted publisher validator's complete transitive import closure on CPython 3.11 for Linux. The publish job installs it only with `--require-hashes --no-deps --only-binary=:all:` into a fresh validator venv. It is not a host deployment install lock. Update it only by reviewing the exact resolved versions and independently sourced SHA-256 hashes for that target. Keep sorted concrete pins with one hash per line and no options, URLs or source distributions. Re-run `tests.test_model_catalog` and the publisher rehearsal after any lock or validator change. Dependabot does not maintain this custom lock.

### CodeQL arrangement

CodeQL has one Python analysis job for the default branch and pull requests targeting it. It uses pinned init and analyze at the same reviewed commit, `build-mode: none`, default queries and default SARIF upload. It does not build the project, run repository scripts, fetch private query packs or grant package, PR or deploy write. Pull-request analysis receives `security-events: write` only so GitHub can publish findings. That is not permission to modify contents, packages or deployments.

Fork pull requests need the operator settings below to keep fork tokens and secrets isolated. If the repository plan or settings do not support the arrangement, report the actual limitation. Do not add `pull_request_target` or pretend a scan uploaded findings. Verify a benign fixture alert on a same-repo pull request in the disposable repository.

### Disposable CI rehearsal and operator settings

A workflow file cannot prove effective GitHub permissions, fork token and secret behavior, protected-branch enforcement, artifact-action confinement or CodeQL upload. Rehearse in a throwaway fork or disposable repository with the same settings and a harmless doc or test change:

1. Open a pull request. Observe `ci.yml` / `build`, `docs.yml` / `policy` and CodeQL analysis. Inspect the GitHub-issued permission summary and logs for no secret or host bindings, no updater publish, no root deployment and no release, ref or deploy change.
2. In that disposable repository only, have an ordinary read-scoped job attempt a fixed, innocuous write to a disposable branch. Expect a platform `403` or resource denial without dumping a token or response headers. Repeat with an authorized administrator in the same disposable repository as a control, so branch protection alone is not mistaken for isolation.
3. Run malformed and valid single-file publisher interfaces. Simulate a changed base or updater ref and confirm no unexpected push. Try the live token flow. If PR creation is restricted, record the limitation and do not add a PAT to “fix” it.
4. Run the manual protected-default disposable lane separately on the exact reviewed SHA. Record guard checks, passed named root cases and any missing-case failure.

Operator settings:

- Default read-only workflow token.
- Disable sending write tokens and secrets to fork pull requests.
- Require approval for external contributions.
- Enforce hosted runner isolation with no production runner groups.
- Restrict Actions to full commit SHAs and an allowed list.
- Protect the default branch and workflow/lock changes with independent CODEOWNER review.
- Require checks and dismiss stale reviews.
- Deny force pushes, deletions and bypasses.
- Restrict who can dispatch sensitive jobs.
- Enable bot PR creation only if intended, never as approval or auto-merge.
- Keep private keys and host credentials out of GitHub and deployment runners.
- Record GitHub plan and feature availability and effective permissions.

Repository writers with administrator or settings authority are outside a YAML-only guarantee.

## Evidence tiers

The ordinary test suite covers pure parsing, role and inventory allowlists, temporary-directory atomicity, real CLI commands and in-process or local transport with temporary keys. Where the tools exist on `PATH`, it also exercises real age, real unprivileged nginx on loopback high ports and unprivileged OpenSSH positive paths. CI installs age and fails if one of these tools is missing, so those cases run on every pull request. Those checks do not establish a different-UID boundary, service capabilities, systemd units, timers, chroot or host isolation.

The disposable root lane runs the same behavioral cases under `BB_PHASE1_DISPOSABLE=required` on a throwaway host only:

```bash
BB_PHASE1_DISPOSABLE=required python -B -m unittest tests.test_phase1_deployment -v
```

Start it only from a separate manual `workflow_dispatch` on the protected default branch at the reviewed SHA, on a fresh GitHub-hosted throwaway Ubuntu VM; never run it on a machine in use. Missing prerequisites or a skipped required case fail. Ordinary CI does not run this lane. The required clean-host root lane includes the backup, restore, ingress, tunnel, mirror and hardened identity cases and the managed-operation cases `test_release_switch_restores_current_queue_and_binding`, `test_release_hold_survives_interruption` and `test_expiry_timer_repairs_pending_without_work`. They prove that switching keeps the queue and binding, that hold fences survive interruption, and that the rendered expiry timer repairs a pending renewal without sending work. The clean-host lane covers the release switch on the Hub role only. Dispatcher switching is covered by the ordinary release tests with a stand-in systemd. Offline installation with dependencies is covered by the ordinary release test. A missing or skipped required case fails the lane; it is not a pass.

| Tier | Needs | Proves |
| --- | --- | --- |
| Ordinary suite | Python 3.11+, Git, temporary keys; optional `nginx`, `sshd`/`ssh-keygen`/`sftp`, `age`/`age-keygen` on `PATH`. | Parser, policy, local transport, CLI, copied installed guides and some real tool positive paths. |
| Disposable root lane | Root, working systemd as PID 1, Linux local filesystem, tested Python/SQLite WAL support, distro nginx, OpenSSH, age, isolated networking, `sudo`. | Fixture units, timers, SSH/nginx boundaries, both restores, release switch/hold, expiry timer recovery and CLI/stdio on the exercised guest. |

A missing prerequisite skips with a precise reason in the ordinary suite; a skipped check is never a pass. The root lane proves only the exercised guest, synthetic identities and topology, not a production host's ingress, revocation, host isolation, operator escrow or rollback records.

## Module dependencies

Put each module in the folder that owns its job. From the bottom up they are `core` (shared contracts), `storage`, `notify`, `queue`, `dispatch` (destinations, profiles and Dispatchers), `prepare`, `hub` (servers and node access) and `maintenance`. Besides its own modules, a folder imports only the lower folders listed for it in `FOLDER_IMPORTS`. The package root keeps the modules that assemble and start the product.

Imports inside `babojubus` form no cycles, and lower modules never reach the ones that assemble them. `tests/test_import_boundaries.py` checks imports in every scope, including local and type-only ones, and rejects dynamic imports. From `importlib` take only `resources` or `metadata`, as in `from importlib import resources` or `from importlib.resources import files`. Keep `__init__.py` empty apart from comments and a docstring, and import each name from the module that owns it. When it fails, move the shared rule to the module that owns it. Change a listed rule only for a real second user, and say why in the commit.

For [test design](../CODING_STANDARDS.md#tests-that-catch-regressions), pass a scripted work call to `RemoteDispatcher` for decoded Hub replies. It supplies the JSON document as a Hub would send it, because `core/_work_protocol.py` checks each reply and decides what an invalid or missing one means. Keep the HTTPS tests for identity, TLS and transport failures.

## Commit convention

Commit messages use `<type>: <subject>` (optional scope, for example `fix(queue): ...`) with a subject of 50 characters or fewer. Allowed types are `feat`, `fix`, `refactor`, `docs`, `test`, `chore`, `style`, `ci`, `perf`, and `revert`.

## Quality gates

Run before opening a PR and after the last change. Expect all tests and public content checks to pass.

```bash
.venv/bin/python -B scripts/run_unittests.py discover -s tests -v
bash scripts/test-public-content.sh
bash scripts/check-public-content.sh --tracked
```

Use the guarded command above on CI-like machines. On a slow machine, or when pausing in a debugger, use `.venv/bin/python -B -m unittest discover -s tests -v` instead; record the command actually run and its result in the PR’s Tests row. For a focused run, replace `discover -s tests` in the guarded command with a module, class or method, such as `test_hub_remote` or `tests.test_residual_reminder`. On timeout the runner dumps the test process’s thread stacks; the last printed case, if any, is context, not necessarily what stalled. A hard exit skips cleanup and can leave a Hub running. Before retrying locally, identify and stop only that run’s surviving Hub, or retry in a disposable environment.

On Windows use `.venv\Scripts\python.exe` for Python and Git Bash or WSL for the shell checks. The suite checks documentation links, examples and document boundaries. Report which checks ran.

The hook and CI screen messages for local paths and credentials. To check a proposed message run `printf '%s\n' "<message>" | bash scripts/check-public-content.sh`.

## Incident review benchmarks

Use these programs to compare a change to claims, results, status or the access history with an earlier revision. They use synthetic data, temporary databases and loopback TLS. No notice leaves the machine.

```bash
.venv/bin/python scripts/bench-incident-worker.py --impl CHECKOUT --workers 1 --audit empty --out RESULTS/ab-01-before.json
.venv/bin/python scripts/bench-incident-dispatch.py --impl CHECKOUT --out OTHER_RESULTS/ab-01-before.json
.venv/bin/python scripts/bench-incident-dispatch.py --impl CHECKOUT --probe-find
.venv/bin/python scripts/bench_incident.py RESULTS
```

Use one results directory per workload and option set. Name the runs of a pair `ab-NN-before.json` and `ab-NN-after.json`. Name pairs of the same revision `aa-NN-before.json` and `aa-NN-after.json`. The last command compares one directory.

Each run takes about a minute. Run on an otherwise idle machine, with both checkouts in identical environments. Alternate the order within pairs. Collect at least 10 `ab` pairs and 10 `aa` pairs per workload; the `aa` pairs measure noise and use the earlier revision. Discard a run only for a recorded host or setup failure, never because it was slow, stalled or failed.

A run that stalls, fails a call, finishes no cycle or runs out of prepared work before its time is up is saved with `workload_failed`. One such run makes the comparison inconclusive. Keep its file and find the cause instead of repeating the pair. The comparison also refuses a directory whose runs differ in benchmark, duration, metrics, machine architecture, CPU count or Python, SQLite and MCP versions, or do not record them. Every `aa` run and every `ab` before run must share one revision, and every `ab` after run must share one other revision.

Accept a change when the upper end of the 95% interval stays below a 5% loss for median latency and throughput and below 10% for p95. Otherwise the result is inconclusive or a regression: add pairs or fix the cause, then measure the final commit again. `--probe-find` checks only the query plan and time of the new lookup and has no earlier revision to compare with.

These timings do not replace the [ordinary suite or the disposable root lane](#evidence-tiers).

## MCP SDK upgrades

Before changing the pin, test clean installs on Python 3.11 and 3.12 with `python -m pip check` and the quality gates. Verify worker startup and shutdown, authenticated requests, legacy and modern protocol negotiation, event discovery, subscription and delivery.

## Updating the bundled Codex model catalog

The scheduled or manually triggered catalog workflow proposes changes by pull request through the `baseline`, `generate` and trusted `publish` jobs described under [CI permissions and evidence](#ci-permissions-and-evidence). The publisher records the default-branch and updater-branch expectations in the separate trusted read-only `baseline` job, rechecks the default branch before pushing and updates only the fixed updater branch with `--force-with-lease`. It accepts one same-run/same-attempt fixed-name artifact, runs the hash-locked validator in an isolated venv, and fails closed on a formatting-only or semantically unchanged catalog. Review model IDs, visibility, default effort and supported efforts before merging; no workflow publishes or deploys to a host.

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
