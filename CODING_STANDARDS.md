# Coding standards

Use these principles to judge design choices that [automated checks](docs/development.md#quality-gates) cannot settle. For each review finding, cite the relevant heading and changed location, then explain the failure or maintenance cost. See [delegated design and review](docs/development.md#delegated-design-and-review) for how to share the review context.

## One owner for each decision

Follow the same operation from the CLI and MCP to the component that decides its outcome. Keep argument parsing and response formatting at the edges. A change to task admission, claim eligibility or result classification should have one place to make it. Explain any intentional difference between entry points.

Before adding an abstraction, identify the decision, resource lifetime or external dependency it hides. If removing it only removes forwarding calls, keep the simpler path. Handle a new case through the existing rule when it has the same semantics.

## Approval and ownership

Trace what can change between inspection and submission. A file replacement, configuration edit or new default Worker must never redirect an approved submission or change its contents. Check the bytes and destination actually used for the send. Preparation alone grants no permission to share.

For Hub changes, follow two nodes using the same local batch ID. Each must see only its own work. Reassignment changes who can claim the task while preserving node ownership. Check what the former assignee can still do with an old claim.

## Retries and uncertain outcomes

Consider a lost response immediately after a successful write. Preserve the original queue and operation identity so the caller can reconcile the outcome. A notification failure cannot establish that submission failed. Do not create a fresh batch, switch queues or repeat a delivery solely because a response was lost.

For changes to persistent state, explain what survives a crash between steps and how reopening or retrying recovers. Check that an expired claim or a stale process cannot overwrite a newer decision.

## Errors and evidence

Keep queue acceptance, notification delivery, the Worker's answer and its execution evidence distinct. An accepted notice gives no evidence that a Worker finished. Preserve a substantive answer when execution evidence is incomplete.

Make decisions from structured outcomes. Wording changes in a human-readable diagnostic must not change recovery behavior. Check what callers, operators and notification recipients can see on failure, especially when exceptions include credentials, task material or local paths.

## Tests that catch regressions

Ask what regression would go undetected if the test were removed and what harmless change could make it fail. For a bug fix, identify a case that fails with the old behavior. Reuse an existing case when it already demonstrates the failure.

- Test through the interface callers use. Assert exact wording or representation only when callers depend on it. Count internal calls only when the count protects a specific cost or side effect.
- Exercise the real local workflow. Replace external effects at the seam where they occur. A fake must preserve the response shape and failure behavior the caller relies on.
- Derive expectations independently of the result under test. Choose evidence that distinguishes correct behavior from a plausible failure. For retries, verify both the resulting work and whether the operation duplicated an effect.
- Each assertion should distinguish a failure that earlier checks would miss. Remove checks that only confirm the fixture was built as written.
- Keep fixtures small. Before testing a helper, simplify it or use an existing tool. Test a helper separately only when a defect could silently invalidate independent checks. Remove helpers and their tests when the last consumer disappears.

## Tests that depend on time

Let events decide the verdict and let time only bound the wait. For every wait, ask what a much slower machine would change. The answer must be only the duration.

- **Wait for the fact.** Wait for the signal, result or stored state that the assertion needs. Without a signal, poll that state and name what was missing when the wait fails.
- **Prove absence through opportunity.** Show that the responsible code began a pass after the input and finished it, and that this pass could have acted on the input. Then assert that the effect is absent.
- **Test a limit by crossing it.** Control the clock where the code interprets time, move it past the limit and assert the outcome. A controlled clock moves only the code that reads it. Keep a real case where a thread, database or other process owns the time.
- **Reserve real time for guards.** A guard is a bound that only a broken run reaches, and reaching it fails the test. Set it far above the slowest healthy run and make it independent of the mechanism under test. Keep every fallback that could produce the awaited effect beyond the guard.
- **Own every gate.** Work that the test blocks continues only when the test releases it. Release it in cleanup before joining it, then surface its errors.
- **Force the order of a race.** Hold each side at an observed point and release them in the order that fails. Repetition and scheduler step counts vary with the machine and runtime.

## Documentation and review scope

Check user-visible changes against the [documentation checklist](docs/development.md#review-checklist) and the affected [reference](docs/reference.md) or [architecture](docs/architecture.md) section. Verify that examples and installed skills still lead to the documented outcome. Review prose and layout directly. Reserve automated checks for concrete contracts such as working links, valid configuration and executable examples.
