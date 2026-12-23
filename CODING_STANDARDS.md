# Coding standards

Apply each relevant section to the diff. For each finding, cite the heading and changed location, then explain the failure or maintenance cost. The [quality gates](docs/development.md#quality-gates) define the automated checks.

For a delegated review, include this file from the revision under review when sharing it is authorized. If the reviewer cannot access it, report the standards check as unverified.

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

Ask which product defect would make the test fail and which harmless refactor could break it. Verify observable results through the public interface. For a bug fix, identify a case that fails with the old behavior. Reuse an existing case when it already demonstrates the failure.

- Exercise the real parser, validation and local queue when testing a CLI workflow. Replace external effects at their boundary. A fake must preserve the response shape and failure behavior the caller relies on.
- Avoid assertions that repeat an earlier assertion or check a value supplied entirely by the test. When testing a retry, verify the resulting work or receipt and whether a duplicate was created.
- Count internal calls only when the count protects a specific cost or side effect. One representative test can protect against repeated serialization of a large task. Use behavior checks for the remaining input cases.
- Keep fixtures small. Before adding tests for a helper, simplify it or use an existing tool. Separate coverage is justified when a faulty helper could silently invalidate independent checks. Remove helpers and their tests when the last consumer disappears.

## Documentation and review scope

Check user-visible changes against the [documentation checklist](docs/development.md#review-checklist) and the affected [reference](docs/reference.md) or [architecture](docs/architecture.md) section. Verify that examples and installed skills still lead to the documented outcome. Review prose and layout directly. Reserve automated checks for concrete contracts such as working links, valid configuration and executable examples.
