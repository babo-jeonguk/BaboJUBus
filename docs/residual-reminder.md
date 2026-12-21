# Residual work reminders

Residual reminders are an opt-in Hub feature that sends at most one additional notice when a partially completed batch still has queued work for the same worker.

## Configuration

Residual reminders are disabled by default. Enable them explicitly in the Hub configuration:

```json
{
  "residual_reminder": {
    "enabled": true
  }
}
```

The shorthand `"residual_reminder": true` is also accepted. Remote-mode configurations reject local Hub notification settings, including `residual_reminder`.

Standalone mode does not run the scanner or automatic recovery. Ordinary standalone draining keeps its existing pending-state query and `min(limit, 100)` bound. The setting has no effect on a standalone queue, and no additional database schema is added to either store format.

## Trigger conditions

The Hub delivery loop runs ordinary notification draining, a separate automatic-recovery task, and (only when enabled) a bounded residual scanner in separate asyncio tasks. Automatic recovery starts immediately even when configuration is off, so previously pending automatic reminders are canceled instead of sent. Slower automatic delivery or scanning therefore does not delay ordinary notification drains; overlapping scans are not started while one is still running, and shutdown cancels and awaits the background tasks. Errors are isolated per task and do not stop the other paths.

Hub notification draining uses independent in-memory cursors for ordinary notices and automatic recovery. Each cursor fixes an upper-bound `rowid` snapshot at the start of a cycle, scans at most 100 physical notification rows per tick in `rowid` order before classifying pending state, and wraps to a fresh snapshot after finishing the cycle. New rows cannot extend the active cycle. Rows that do not match the path or are not pending still advance the cursor, and stopping at the send limit advances only through examined rows. Each tick sends at most 20 notices. Ordinary and automatic paths skip each other's notices without changing state.

The scanner walks logically active task rows in `rowid` order in fixed-size pages. A task is logically queued when it is `queued` or when it is `claimed` with an expired lease, even if no status call has requeued it yet. Each scan cycle fixes an upper-bound `rowid` snapshot before paging and wraps to a fresh snapshot after finishing it, so continuously arriving tasks cannot extend one cycle and starve earlier rows. Each scan attempts at most a bounded number of reminders.

A reminder is eligible for one batch/worker only when all of these conditions hold:

- The initial `new` notification for that batch/worker was accepted.
- The reminder uses the same channel as the initial notice. If the initial channel was `auto`, the reminder is pinned to the transport that actually accepted the initial delivery (`smtp` or `events`) instead of re-evaluating `auto` later.
- At least one task in the batch for the worker has a terminal result (`completed`, `unverified`, or `blocked`) and at least one task for the same batch/worker is still logically queued (`queued`, or `claimed` with an expired lease).
- No task in the batch/worker has an active claim lease, and the worker has fewer than six live claims across all batches. Lease expiry is evaluated from the scanner's clock without requiring a status call to rewrite the task state.
- The latest activity for the batch/worker—terminal completion time, claim start, notification update, change creation, or delivery attempt—is at least five minutes (300 seconds) old.
- There is no existing reminder (`manual` notice) for the batch/worker, no `pending`, `sending`, or `uncertain` notice or attempt, and no notice using `channel=none`.

The reminder is reserved as a normal `manual` notification with a deterministic protected event key and uses the existing delivery-send claim. Automatic notices are recognized solely in Hub stores as `kind='manual'` with that exact protected event tag; explicit `bridge_ring_doorbell` requests remain ordinary notices. The database uniqueness constraint and transaction locks prevent duplicate reservations from concurrent scans or restarts. Ordinary delivery is the default entry point, while automatic recovery uses a dedicated entry point.

## Safety rechecks

Before any automatic reminder moves to `sending`, the notification claim transaction prunes expired work, reloads the actual row, and rechecks the path and eligibility against the current database state, including when a pending reminder is recovered after a Hub restart. Ordinary delivery skips an automatic notice unchanged; automatic recovery skips an ordinary notice unchanged. These skips are distinct from guard failures and make no state changes. If the automatic row is eligible but the state changed—for example a worker claimed the residual task, another reminder appeared, or the channel is no longer valid—it is marked `disabled` with a fixed cancellation detail and zero attempts instead of being sent. Missing automatic guard fails closed, and disabling the feature cancels a previously pending automatic reminder under the same guard. Already `sending` or `uncertain` notices are never retried by draining.

Once an automatic reminder exists for a batch/worker (including a failed, disabled, or canceled one), no further automatic reminder is created for that batch/worker. Explicit `bridge_ring_doorbell` requests remain available as before but also suppress later automatic reminders for that batch/worker.
