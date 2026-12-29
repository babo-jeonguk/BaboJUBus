# Offline maintenance

Work on local storage on a Linux host with Python 3.12+. Give each output a new absolute path in a private directory.

## Back up

Drain active claims. Stop writers, Workers and notification senders on every affected queue. Disable automatic restarts. Confirm they are stopped before passing `--stopped`.

```sh
"$cli" --config "$config" hub backup --out "$snapshot" --config-out "$saved_config" --stopped
```

Keep the config outside the snapshot. Record the Hub ID, origin and redacted inventory. Keep the Hub key, TLS keys and service secrets in separate custody, because the backup does not contain them. For a partial output preserve the protected config and retry with fresh paths. Verify the snapshot with the restore check. Turn automatic restarts on again when the Hub returns to service.

## Restore

Use the matching configuration and recovered key. Pin the independently recorded identity.

```sh
"$cli" --config "$config" hub restore --from "$snapshot" --stage "$stage" --expected-hub-id "$hub_id" --expected-origin "$origin" --check-only
```

The stage has the state of the snapshot. Bring it up to date from independent records:

- Review claims, outstanding notices and retention due at first open. Use `--apply-retention` for approved staged expiry.
- Repeat `--revoke-node ID` for each node revoked since the snapshot.
- Repeat `--suspend-worker ID` for each Worker compromised or given new credentials since the snapshot, even if it is active again today.
- Have owners flag again the answers they set aside since the snapshot.
- Online nodes renew their credentials on their own. Follow the [stale restore](recovery.md#stale-hub-backup-restore) unless records show that no node credential or invitation changed since the snapshot.

Then [verify and activate](recovery.md#verify-and-activate-either-stage) the stage.

### Backups from an earlier storage version

Restore accepts only the current storage version. For an earlier backup, work on an isolated host with network access and senders blocked:

1. Stage the backup with the release that wrote it. Keep the original unchanged.
2. Copy the staged database, point an isolated config at the copy and open it with the current release, for example with `hub nodes`. This upgrades the copy.
3. Back up the upgraded copy with the current release and restore from that backup.

Without the release that wrote the backup, stop and tell the operator.

## Stale Hub backup restore

A snapshot can bring back node credentials and invitations that were replaced or withdrawn since. This procedure gives every remaining node a fresh credential under its existing node ID before the Hub reopens.

Make `$isolated_config` from the Hub config with the recovered Hub key and a `database` path outside `$stage`. Set `$recovered_hub`, `$hub_id` and `$origin` from operator records.

1. **Isolate** the old Hub and the stage from nodes, Workers and outbound delivery, including after a reboot. Collect from independent records which nodes are authorized and which Workers were suspended or recovered since the snapshot. Without those records, keep the Hub offline.
2. **Check, then stage.** Pass `--revoke-node` for every node in the snapshot without current authorization and `--suspend-worker` for every Worker on the list.

   ```sh
   "$cli" --config "$isolated_config" hub restore --from "$recovered_hub/snapshot" --stage "$stage" --expected-hub-id "$hub_id" --expected-origin "$origin" --check-only
   "$cli" --config "$isolated_config" hub restore --from "$recovered_hub/snapshot" --stage "$stage" --expected-hub-id "$hub_id" --expected-origin "$origin" --revoke-node NODE_ID --suspend-worker WORKER_ID
   ```

   Then set `database` in `$isolated_config` to `$stage/hub.sqlite3`.

3. **Wait out old invitations.** Read `last_unused_invite_expires_at` and continue after that time.

   ```sh
   "$cli" --config "$isolated_config" hub credential-health
   ```

4. **Replace each node credential.** Reconcile `inventory.uncertain_deliveries` in the stage's `maintenance.json` with the transport first, because the first start settles those entries. Start the staged Hub on a private path that only the recovery operator and the node being replaced can reach. Issue a rotation for each authorized node, then redeem it on that node with the invitation on stdin.

   ```sh
   "$cli" --config "$isolated_config" hub rotate NODE_ID --output "$invitation"
   "$cli" --config "$config" remote connect --restore-node NODE_ID --expect-hub-id HUB_ID
   ```

   Here `$cli` and `$config` are the node's. Require `server_confirmed: true` with the expected Hub ID, node ID and owner. After an unclear result, repeat with a fresh rotation or revoke the node. A node enrolled after the snapshot is missing from the stage. [Enroll it](operations.md#node-access) as a new node with a new `credential_file` after reopening.
5. **Reopen** once every node is confirmed or revoked. Resume a Worker only after its [account recovery](operations.md#worker-access). Stop the staged Hub and continue with step 3 of [verify and activate](recovery.md#verify-and-activate-either-stage) on this stage. Staging again would drop the new credentials.

## Migrate standalone v2

Prepare an existing Hub with active destination nodes. Follow [backup](recovery.md#back-up) for the Hub and preserve the stopped standalone config, plaintext database and sidecars together on encrypted storage. Map every source batch ID exactly once to an active node ID in a private JSON object. Check for collisions with that owner's existing batches.

```sh
"$cli" --config "$config" hub migrate-standalone --source-config "$source_config" --owners "$owners" --stage "$stage" --stopped --check-only
```

For terminal tasks without a recorded time supply `--completed-at FILE` mapping task IDs to trusted Unix timestamps. The default blocks missing times. With approval, `--missing-timestamp-policy expire` discards undated terminal content while its IDs stay reserved.

## Verify and activate either stage

1. Repeat the selected check with final options, then remove `--check-only` to create `hub.sqlite3` and `maintenance.json` in the isolated stage. Compare source inventories and receipt mappings with staged work, revisions, results and expiry.
2. Before the first start on the staged database, reconcile every entry of `inventory.uncertain_deliveries` in its `maintenance.json` with the transport and account for all post-snapshot changes.
3. Test a disposable copy with outbound delivery and production access blocked **before startup**, because startup sends pending notices. Verify owner visibility and second-node isolation, Worker claims and routing with synthetic work.
4. Keep both sides stopped until discrepancies are resolved. Present evidence for activation approval.
5. Point the stopped Hub config at the verified staged database. Keep old services stopped, start one sender with automatic restarts on and verify identity, routing and outstanding work. Retain the protected originals.

For rollback, stop both sides. Before new production writes or external effects, restore the untouched original config and queue with one sender. Afterwards reconcile new work, credential changes, expiry and delivery history first.
