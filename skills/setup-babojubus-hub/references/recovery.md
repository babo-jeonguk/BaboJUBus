# Offline maintenance

Use local storage supporting atomic no-replace directory publication and directory sync (Linux with `renameat2`). Existing WAL files require Python 3.12+ and SQLite `SQLITE_DBCONFIG_NO_CKPT_ON_CLOSE`. Choose distinct absolute paths without aliases, fresh outputs under private directories and enough memory for a database copy.

## Back up

Drain active claims. Stop writers, Workers and notification senders on every affected queue. Disable automatic restarts. Confirm they are stopped before passing `--stopped`. Keep the matching Hub key in separate custody.

```sh
"$cli" --config "$config" hub backup --out "$snapshot" --config-out "$saved_config" --stopped
```

Keep the config outside the snapshot. Record the Hub ID, origin and redacted inventory. For a partial output preserve the protected config and retry with fresh paths. Verify the snapshot with the restore check.

## Restore

Use the matching configuration and recovered key. Pin the independently recorded identity.

```sh
"$cli" --config "$config" hub restore --from "$snapshot" --stage "$stage" --expected-hub-id "$hub_id" --expected-origin "$origin" --check-only
```

Review claims, outstanding notices and retention due at first open. Reconcile later invitations, rotations, revocations and accepted changes against independent records. Apply known revocations with repeated `--revoke-node ID` and resolve stale invitations and credentials before reopening access. Use `--apply-retention` for approved staged expiry.

## Migrate standalone v2

Prepare an existing Hub with active destination nodes. Follow [backup](recovery.md#back-up) for the Hub and preserve the stopped standalone config, plaintext database and sidecars together on encrypted storage. Map every source batch ID exactly once to an active node ID in a private JSON object. Check for collisions with that owner's existing batches.

```sh
"$cli" --config "$config" hub migrate-standalone --source-config "$source_config" --owners "$owners" --stage "$stage" --stopped --check-only
```

For terminal tasks supply `--completed-at FILE` mapping task IDs to trusted Unix timestamps. The default blocks missing times. With approval, `--missing-timestamp-policy expire` discards undated terminal content and keeps replay tombstones.

## Verify and activate either stage

1. Repeat the selected check with final options, then remove `--check-only` to create `hub.sqlite3` and `maintenance.json` in the isolated stage. Compare source inventories and receipt mappings with staged work, revisions, results and expiry.
2. Block outbound delivery and production access **before startup** on a disposable copy. Startup drains pending notices. Verify owner visibility and second-node isolation, Worker claims and routing with synthetic work and a recording transport. Check subscription scope, expiry and rotation.
3. Reconcile each sending or uncertain notice with the transport and account for all post-snapshot changes. Keep both sides stopped until discrepancies are resolved. Present evidence for activation approval.
4. Point the stopped Hub config at the verified staged database. Keep old services fenced, start one sender and verify identity, routing and outstanding work. Retain the protected originals.

For rollback, stop both sides. Before new production writes or external effects, restore the untouched original config and queue with one sender. Afterwards reconcile new work, credential changes, expiry and delivery history first.
