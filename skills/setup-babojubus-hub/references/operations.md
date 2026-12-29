# Operate the service

## Node access

Run the command for the approved change. Set `$invite` to a fresh private output path for each issuance and `$node` to the verified node ID.

```sh
"$cli" --config "$config" hub nodes
"$cli" --config "$config" hub invite --output "$invite"
"$cli" --config "$config" hub rotate "$node" --output "$invite"
"$cli" --config "$config" hub revoke "$node"
```

- **Join** — invite once per environment. Give the developer the HTTPS origin, CA trust information, recorded Hub ID and Worker ID. Transfer the expiring single-use file privately. After redemption, compare the new entry in `hub nodes` with the node ID confirmed on the node. On the node, use `/setup-babojubus` (install with `npx skills add babo-jeonguk/BaboJUBus --skill setup-babojubus`).
- **Replace** — for a lost or expired credential or an interrupted enrollment, inspect `hub nodes`, then rotate the active node to preserve its ID and ownership. Transfer the invitation privately and run `remote connect` on the node. The old credential remains valid until redemption or expiry. Confirm the new generation in the list and the matching server-confirmed identity on the node.
- **Compromise** — revoke immediately and check the `revoked` state. This permanently ends the node's access and pending invitations while retaining accepted work. A replacement needs a new, separately approved enrollment.

## Credential and certificate expiry

An online node renews its own credential. Set `hub.node_credential_lifetime_days` (30–365, default 90) for future issuances.

Check daily and alert on a nonzero exit. For an HTTPS ingress, set `$public_cert` to a copy of its public certificate.

```sh
"$cli" --config "$config" hub credential-health
"$cli" --config "$config" hub credential-health --public-cert "$public_cert" --summary
```

For a node that is due, run `remote maintain` on it. For an expired node, replace its credential. Renew certificates where TLS terminates, reload that service and check again.

## Worker registrations and labels

To label a Worker, set `display_name` in the Hub config:

```json
{
  "workers": {
    "personal-dot": {"display_name": "Personal", "oauth_subject": "personal-subject-id"},
    "work-dot": {"display_name": "Work", "oauth_subject": "work-subject-id"}
  }
}
```

Every enrolled node can read labels, so use an alias without personal data. Registrations and labels take effect when the Hub restarts. Compare `workers list` on a node with the config afterwards.

## Worker access

Suspend a Worker when its connected account, token, mailbox or webhook receiver may be compromised. Set `$worker` to its exact configured ID.

1. **Suspend** the Worker before changing its configuration. No restart is needed. Require `"state": "suspended"`.

   ```sh
   "$cli" --config "$config" hub workers suspend "$worker"
   "$cli" --config "$config" hub workers list
   ```

   This ends its claims, subscriptions and open notices. Content it already received cannot be recalled. Owners keep their tasks and answers and can reassign waiting work to another authorized Worker.

   On `UNKNOWN_WORKER` nothing was suspended. Compare the ID and `$config` with the running service. If you cannot suspend the right Worker at once, stop the Hub.
2. **Recover the account** while the Worker stays suspended. Confirm that the intended person controls the account, mailbox and webhook receiver.
   - **OAuth** — remove unauthorized sessions and grants and replace compromised factors at the provider. Issued access tokens stay valid until they expire, so wait for their maximum lifetime or map the Worker to a new verified subject and restart the Hub.
   - **Token** — put a new secret in the Worker's `token_env`, update the authorized client and restart the Hub.
   - Confirm that the old credential gets a 401. `WORKER_SUSPENDED` means that it still signs in.
3. **Resume** with operator approval after every check in step 2 passes. Require `"state": "active"`.

   ```sh
   "$cli" --config "$config" hub workers resume "$worker"
   ```

   Have the Worker subscribe again with a new signing secret. It claims unfinished work again. Notices are not resent.
4. **Record** the Worker ID and both times privately. Restoring an older backup needs this record.

## Suspect answers

After suspending the Worker, establish the affected period in UTC from records outside the Hub, such as the account's sign-in history.

1. List when the Hub gave the Worker access. Follow `next_cursor` until it is `null`.

   ```sh
   "$cli" --config "$config" hub audit --worker "$worker" --from "$from_utc" --until "$until_utc"
   ```

   The Hub keeps 30 days and at most 10,000 events. If `coverage.complete` is `false`, report the gap as unknown access. A claim shows that the Worker could read a task.
2. Tell each owner privately the Worker ID, the period and only that owner's affected tasks. Each owner finds the answers with `results find` on its node and flags every match.
3. Have the owners verify flagged answers against the approved snapshot in a trusted environment. An owner clears a flag after deciding that the answer can be used.

## Retention

Set top-level `completed_retention` to positive seconds from terminal submission (default seven days) or `null` to keep results. Expired IDs cannot be reused. Manage backup lifetimes separately.

## Remaining work

Hub reminders default to on. Set top-level `"residual_reminder": false` to disable them. After at least five minutes of inactivity, a partially completed batch may receive one extra notice per Worker. Check existing reminders, active claims and unresolved delivery before requesting another notice.

## Upgrade an existing Hub

Opening the database with a new release can upgrade its storage, and the prior release then refuses it. Keep the prior environment and a verified backup for rollback.

1. Capture node IDs, states and generations with `hub nodes`. [Back up the stopped Hub](recovery.md#back-up), check the backup with the prior launcher and match its Hub ID and origin to operator records.
2. Install the reviewed revision separately. Stage a disposable copy of the backup with the prior launcher. Point a private test config at its database, open it with the new launcher and compare `hub nodes` with the captured list. Keep production access and outbound delivery blocked during testing.
3. Resolve any discrepancies before switching launchers. With the original config, key and database path, run `doctor --json` and confirm the Worker in `oauth_workers`. [Start and verify the service](deploy.md#start-and-verify-the-service), then compare the production node list with the original and run `hub credential-health`. Coordinate node, skill and Dot instruction updates.

If the new release fails before new writes or notices, stop it and [restore](recovery.md#restore) the verified backup with the prior launcher. Otherwise keep the database and repair the new release.

## Diagnostics

For startup failures check ownership, key availability, another running Hub and listener conflicts. For delivery failures inspect sanitized notice state, service SMTP environment or Events subscription. Reconcile uncertain attempts before a reminder.

## Retire

Choose with the operator which state to archive or destroy. Drain work, withdraw node access, unsubscribe Dot, remove OAuth grants and close ingress. Stop the supervised service, preserve a final backup with separate key custody and remove service registration and environment. Keep database, sidecars, config, keys, credentials and backups until each deletion is approved. Destroying the last key makes all its snapshots unreadable.
