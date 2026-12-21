# Operate the service

## Node access

Run the relevant command locally as the operator. Set `$invite` to a fresh private output path for each issuance and `$node` to the verified node ID.

```sh
"$cli" --config "$config" hub nodes
"$cli" --config "$config" hub invite --output "$invite"
"$cli" --config "$config" hub rotate "$node" --output "$invite"
"$cli" --config "$config" hub revoke "$node"
```

- **Join** — invite once per environment. Give the developer the HTTPS origin, CA trust information, recorded Hub ID and Worker ID. Transfer the expiring single-use file privately. After redemption, compare the new entry in `hub nodes` with the developer’s server-confirmed node ID. On the node, use `/setup-babojubus` (install with `npx skills add babo-jeonguk/BaboJUBus --skill setup-babojubus`).
- **Replace** — after a lost response inspect nodes first. Rotate an enrolled node to preserve ownership. The old credential remains valid until redemption. Confirm the new generation in the list and matching server-confirmed identity on the node.
- **Compromise** — revoke immediately. Check revoked state. This invalidates access and pending rotations while retaining accepted work.

## Retention

Set top-level `completed_retention` to positive seconds from terminal submission (default seven days) or `null` to keep results. Opening the store or writing can expire content. Expired IDs retain replay protection. Manage backup lifetimes separately.

## Remaining work

Hub reminders default to off. Set top-level `"residual_reminder": true` only when requested. After at least five minutes of inactivity, a partially completed batch may receive one extra notice per Worker on the original accepting transport. Check existing reminders, active claims and unresolved delivery before requesting another notice.

## Upgrade an existing Hub

1. Verify the configured database exists at the recorded absolute path. Capture node IDs, states and generations with `hub nodes`. [Back up the stopped Hub](recovery.md#back-up) and match its Hub ID and origin to operator records.
2. Keep the prior environment. Install the reviewed revision separately and [check the backup](recovery.md#restore) with the new launcher. Stage a disposable copy, point a private test config at its database and compare `hub nodes` with the captured list. Keep production access and outbound delivery blocked during testing.
3. Resolve any discrepancies before switching launchers. With the original config, key and database path, run `doctor --json` and confirm the Worker in `oauth_workers`. [Start and verify the service](deploy.md#start-and-verify-the-service), then compare the production node list with the original. Coordinate node, skill and Dot instruction updates.

## Diagnostics

For startup failures check ownership, key availability, instance lock and listener conflicts. For delivery failures inspect sanitized notice state, service SMTP environment or Events subscription. Reconcile uncertain attempts before a reminder.

## Retire

Choose with the operator which state to archive or destroy. Drain work, withdraw node access, unsubscribe Dot, remove OAuth grants and close ingress. Stop the supervised service, preserve a final backup with separate key custody and remove service registration and environment. Keep database, sidecars, config, keys, credentials and backups until each deletion is approved. Destroying the last key makes all its snapshots unreadable.
