# Signed releases

Install only releases that someone outside the repository has signed, so that write access to the repository alone cannot change a running host. Hubs need a [hardened host](hardened-host.md) with [encrypted backups](encrypted-backups.md) first. Nodes need the same guides' node sections.

Three roles take part:

- The **builder** is a disposable machine that assembles the release.
- The **signer** reviews it and signs it on an offline machine with an approval key that no other machine holds.
- The **operator** installs and switches releases on each host.

A release ID is `<sequence>-<digest>`. The sequence increases with every release. The digest is the SHA-256 of its `SHA256SUMS`.

## Build

Build one release for each role and host platform. On the target host, set `role` to `hub` or `dispatcher` and print its platform label:

```sh
python3 -I - "$role" <<'PY'
import os, platform, sys, sysconfig
v = sys.version_info
print(f"{sys.argv[1]}-linux-{platform.machine()}-glibc{os.confstr('CS_GNU_LIBC_VERSION').split()[1]}-cp{v[0]}{v[1]}-{sysconfig.get_config_var('SOABI')}")
PY
```

Use a builder of the same platform, because the wheels are built for the machine that runs the commands. Export `role`, `target` (that label), `release_id` (lowercase name), `sequence`, `source_commit`, `source_tree` (a checkout of that commit), `builder_python` (with a reviewed `setuptools`) and `stage` (a new directory):

```sh
"$builder_python" -m pip wheel --only-binary=:all: --wheel-dir "$stage/wheels" -r <locked-requirements>
"$builder_python" -m pip wheel --no-deps --no-build-isolation --wheel-dir "$stage/wheels" "$source_tree"
"$source_tree/skills/setup-babojubus-hub/assets/release/build"
```

`<locked-requirements>` lists every third-party dependency with its exact version. Send the directory to the signer, and the printed digest over a separate channel.

## Sign

Create the approval key once with `ssh-keygen -t ed25519` on the offline machine and keep an encrypted offline copy.

For each release, set `$candidate` to the received directory and check it:

```bash
set -euo pipefail
cd "$candidate"
manifest_digest="$(sha256sum SHA256SUMS | cut -d' ' -f1)"
printf '%s\n' "$manifest_digest"
sha256sum --strict --check SHA256SUMS
```

Require the digest that the builder sent. Review the source commit, `RELEASE.txt` and dependency changes, then sign:

```bash
set -euo pipefail
cd "$candidate"
ssh-keygen -Y sign -f "$offline_approval_key" -n babojubus-release-v1 SHA256SUMS
```

## Prepare a host

Install the release programs from a source that you check independently of the release, such as your configuration management. Set `$tools` to that copy of `assets/release`.

```sh
install -d -m 0755 /etc/bb/release /opt/bb/releases
install -d -m 0700 /etc/bb/release/renders /var/lib/bb-release
install -m 0755 "$tools/verify.py" /usr/local/sbin/bb-release-verify
install -m 0755 "$tools/switch" /usr/local/sbin/bb-release-switch
install -m 0755 "$tools/receipt" /usr/local/sbin/bb-release-receipt
ssh-keygen -k -f /etc/bb/release/revoked.krl
chmod 0600 /etc/bb/release/revoked.krl
```

Create these root-owned files:

- `/etc/bb/release/allowed_signers`, with the signer's public key:

  ```text
  babojubus-release namespaces="babojubus-release-v1" ssh-ed25519 <trusted-public-key>
  ```

- `/etc/bb/release/host.json`, mode `0600`. This is the Hub form:

  ```json
  {
    "v": 1,
    "role": "hub",
    "target": "<platform-label>",
    "units": [
      "bb-capture@hub-preflight.service",
      "bb-capture@hub.service",
      "bb-expiry-hub-guard.service",
      "bb-expiry@hub.service",
      "bb-expiry@hub.timer",
      "bb-hub-window.service",
      "bb-hub-window.timer",
      "bb-hub.service"
    ],
    "user": "bb-hub",
    "config": "/etc/bb/hub/config.json",
    "expect": {"origin": "<hub-origin>", "hub_id": "<hub-id>", "node_id": null}
  }
  ```

  For a node, use role `dispatcher`, its own user and config, its `node_id` and the sorted units `bb-capture@dispatcher.service`, `bb-capture@dispatcher.timer`, `bb-expiry@dispatcher.service`, `bb-expiry@dispatcher.timer` and, with a tunnel, `bb-tunnel.service`.

For each unit, install [hold.conf](../assets/release/hold.conf) as `/etc/systemd/system/<unit>.d/10-bb-release-hold.conf` with mode `0644`. For `bb-hub.service` or `bb-tunnel.service`, install [hold-serving.conf](../assets/release/hold-serving.conf) under that name instead. Keep these files across releases.

## Verify and install

Set `$id` to the release ID and take every expected value from the signer, not from the received files.

```sh
release="/opt/bb/releases/$id"
mkdir -m 0755 "$release" && python3 -I /usr/local/sbin/bb-release-verify --input "$received" --stage "$release/bundle" \
  --expected-manifest "<digest>" --target "<platform-label>" --sequence "<sequence>" \
  --role "<hub-or-dispatcher>" --release-id "<release-name>"
```

Continue only after `VERIFIED`:

```sh
python3 -I -m venv "$release/venv"
PIP_CONFIG_FILE=/dev/null "$release/venv/bin/python" -I -m pip --isolated install --no-input --no-cache-dir --no-index --find-links "$release/bundle/wheels" --only-binary=:all: --require-hashes --no-deps -r "$release/bundle/requirements.txt"
"$release/venv/bin/python" -I -m pip --isolated check
chown -hR root:root "$release"
find "$release" -type d -exec chmod 0755 {} +
find "$release" -type f -exec chmod go-w,a+rX {} +
```

On a Hub, also set `$release/bundle/kit/skills/setup-babojubus-hub/assets/hardened-host/window` to mode `0755`.

| Exit | Meaning |
| --- | --- |
| 2 `INVALID` | The files or expected values do not match. Get the exact release from the signer. |
| 3 `UNVERIFIED` | The signature, signer file or revocation list was not accepted. |
| 4 `IO` | The stage could not be written. Retry with a new path. |

The command stops if this release is already installed. After a failure delete only the directory that this attempt created. The running release is unchanged.

Then render this release's templates for the host and list them in `/etc/bb/release/renders/<id>.json`, mode `0600`. Include one entry for every unit file, every rendered drop-in and any other rendered host file:

```json
[
  {
    "source": "skills/setup-babojubus-hub/assets/hardened-host/hub.service",
    "source_sha256": "<sha256-in-the-release>",
    "dest": "/etc/systemd/system/bb-hub.service",
    "rendered_sha256": "<sha256-of-the-rendered-file>",
    "mode": "0644"
  }
]
```

Export `role` and `target`, then record the installed release:

```sh
bb-release-receipt "$id"
```

## First release

On a Hub, first [test the release on an isolated copy](operations.md#upgrade-an-existing-hub), because it can upgrade the storage. Close the ingress, stop clients and hold the lock while you replace the unsigned installation. Keep copies of the launcher link and every file you replace.

1. In one root shell, take the lock and stop the timers and the serving unit (`bb-hub.service` or `bb-tunnel.service`):

   ```sh
   exec 9<>/run/lock/bb-ops.lock
   flock -n 9 || echo "another operation is running"
   ```

   Continue only with the lock held and no `owned` or `fence` file in `/run/bb-window`.
2. Point the host at the release. On a node's machine, leave out the `window` link.

   ```sh
   ln -sfn "releases/$id" /opt/bb/current
   ln -sfn /opt/bb/current/venv/bin/babojubus /opt/bb/bin/babojubus
   ln -sfn /opt/bb/current/bundle/kit/skills/setup-babojubus-hub/assets/hardened-host/archive.py /usr/local/libexec/bb/archive.py
   ln -sfn /opt/bb/current/bundle/kit/skills/setup-babojubus-hub/assets/hardened-host/window /usr/local/libexec/bb/window
   ```

3. Install the rendered files. Write `{"v":1,"role":"<role>","max":"<id>"}` to `/var/lib/bb-release/high-water` with mode `0600`.
4. Run `systemctl daemon-reload` and start the serving unit. On a Hub, require `ready: true` from `hub status`, run with `runuser` alone because this shell already holds the lock. On a node, run `remote maintain` and require `server_confirmed: true` from `remote status`.
5. Release the lock with `exec 9>&-`, start the timers and reopen the ingress and clients.

If step 4 fails, stop the serving unit. If the storage and node credentials are confirmed unchanged, restore the copies, run `systemctl daemon-reload`, start the previous installation and finish with step 5. Otherwise keep the current state and repair the new release.

## Switch releases

Check first that the new release can hand back to the old one. A release can upgrade the database, and an older release then refuses it. Test the new release and the return on an [isolated copy](operations.md#upgrade-an-existing-hub).

Install the new release beside the running one. Its render list must name the same `dest` paths as the running release. Keep the rendered files of both releases, because going back needs the earlier ones. Write `/etc/bb/release/approval.json`, mode `0600`, from the signer's approval. For a return to an older release, use mode `rollback`:

```json
{"v": 1, "mode": "forward", "from": "<running-id>", "to": "<new-id>", "role": "hub", "target": "<platform-label>", "epoch": "lease-v1"}
```

Close the ingress and stop clients until the switch is finished, because the program controls only its own units. Then start:

```sh
bb-release-switch begin hub "$from" "$to"
```

Use `rollback` in place of `begin` to return to an older release, and `dispatcher` in place of `hub` on a node. The program stops at two points with exit 6:

- `stage=waiting result=render` — install the rendered files of the selected release, then run `bb-release-switch resume hub`.
- `stage=waiting result=commit` — the new release is running. Check identity, queue and delivery with read-only commands, run with `runuser` alone because `hub_locked` refuses during a switch. Then run `bb-release-switch commit hub`, or `bb-release-switch reject hub` to go back. After `reject`, commit the old release the same way.

After a crash or reboot, run `resume`. If it interrupted the installation of rendered files, finish installing them first. The program keeps its state in `/var/lib/bb-release`; leave those files, `/opt/bb/current` and the hold files to it. Reopen the ingress and clients after `stage=done`.

| Exit | Meaning |
| --- | --- |
| 0 | Finished, or nothing to do. |
| 2 | Wrong arguments. |
| 3 | Refused: the approval, installed files, units or signer do not match. An open switch stays open. |
| 4 | A unit or check failed. An open switch stays open. Run `reject` or repair the cause and `resume`. |
| 5 | A backup or another operation is running. Try again later. |
| 6 | Waiting for you, as above. |

## Replace the approval key

Get the new public key from the signer over a separate channel and add it to `allowed_signers`. For a planned change, remove the old key when the last release signed with it is retired.

If the old key was lost or stolen, stop switching, remove it from `allowed_signers` and revoke it. `-u` keeps earlier revocations:

```sh
ssh-keygen -k -u -f /etc/bb/release/revoked.krl <old-public-key>
```

Have the signer review and sign the releases that you still need with the new key. For each installed release, unset `role` and `target` and run `bb-release-receipt "$id"`. Continue only if the digest equals `tree_sha256` in its `receipt.json` and the SHA-256 of `/etc/bb/release/renders/$id.json` equals `renders_sha256`. Then replace `SHA256SUMS.sig` in its `bundle` and require `VERIFIED`:

```sh
bb-release-verify --recheck "/opt/bb/releases/$id/bundle" --expected-manifest "${id#*-}"
```

Afterwards export `role` and `target` and run `bb-release-receipt "$id"` again.
