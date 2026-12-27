# Releases

This guide covers independent approval, signing, verifier bootstrap, verification,
offline installation, switching and rollback for both Hub and Dispatcher hosts. It
also applies on a Dispatcher-only host without a source checkout.

A release is standard Python wheels, copied kit files, `requirements.txt` and GNU
`SHA256SUMS` with a detached OpenSSH signature. There is no unattended download
service, package archive or host-side dependency resolver. Host OS packages, the
trusted Python implementation, OpenSSH, pip, systemd, coreutils, root-owned signer
policy, local config, pins, rendered files and trust roots are administrator-provided
base components, not release files.

## Operator order

1. The disposable builder prepares the unsigned candidate and prints its manifest digest. An independent custodian verifies and signs the exact release on a separate offline signing system ([Independent approval](releases.md#independent-approval), [Release contents and grammar](releases.md#release-contents-and-grammar), [Prepare and sign the release](releases.md#prepare-and-sign-the-release)).
2. The host administrator bootstraps the trusted verifier, switch program, signer policy, runtime paths, hold drop-ins, host profile and approval ([Host bootstrap](releases.md#host-bootstrap)).
3. The host administrator verifies the candidate, installs it offline, renders only approved host files and writes the render map and receipt ([Verify the candidate](releases.md#verify-the-candidate), [Offline install into the final directory](releases.md#offline-install-into-the-final-directory), [Render map and receipt](releases.md#render-map-and-receipt)).
4. The operator switches, tests, commits, rejects or rolls back with external fences closed ([Operator procedure](releases.md#operator-procedure)).
5. On any refused candidate, keep the current release usable and obtain exact approved artifacts from the custodian.

## Independent approval

Repository write access, a branch push, a tag, a repository checksum, branch protection
or a CI attestation does not authorize a release. Approval comes from a custodian
independent of repository administrators, CI, host service identities and signing keys.

The custodian must receive and review the exact reviewed source commit, the isolated
disposable build environment, the complete per-target build output with independent
upstream hashes or provenance, the dependency diff with resolved versions, and captured
test and compatibility evidence. Build one directory per target tuple: role, OS, glibc,
architecture, Python implementation and minor version, and ABI. Include the complete
transitive closure and environment-specific dependencies for that target. Download
prebuilt third-party wheels by default. Build code runs only in the disposable
non-production builder, never on a Hub or Dispatcher host. Missing target wheels are a
refusal for that target; never fall back to a source distribution. Audit or rebuild the
exact bytes independently; a signature does not make unreviewed code safe.

## Release contents and grammar

The release root contains exactly `RELEASE.txt`, `requirements.txt`, `SHA256SUMS`,
`SHA256SUMS.sig`, `wheels/` and `kit/`. Text files are ASCII with LF endings including
the last line, no blank or comment lines, CR, BOM, tabs, trailing spaces, duplicate
entries or unknown keys.

`RELEASE.txt` has these keys in this order and spelling:

```
product: babojubus
release_id: <lowercase-id>
sequence: <positive-decimal>
source_commit: <40-lowercase-hex>
role: hub
target: <role>-linux-<machine>-glibc<major>.<minor>-cp<major><minor>-<SOABI>
compatibility_epoch: lease-v1
```

`release_id` matches `[a-z0-9][a-z0-9._-]{0,63}` and `sequence` is a positive decimal
without leading zero, at most `2^63 - 1`. The role is `hub` or `dispatcher`. The host
interpreter computes the target from `sys.platform == linux`, CPython, 64-bit userspace,
`platform.machine()` exactly `x86_64` or `aarch64`, `os.confstr("CS_GNU_LIBC_VERSION")`
exactly `glibc <major>.<minor>`, Python `sys.version_info[:2]`, and nonempty lowercase
`sysconfig.get_config_var("SOABI")`. The signed, approved and computed targets must match
byte for byte; a different machine, glibc minor, Python minor or ABI needs its own target
and rehearsal. Trusted target pip checks wheel tags and metadata as an additional gate.

`requirements.txt` is sorted by unique canonical distribution name, one line per local
wheel:

```
<name>==<version> --hash=sha256:<64-lowercase-hex>
```

Names are lowercase ASCII alphanumeric segments separated by single hyphens. Versions
are canonical concrete PEP 440 forms without wildcards, ranges, markers, extras,
duplicate hashes, URLs, options or continuation lines. Every requirement maps to exactly
one wheel and digest, and every wheel is referenced.

`wheels/` is flat and contains ordinary PEP 427 wheel basenames only. `kit/` contains the
exact role allowlist under `kit/skills/`: both roles include Hub
`references/releases.md` and `assets/phase1/{archive.py,capture@.service,export.sshd.conf,expiry@.service,expiry@.timer}`.
Hub adds Hub `{SKILL.md,agents/openai.yaml,references/deploy.md,references/operations.md,references/recovery.md,references/phase1-migration.md,references/dot-instructions.md}`
and `assets/phase1/{window,hub.service,hub-window.service,hub-window.timer,capture@hub-preflight.conf,public.nginx.conf,tunnel.sshd.conf,expiry-hub-guard.service}`.
Dispatcher adds Dispatcher `{SKILL.md,agents/openai.yaml,references/installation.md,references/maintenance.md,references/connection.md,references/verification.md,references/remote.md,references/dot-instructions.md}`
and Hub `assets/phase1/{capture@dispatcher.conf,dispatcher-capture.timer,tunnel.service,tunnel.ssh_config}`.
Extra or missing files, extra or empty directories, symlinks, hard links and special
files are refused even if listed hashes match.

`SHA256SUMS` lists every regular file beneath `wheels/` and `kit/` plus `RELEASE.txt` and
`requirements.txt`, not itself or `SHA256SUMS.sig`. Lines are bytewise path-sorted,
unique, and exactly `<64-lowercase-hex><two ASCII spaces><path><LF>`.

## Prepare and sign the release

### Builder: prepare the unsigned candidate

Work only in the disposable, isolated builder. The builder never receives the approval
key, private signing key or a signing agent. Set the reviewed source at `$source_tree`,
the trusted build interpreter at `$builder_python`, the isolated target wheel cache at
`$wheelhouse`, and a fresh release directory at `$stage`.

1. Build the project wheel from the exact reviewed source with pinned build tools and no
   dependency resolution:

```sh
"$builder_python" -m pip wheel --no-deps --no-build-isolation --wheel-dir "$stage/wheels" "$source_tree"
```

2. Copy only the locked third-party wheels for the exact target, with the complete
   transitive closure, into `$stage/wheels/`. Do not include source distributions.
3. Set the approved values in these shell variables: `release_id`, `sequence`,
   `source_commit`, `role`, `target`. Run the inventory block from the reviewed source
   tree. It needs Bash. It writes `RELEASE.txt`, derives `requirements.txt` from the
   selected wheels, copies the exact role kit, writes the bytewise-sorted `SHA256SUMS`,
   and prints the manifest digest. It does not sign, and a failed command produces no
   digest.

```bash
set -euo pipefail
install -d -m 0700 "$stage/wheels" "$stage/kit"
cat > "$stage/RELEASE.txt" <<EOF
product: babojubus
release_id: $release_id
sequence: $sequence
source_commit: $source_commit
role: $role
target: $target
compatibility_epoch: lease-v1
EOF
"$builder_python" -I - "$stage" <<'PY'
import hashlib
import pathlib
import re
import sys

stage = pathlib.Path(sys.argv[1])
rows = []
for wheel in sorted((stage / "wheels").glob("*.whl")):
    dist, version = wheel.name.split("-")[:2]
    name = re.sub(r"[._]+", "-", dist.lower())
    digest = hashlib.sha256(wheel.read_bytes()).hexdigest()
    rows.append((name, version, digest))
rows.sort()
(stage / "requirements.txt").write_bytes(
    "".join(f"{name}=={version} --hash=sha256:{digest}\n" for name, version, digest in rows).encode("ascii")
)
PY
case "$role" in
  hub)
    kit_files=(
      skills/setup-babojubus-hub/references/releases.md
      skills/setup-babojubus-hub/assets/phase1/archive.py
      skills/setup-babojubus-hub/assets/phase1/capture@.service
      skills/setup-babojubus-hub/assets/phase1/export.sshd.conf
      skills/setup-babojubus-hub/assets/phase1/expiry@.service
      skills/setup-babojubus-hub/assets/phase1/expiry@.timer
      skills/setup-babojubus-hub/SKILL.md
      skills/setup-babojubus-hub/agents/openai.yaml
      skills/setup-babojubus-hub/references/deploy.md
      skills/setup-babojubus-hub/references/operations.md
      skills/setup-babojubus-hub/references/recovery.md
      skills/setup-babojubus-hub/references/phase1-migration.md
      skills/setup-babojubus-hub/references/dot-instructions.md
      skills/setup-babojubus-hub/assets/phase1/window
      skills/setup-babojubus-hub/assets/phase1/hub.service
      skills/setup-babojubus-hub/assets/phase1/hub-window.service
      skills/setup-babojubus-hub/assets/phase1/hub-window.timer
      skills/setup-babojubus-hub/assets/phase1/capture@hub-preflight.conf
      skills/setup-babojubus-hub/assets/phase1/public.nginx.conf
      skills/setup-babojubus-hub/assets/phase1/tunnel.sshd.conf
      skills/setup-babojubus-hub/assets/phase1/expiry-hub-guard.service
    )
    ;;
  dispatcher)
    kit_files=(
      skills/setup-babojubus-hub/references/releases.md
      skills/setup-babojubus-hub/assets/phase1/archive.py
      skills/setup-babojubus-hub/assets/phase1/capture@.service
      skills/setup-babojubus-hub/assets/phase1/export.sshd.conf
      skills/setup-babojubus-hub/assets/phase1/expiry@.service
      skills/setup-babojubus-hub/assets/phase1/expiry@.timer
      skills/setup-babojubus/SKILL.md
      skills/setup-babojubus/agents/openai.yaml
      skills/setup-babojubus/references/installation.md
      skills/setup-babojubus/references/maintenance.md
      skills/setup-babojubus/references/connection.md
      skills/setup-babojubus/references/verification.md
      skills/setup-babojubus/references/remote.md
      skills/setup-babojubus/references/dot-instructions.md
      skills/setup-babojubus-hub/assets/phase1/capture@dispatcher.conf
      skills/setup-babojubus-hub/assets/phase1/dispatcher-capture.timer
      skills/setup-babojubus-hub/assets/phase1/tunnel.service
      skills/setup-babojubus-hub/assets/phase1/tunnel.ssh_config
    )
    ;;
  *)
    echo "invalid role" >&2
    exit 1
    ;;
esac
for rel in "${kit_files[@]}"; do
  install -D -m 0644 "$source_tree/$rel" "$stage/kit/$rel"
done
(
  cd "$stage"
  {
    printf '%s\0' RELEASE.txt requirements.txt
    find wheels kit -type f -print0
  } | LC_ALL=C sort -z | while IFS= read -r -d '' rel; do
    digest="$(sha256sum "$rel")"
    digest="${digest%% *}"
    printf '%s  %s\n' "$digest" "$rel"
  done > SHA256SUMS
  sha256sum SHA256SUMS | cut -d' ' -f1
)
```

4. Transfer the completed unsigned directory and the printed manifest digest,
   `release_id`, `sequence`, `target`, `role`, and `compatibility_epoch` to the
   independent custodian over a separate authenticated channel independent of the
   repository. The manifest digest is the SHA-256 of the exact `SHA256SUMS` bytes.

### Custodian: verify and sign on the offline signing system

Receive the candidate directory on the separate offline signing system, not in the
build environment. Set `$candidate` to the received directory and
`$offline_approval_key` to the offline approval key. First recompute the digest of
`SHA256SUMS` and check every listed hash. Then review the source commit, target, role and
values against the independent approval. Compare the recomputed digest with the digest
received over the separate authenticated channel and stop on any difference before
signing.

```bash
set -euo pipefail
cd "$candidate"
manifest_digest="$(sha256sum SHA256SUMS | cut -d' ' -f1)"
printf '%s\n' "$manifest_digest"
sha256sum --strict --check SHA256SUMS
```

After reviewing the source commit, values and checked output, sign `SHA256SUMS` on this
offline signing system only:

```bash
set -euo pipefail
cd "$candidate"
ssh-keygen -Y sign -f "$offline_approval_key" -n babojubus-release-v1 SHA256SUMS
```

## Signing and delivery

The default authority is one dedicated offline Ed25519 approval key under independent
human custody with encrypted offline recovery. No repository key, CI key, developer key
or host service key may sign releases. Never put the private signing key in the release,
repository or host service files. Provision the host signer policy out of band as a
root-owned file, for example `/etc/bb/release/allowed_signers`, with one line naming the
restricted principal, namespace, key type and independently pinned public key:

```
babojubus-release namespaces="babojubus-release-v1" ssh-ed25519 <trusted-public-key>
```

Compare the signer fingerprint and verifier program digest independently. A repository
tag or checksum does not replace approval. Automatic adoption requires a strictly
increasing sequence and matching digest; the same sequence with another digest is refused,
and rollback needs explicit approval tied to the exact predecessor.

## Host bootstrap

### Verifier and switch programs

Obtain the identical audited stdlib-only verifier and switch program through trusted OS
image or configuration management, with independently checked digests before first use.
Install the verifier outside the release tree as root-owned in a parent not writable by
service identities, for example `/usr/local/sbin/bb-release-verify`, mode `0755`. Set one
trusted interpreter variable for verification and installation; the verifier computes the
host target from the interpreter that runs it, so it must be the same trusted interpreter
that creates the venv:

```sh
trusted_python=/usr/bin/python3
/usr/bin/ssh-keygen -k -f /etc/bb/release/revoked.krl
chown root:root /etc/bb/release/revoked.krl
chmod 0600 /etc/bb/release/revoked.krl
```

Provision `/etc/bb/release/allowed_signers` as root-owned. The revocation list
`/etc/bb/release/revoked.krl` is always required; deleting it makes verification fail with
`UNVERIFIED`. Update it with `ssh-keygen -k -u -f /etc/bb/release/revoked.krl <public-key>`
when revoking a signer: `-u` updates the existing KRL and keeps earlier revoked keys
revoked, while omitting `-u` replaces the list. Use administrator-provisioned
`/usr/bin/ssh-keygen` and `/usr/bin/sha256sum`, a sanitized `PATH`, `HOME`, `PYTHONPATH`
and `PIP_CONFIG_FILE`, and a trustworthy system clock. Signer path, principal and
namespace are installation constants, never release-supplied arguments. Never fetch, copy
or execute `verify.py` from the candidate release or a source branch, and never install
the verifier from pip.

The switch is a separately bootstrapped, root-owned stdlib program installed outside the
release tree as `/usr/local/sbin/bb-release-switch`, mode `0755`. It manages exactly one
host and role and accepts no executable, shell text, config path, service name or health
URL from a release or command line. Never replace either bootstrap program from a release
bundle.

On a Dispatcher-only host, the trusted administrator provisions the bootstrap tools,
independent signer and digest trust, and this guide. Transfer the exact signed Dispatcher
target as untrusted files, verify it locally, then read the installed verified guide at
`bundle/kit/skills/setup-babojubus-hub/references/releases.md`. Use the stable launcher;
do not require a checkout, a network dependency install or an installer copied from the
candidate.

### Stable launchers and helpers

Keep the stable entry points outside release directories as root-owned links into the
active release. Create them once for the baseline and keep them across switches. On a host
with managed releases, do not replace them with copies. The archive and window helpers
follow `/opt/bb/current`, so a switch changes them with the release.

```sh
install -d -m 0755 -o root -g root /opt/bb/bin /usr/local/libexec/bb
ln -sfn /opt/bb/current/venv/bin/babojubus /opt/bb/bin/babojubus
ln -sfn /opt/bb/current/bundle/kit/skills/setup-babojubus-hub/assets/phase1/archive.py /usr/local/libexec/bb/archive.py
ln -sfn /opt/bb/current/bundle/kit/skills/setup-babojubus-hub/assets/phase1/window /usr/local/libexec/bb/window
```

The `/usr/local/libexec/bb/window` link is for the Hub role only; omit it on a Dispatcher
host. The mirror host has no release switch and keeps its own reviewed `archive.py` copy.
Verify each link resolves to the active release before starting services. The Hub kit
`window` helper must be mode `0755` before its receipt is computed, as shown under
[Offline install into the final directory](releases.md#offline-install-into-the-final-directory).

### Runtime paths and hold drop-ins

On both Hub and Dispatcher hosts provision the reboot-volatile runtime paths and lock
before first use with these literal systemd-tmpfiles entries:

```
d /run/bb-window 0700 root root -
d /run/bb-release 0700 root root -
f /run/lock/bb-ops.lock 0600 root root -
```

Also provision root-owned `0700` `/var/lib/bb-release`. Do not replace or delete an
existing locked inode, and ensure no untrusted user can substitute these paths.

Before the first switch, install the root-managed hold drop-ins and leave them in place
across every switch and rollback. For every commissioned unit except the serving unit,
install the literal `assets/release/hold.conf` content as
`/etc/systemd/system/<unit>.d/10-bb-release-hold.conf` (`root:root`, `0644`). For the
serving unit only (Hub `bb-hub.service`; Dispatcher `bb-tunnel.service` when commissioned)
install `assets/release/hold-serving.conf` instead. Run `systemctl daemon-reload`; never
clear or render these drop-ins as release files.

### Host profile and approval

Provision these root-owned `0600` operator files before switching:

- `/etc/bb/release/host.json` has exact keys `v`, `role`, `target`, `units`, `user`, `config`, `expect` (`origin`, `hub_id`, `node_id`): Hub requires user `bb-hub`, config `/etc/bb/hub/config.json`, `node_id` null and the full Hub unit set; Dispatcher requires the capture and expiry units, `bb-tunnel.service` when commissioned, and its enrolled node ID.
- `/etc/bb/release/approval.json` has exact keys `v`, `mode`, `from`, `to`, `role`, `target`, `epoch` (`lease-v1`) for one transition; its SHA-256 is bound into `hold` and must remain unchanged until cleanup.
- `/var/lib/bb-release/high-water` records the independently bootstrapped verified running release `{"v":1,"role":"<role>","max":"<id>"}`. Missing state is not a first-install shortcut.

## Verify the candidate

Create a fresh final parent `/opt/bb/releases/<sequence>-<digest>/`. The `--stage` path
must be a new absolute child and must not already exist.

```sh
"$trusted_python" -I /usr/local/sbin/bb-release-verify \
  --input "$untrusted_release" \
  --stage "/opt/bb/releases/<sequence>-<digest>/bundle" \
  --expected-manifest "<approved-64-hex-sha256-of-SHA256SUMS>" \
  --target "<approved-target-label>" \
  --sequence "<approved-sequence>" \
  --role "<hub-or-dispatcher>" \
  --release-id "<approved-release-id>"
```

The verifier reads the untrusted input without following symlinks, rejects special files
and hard links, copies the bytes once into a new private `0700` stage with fixed `0600`
files and verifies only that private copy. It checks the signature and required KRL,
manifest digest, metadata, grammars, layout, role kit list, wheel mapping and hashes. It
never creates a venv, runs pip, activates anything or imports candidate code. On success
it prints exactly `VERIFIED <sequence> <manifest-digest>` and exits `0`.

| Exit | Fixed code | Meaning and operator action |
| --- | --- | --- |
| `0` | none | Verified. Continue to offline install from the stage. |
| `2` | `INVALID` | Unsafe input, target, grammar, layout, extra or missing file, wheel mapping, hash or approval mismatch. Discard the stage and obtain exact approved artifacts and values; do not relax checks. |
| `3` | `UNVERIFIED` | Missing or invalid signature, signer policy, principal, namespace, KRL or trusted tool. Fix trusted signer and tool provisioning through independent custody; never bypass verification. |
| `4` | `IO` | I/O, permission or no-space failure creating the stage. Fix local storage or permissions and retry with a fresh stage. |

The output is one fixed code only; tool output is suppressed. On every failure nothing
outside the stage changes: the active pointer, binaries, queue database, credentials and
host config stay untouched and the current verified release remains usable. Discard the
partial stage and keep only the fixed code. Never edit a candidate manifest, re-sign
locally without independent custody, remove a check or retry with reduced trust. If the
host target does not match, obtain a separately approved build for the exact target.

Candidate not activated. Keep the current release and obtain the exact approved artifacts from the custodian.

## Offline install into the final directory

The verified stage remains at the exact final absolute location. Install into a newly
created `venv` at `/opt/bb/releases/<sequence>-<digest>/venv` using the same
`$trusted_python` as the verifier. Never rename the venv after creation because
entry-point shebangs contain the absolute path. Keep the verified `bundle/` beside it and
run from a private administrator-controlled construction directory with no writer left
active:

```sh
release="/opt/bb/releases/<sequence>-<digest>"
verified="$release/bundle"
"$trusted_python" -I -m venv "$release/venv"
PIP_CONFIG_FILE=/dev/null "$release/venv/bin/python" -I -m pip --isolated install --disable-pip-version-check --no-input --no-cache-dir --no-index --find-links "$verified/wheels" --only-binary=:all: --require-hashes --no-deps -r "$verified/requirements.txt"
"$release/venv/bin/python" -I -m pip --isolated check
```

`--no-deps` is safe only because `requirements.txt` enumerates the complete resolved
closure and all wheels are installed in the same request. Do not add indexes, URLs, user
site packages, editable installs or external pip configuration. Confirm the trusted pip
accepts every wheel tag and metadata, run `pip check`, compare installed distribution
inventory to the approved closure plus enumerated venv bootstrap packages, and run the
expected ABI, import and smoke checks as the unprivileged role identity. Remove builder
write access, and permit only the expected venv interpreter symlinks to the independently
trusted system interpreter. Before computing any receipt, make the installed tree
root-owned and readable/searchable by the service identities while writable only by root:

```sh
release="/opt/bb/releases/<sequence>-<digest>"
chown -hR root:root "$release"
find "$release" -type d -exec chmod 0755 {} +
find "$release" -type f -exec chmod go-w,a+rX {} +
if [ -f "$release/bundle/kit/skills/setup-babojubus-hub/assets/phase1/window" ]; then
  chmod 0755 "$release/bundle/kit/skills/setup-babojubus-hub/assets/phase1/window"
fi
```

`a+rX` does not add execute permission to a file that had none. Set the Hub's `window`
helper to mode `0755` before computing the receipt, as above.

Keep the receipt itself mode `0600`. The installed release is not yet active.

Do not copy from the mutable original transfer directory; use the verified stage. Do not
place rendered host-specific config, keys, credentials or local policy in the release
bundle. Stable launchers live outside the release: `/opt/bb/bin/babojubus` resolves
through `/opt/bb/current/venv/bin/babojubus`; `/usr/local/libexec/bb/archive.py`, and
`/usr/local/libexec/bb/window` on the Hub, resolve through the active release kit using
the exact commands under [Stable launchers and helpers](releases.md#stable-launchers-and-helpers).
Regular installed units, drop-ins and templates are rendered for this host with reviewed
substitutions and recorded digests; they are not replaced by a symlink to the signed
template. Unchanged rendered files must verify unchanged, and a partial, drifted or mixed
install must halt.

## Render map and receipt

After offline install, write the root-owned render map for this release.
`/etc/bb/release/renders/<id>.json` is a strict array of objects with exact keys
`source`, `source_sha256`, `dest`, `rendered_sha256`, `mode`. Source is a kit-relative path
in that release. Destinations are fixed commissioned host paths. `mode` is `0644`. The map
lists one row per fixed destination, including every installed unit and every installed
drop-in of each commissioned unit. Any other drop-in under a commissioned unit is refused.
Every drop-in listed in the render map for a unit must also be loaded; a missing listed
drop-in is refused like an extra one. The unit check runs before each start of the serving
unit, including after `resume`. The map cannot be supplied by the bundle. Render changed
host files only while held, using reviewed substitutions. Do not rewrite unchanged files.
Do not accept a partial or drifted file.

`/opt/bb/releases/<id>/receipt.json` records the installed tree and render map. Set
`role` and `target` from the approved host profile before this block. It needs Bash. It
sets `release_name` and `release`, prints the tree digest, and writes the mode `0600`
receipt. A failed command produces no digest or receipt.

```bash
set -euo pipefail
release_name="<sequence>-<digest>"
release="${release:-/opt/bb/releases/$release_name}"
tree_sha256=$(
  cd "$release"
  find bundle venv \( -type f -o -type l \) -print0 |
    LC_ALL=C sort -z |
    while IFS= read -r -d '' path; do
      if [ -L "$path" ]; then
        printf 'link  %s -> %s\n' "$path" "$(readlink "$path")"
      else
        printf '%s  %s\n' "$(sha256sum "$path" | cut -d' ' -f1)" "$path"
      fi
    done |
    sha256sum | cut -d' ' -f1
)
printf '%s\n' "$tree_sha256"
if [ -n "${role:-}" ] && [ -n "${target:-}" ]; then
  render_map="/etc/bb/release/renders/$release_name.json"
  renders_sha256=$(sha256sum "$render_map" | cut -d' ' -f1)
  umask 077
  printf '{"v":1,"id":"%s","role":"%s","target":"%s","epoch":"lease-v1","renders_sha256":"%s","tree_sha256":"%s"}\n' \
    "$release_name" "$role" "$target" "$renders_sha256" "$tree_sha256" \
    > "$release/receipt.json"
  chmod 0600 "$release/receipt.json"
else
  echo "Set role and target from the approved host profile to write the receipt." >&2
fi
```

The receipt has exact keys `v`, `id`, `role`, `target`, `epoch`, `renders_sha256`,
`tree_sha256`. The tree listing is bytewise path-sorted over `bundle/` and `venv/`, one
line per regular file or symbolic link.

## First managed installation

A host with no active `lease-v1` release cannot run `bb-release-switch begin`: `begin`
requires an already active `lease-v1` `FROM`. Use this section once to activate the
baseline release. The return to Phase 1 is allowed only under the rule next to the return
block; once step 8 starts, a Phase 1 installation is never an accepted fallback. Use the
ordinary [Operator procedure](releases.md#operator-procedure).

1. **Approve, verify and install two releases.** Independently approve and verify two
   compatible `lease-v1` releases for this host role: the baseline `BASELINE_ID` and a
   compatible successor or approved fallback `FALLBACK_ID`. Verify and install both
   offline, and build render maps and receipts for both. Do not change the running Phase 1
   launcher, helpers, units or drop-ins yet.
2. **Hold the operation lock and save the Phase 1 installation while it is still running.**
   Keep the existing Phase 1 installation and its recorded files unchanged. Open one root
   shell, check that the lock file already exists, take the existing operation lock
   without waiting, and check the window and release markers while holding it:

   ```bash
   test -f /run/lock/bb-ops.lock && test ! -L /run/lock/bb-ops.lock \
     || { echo "missing or invalid operation lock" >&2; exit 1; }
   exec 9<>/run/lock/bb-ops.lock
   flock -n 9 || { echo "operation lock is busy" >&2; exit 1; }
   test ! -e /run/bb-window/owned || { echo "backup window owns the Hub" >&2; exit 1; }
   test ! -e /run/bb-window/fence || { echo "Hub backup fence is set" >&2; exit 1; }
   test ! -e /var/lib/bb-release/hold || { echo "release hold is active" >&2; exit 1; }
   test ! -e /var/lib/bb-release/transition || { echo "release transition is open" >&2; exit 1; }
   ```

   Do not create or replace the lock file here; it must already exist as described in
   [Manual changes and the operation lock](recovery.md#manual-changes-and-the-operation-lock).
   If the lock is busy or a marker is set, change nothing, close the shell and pick a
   quiet time; never stop a running backup. Keep this shell and its lock through step 7;
   keep the external fence closed from step 3 through step 7. Run the save, step 3 and
   return blocks from this shell as child scripts (`bash file`), because `set -e` would
   otherwise close the shell and drop the lock on an error; children inherit descriptor 9.

   Set `phase1_save` to a fresh root-only path such as
   `/etc/bb/release/phase1-save-<baseline-id>` that must not exist yet, `render_map` to
   `/etc/bb/release/renders/<baseline-id>.json`, and `commissioned_units` to the approved
   host profile `units` list as space-separated names. Export them before `bash file`;
   export `sysroot` (default `/`) and `trusted_python` (default `/usr/bin/python3`) only
   when they differ from those defaults. The same exports serve the return block
   (`phase1_save` and `sysroot`):

   ```bash
   export phase1_save=/etc/bb/release/phase1-save-<baseline-id>
   export render_map=/etc/bb/release/renders/<baseline-id>.json
   export commissioned_units='<space-separated approved units>'
   [ "${sysroot:-/}" = / ] || export sysroot
   [ "${trusted_python:-/usr/bin/python3}" = /usr/bin/python3 ] || export trusted_python
   ```

   Save before stopping the units, because the saved active state must record what was
   running while Phase 1 was still serving. Query each commissioned unit with one
   `systemctl show -p LoadState -p ActiveState -p UnitFileState <unit>` that must succeed;
   refuse before making any change if the query fails or `LoadState` or `ActiveState` is
   empty. `LoadState=not-found` is the only proof that a unit is absent: record it as
   `unknown` and `not-found`. For a loaded unit refuse if it is `activating`,
   `deactivating` or `reloading`, or if its printed enabled state is not exactly
   `enabled`, `disabled` or `static`. Record and save every render-map destination,
   launcher and helper that exists, with its owner and mode, and record the active state
   and enabled state of each commissioned unit:

   ```bash
   set -euo pipefail
   sysroot="${sysroot:-/}"
   phase1_save="${phase1_save:?set phase1_save to a fresh directory}"
   render_map="${render_map:?set render_map to the baseline render map}"
   : "${commissioned_units:?set commissioned_units from the approved host profile}"
   trusted_python="${trusted_python:-/usr/bin/python3}"
   if [ -e "$phase1_save" ] || [ -L "$phase1_save" ]; then
     echo "phase1 save directory already exists" >&2
     exit 1
   fi
   unit_rows=""
   for unit in $commissioned_units; do
     if ! unit_info="$(systemctl show -p LoadState -p ActiveState -p UnitFileState "$unit")"; then
       echo "failed to query unit $unit" >&2
       exit 1
     fi
     load_state="" active_state="" unit_enabled=""
     while IFS='=' read -r key value; do
       case "$key" in
         LoadState) load_state="$value" ;;
         ActiveState) active_state="$value" ;;
         UnitFileState) unit_enabled="$value" ;;
       esac
     done <<< "$unit_info"
     if [ -z "$load_state" ] || [ -z "$active_state" ]; then
       echo "missing state for unit $unit" >&2
       exit 1
     fi
     if [ "$load_state" = not-found ]; then
       unit_active=unknown
       unit_enabled=not-found
     else
       unit_active="$active_state"
       case "$unit_active" in
         activating|deactivating|reloading)
           echo "unit $unit is in transition: $unit_active" >&2
           exit 1
           ;;
       esac
       case "$unit_enabled" in
         enabled|disabled|static) ;;
         *)
           echo "unsupported enabled state for $unit: $unit_enabled" >&2
           exit 1
           ;;
       esac
     fi
     unit_rows+="$unit"$'\t'"$unit_active"$'\t'"$unit_enabled"$'\n'
   done
   install -d -m 0700 "$phase1_save"
   install -d -m 0700 "$phase1_save/files"
   "$trusted_python" - "$sysroot" "$render_map" > "$phase1_save/paths.tsv" <<'PY'
   import json
   import os
   import sys

   sysroot = sys.argv[1].rstrip("/")
   with open(sys.argv[2], encoding="utf-8") as handle:
       destinations = {row["dest"] for row in json.load(handle)}
   destinations.update({
       "/opt/bb/bin/babojubus",
       "/usr/local/libexec/bb/archive.py",
       "/usr/local/libexec/bb/window",
       "/opt/bb/current",
       "/etc/bb/release/host.json",
       "/var/lib/bb-release/high-water",
   })
   for dest in sorted(destinations):
       target = sysroot + dest
       if os.path.islink(target):
           kind = "link"
       elif os.path.exists(target):
           kind = "file"
       else:
           kind = "missing"
       print(f"{kind}\t{dest}")
   PY
   while IFS=$'\t' read -r kind dest; do
     [ "$kind" = missing ] && continue
     install -d -m 0700 "$phase1_save/files$(dirname "$dest")"
     cp -a -- "$sysroot$dest" "$phase1_save/files$dest"
   done < "$phase1_save/paths.tsv"
   printf '%s' "$unit_rows" > "$phase1_save/units.tsv"
   find "$phase1_save" -type f -exec sync -f {} +
   : > "$phase1_save/complete"
   sync -f "$phase1_save"
   ```

   The save block changes nothing outside `$phase1_save`. If it is interrupted before
   `$phase1_save/complete` exists, it has changed nothing on the host: delete that save
   directory and save again with a fresh `phase1_save` path.

3. **Close the fence and stop.** Keep holding the operation lock from step 2; the lock
   and markers were already checked there. Close external N/W ingress and egress,
   outbound delivery, client launches and established tunnels through reboot. Run this
   block as `bash file` before any live file is replaced; it starts with
   `systemctl daemon-reload` and refuses without `$phase1_save/complete` or once `closed`
   exists. Disabling every currently enabled unit is what keeps units off after a reboot;
   `units.tsv` holds the original state, which the return block restores. Units that
   Phase 1 does not have yet are skipped; a unit that still runs without its file is
   stopped. If a capture service is queued or running, wait and run the block again. Keep
   the external fence closed and the lock held through step 7; returning is allowed only
   under the rule next to the return block. Reopen routes and clients only as step 8 says.

   ```bash
   set -euo pipefail
   phase1_save="${phase1_save:?set phase1_save to the saved directory}"
   if [ -e "$phase1_save/closed" ] || [ -L "$phase1_save/closed" ]; then
     echo "step 8 has started; closed marker exists" >&2
     exit 1
   fi
   if [ ! -f "$phase1_save/complete" ]; then
     echo "incomplete Phase 1 save" >&2
     exit 1
   fi
   systemctl daemon-reload
   while IFS=$'\t' read -r unit old_active old_enabled; do
     load="$(systemctl show -p LoadState --value "$unit")" || exit 1
     [ -n "$load" ] || { echo "missing load state for $unit" >&2; exit 1; }
     [ "$load" = not-found ] && continue
     enabled="$(systemctl show -p UnitFileState --value "$unit")" || exit 1
     [ -n "$enabled" ] || { echo "missing enabled state for $unit" >&2; exit 1; }
     [ "$enabled" != enabled ] || systemctl disable "$unit"
   done < "$phase1_save/units.tsv"
   for pass in timer other; do
     while IFS=$'\t' read -r unit old_active old_enabled; do
       case "$unit" in *.timer) kind=timer ;; *) kind=other ;; esac
       [ "$kind" = "$pass" ] || continue
       load="$(systemctl show -p LoadState --value "$unit")" || exit 1
       [ -n "$load" ] || { echo "missing load state for $unit" >&2; exit 1; }
       state="$(systemctl show -p ActiveState --value "$unit")" || exit 1
       [ -n "$state" ] || { echo "missing state for $unit" >&2; exit 1; }
       case "$load:$state" in not-found:inactive|not-found:failed) continue ;; esac
       if [ "$pass" = timer ]; then
         systemctl stop "$unit"
         continue
       fi
       case "$unit" in
         bb-capture@*.service)
           job="$(systemctl show -p Job --value "$unit")" || exit 1
           case "$state" in
             inactive|failed) ;;
             *) echo "$unit is queued or running; wait and run again" >&2; exit 1 ;;
           esac
           [ -z "$job" ] || { echo "$unit is queued or running; wait and run again" >&2; exit 1; }
           ;;
         *) systemctl stop "$unit" ;;
       esac
     done < "$phase1_save/units.tsv"
   done
   while IFS=$'\t' read -r unit old_active old_enabled; do
     load="$(systemctl show -p LoadState --value "$unit")" || exit 1
     [ -n "$load" ] || { echo "missing load state for $unit" >&2; exit 1; }
     state="$(systemctl show -p ActiveState --value "$unit")" || exit 1
     case "$load:$state" in not-found:inactive|not-found:failed) continue ;; esac
     enabled="$(systemctl show -p UnitFileState --value "$unit")" || exit 1
     job="$(systemctl show -p Job --value "$unit")" || exit 1
     [ -n "$state" ] && [ -n "$enabled" ] || { echo "missing state for $unit" >&2; exit 1; }
     [ -z "$job" ] || { echo "unit $unit has a pending job" >&2; exit 1; }
     case "$state" in
       inactive|failed) ;;
       *) echo "unit $unit is not stopped: $state" >&2; exit 1 ;;
     esac
     [ "$enabled" != enabled ] || { echo "unit $unit is still enabled" >&2; exit 1; }
   done < "$phase1_save/units.tsv"
   ```

4. **Create or replace `/opt/bb/current`.** Make it a root-owned symlink to the baseline
   release directory and sync its parent:

   ```sh
   ln -sfn -- "releases/<baseline-id>" /opt/bb/.current-first && mv -T -- /opt/bb/.current-first /opt/bb/current && sync -f /opt/bb
   ```

5. **Create the stable links.** Create the launcher and helper links from
   [Stable launchers and helpers](releases.md#stable-launchers-and-helpers) now that
   `/opt/bb/current` exists.
6. **Install host state.** Install only the baseline's rendered units and files listed in
   its render map, including every drop-in of every commissioned unit and the root-managed
   hold drop-ins. Write `/etc/bb/release/host.json` and
   `/var/lib/bb-release/high-water` as root-owned `0600`:
   `{"v":1,"role":"<role>","max":"<baseline-id>"}`. Do not create `hold` or `transition`;
   no `approval.json` is used until a later switch between releases.
7. **Start only the serving unit and check.** Run `systemctl daemon-reload` and start only
   the serving unit (`bb-hub.service` on the Hub; `bb-tunnel.service` on a Dispatcher
   when commissioned). Do not start timers yet. Run the role check: on the Hub,
   `hub status` must report `ready: true` with the expected origin and Hub ID; on the
   Dispatcher, `remote status` must report `server_confirmed: true` with the expected N,
   Hub ID and node ID. Confirm the stable launcher and helper links resolve to the
   baseline. Confirm the compatible second release `FALLBACK_ID` is installed and
   verified with its receipt and render map present.

   On a Dispatcher, before `remote maintain` starts, returning to Phase 1 is allowed. Run
   `remote maintain` over the restricted private path before enabling timers or reopening
   general routes. A capable Dispatcher's first work request also exchanges the credential,
   so after either starts apply the Dispatcher return check next to the return block.
   After a successful exchange, confirm `remote credential-health` on the Dispatcher shows
   a managed lease instead of `NODE_LEGACY` and the generation advanced once.

   On the Hub, apply the return rule next to the return block; no report is needed before
   step 8.

8. **Enable timers, then reopen routes and clients.** Step 8 starts by writing and
   syncing `$phase1_save/closed`; never remove that marker, which ends the Phase 1 return
   window for both roles. After the Dispatcher's first `remote maintain` succeeds, or
   after the Hub role check and release confirmation on the Hub, run the block for that
   role directly in the locked shell so `exec 9>&-` releases the lock. The `&&` chain keeps
   the lock release and enable commands from running if the marker or sync fails:

   Hub:

   ```sh
   : > "$phase1_save/closed" && sync -f "$phase1_save" &&
     exec 9>&- &&
     systemctl enable --now bb-hub.service bb-hub-window.timer bb-expiry@hub.timer
   ```

   Dispatcher:

   ```sh
   : > "$phase1_save/closed" && sync -f "$phase1_save" &&
     exec 9>&- &&
     systemctl enable --now bb-tunnel.service bb-capture@dispatcher.timer bb-expiry@dispatcher.timer
   ```

   On a Dispatcher without a commissioned tunnel, omit `bb-tunnel.service`. These serving
   and timer units are the enabled units that the approved host profile and a later
   `bb-release-switch begin` expect. Then reopen the approved routes and clients. Check
   the Hub with `hub credential-health` on the Hub after the first exchange. Once the
   marker is written, if any command in step 8 fails, for example the second timer, the
   return block is no longer available: repair forward or switch to the approved
   `FALLBACK_ID` through the ordinary Operator procedure. `begin` keeps only the enabled
   and active units that it finds, so run the enable command of step 8 again: before the
   switch if the baseline works, otherwise after it.

Run the return block only inside the Phase 1 return window: while the operation lock from
step 2 is still held and the external fence is still closed, inside steps 2–7. Step 8
starts by writing and syncing `$phase1_save/closed` before releasing the lock; that marker
is never removed and ends the window for both roles. After it, never run the return block,
even if every node still looks legacy. A report read later cannot prove that no request is
still in flight or that a since-revoked node never exchanged. If that window has ended,
stay fenced, release the operation lock with `exec 9>&-` if this shell still holds it,
because `bb-release-switch` takes it itself, and recover with the compatible approved
`lease-v1` release `FALLBACK_ID` through the ordinary Operator procedure.

If the locked shell is lost before step 8, for example by a disconnect or reboot, keep the
external fence closed. Open a new root shell, repeat the lock and marker checks and the
exports from step 2 without saving again; if the lock is busy or a marker is set, change
nothing until it is clear. Then:

- If neither `$phase1_save` nor `/opt/bb/current` exists, nothing was changed: start again
  at step 2.
- If `$phase1_save/closed` exists, or `$phase1_save` is missing or unreadable in any other
  case, treat step 8 as started: no return to Phase 1, forward recovery only.
- If `$phase1_save` exists without `closed`, step 8 did not start because the marker is
  written before the lock is released. If `$phase1_save/complete` is missing, nothing was
  changed: start again at step 2 with a fresh save. If `complete` exists and
  `/opt/bb/current` does not, repeat step 3 and continue at step 4, or return. If
  `/opt/bb/current` exists, repeat step 3, which also stops the serving unit, then either
  redo steps 4 to 7 or return under the rule for the return block. Change no file before
  step 3 succeeds; it also works after an interrupted copy, and both ways write every file
  again.

On a Dispatcher, the return check after a started `remote maintain` still applies; if it
is not certain whether it was started, treat it as started.

For the Hub, no capable traffic was admitted before step 8, so no report is needed;
confirm the external fence stayed closed since the baseline started. If that is not
certain, the window has ended. For a Dispatcher, return is allowed before
`remote maintain` starts; afterward, only if no maintain or work request of this node may
still be running when the report is read and the full (without `--summary`) `hub
credential-health` report on the original Hub shows this node as `NODE_LEGACY` with an
unchanged generation.

Return to Phase 1 by running `bash <step 3 file> && bash <return file>` from the locked
shell using the step 2 exports; the return block runs only if step 3 succeeds. The return
block itself refuses without `complete` or once `closed` exists, and first repeats the
same final verification loop as step 3 for every loaded unit: stopped, no job, not enabled,
and empty answers abort. It refuses before changing a file, so it is safe if started
directly or repeated after an interrupted return. It then restores the saved files and
their modes, removes destinations that did not exist and hold drop-ins, reloads systemd,
enables only units whose recorded state is exactly `enabled`, reloads changed SSH or nginx
services after their syntax checks, and starts only the units that were active:

```bash
set -euo pipefail
sysroot="${sysroot:-/}"
phase1_save="${phase1_save:?set phase1_save to the saved directory}"
if [ -e "$phase1_save/closed" ] || [ -L "$phase1_save/closed" ]; then
  echo "step 8 has started; closed marker exists" >&2
  exit 1
fi
if [ ! -f "$phase1_save/complete" ]; then
  echo "incomplete Phase 1 save" >&2
  exit 1
fi
while IFS=$'\t' read -r unit old_active old_enabled; do
  load="$(systemctl show -p LoadState --value "$unit")" || exit 1
  [ -n "$load" ] || { echo "missing load state for $unit" >&2; exit 1; }
  state="$(systemctl show -p ActiveState --value "$unit")" || exit 1
  case "$load:$state" in not-found:inactive|not-found:failed) continue ;; esac
  enabled="$(systemctl show -p UnitFileState --value "$unit")" || exit 1
  job="$(systemctl show -p Job --value "$unit")" || exit 1
  [ -n "$state" ] && [ -n "$enabled" ] || { echo "missing state for $unit" >&2; exit 1; }
  [ -z "$job" ] || { echo "unit $unit has a pending job" >&2; exit 1; }
  case "$state" in
    inactive|failed) ;;
    *) echo "unit $unit is not stopped: $state" >&2; exit 1 ;;
  esac
  [ "$enabled" != enabled ] || { echo "unit $unit is still enabled" >&2; exit 1; }
done < "$phase1_save/units.tsv"
while IFS=$'\t' read -r kind dest; do
  if [ "$kind" = missing ]; then
    rm -f -- "$sysroot$dest"
  else
    mkdir -p -- "$(dirname "$sysroot$dest")"
    rm -f -- "$sysroot$dest"
    cp -a -- "$phase1_save/files$dest" "$sysroot$dest"
  fi
done < "$phase1_save/paths.tsv"
if [ -d "$sysroot/etc/systemd/system" ]; then
  find "$sysroot/etc/systemd/system" -maxdepth 2 -name 10-bb-release-hold.conf -delete
fi
systemctl daemon-reload
while IFS=$'\t' read -r unit old_active old_enabled; do
  if [ "$old_enabled" = enabled ]; then
    systemctl enable "$unit"
  fi
done < "$phase1_save/units.tsv"
if awk -F '\t' '$2 ~ /^\/etc\/ssh\// { found=1 } END { exit !found }' "$phase1_save/paths.tsv"; then
  sshd -t
  systemctl reload ssh.service
fi
if awk -F '\t' '$2 ~ /^\/etc\/nginx\// { found=1 } END { exit !found }' "$phase1_save/paths.tsv"; then
  nginx -t
  systemctl reload nginx.service
fi
while IFS=$'\t' read -r unit old_active old_enabled; do
  if [ "$old_active" = active ]; then
    systemctl start "$unit"
  fi
done < "$phase1_save/units.tsv"
```

Before reopening, compare `systemctl is-active` and `systemctl is-enabled` output for
every commissioned unit with `units.tsv`, then release the operation lock with
`exec 9>&-`.

This return is allowed only inside that window and under those checks. Otherwise a Phase 1
build is never an accepted fallback: stay fenced and recover with the approved `FALLBACK_ID`
through the ordinary Operator procedure. Then the ordinary `begin` procedure applies to
later switches with the approved releases.

## Operator procedure

### Switch state and phases

The switch uses root-only `/var/lib/bb-release` (`0700`, files `0600`) and never stores
state in queue backups. Marker contents have no secrets:

- `high-water` (`{"v":1,"role":"hub","max":"42-<digest>"}`) is the maximum attempted
  authorized forward sequence and digest. The same sequence with a different digest is
  rejected. A failed `TO` above the current release is not a new authorization.
- `hold` records the immutable initial transaction: role, from, to, mode (`forward` or
  `rollback`), target host profile label, epoch, sorted active and enabled units, and the
  approval SHA-256. It is created before any service stop. Require unchanged
  authorization and current signer policy at each continuation.
- `transition` records the hold digest, plan, selected `to` or `from`, and phase. The
  phases are `preparing`, `switched`, `testing` and `committed`.
- `/run/bb-release/probe` is an empty root-owned volatile permit to start only the named
  serving unit for testing. It is never a network or timer permit. A reboot loses it.

| Phase or state | What is recorded | Operator continuation |
| --- | --- | --- |
| Idle | `high-water` only, no `hold` or `transition` | Choose explicit approved `begin` or `rollback`. |
| Hold without transition | `hold`; crash before the transition record | Run `bb-release-switch resume hub|dispatcher`; it reconstructs preparing from the hold and actual `FROM`. |
| `preparing` | Hold, transition selected `to` or `from` | The program stops timers then the serving unit, raises high-water to attempted `TO`, updates `/opt/bb/current`, reloads units and advances to `switched`. Exit `6` means a rendered host file is missing or changed: review, render only approved paths, sync files and parents, then `resume`. An interrupted preparing may observe `FROM` or `TO` (reverting: observed `TO` or selected `FROM`); complete only the recorded selection under the fence, resync before advancing, and stop on a third pointer, wrong type or mismatched digest. |
| `switched` | Pointer points to selected release and rendered files verify | `resume` marks `testing`. |
| `testing` | Probe permit created and serving unit started | The fixed role probe must pass. Exit `6` means waiting for operator commit or external verification. Re-entry stops and restarts the serving unit on purpose before repeating the probe. After checks run `commit` or `reject`. |
| `committed` | Commit recorded; probe removed and cleanup may remain after a crash | Re-entry through `resume` or `commit` re-applies recorded desired state and removes `hold` then `transition`; never infer new approval from a committed-only record. |

Before the first switch, verify both independently approved `lease-v1` builds, receipts,
compatibility, queue/schema/protocol and configuration on latest state copies. Managed
admission requires two independently approved `lease-v1` builds. Never use a Phase 1
predecessor as a fallback once managed operation is armed; once managed operation starts,
switch, rollback and reject refuse a Phase 1 predecessor on either role even if no local
ready file exists. If no compatible approved fallback exists, defer rollout. Never remove
config keys or credentials to pass a gate.

The switch runs the installed verifier with the current signer policy and revocation list
before creating the hold, at every continuation and before commit:

```sh
/usr/local/sbin/bb-release-verify --recheck /opt/bb/releases/<selected-id>/bundle --expected-manifest <64-lowercase-hex>
```

A revoked or otherwise untrusted signer keeps the transaction held and refuses selection
or commit with exit `3` and `stage=verifier result=refused`. `--recheck` checks only the
current signer policy for the exact manifest of an installed release; the full
verification, the receipt and the installed tree digest cover the contents, and
`--recheck` never replaces them. Old eligibility does not authorize activation. If a
release is re-signed with a new key, its `SHA256SUMS.sig` changes inside the bundle; write
the receipt again as described under [Signer rotation and loss](releases.md#signer-rotation-and-loss).

On a Dispatcher, the switch probe accepts only a confirmed managed lease with generation
and expiry. It refuses an unmanaged (`NODE_LEGACY`) credential. Finish the first managed
exchange with `remote maintain` before switching between releases.

Outside the program, before any switch, fence ingress and egress including ordinary N/W
routes, outbound deliveries and non-probe CLI/MCP launches through reboot; stop clients
and supervisors; drain writers and the Dispatcher credential lock; leave only a private
operator probe path. The program never fences ingress, restarts clients, changes
enablement or restores archived state. Do not stop a running backup halfway, restart a
one-shot service as a daemon or start anything while the backup window is active, owned,
fenced or a capture/diagnostic one-shot is running; defer instead. Under the nonblocking
ops lock it refuses either Phase 1 marker (`owned`, `fence`), including unsafe or
inaccessible marker locations, and refuses an open window. Keep the root-managed hold
drop-ins and independent Phase 1 fences in place; never clear Phase 1 markers.

Check the Hub storage version before approving a predecessor. Starting a release with
storage version 5 upgrades the database, and a release with version 4 then refuses it.
Its `compatibility_epoch` does not show this, because both use `lease-v1`. After that
first start, `reject` and `rollback` work only with a release that also supports storage
version 5, enforces [Worker suspension](operations.md#worker-access) and shows
[set-aside answers](operations.md#suspect-answers). Rehearse the
switch, `reject` and `rollback` with both releases on a copy of the current database. If
no such predecessor exists, do not use the managed switch for this upgrade. Plan a fenced
upgrade that can only move forward. Never lower the version marker, drop a table or
restore an old database to make a predecessor start.

Check the Hub config as well. A release without [Worker labels](operations.md#worker-registrations-and-labels)
refuses a config that contains `display_name`. Add labels only after the new release is
committed, and remove them before `rollback`.

### Steps in operator order

1. **Forward switch:** Write the forward approval from the active `FROM` to `TO`. Stage,
   verify and install both releases and prepare both render maps and receipts. Confirm
   hold drop-ins and Phase 1 markers are clear, then run:

   ```sh
   bb-release-switch begin hub|dispatcher FROM TO
   ```

   `FROM` and `TO` are full `<sequence>-<64-lowercase-hex-manifest-digest>` basenames,
   never paths. The program creates the durable hold first, snapshots active and enabled
   units, stops active timers then the serving unit, raises high-water to the attempted
   `TO`, switches `/opt/bb/current` to `TO`, reloads units, marks testing, creates the
   volatile probe permit, starts the serving unit and runs the fixed role probe.
   - Exit `6` waiting for render: review the diff and render only affected paths to the
     approved render map values, validate syntax and permissions, sync files and parents
     while held, then run `bb-release-switch resume hub|dispatcher`.
   - Exit `6` waiting for commit: the probe passed. Run external identity, denial, queue,
     ownership and delivery checks on restricted paths, then commit below.

2. **Commit:** `bb-release-switch commit hub|dispatcher` rechecks the selected release,
   approval, signer policy, drop-ins, renditions and probe; marks the transition
   committed; removes the probe permit, then hold; stops timers and the serving unit that
   were originally inactive; starts only previously active services and timers; verifies enabled and active states;
   and removes the transition last. Keep external fences and clients closed through
   restoration, verify the active role and queue yourself, then reopen ingress and restart
   clients manually.

3. **Failed candidate and reject:** If the `TO` probe fails or the operator rejects it, run
   `bb-release-switch reject hub|dispatcher`. It durably selects the recorded preapproved
   `FROM` while held, cancels the permit, stops and drains `TO`, verifies `FROM` against
   current trust and latest data, pauses with exit `6` if `FROM` renditions must be
   rendered (`resume` after rendering), then selects and tests `FROM`. If `FROM` cannot be
   verified or fails, the transaction stays held with exit `4`; do not fall back to
   another build, restore archived database/config/bearers or edit local intent. Commit
   the tested `FROM`, or keep the external fence closed for independent recovery.

4. **Rollback:** Rollback requires its own approval with mode `rollback`, the current
   active release as `FROM`, and a distinct independently authorized compatible lower
   release as `TO`; run `bb-release-switch rollback hub|dispatcher FROM TO`. It follows
   the same render, test, resume and commit procedure and never lowers the high-water
   mark. A Phase 1 or unapproved predecessor is refused; no archived state is restored.

5. **Interruption:** After any crash or reboot, keep external fences and clients closed
   and run `bb-release-switch resume hub|dispatcher`. Hold, transition and high-water
   files are durable; the probe permit under `/run/bb-release/probe` is volatile and
   disappears on reboot. Never delete or edit state files, `/opt/bb/current`, units or
   hold drop-ins by hand. Resume reconstructs preparing from hold and the actual `FROM`
   when transition is missing, and completes only the recorded selection. Resume in
   `testing` stops and restarts the serving unit on purpose before repeating the probe. A
   committed transition left after a crash only reapplies its recorded restoration and
   cleanup after validating current, floor and approval. Continue with `reject` or
   `commit` as the held state requires; an inconsistent state is refused with exit `3`
   while remaining fenced. An exact already-active request with no open transition is a
   checked no-op; an interrupted request must use `resume`.

### Exit codes and refusal

Switch output is a fixed `stage=<stage> result=<result>` line only; tool output and
secrets are never shown.

| Exit | Meaning and action |
| --- | --- |
| `0` | Completed or checked no-op. Verify active unit state and role probe, then reopen fences manually. |
| `2` | Bad arguments, role, release ID or command combination. Correct the command; no state change. |
| `3` | Refused approval, compatibility, inventory, rendition or inconsistent state with no new change; an already open hold or transition stays held. Keep the fence closed and resolve the refusal or obtain exact approved artifacts. |
| `4` | I/O, unit or probe failure with the transaction held if it began. Keep external fences closed for independent recovery and inspect state. |
| `5` | Busy operations lock, active backup window or unusable window marker. Wait for the other operation or clear the window safely; never delete lock/markers to force it. |
| `6` | Held waiting for operator render, external evidence or commit. Render approved changes or perform checks, then use `resume`, `reject` or `commit` as the state requires. |

## Signer rotation and loss

Signer changes are an out-of-band administrator and custodian operation. Verify the new
fingerprint independently, publish only the separately approved root-owned
`allowed_signers` update, and record any authorized overlap window. Never accept a signer
file copied from the repository or a candidate release.

| Situation | Required response |
| --- | --- |
| Planned rotation | Provision the new approved public key with an explicit authorized overlap, then retire the old key after the window. |
| Compromise or loss | Freeze activations; remove or revoke the old key in independently approved root policy or KRL; independently reapprove the known-good predecessor and any new target on the new key if needed. Re-signing changes `bundle/SHA256SUMS.sig` and the installed tree; after confirming no other bundle file changed, write `receipt.json` again with the Render map and receipt block before any further verification or switch recheck. |
| Lost key with an installed release | The installed release is not automatically newly approved by the loss. Treat continuation versus isolation as a separate incident decision and do not ignore verification. |
| Replay or rollback attempt | Require a strictly increasing approved sequence for ordinary adoption. Only explicit approval tied to exact from/to digests, role, target and compatibility epoch permits rollback; never lower high-water or trust an old signature alone. |

After rotation, re-run verification and confirm the fixed result before any offline
install or activation. If old authority is compromised, preserve the current usable
installation while independently deciding whether to reissue and reapprove replacements;
never restore stale credentials or state through a release operation.
