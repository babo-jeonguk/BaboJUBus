# Releases

This guide covers independent approval, signing, verifier bootstrap, verification and
offline installation for both Hub and Dispatcher hosts. It applies on a Dispatcher-only
host without a source checkout. Activation and rollback are owned by the switch program
described at the end.

A release is standard Python wheels, copied kit files, `requirements.txt` and GNU
`SHA256SUMS` with a detached OpenSSH signature. There is no unattended download service,
package archive or host-side dependency resolver. Host OS packages, the trusted Python
implementation, OpenSSH, pip, systemd, coreutils, root-owned signer policy, local config,
pins, rendered files and trust roots are administrator-provisioned base components, not
release files.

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
`SHA256SUMS.sig`, `wheels/` and `kit/`. Text files are ASCII with LF endings including the
last line, no blank or comment lines, CR, BOM, tabs, trailing spaces, duplicate entries
or unknown keys.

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

In the disposable builder, with the reviewed source at `$source_tree`, the trusted build
interpreter at `$builder_python`, the isolated target wheel cache at `$wheelhouse`, and a
fresh release directory at `$stage`:

1. Build the project wheel from the exact reviewed source with pinned build tools and no
   dependency resolution:

```sh
"$builder_python" -m pip wheel --no-deps --no-build-isolation --wheel-dir "$stage/wheels" "$source_tree"
```

2. Copy only the locked third-party wheels for the exact target, with the complete
   transitive closure, into `$stage/wheels/`. Do not include source distributions.
3. Set the approved values in these shell variables: `release_id`, `sequence`,
   `source_commit`, `role`, `target`, `offline_approval_key`. Run the inventory block
   from the reviewed source tree. It writes `RELEASE.txt`, derives `requirements.txt`
   from the selected wheels, copies the exact role kit, writes the bytewise-sorted
   `SHA256SUMS`, prints the manifest digest, and signs that file in place.

```sh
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
    printf '%s  %s\n' "$(sha256sum "$rel" | cut -d' ' -f1)" "$rel"
  done > SHA256SUMS
  sha256sum SHA256SUMS | cut -d' ' -f1
  ssh-keygen -Y sign -f "$offline_approval_key" -n babojubus-release-v1 SHA256SUMS
)
```
4. Send the completed directory, the printed manifest digest, `release_id`, `sequence`,
   `target`, `role`, and `compatibility_epoch` over a separate authenticated channel
   independent of the repository. The digest is the SHA-256 of the exact `SHA256SUMS`
   bytes.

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

## Verifier bootstrap

Obtain the identical audited stdlib-only verifier through trusted OS image or
configuration management, with an independently checked digest before first use. Install
it outside the release tree as root-owned in a parent not writable by service identities,
for example `/usr/local/sbin/bb-release-verify`, mode `0755`. Set one trusted interpreter
variable for verification and installation; the verifier computes the host target from
the interpreter that runs it, so it must be the same trusted interpreter that creates the
venv:

```sh
trusted_python=/usr/bin/python3
/usr/bin/ssh-keygen -k -f /etc/bb/release/revoked.krl
chown root:root /etc/bb/release/revoked.krl
chmod 0600 /etc/bb/release/revoked.krl
```

Provision `/etc/bb/release/allowed_signers` as root-owned. The revocation list
`/etc/bb/release/revoked.krl` is always required; deleting it makes verification fail with
`UNVERIFIED`. Update it with `ssh-keygen -k -f /etc/bb/release/revoked.krl <public-key>`
when revoking a signer. Use administrator-provisioned `/usr/bin/ssh-keygen` and
`/usr/bin/sha256sum`, a sanitized `PATH`, `HOME`, `PYTHONPATH` and `PIP_CONFIG_FILE`, and a
trustworthy system clock. Signer path, principal and namespace are installation constants,
never release-supplied arguments. Never fetch, copy or execute `verify.py` from the
candidate release or a source branch, and never install the verifier from pip.

On a Dispatcher-only host, the trusted administrator provisions the bootstrap tools,
independent signer and digest trust, and this guide. Transfer the exact signed Dispatcher
target as untrusted files, verify it locally, then read the installed verified guide at
`bundle/kit/skills/setup-babojubus-hub/references/releases.md`. Use the stable launcher;
do not require a checkout, a network dependency install or an installer copied from the
candidate.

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
write access, apply root-owned immutable ownership and permissions, and permit only the
expected venv interpreter symlinks to the independently trusted system interpreter. The
installed release is not yet active.

Do not copy from the mutable original transfer directory; use the verified stage. Do not
place rendered host-specific config, keys, credentials or local policy in the release
bundle. Stable launchers live outside the release: `/opt/bb/bin/babojubus` resolves
through `/opt/bb/current/venv/bin/babojubus`, and `/usr/local/libexec/bb/archive.py` plus
`window` resolve to their files under the active release bundle. Regular installed units,
drop-ins and templates are rendered for this host with reviewed substitutions and
recorded digests; they are not replaced by a symlink to the signed template. Unchanged
rendered files must verify unchanged, and a partial, drifted or mixed install must halt.

## Signer rotation and loss

Signer changes are an out-of-band administrator and custodian operation. Verify the new
fingerprint independently, publish only the separately approved root-owned
`allowed_signers` update, and record any authorized overlap window. Never accept a signer
file copied from the repository or a candidate release.

| Situation | Required response |
| --- | --- |
| Planned rotation | Provision the new approved public key with an explicit authorized overlap, then retire the old key after the window. |
| Compromise or loss | Freeze activations; remove or revoke the old key in independently approved root policy or KRL; independently reapprove the known-good predecessor and any new target on the new key if needed. |
| Lost key with an installed release | The installed release is not automatically newly approved by the loss. Treat continuation versus isolation as a separate incident decision and do not ignore verification. |
| Replay or rollback attempt | Require a strictly increasing approved sequence for ordinary adoption. Only explicit approval tied to exact from/to digests, role, target and compatibility epoch permits rollback; never lower high-water or trust an old signature alone. |

After rotation, re-run verification and confirm the fixed result before any offline
install or activation. If old authority is compromised, preserve the current usable
installation while independently deciding whether to reissue and reapprove replacements;
never restore stale credentials or state through a release operation.

## Activation and rollback

Only the separately bootstrapped, root-owned `/usr/local/sbin/bb-release-switch` activates,
resumes, rejects, commits or rolls back a release. It manages one host and role and owns the
service fence, high-water, receipts and rendered-file checks; never change `/opt/bb/current`,
units, timers or enablement by hand. Managed admission requires two independently approved
`lease-v1` builds; a Phase 1 predecessor is not a fallback once management is armed. The full
switch procedure is supplied with that program.
