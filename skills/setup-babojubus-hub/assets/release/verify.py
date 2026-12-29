#!/usr/bin/python3 -I
"""Verify independently approved offline BaboJUBus release inputs."""

import hashlib
import os
import platform
import re
import stat
import struct
import subprocess
import sys
import sysconfig

ALLOWED_SIGNERS = "/etc/bb/release/allowed_signers"
REVOKED_KRL = "/etc/bb/release/revoked.krl"
SSH_KEYGEN = "/usr/bin/ssh-keygen"
SHA256SUM = "/usr/bin/sha256sum"
PRINCIPAL = "babojubus-release"
NAMESPACE = "babojubus-release-v1"
PRODUCT = "babojubus"
EPOCH = "lease-v1"
MAX_FILES = 4096
MAX_TOTAL = 8 << 30
MAX_WHEEL = 2 << 30
MAX_MANIFEST = 1 << 20
MAX_SIG = 32 << 10
MAX_SMALL = 1 << 20
TOP_FILES = ("RELEASE.txt", "requirements.txt", "SHA256SUMS", "SHA256SUMS.sig")
CODES = {2: "INVALID", 3: "UNVERIFIED", 4: "IO"}
ENV = {"PATH": "/usr/bin:/bin", "LC_ALL": "C"}

HUB = "kit/skills/setup-babojubus-hub/"
DISPATCHER = "kit/skills/setup-babojubus/"
KIT_COMMON = (
    HUB + "references/signed-releases.md",
    HUB + "references/hardened-host.md",
    HUB + "references/encrypted-backups.md",
    HUB + "assets/hardened-host/archive.py",
    HUB + "assets/hardened-host/capture@.service",
    HUB + "assets/hardened-host/export.sshd.conf",
    HUB + "assets/hardened-host/expiry@.service",
    HUB + "assets/hardened-host/expiry@.timer",
)
KIT_HUB = KIT_COMMON + (
    HUB + "SKILL.md",
    HUB + "agents/openai.yaml",
    HUB + "references/deploy.md",
    HUB + "references/operations.md",
    HUB + "references/recovery.md",
    HUB + "references/dot-instructions.md",
    HUB + "assets/hardened-host/window",
    HUB + "assets/hardened-host/hub.service",
    HUB + "assets/hardened-host/hub-window.service",
    HUB + "assets/hardened-host/hub-window.timer",
    HUB + "assets/hardened-host/capture@hub-preflight.conf",
    HUB + "assets/hardened-host/public.nginx.conf",
    HUB + "assets/hardened-host/tunnel.sshd.conf",
    HUB + "assets/hardened-host/expiry-hub-guard.service",
)
KIT_DISPATCHER = KIT_COMMON + (
    DISPATCHER + "SKILL.md",
    DISPATCHER + "agents/openai.yaml",
    DISPATCHER + "references/installation.md",
    DISPATCHER + "references/maintenance.md",
    DISPATCHER + "references/connection.md",
    DISPATCHER + "references/verification.md",
    DISPATCHER + "references/remote.md",
    DISPATCHER + "references/dot-instructions.md",
    HUB + "assets/hardened-host/capture@dispatcher.conf",
    HUB + "assets/hardened-host/dispatcher-capture.timer",
    HUB + "assets/hardened-host/tunnel.service",
    HUB + "assets/hardened-host/tunnel.ssh_config",
)
KIT = {"hub": KIT_HUB, "dispatcher": KIT_DISPATCHER}

RELEASE_ID_RE = re.compile(r"[a-z0-9][a-z0-9._-]{0,63}")
SEQUENCE_RE = re.compile(r"[1-9][0-9]{0,18}")
DIGEST_RE = re.compile(r"[0-9a-f]{64}")
COMMIT_RE = re.compile(r"[0-9a-f]{40}")
SOABI_RE = re.compile(r"[a-z0-9][a-z0-9._-]*")
NAME_RE = re.compile(r"[a-z0-9]+(?:-[a-z0-9]+)*")
VERSION_RE = re.compile(
    r"(?:[1-9][0-9]*!)?(?:0|[1-9][0-9]*)(?:\.(?:0|[1-9][0-9]*))*"
    r"(?:(?:a|b|rc)(?:0|[1-9][0-9]*))?(?:\.post(?:0|[1-9][0-9]*))?"
    r"(?:\.dev(?:0|[1-9][0-9]*))?(?:\+[a-z0-9]+(?:\.[a-z0-9]+)*)?"
)
WHEEL_DIST_RE = re.compile(r"[A-Za-z0-9]+(?:[._][A-Za-z0-9]+)*")
WHEEL_TAG_RE = re.compile(r"[A-Za-z0-9_]+(?:\.[A-Za-z0-9_]+)*")
BUILD_RE = re.compile(r"[0-9][0-9A-Za-z_]*")
SUMMARY_RE = re.compile(r"([0-9a-f]{64})  (.+)")
REQ_RE = re.compile(
    r"([a-z0-9]+(?:-[a-z0-9]+)*)==(\S+) --hash=sha256:([0-9a-f]{64})"
)
RELEASE_KEYS = (
    "product",
    "release_id",
    "sequence",
    "source_commit",
    "role",
    "target",
    "compatibility_epoch",
)


class Refusal(Exception):
    def __init__(self, code):
        super().__init__(code)
        self.code = code


def fail(code=2):
    raise Refusal(code)


def text_lines(data):
    """Decode strict ASCII LF-terminated text shared by metadata and manifests."""
    if (
        not data
        or not data.endswith(b"\n")
        or b"\r" in data
        or b"\t" in data
        or data.startswith(b"\xef\xbb\xbf")
        or any((byte < 32 and byte != 10) or byte > 126 for byte in data)
    ):
        fail(2)
    lines = data.decode("ascii").split("\n")[:-1]
    if any(not line or line != line.rstrip(" ") for line in lines):
        fail(2)
    return lines


def wheel_parts(name):
    """Parse an ordinary PEP 427 basename and return canonical name and version."""
    parts = name[:-4].split("-") if name.endswith(".whl") else []
    if len(parts) not in (5, 6):
        return None
    if len(parts) == 6 and not BUILD_RE.fullmatch(parts[2]):
        return None
    dist, version = parts[0], parts[1]
    py, abi, plat = parts[-3:]
    if not WHEEL_DIST_RE.fullmatch(dist):
        return None
    if not VERSION_RE.fullmatch(version):
        return None
    if not all(WHEEL_TAG_RE.fullmatch(tag) for tag in (py, abi, plat)):
        return None
    return re.sub(r"[._]+", "-", dist.lower()), version


def _scandir(fd):
    with os.scandir(fd) as entries:
        yield from entries


def copy_tree(input_dir, stage_dir, role):
    """Copy untrusted inputs once into a private stage without following links."""
    allowed_files = set(TOP_FILES) | set(KIT[role])
    dirs = {"wheels", "kit"}
    for path in KIT[role]:
        for index, char in enumerate(path):
            if char == "/":
                dirs.add(path[:index])
    files = {}
    total = 0

    def walk(fd, rel):
        nonlocal total
        for entry in _scandir(fd):
            name = entry.name
            path = name if not rel else rel + "/" + name
            info = os.stat(name, dir_fd=fd, follow_symlinks=False)
            if stat.S_ISDIR(info.st_mode):
                if path not in dirs:
                    fail(2)
                child = os.open(
                    name,
                    os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW,
                    dir_fd=fd,
                )
                try:
                    walk(child, path)
                finally:
                    os.close(child)
                continue
            if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1:
                fail(2)
            if path not in allowed_files:
                if rel != "wheels" or wheel_parts(name) is None:
                    fail(2)
            if path == "SHA256SUMS.sig":
                limit = MAX_SIG
            elif rel == "wheels":
                limit = MAX_WHEEL
            elif path == "SHA256SUMS":
                limit = MAX_MANIFEST
            else:
                limit = MAX_SMALL
            if len(files) >= MAX_FILES or info.st_size > limit:
                fail(2)
            src = os.open(
                name,
                os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK,
                dir_fd=fd,
            )
            try:
                opened = os.fstat(src)
                if not stat.S_ISREG(opened.st_mode) or opened.st_nlink != 1:
                    fail(2)
                dest = os.path.join(stage_dir, *path.split("/"))
                os.makedirs(os.path.dirname(dest), mode=0o700, exist_ok=True)
                out = os.open(
                    dest,
                    os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW,
                    0o600,
                )
                copied = 0
                source = os.fdopen(src, "rb")
                src = -1
                with source:
                    with os.fdopen(out, "wb") as handle:
                        while True:
                            chunk = source.read(65536)
                            if not chunk:
                                break
                            copied += len(chunk)
                            if copied > limit or total + copied > MAX_TOTAL:
                                fail(2)
                            handle.write(chunk)
                if copied != opened.st_size:
                    fail(2)
                total += copied
            finally:
                if src >= 0:
                    os.close(src)
            files[path] = copied

    root = os.open(input_dir, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        walk(root, "")
    finally:
        os.close(root)
    if not allowed_files <= set(files):
        fail(2)
    return files


def read_stage(stage_dir, rel):
    with open(os.path.join(stage_dir, *rel.split("/")), "rb") as handle:
        return handle.read()


def parse_manifest(data, covered):
    """Validate exact sorted names against the covered file set before hashing."""
    entries = {}
    previous = None
    for line in text_lines(data):
        match = SUMMARY_RE.fullmatch(line)
        if not match:
            fail(2)
        digest, path = match.groups()
        if path not in covered:
            fail(2)
        if previous is not None and previous >= path:
            fail(2)
        previous = path
        entries[path] = digest
    if set(entries) != covered:
        fail(2)
    return entries


def parse_release(data):
    lines = text_lines(data)
    if len(lines) != len(RELEASE_KEYS):
        fail(2)
    values = {}
    for line, key in zip(lines, RELEASE_KEYS):
        prefix = key + ": "
        if not line.startswith(prefix):
            fail(2)
        values[key] = line[len(prefix):]
    if values["product"] != PRODUCT:
        fail(2)
    if not RELEASE_ID_RE.fullmatch(values["release_id"]):
        fail(2)
    if not SEQUENCE_RE.fullmatch(values["sequence"]):
        fail(2)
    if int(values["sequence"]) > (1 << 63) - 1:
        fail(2)
    if not COMMIT_RE.fullmatch(values["source_commit"]):
        fail(2)
    if values["role"] not in KIT:
        fail(2)
    if values["compatibility_epoch"] != EPOCH:
        fail(2)
    return values


def parse_requirements(data):
    lines = text_lines(data)
    if not lines:
        fail(2)
    reqs = {}
    previous = None
    for line in lines:
        match = REQ_RE.fullmatch(line)
        if not match:
            fail(2)
        name, version, digest = match.groups()
        if not NAME_RE.fullmatch(name) or not VERSION_RE.fullmatch(version):
            fail(2)
        if previous is not None and previous >= name:
            fail(2)
        previous = name
        reqs[name] = (version, digest)
    return reqs


def host_target(role):
    """Compute the exact target tuple from the interpreter running the verifier."""
    if role not in KIT:
        fail(2)
    if sys.platform != "linux" or sys.implementation.name != "cpython":
        fail(2)
    machine = platform.machine()
    if machine not in ("x86_64", "aarch64"):
        fail(2)
    if struct.calcsize("P") * 8 != 64:
        fail(2)
    match = re.fullmatch(
        r"glibc ([0-9]+)\.([0-9]+)",
        os.confstr("CS_GNU_LIBC_VERSION") or "",
    )
    if not match:
        fail(2)
    soabi = sysconfig.get_config_var("SOABI")
    if not isinstance(soabi, str) or not SOABI_RE.fullmatch(soabi):
        fail(2)
    python = f"{sys.version_info[0]}{sys.version_info[1]}"
    return (
        f"{role}-linux-{machine}-glibc{match[1]}.{match[2]}"
        f"-cp{python}-{soabi}"
    )


def check_wheels(files, manifest, reqs):
    wheels = {}
    for path in files:
        if not path.startswith("wheels/"):
            continue
        dist, version = wheel_parts(path[len("wheels/"):])
        if dist not in reqs or version != reqs[dist][0] or dist in wheels:
            fail(2)
        if manifest[path] != reqs[dist][1]:
            fail(2)
        wheels[dist] = path
    if "babojubus" not in reqs or set(wheels) != set(reqs):
        fail(2)


def verify_signature(stage_dir, manifest_bytes, allowed_signers, krl):
    """Verify the detached OpenSSH signature using trusted signer policy and KRL."""
    if not os.path.isfile(allowed_signers) or not os.path.isfile(krl):
        fail(3)
    cmd = [
        SSH_KEYGEN,
        "-Y",
        "verify",
        "-f",
        allowed_signers,
        "-I",
        PRINCIPAL,
        "-n",
        NAMESPACE,
        "-s",
        os.path.join(stage_dir, "SHA256SUMS.sig"),
        "-r",
        krl,
    ]
    try:
        result = subprocess.run(
            cmd,
            input=manifest_bytes,
            capture_output=True,
            env=ENV,
            timeout=30,
        )
    except (OSError, subprocess.TimeoutExpired):
        fail(3)
    if result.returncode != 0:
        fail(3)


def check_hashes(stage_dir):
    try:
        result = subprocess.run(
            [SHA256SUM, "--strict", "--check", "--status", "SHA256SUMS"],
            cwd=stage_dir,
            capture_output=True,
            env=ENV,
            timeout=120,
        )
    except (OSError, subprocess.TimeoutExpired):
        fail(3)
    if result.returncode != 0:
        fail(2)


def verify_release(
    input_dir,
    stage_dir,
    expected_manifest,
    target,
    sequence,
    role,
    release_id,
    *,
    allowed_signers=ALLOWED_SIGNERS,
    krl=REVOKED_KRL,
):
    """Verify one untrusted release directory into a new private stage directory."""
    parent = os.path.dirname(stage_dir)
    if not os.path.isabs(stage_dir):
        fail(2)
    if role not in KIT:
        fail(2)
    if not parent or os.path.lexists(stage_dir):
        fail(2)
    if not os.path.isdir(parent) or os.path.islink(parent):
        fail(2)
    if not DIGEST_RE.fullmatch(expected_manifest):
        fail(2)
    if not SEQUENCE_RE.fullmatch(sequence):
        fail(2)
    if int(sequence) > (1 << 63) - 1:
        fail(2)
    if not RELEASE_ID_RE.fullmatch(release_id):
        fail(2)
    input_abs = os.path.abspath(input_dir)
    stage_abs = os.path.abspath(stage_dir)
    if stage_abs == input_abs or stage_abs.startswith(input_abs + os.sep):
        fail(2)
    if not stat.S_ISDIR(os.lstat(input_dir).st_mode):
        fail(2)
    os.mkdir(stage_dir, 0o700)
    os.chmod(stage_dir, 0o700)
    files = copy_tree(input_dir, stage_dir, role)
    manifest_bytes = read_stage(stage_dir, "SHA256SUMS")
    covered = set(files) - {"SHA256SUMS", "SHA256SUMS.sig"}
    manifest = parse_manifest(manifest_bytes, covered)
    if hashlib.sha256(manifest_bytes).hexdigest() != expected_manifest:
        fail(2)
    verify_signature(stage_dir, manifest_bytes, allowed_signers, krl)
    release = parse_release(read_stage(stage_dir, "RELEASE.txt"))
    reqs = parse_requirements(read_stage(stage_dir, "requirements.txt"))
    computed = host_target(role)
    if computed != target:
        fail(2)
    if computed != release["target"]:
        fail(2)
    if release["release_id"] != release_id:
        fail(2)
    if release["sequence"] != sequence:
        fail(2)
    if release["role"] != role:
        fail(2)
    check_wheels(files, manifest, reqs)
    check_hashes(stage_dir)


def recheck_bundle(bundle_dir, expected_manifest, allowed_signers, krl):
    """Recheck an installed bundle manifest against current signer policy."""
    if not os.path.isabs(bundle_dir) or not DIGEST_RE.fullmatch(expected_manifest):
        fail(2)
    fd = os.open(
        os.path.join(bundle_dir, "SHA256SUMS"),
        os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK,
    )
    with os.fdopen(fd, "rb") as handle:
        info = os.fstat(handle.fileno())
        if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1:
            fail(2)
        manifest_bytes = handle.read(MAX_MANIFEST + 1)
    if len(manifest_bytes) > MAX_MANIFEST:
        fail(2)
    if hashlib.sha256(manifest_bytes).hexdigest() != expected_manifest:
        fail(2)
    verify_signature(bundle_dir, manifest_bytes, allowed_signers, krl)


def main(argv=None, *, allowed_signers=None, krl=None):
    if allowed_signers is None:
        allowed_signers = ALLOWED_SIGNERS
    if krl is None:
        krl = REVOKED_KRL
    argv = sys.argv[1:] if argv is None else list(argv)
    try:
        if argv and argv[0] == "--recheck":
            if len(argv) != 4 or argv[2] != "--expected-manifest":
                fail(2)
            recheck_bundle(argv[1], argv[3], allowed_signers, krl)
            summary = argv[3]
        else:
            names = (
                "--input",
                "--stage",
                "--expected-manifest",
                "--target",
                "--sequence",
                "--role",
                "--release-id",
            )
            if len(argv) != 2 * len(names):
                fail(2)
            values = dict(zip(argv[::2], argv[1::2]))
            if len(values) != len(names) or set(values) != set(names):
                fail(2)
            verify_release(
                values["--input"],
                values["--stage"],
                values["--expected-manifest"],
                values["--target"],
                values["--sequence"],
                values["--role"],
                values["--release-id"],
                allowed_signers=allowed_signers,
                krl=krl,
            )
            summary = f"{values['--sequence']} {values['--expected-manifest']}"
    except Refusal as error:
        code = error.code
    except OSError:
        code = 4
    else:
        print(f"VERIFIED {summary}")
        return 0
    print(f"bb-release-verify: {CODES[code]}", file=sys.stderr)
    return code


if __name__ == "__main__":
    sys.exit(main())
