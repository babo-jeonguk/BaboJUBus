#!/usr/bin/env python3
"""Durable ciphertext publication, mirror pull, environment capture and unpack."""

from __future__ import annotations

import base64
import ctypes
import errno
import fcntl
import hashlib
import io
import json
import os
import re
import resource
import select
import shutil
import signal
import sqlite3
import ssl
import stat
import subprocess
import sys
import tarfile
import tempfile
import time
import urllib.parse
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path

CONFIG_DIR = Path("/etc/bb")
MIRROR_POLICY = CONFIG_DIR / "backup" / "mirror.json"
HUB_POLICY = CONFIG_DIR / "backup" / "hub.json"
DISPATCHER_POLICY = CONFIG_DIR / "backup" / "dispatcher.json"
WINDOW_ENABLED = CONFIG_DIR / "backup" / "window-enabled"
MIRROR_SSH_CONFIG = CONFIG_DIR / "mirror" / "ssh_config"
MIRROR_STATE_ROOT = Path("/var/lib/bb-mirror")
EXPORT_ROOT = Path("/srv/bb-export")
STAGE_ROOT = Path("/srv/bb-stage")
CAPTURE_RUNTIME_ROOT = Path("/run")
CLI_BIN = "/opt/bb/bin/babojubus"
AGE_BIN = "/usr/bin/age"
SFTP_BIN = "/usr/bin/sftp"
REMOTE_PUBLISHED = "/published"
ROLES = ("hub", "dispatcher")
SOURCE_ALIASES = {"hub": "bb-export-hub", "dispatcher": "bb-export-dispatcher"}
DEFAULT_MAX_BYTES = 4 * 1024 * 1024 * 1024
MAX_DESCRIPTOR_BYTES = 256
MAX_POLICY_BYTES = 4096
MAX_CONFIG_BYTES = 1024 * 1024
MAX_SMALL_BYTES = 16 * 1024 * 1024
MAX_IDENTITY_BYTES = 4096
UNPACK_MAX_TOTAL_BYTES = 8 * 1024 * 1024 * 1024
TRANSFER_TIMEOUT = 600.0
COMMAND_TIMEOUT = 600.0
AGE_TIMEOUT = 600.0
FREE_SPACE_RESERVE_MIN = 256 * 1024 * 1024
CHUNK_SIZE = 1024 * 1024
SEQUENCE_LIMIT = 10**20
EMPTY_MARKER = "empty"
EMPTY_MARKER_BYTES = b"v1\n"
CAPTURE_INITIALIZED = "initialized"
CAPTURE_INITIALIZED_BYTES = b"v1\n"
CLOSED_DELIVERY_STATES = ("accepted", "failed", "uncertain", "disabled")
_RECIPIENT = re.compile(r"age1[qpzry9x8gf2tvdw0s3jn54khce6mua7l]{58}\Z")
_KEY_TYPE = re.compile(
    r"(ssh-ed25519|ssh-rsa|ecdsa-sha2-nistp(256|384|521)|sk-ssh-ed25519@openssh.com)\Z"
)
_DESCRIPTOR = re.compile(rb"\Av1 (hub|dispatcher) ([0-9]{20}) ([1-9][0-9]*) ([0-9a-f]{64})\n\Z")
_DIGEST = re.compile(r"[0-9a-f]{64}\Z")
_CREDENTIAL_LOCK_NAME = ".babojubus-credential.lock"
_RESERVED_CREDENTIAL_NAME_PATTERNS = (
    re.compile(r"\..+\.renewal\Z"),
    re.compile(r"\..+\.\d+\.[0-9a-f]+\.tmp\Z"),
)
EXIT_OK = 0
EXIT_INVALID = 2
EXIT_DEFERRED = 3
EXIT_IO = 4
EXIT_INTEGRITY = 5
EXIT_UNCERTAIN = 6
_NOFOLLOW = getattr(os, "O_NOFOLLOW", 0)
_CLOEXEC = getattr(os, "O_CLOEXEC", 0)
_DIRECTORY = getattr(os, "O_DIRECTORY", 0)
_STEP = "internal"


class ArchiveFailure(Exception):
    def __init__(self, step: str, result: str, code: int):
        super().__init__(f"{step}:{result}")
        self.step, self.result, self.code = step, result, code


@dataclass(frozen=True)
class Descriptor:
    role: str
    sequence: int
    size: int
    digest: str
    raw: bytes


def _fail(step: str, result: str, code: int) -> ArchiveFailure:
    return ArchiveFailure(step, result, code)


@contextmanager
def _at(step: str):
    global _STEP
    previous, _STEP = _STEP, step
    try:
        yield
    except ArchiveFailure:
        raise
    except OSError:
        raise _fail(_STEP, "io", EXIT_IO) from None
    finally:
        _STEP = previous


def _record(role: str, step: str, result: str) -> str:
    return f"role={role} step={step} result={result}\n"


def format_descriptor(role: str, sequence: int, size: int, digest: str) -> bytes:
    if (
        role not in ROLES
        or type(sequence) is not int
        or not 0 <= sequence < SEQUENCE_LIMIT
        or type(size) is not int
        or size <= 0
        or type(digest) is not str
        or not _DIGEST.fullmatch(digest)
    ):
        raise ValueError("invalid descriptor")
    return f"v1 {role} {sequence:020d} {size} {digest}\n".encode("ascii")


def parse_descriptor(raw: bytes, *, role: str | None = None, step: str = "head") -> Descriptor:
    raw = bytes(raw) if isinstance(raw, (bytes, bytearray)) else b""
    match = _DESCRIPTOR.fullmatch(raw) if len(raw) <= MAX_DESCRIPTOR_BYTES else None
    if match is None:
        raise _fail(step, "integrity", EXIT_INTEGRITY)
    parsed = match.group(1).decode("ascii")
    sequence, size, digest = (
        int(match.group(2)),
        int(match.group(3)),
        match.group(4).decode("ascii"),
    )
    if (
        (role is not None and parsed != role)
        or sequence >= SEQUENCE_LIMIT
        or format_descriptor(parsed, sequence, size, digest) != raw
    ):
        raise _fail(step, "integrity", EXIT_INTEGRITY)
    return Descriptor(parsed, sequence, size, digest, raw)


def _open_checked(
    path: Path,
    *,
    step: str,
    max_bytes: int | None,
    missing_code: int = EXIT_IO,
    missing_result: str = "io",
    nlink_one: bool = True,
    unsafe_code: int = EXIT_INTEGRITY,
    unsafe_result: str = "integrity",
    forbidden_mode: int = 0,
) -> int:
    try:
        fd = os.open(path, os.O_RDONLY | _NOFOLLOW | _CLOEXEC)
    except FileNotFoundError:
        raise _fail(step, missing_result, missing_code) from None
    except OSError as error:
        if error.errno in (errno.ELOOP, errno.EISDIR, errno.ENOTDIR):
            raise _fail(step, unsafe_result, unsafe_code) from None
        raise
    try:
        status = os.fstat(fd)
        if (
            not stat.S_ISREG(status.st_mode)
            or (nlink_one and status.st_nlink != 1)
            or (max_bytes is not None and status.st_size > max_bytes)
            or (forbidden_mode and stat.S_IMODE(status.st_mode) & forbidden_mode)
        ):
            raise _fail(step, unsafe_result, unsafe_code)
    except BaseException:
        os.close(fd)
        raise
    return fd


def _lexical(path: object, step: str) -> Path:
    raw = os.fspath(path) if isinstance(path, (str, os.PathLike)) else ""
    if (
        not isinstance(raw, str)
        or not raw
        or not os.path.isabs(raw)
        or "\x00" in raw
        or "\n" in raw
        or "\r" in raw
        or ".." in Path(raw).parts
    ):
        raise _fail(step, "invalid", EXIT_INVALID)
    return Path(os.path.normpath(raw))


def _parents(path: Path, step: str, *, private: bool = False) -> None:
    current = Path(path.anchor)
    for part in path.parent.parts[1:]:
        current /= part
        try:
            status = os.lstat(current)
        except OSError:
            raise _fail(step, "invalid", EXIT_INVALID) from None
        mode = stat.S_IMODE(status.st_mode)
        if not stat.S_ISDIR(status.st_mode) or stat.S_ISLNK(status.st_mode):
            raise _fail(step, "invalid", EXIT_INVALID)
        if private and current == path.parent:
            if status.st_uid != os.geteuid() or mode != 0o700:
                raise _fail(step, "invalid", EXIT_INVALID)
        elif status.st_uid not in (0, os.geteuid()) or (
            mode & 0o022 and not (status.st_uid == 0 and mode & 0o1000)
        ):
            raise _fail(step, "invalid", EXIT_INVALID)


def _read_file(
    path: Path,
    *,
    step: str,
    max_bytes: int,
    missing_code: int = EXIT_IO,
    missing_result: str = "io",
    unsafe_code: int = EXIT_INTEGRITY,
    unsafe_result: str = "integrity",
    nlink_one: bool = True,
    forbidden_mode: int = 0,
    trusted: bool = False,
    private: bool = False,
) -> bytes:
    target = path
    if trusted:
        target = _lexical(path, step)
        _parents(target, step, private=private)
        try:
            status = os.lstat(target)
        except OSError:
            raise _fail(step, "invalid", EXIT_INVALID) from None
        mode = stat.S_IMODE(status.st_mode)
        valid = (
            stat.S_ISREG(status.st_mode)
            and not stat.S_ISLNK(status.st_mode)
            and status.st_nlink == 1
            and status.st_size <= max_bytes
            and (
                (status.st_uid == os.geteuid() and mode == 0o600)
                if private
                else (status.st_uid in (0, os.geteuid()) and not (mode & 0o022))
            )
        )
        if not valid:
            raise _fail(step, "invalid", EXIT_INVALID)
        missing_code = unsafe_code = EXIT_INVALID
        missing_result = unsafe_result = "invalid"
    fd = _open_checked(
        target,
        step=step,
        max_bytes=max_bytes,
        missing_code=missing_code,
        missing_result=missing_result,
        nlink_one=nlink_one,
        unsafe_code=unsafe_code,
        unsafe_result=unsafe_result,
        forbidden_mode=forbidden_mode,
    )
    try:
        parts, total = [], 0
        while True:
            chunk = os.read(fd, min(CHUNK_SIZE, max_bytes + 1 - total))
            if not chunk:
                break
            total += len(chunk)
            if total > max_bytes:
                raise _fail(step, unsafe_result, unsafe_code)
            parts.append(chunk)
        return b"".join(parts)
    finally:
        os.close(fd)


def _hash_file(
    path: Path,
    *,
    step: str,
    max_bytes: int,
    missing_code: int = EXIT_IO,
    missing_result: str = "io",
    nlink_one: bool = False,
) -> tuple[int, str]:
    fd = _open_checked(
        path,
        step=step,
        max_bytes=max_bytes,
        missing_code=missing_code,
        missing_result=missing_result,
        nlink_one=nlink_one,
    )
    digest, total = hashlib.sha256(), 0
    try:
        while True:
            chunk = os.read(fd, CHUNK_SIZE)
            if not chunk:
                break
            total += len(chunk)
            if total > max_bytes:
                raise _fail(step, "integrity", EXIT_INTEGRITY)
            digest.update(chunk)
    finally:
        os.close(fd)
    return total, digest.hexdigest()


def _write_all(fd: int, data: bytes) -> None:
    offset = 0
    while offset < len(data):
        written = os.write(fd, data[offset:])
        if written <= 0:
            raise OSError(errno.EIO, "short write")
        offset += written


def _sync_dir(path: Path) -> None:
    fd = os.open(path, os.O_RDONLY | _DIRECTORY | _NOFOLLOW | _CLOEXEC)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def _write_temp(directory: Path, data: bytes, mode: int, group: int | None = None) -> Path:
    fd, name = tempfile.mkstemp(prefix=".tmp-", dir=directory)
    try:
        os.fchmod(fd, mode)
        if group is not None and os.fstat(fd).st_gid != group:
            os.fchown(fd, -1, group)
        _write_all(fd, data)
        os.fsync(fd)
        status = os.fstat(fd)
        if (
            not stat.S_ISREG(status.st_mode)
            or stat.S_IMODE(status.st_mode) != mode
            or (group is not None and status.st_gid != group)
        ):
            raise OSError(errno.EPERM, "temporary file verification failed")
        os.close(fd)
        return Path(name)
    except BaseException:
        try:
            os.close(fd)
        except OSError:
            pass
        try:
            os.unlink(name)
        except OSError:
            pass
        raise


def _verify_object(
    path: Path,
    descriptor: Descriptor,
    *,
    step: str,
    required_mode: int | None = None,
    required_gid: int | None = None,
) -> None:
    size, digest = _hash_file(
        path,
        step=step,
        max_bytes=descriptor.size,
        missing_code=EXIT_INTEGRITY,
        missing_result="integrity",
        nlink_one=False,
    )
    if size != descriptor.size or digest != descriptor.digest:
        raise _fail(step, "integrity", EXIT_INTEGRITY)
    if required_mode is not None or required_gid is not None:
        try:
            status = os.lstat(path)
        except OSError:
            raise _fail(step, "integrity", EXIT_INTEGRITY) from None
        if (
            not stat.S_ISREG(status.st_mode)
            or (required_mode is not None and stat.S_IMODE(status.st_mode) != required_mode)
            or (required_gid is not None and status.st_gid != required_gid)
        ):
            raise _fail(step, "integrity", EXIT_INTEGRITY)


def _ensure_dir(path: Path, mode: int, group: int | None) -> None:
    try:
        os.lstat(path)
        return
    except FileNotFoundError:
        pass
    os.mkdir(path, mode)
    os.chmod(path, mode)
    if group is not None and os.lstat(path).st_gid != group:
        os.chown(path, -1, group)


def _ensure_staging_dir(published_dir: Path, *, step: str) -> Path:
    staging = published_dir / ".staging"
    try:
        status = os.lstat(staging)
    except FileNotFoundError:
        os.mkdir(staging, 0o700)
        os.chmod(staging, 0o700)
        status = os.lstat(staging)
    # A setgid parent can leave a new staging directory at 02700 before chmod.
    if (
        not stat.S_ISLNK(status.st_mode)
        and stat.S_ISDIR(status.st_mode)
        and status.st_uid == os.geteuid()
        and stat.S_IMODE(status.st_mode) == 0o2700
    ):
        os.chmod(staging, 0o700)
        status = os.lstat(staging)
    if (
        not stat.S_ISDIR(status.st_mode)
        or stat.S_ISLNK(status.st_mode)
        or status.st_uid != os.geteuid()
        or stat.S_IMODE(status.st_mode) != 0o700
    ):
        raise _fail(step, "integrity", EXIT_INTEGRITY)
    return staging


def _prepare_capture_staging(export_root: Path, stage_root: Path) -> Path:
    published = export_root / "published"
    _ensure_dir(published, 0o750, os.lstat(stage_root).st_gid)
    staging = _ensure_staging_dir(published, step="capture")
    euid = os.geteuid()
    paths = []
    with os.scandir(staging) as entries:
        for entry in entries:
            try:
                info = os.lstat(entry.path)
            except OSError:
                raise _fail("capture", "integrity", EXIT_INTEGRITY) from None
            if (
                not entry.name.startswith((".cipher-", ".tmp-"))
                or not stat.S_ISREG(info.st_mode)
                or stat.S_ISLNK(info.st_mode)
                or info.st_uid != euid
            ):
                raise _fail("capture", "integrity", EXIT_INTEGRITY)
            paths.append(entry.path)
    for raw in paths:
        os.unlink(raw)
    _sync_dir(staging)
    return staging


def _install_generation(
    staged: Path,
    *,
    stage_dir: Path,
    objects_dir: Path,
    current_dir: Path,
    descriptor: Descriptor,
    object_mode: int,
    group: int | None,
    identity: tuple[int, int],
    before_head=None,
    after_head=None,
) -> None:
    object_path = objects_dir / f"{descriptor.digest}.age"
    try:
        os.link(staged, object_path)
        linked = True
    except FileExistsError:
        linked = False
    if linked:
        status = os.lstat(object_path)
        if (
            (status.st_dev, status.st_ino) != identity
            or not stat.S_ISREG(status.st_mode)
            or stat.S_IMODE(status.st_mode) != object_mode
            or (group is not None and status.st_gid != group)
        ):
            raise _fail("publish", "integrity", EXIT_INTEGRITY)
    else:
        _verify_object(
            object_path, descriptor, step="publish", required_mode=object_mode, required_gid=group
        )
    _sync_dir(objects_dir)
    if before_head is not None:
        before_head()
    temp_head = _write_temp(stage_dir, descriptor.raw, object_mode, group)
    current_path = current_dir / "current"
    try:
        try:
            os.replace(temp_head, current_path)
            temp_head = None
        except OSError:
            try:
                current = _read_file(
                    current_path,
                    step="publish",
                    max_bytes=MAX_DESCRIPTOR_BYTES,
                    missing_code=EXIT_INTEGRITY,
                    missing_result="integrity",
                    nlink_one=True,
                )
            except ArchiveFailure:
                current = None
            if current == descriptor.raw:
                raise _fail("publish", "uncertain", EXIT_UNCERTAIN) from None
            raise
        try:
            _sync_dir(current_dir)
        except OSError:
            raise _fail("publish", "uncertain", EXIT_UNCERTAIN) from None
    finally:
        if temp_head is not None:
            try:
                os.unlink(temp_head)
            except OSError:
                pass
    if after_head is not None:
        after_head()


def publish_ciphertext(
    staged_ciphertext: Path,
    published_dir: Path,
    role: str,
    sequence: int,
    *,
    group: int | None = None,
    max_bytes: int = DEFAULT_MAX_BYTES,
) -> Descriptor:
    with _at("publish"):
        staged, published = Path(staged_ciphertext), Path(published_dir)
        if role not in ROLES or type(sequence) is not int or not 0 <= sequence < SEQUENCE_LIMIT:
            raise _fail("publish", "invalid", EXIT_INVALID)
        fd = _open_checked(
            staged,
            step="publish",
            max_bytes=max_bytes,
            missing_code=EXIT_IO,
            missing_result="io",
            nlink_one=True,
        )
        hasher, size = hashlib.sha256(), 0
        try:
            status = os.fstat(fd)
            target_gid = status.st_gid if group is None else group
            while True:
                chunk = os.read(fd, CHUNK_SIZE)
                if not chunk:
                    break
                size += len(chunk)
                if size > max_bytes:
                    raise _fail("publish", "integrity", EXIT_INTEGRITY)
                hasher.update(chunk)
            if size <= 0:
                raise _fail("publish", "integrity", EXIT_INTEGRITY)
            dig = hasher.hexdigest()
            os.fchmod(fd, 0o640)
            if status.st_gid != target_gid:
                os.fchown(fd, -1, target_gid)
            os.fsync(fd)
            verified = os.fstat(fd)
            if (
                not stat.S_ISREG(verified.st_mode)
                or verified.st_nlink != 1
                or stat.S_IMODE(verified.st_mode) != 0o640
                or verified.st_gid != target_gid
            ):
                raise _fail("publish", "integrity", EXIT_INTEGRITY)
            identity = (verified.st_dev, verified.st_ino)
        finally:
            os.close(fd)
        try:
            new = parse_descriptor(
                format_descriptor(role, sequence, size, dig), role=role, step="publish"
            )
        except ValueError:
            raise _fail("publish", "invalid", EXIT_INVALID) from None
        _ensure_dir(published, 0o750, target_gid)
        objects_dir = published / "objects"
        _ensure_dir(objects_dir, 0o750, target_gid)
        current_path = published / "current"
        try:
            os.lstat(current_path)
            exists = True
        except FileNotFoundError:
            exists = False
        if exists:
            raw = _read_file(
                current_path,
                step="publish",
                max_bytes=MAX_DESCRIPTOR_BYTES,
                missing_code=EXIT_INTEGRITY,
                missing_result="integrity",
                nlink_one=True,
            )
            old = parse_descriptor(raw, role=role, step="publish")
            if old.sequence > sequence:
                raise _fail("publish", "integrity", EXIT_INTEGRITY)
            if old.sequence == sequence:
                if old.raw != new.raw:
                    raise _fail("publish", "integrity", EXIT_INTEGRITY)
                _verify_object(
                    objects_dir / f"{dig}.age",
                    new,
                    step="publish",
                    required_mode=0o640,
                    required_gid=target_gid,
                )
                return old
        staging = _ensure_staging_dir(published, step="publish")
        _install_generation(
            staged,
            stage_dir=staging,
            objects_dir=objects_dir,
            current_dir=published,
            descriptor=new,
            object_mode=0o640,
            group=target_gid,
            identity=identity,
        )
        return new


def _unique_json(raw: bytes, *, step: str, code: int = EXIT_INVALID, result: str = "invalid"):
    def pairs(items):
        document = {}
        for key, value in items:
            if key in document:
                raise ValueError("duplicate key")
            document[key] = value
        return document

    try:
        return json.loads(raw.decode("utf-8"), object_pairs_hook=pairs)
    except (UnicodeDecodeError, ValueError, RecursionError):
        raise _fail(step, result, code) from None


def _load_policy(path: Path) -> int:
    payload = _unique_json(
        _read_file(path, step="policy", max_bytes=MAX_POLICY_BYTES, trusted=True),
        step="policy",
    )
    if (
        not isinstance(payload, dict)
        or set(payload) - {"role", "max_bytes"}
        or payload.get("role") != "mirror"
    ):
        raise _fail("policy", "invalid", EXIT_INVALID)
    max_bytes = payload.get("max_bytes", DEFAULT_MAX_BYTES)
    if type(max_bytes) is not int or max_bytes <= 0 or max_bytes > DEFAULT_MAX_BYTES:
        raise _fail("policy", "invalid", EXIT_INVALID)
    return max_bytes


def _validate_ssh_config(path: Path) -> None:
    _read_file(path, step="policy", max_bytes=MAX_CONFIG_BYTES, trusted=True)


def _validate_store(role_dir: Path) -> None:
    try:
        status = os.lstat(role_dir)
    except FileNotFoundError:
        raise _fail("state", "invalid", EXIT_INVALID) from None
    if not stat.S_ISDIR(status.st_mode) or stat.S_IMODE(status.st_mode) & 0o077:
        raise _fail("state", "integrity", EXIT_INTEGRITY)
    for name in ("objects", "history"):
        try:
            child = os.lstat(role_dir / name)
        except FileNotFoundError:
            raise _fail("state", "integrity", EXIT_INTEGRITY) from None
        if not stat.S_ISDIR(child.st_mode) or stat.S_IMODE(child.st_mode) & 0o077:
            raise _fail("state", "integrity", EXIT_INTEGRITY)


def _lock_file(path: Path, *, check_mode: bool = False) -> int:
    with _at("lock"):
        try:
            fd = os.open(path, os.O_RDWR | os.O_CREAT | _NOFOLLOW | _CLOEXEC, 0o600)
        except OSError as error:
            if error.errno in (errno.ELOOP, errno.EISDIR, errno.ENOTDIR):
                raise _fail("lock", "integrity", EXIT_INTEGRITY) from None
            raise
        try:
            status = os.fstat(fd)
            if (
                not stat.S_ISREG(status.st_mode)
                or status.st_nlink != 1
                or (check_mode and stat.S_IMODE(status.st_mode) & 0o077)
            ):
                raise _fail("lock", "integrity", EXIT_INTEGRITY)
            os.fchmod(fd, 0o600)
            try:
                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                raise _fail("lock", "deferred", EXIT_DEFERRED) from None
            return fd
        except BaseException:
            os.close(fd)
            raise


def _directory_is_empty(path: Path) -> bool:
    with os.scandir(path) as entries:
        return next(entries, None) is None


def _validate_empty_marker(role_dir: Path) -> None:
    raw = _read_file(
        role_dir / EMPTY_MARKER,
        step="state",
        max_bytes=len(EMPTY_MARKER_BYTES),
        missing_code=EXIT_INVALID,
        missing_result="invalid",
        nlink_one=True,
    )
    if raw != EMPTY_MARKER_BYTES:
        raise _fail("state", "integrity", EXIT_INTEGRITY)


def _clear_empty_marker(role_dir: Path, *, step: str) -> None:
    marker = role_dir / EMPTY_MARKER
    try:
        os.lstat(marker)
    except FileNotFoundError:
        return
    _validate_empty_marker(role_dir)
    try:
        os.unlink(marker)
        _sync_dir(role_dir)
    except OSError:
        raise _fail(step, "uncertain", EXIT_UNCERTAIN) from None


def _remote_path(remote_published: str, *parts: str) -> str:
    if (
        not isinstance(remote_published, str)
        or not remote_published.startswith("/")
        or any(character.isspace() or ord(character) < 32 for character in remote_published)
    ):
        raise _fail("policy", "invalid", EXIT_INVALID)
    prefix = remote_published.rstrip("/")
    suffix = "/".join(parts)
    return f"{prefix}/{suffix}" if prefix else f"/{suffix}"


def _kill_group(process: subprocess.Popen) -> None:
    try:
        os.killpg(process.pid, signal.SIGKILL)
    except (ProcessLookupError, PermissionError):
        pass
    try:
        if process.stdin is not None:
            process.stdin.close()
    except OSError:
        pass
    try:
        process.wait(timeout=5)
    except subprocess.TimeoutExpired:
        try:
            process.kill()
        except OSError:
            pass
        try:
            process.wait(timeout=5)
        except (subprocess.TimeoutExpired, OSError):
            pass


def _env() -> dict[str, str]:
    return {"PATH": "/usr/bin:/bin", "LC_ALL": "C", "LANG": "C"}


def _run_sftp(
    *,
    sftp_bin: str,
    ssh_config: Path,
    alias: str,
    batch: bytes,
    cwd: Path,
    fsize_limit: int,
    timeout: float,
    step: str,
) -> int:
    def configure() -> None:
        os.umask(0o077)
        resource.setrlimit(resource.RLIMIT_FSIZE, (fsize_limit, fsize_limit))

    try:
        process = subprocess.Popen(
            [str(sftp_bin), "-q", "-F", str(ssh_config), "-b", "-", alias],
            cwd=str(cwd),
            env=_env(),
            stdin=subprocess.PIPE,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            start_new_session=True,
            preexec_fn=configure,
            close_fds=True,
        )
    except (FileNotFoundError, PermissionError):
        raise _fail(step, "invalid", EXIT_INVALID) from None
    try:
        try:
            process.communicate(input=batch, timeout=timeout)
        except subprocess.TimeoutExpired:
            _kill_group(process)
            raise _fail(step, "io", EXIT_IO) from None
    finally:
        if process.poll() is None:
            _kill_group(process)
    return process.returncode


def _oversized(path: Path, max_allowed: int) -> bool:
    try:
        status = os.lstat(path)
    except OSError:
        return False
    return stat.S_ISREG(status.st_mode) and status.st_size > max_allowed


def _fetch_remote(
    stage: Path,
    *,
    destination_name: str,
    remote_path: str,
    max_allowed: int,
    sftp_bin: str,
    ssh_config: Path,
    alias: str,
    timeout: float,
    step: str,
) -> Path:
    destination = stage / destination_name
    rc = _run_sftp(
        sftp_bin=sftp_bin,
        ssh_config=ssh_config,
        alias=alias,
        batch=f"get {remote_path} {destination_name}\n".encode("utf-8"),
        cwd=stage,
        fsize_limit=max_allowed + 1,
        timeout=timeout,
        step=step,
    )
    if rc != 0:
        if rc == -signal.SIGXFSZ or _oversized(destination, max_allowed):
            raise _fail(step, "integrity", EXIT_INTEGRITY)
        raise _fail(step, "io", EXIT_IO)
    return destination


def _reserve(stats) -> int:
    return max(FREE_SPACE_RESERVE_MIN, stats.f_blocks * stats.f_frsize // 10)


def _require_free_space(path: Path, size: int) -> None:
    stats = os.statvfs(path)
    if stats.f_bavail * stats.f_frsize < size + _reserve(stats):
        raise _fail("object", "io", EXIT_IO)


def _prepare_private_file(path: Path) -> tuple[int, int]:
    fd = os.open(path, os.O_RDONLY | _NOFOLLOW | _CLOEXEC)
    try:
        status = os.fstat(fd)
        if not stat.S_ISREG(status.st_mode) or status.st_nlink != 1:
            raise _fail("publish", "integrity", EXIT_INTEGRITY)
        os.fchmod(fd, 0o600)
        os.fsync(fd)
        verified = os.fstat(fd)
        if not stat.S_ISREG(verified.st_mode) or stat.S_IMODE(verified.st_mode) != 0o600:
            raise _fail("publish", "integrity", EXIT_INTEGRITY)
        return verified.st_dev, verified.st_ino
    finally:
        os.close(fd)


def _save_history(history_dir: Path, descriptor: Descriptor) -> None:
    target = history_dir / f"{descriptor.sequence:020d}.desc"

    def verify_existing() -> None:
        existing = _read_file(
            target,
            step="publish",
            max_bytes=MAX_DESCRIPTOR_BYTES,
            missing_code=EXIT_INTEGRITY,
            missing_result="integrity",
            nlink_one=False,
        )
        if existing != descriptor.raw:
            raise _fail("publish", "integrity", EXIT_INTEGRITY)

    try:
        os.lstat(target)
        exists = True
    except FileNotFoundError:
        exists = False
    if exists:
        verify_existing()
        _sync_dir(history_dir)
        return
    temp = _write_temp(history_dir, descriptor.raw, 0o600)
    try:
        try:
            _rename_no_replace(temp, target)
        except FileExistsError:
            verify_existing()
        _sync_dir(history_dir)
    finally:
        try:
            os.unlink(temp)
        except OSError:
            pass


def _promote_mirror(
    role_dir: Path,
    old_descriptor: Descriptor | None,
    new_descriptor: Descriptor,
    staged_object: Path,
) -> None:
    with _at("publish"):
        identity = _prepare_private_file(staged_object)
        _install_generation(
            staged_object,
            stage_dir=staged_object.parent,
            objects_dir=role_dir / "objects",
            current_dir=role_dir,
            descriptor=new_descriptor,
            object_mode=0o600,
            group=None,
            identity=identity,
            before_head=(
                (lambda: _save_history(role_dir / "history", old_descriptor))
                if old_descriptor is not None
                else None
            ),
            after_head=lambda: _clear_empty_marker(role_dir, step="publish"),
        )


def _pull_source(
    role: str,
    *,
    state_root: Path,
    policy_path: Path,
    ssh_config: Path,
    sftp_bin: str,
    timeout: float,
    remote_published: str,
) -> str:
    if role not in ROLES:
        raise _fail("args", "invalid", EXIT_INVALID)
    with _at("policy"):
        max_bytes = _load_policy(Path(policy_path))
        _validate_ssh_config(Path(ssh_config))
        _remote_path(remote_published, "current")
    alias, role_dir = SOURCE_ALIASES[role], Path(state_root) / role
    with _at("state"):
        _validate_store(role_dir)
    lock = _lock_file(role_dir / "lock", check_mode=True)
    try:
        with _at("state"):
            current_path, local = role_dir / "current", None
            try:
                os.lstat(current_path)
                current_exists = True
            except FileNotFoundError:
                current_exists = False
            if current_exists:
                raw = _read_file(
                    current_path,
                    step="state",
                    max_bytes=MAX_DESCRIPTOR_BYTES,
                    missing_code=EXIT_INTEGRITY,
                    missing_result="integrity",
                    nlink_one=True,
                )
                local = parse_descriptor(raw, role=role, step="state")
                _verify_object(
                    role_dir / "objects" / f"{local.digest}.age",
                    local,
                    step="state",
                    required_mode=0o600,
                )
                _clear_empty_marker(role_dir, step="state")
            else:
                try:
                    os.lstat(role_dir / EMPTY_MARKER)
                    marker_exists = True
                except FileNotFoundError:
                    marker_exists = False
                if marker_exists:
                    _validate_empty_marker(role_dir)
                elif _directory_is_empty(role_dir / "objects") and _directory_is_empty(
                    role_dir / "history"
                ):
                    raise _fail("state", "invalid", EXIT_INVALID)
                else:
                    raise _fail("state", "integrity", EXIT_INTEGRITY)
            stage = Path(tempfile.mkdtemp(prefix="stage-", dir=role_dir))
            os.chmod(stage, 0o700)
        try:
            with _at("head"):
                head = _fetch_remote(
                    stage,
                    destination_name="head",
                    remote_path=_remote_path(remote_published, "current"),
                    max_allowed=MAX_DESCRIPTOR_BYTES,
                    sftp_bin=sftp_bin,
                    ssh_config=Path(ssh_config),
                    alias=alias,
                    timeout=timeout,
                    step="head",
                )
                raw = _read_file(
                    head,
                    step="head",
                    max_bytes=MAX_DESCRIPTOR_BYTES,
                    missing_code=EXIT_INTEGRITY,
                    missing_result="integrity",
                    nlink_one=True,
                )
                remote = parse_descriptor(raw, role=role, step="head")
                if remote.size > max_bytes:
                    raise _fail("head", "integrity", EXIT_INTEGRITY)
                if local is not None:
                    if remote.sequence < local.sequence:
                        raise _fail("head", "integrity", EXIT_INTEGRITY)
                    if remote.sequence == local.sequence:
                        if remote.raw != local.raw:
                            raise _fail("head", "integrity", EXIT_INTEGRITY)
                        return "unchanged"
            with _at("object"):
                _require_free_space(role_dir, remote.size)
                object_path = _fetch_remote(
                    stage,
                    destination_name="object",
                    remote_path=_remote_path(remote_published, "objects", f"{remote.digest}.age"),
                    max_allowed=remote.size,
                    sftp_bin=sftp_bin,
                    ssh_config=Path(ssh_config),
                    alias=alias,
                    timeout=timeout,
                    step="object",
                )
                size, digest = _hash_file(
                    object_path,
                    step="object",
                    max_bytes=remote.size,
                    missing_code=EXIT_INTEGRITY,
                    missing_result="integrity",
                    nlink_one=True,
                )
                if size != remote.size or digest != remote.digest or size > max_bytes:
                    raise _fail("object", "integrity", EXIT_INTEGRITY)
            with _at("publish"):
                _promote_mirror(role_dir, local, remote, object_path)
            return "ok"
        finally:
            shutil.rmtree(stage, ignore_errors=True)
    finally:
        os.close(lock)


def _bad(step: str, code: int) -> ArchiveFailure:
    return _fail(step, "integrity" if code == EXIT_INTEGRITY else "invalid", code)


def _resolve_path(value: object, config_path: Path, step: str) -> Path:
    if not isinstance(value, str) or not value or "\x00" in value:
        raise _fail(step, "invalid", EXIT_INVALID)
    path = Path(value)
    if not path.is_absolute():
        path = config_path.parent / path
    return _lexical(path, step)


def _ancestor_inodes(path: Path) -> list[tuple[int, int]]:
    current = Path(path.anchor)
    inodes = []
    for part in path.parts[1:]:
        current /= part
        try:
            info = os.stat(current)
        except (FileNotFoundError, NotADirectoryError, PermissionError):
            break
        inodes.append((info.st_dev, info.st_ino))
    return inodes


def _check_backup_aliases(inputs: list[tuple[str, Path]], protected_dirs: list[Path]) -> None:
    protected = []
    for directory in protected_dirs:
        try:
            info = os.stat(directory)
        except OSError:
            continue
        if stat.S_ISDIR(info.st_mode):
            protected.append((info.st_dev, info.st_ino))
    seen: set[tuple[int, int]] = set()
    for _label, path in inputs:
        for ancestor in _ancestor_inodes(path):
            if ancestor in protected:
                raise _fail("config", "invalid", EXIT_INVALID)
        try:
            info = os.stat(path)
        except (FileNotFoundError, NotADirectoryError, PermissionError):
            continue
        key = (info.st_dev, info.st_ino)
        if key in seen:
            raise _fail("config", "invalid", EXIT_INVALID)
        seen.add(key)


def _hub_backup_paths(
    policy: dict, payload: dict, shared_path: Path | None
) -> list[tuple[str, Path]]:
    config_path = policy["config_file"]
    hub = payload["hub"]
    key_path = _resolve_path(hub["key_file"], config_path, "config")
    database = _resolve_path(payload.get("database", "state.sqlite3"), config_path, "config")
    paths = [
        ("Hub config", config_path),
        ("Hub live key", key_path),
        ("Hub database", database),
    ]
    for suffix in ("-wal", "-shm", "-journal", ".hub.lock", ".hub-state.json"):
        paths.append((f"Hub database{suffix}", Path(f"{database}{suffix}")))
    if shared_path is not None:
        paths.append(("Hub shared profiles", shared_path))
    return paths


def _dispatcher_reserved_paths(
    config_path: Path, payload: dict,
) -> list[tuple[str, Path]]:
    remote = payload.get("remote")
    if not isinstance(remote, dict) or not isinstance(remote.get("credential_file"), str) or not remote["credential_file"]:
        raise _fail("config", "invalid", EXIT_INVALID)
    credential = _resolve_path(remote["credential_file"], config_path, "config")
    if (
        not credential.name
        or credential.name == _CREDENTIAL_LOCK_NAME
        or any(
            pattern.fullmatch(credential.name)
            for pattern in _RESERVED_CREDENTIAL_NAME_PATTERNS
        )
    ):
        raise _fail("config", "invalid", EXIT_INVALID)
    parent = credential.parent
    paths = [
        ("Dispatcher credential", credential),
        ("Dispatcher credential lock", parent / _CREDENTIAL_LOCK_NAME),
        ("Dispatcher renewal state", parent / f".{credential.name}.renewal"),
    ]
    normalized = [os.path.normpath(os.fspath(path)) for _label, path in paths]
    if len(set(normalized)) != len(normalized):
        raise _fail("config", "invalid", EXIT_INVALID)
    return paths


def _check_dispatcher_protected(
    inputs: list[tuple[str, Path]], reserved: list[tuple[str, Path]],
) -> None:
    reserved_forms: list[tuple[str, set[str]]] = []
    reserved_inodes: set[tuple[int, int]] = set()
    for label, path in reserved:
        forms = {os.path.normpath(os.path.abspath(os.fspath(path)))}
        try:
            forms.add(os.path.realpath(path))
        except OSError:
            pass
        reserved_forms.append((label, forms))
        try:
            info = os.stat(path)
        except OSError:
            continue
        reserved_inodes.add((info.st_dev, info.st_ino))
    for label, path in inputs:
        forms = {os.path.normpath(os.path.abspath(os.fspath(path)))}
        try:
            forms.add(os.path.realpath(path))
        except OSError:
            pass
        if any(forms & guarded for _guarded_label, guarded in reserved_forms):
            raise _fail("config", "invalid", EXIT_INVALID)
        try:
            info = os.stat(path)
        except OSError:
            continue
        if (info.st_dev, info.st_ino) in reserved_inodes:
            raise _fail("config", "invalid", EXIT_INVALID)


def _dispatcher_input_checks(
    config_path: Path,
    payload: dict,
    known_path: Path,
    profiles_path: Path | None,
    ca_path: Path | None,
) -> None:
    reserved = _dispatcher_reserved_paths(config_path, payload)
    checks: list[tuple[str, Path]] = [
        ("Dispatcher config", config_path),
        ("Dispatcher known hosts", known_path),
    ]
    if ca_path is not None:
        checks.append(("Dispatcher CA", ca_path))
    if profiles_path is not None:
        checks.append(("Dispatcher profiles", profiles_path))
    else:
        checks.append(("Dispatcher profiles", config_path.with_name("profiles.json")))
    _check_dispatcher_protected(checks, reserved)


def _dispatcher_backup_paths(
    policy: dict, payload: dict, inputs: dict[str, tuple[Path, bytes]]
) -> list[tuple[str, Path]]:
    config_path = policy["config_file"]
    paths = [("Dispatcher config", config_path)]
    paths.extend(_dispatcher_reserved_paths(config_path, payload))
    for name, (path, _content) in inputs.items():
        paths.append((f"Dispatcher input {name}", path))
    return paths


def _load_role_policy(role: str, path: Path) -> dict:
    if role not in ROLES:
        raise _fail("args", "invalid", EXIT_INVALID)
    payload = _unique_json(
        _read_file(path, step="policy", max_bytes=MAX_POLICY_BYTES, trusted=True),
        step="policy",
    )
    required = (
        {
            "role",
            "hub_recipient",
            "dispatcher_recipient",
            "config_file",
            "expected_hub_id",
            "expected_origin",
        }
        if role == "hub"
        else {"role", "hub_recipient", "dispatcher_recipient", "config_file", "known_hosts_file"}
    )
    allowed = required | (
        {"shared_profiles_file", "max_bytes"}
        if role == "hub"
        else {"profiles_file", "ca_file", "max_bytes"}
    )
    if (
        not isinstance(payload, dict)
        or set(payload) - allowed
        or not required <= set(payload)
        or payload.get("role") != role
    ):
        raise _fail("policy", "invalid", EXIT_INVALID)
    recipients = (payload.get("hub_recipient"), payload.get("dispatcher_recipient"))
    if (
        any(not isinstance(value, str) or not _RECIPIENT.fullmatch(value) for value in recipients)
        or recipients[0] == recipients[1]
    ):
        raise _fail("policy", "invalid", EXIT_INVALID)
    max_bytes = payload.get("max_bytes", DEFAULT_MAX_BYTES)
    if type(max_bytes) is not int or max_bytes <= 0 or max_bytes > DEFAULT_MAX_BYTES:
        raise _fail("policy", "invalid", EXIT_INVALID)
    result = {
        "role": role,
        "hub_recipient": recipients[0],
        "dispatcher_recipient": recipients[1],
        "config_file": _lexical(payload["config_file"], "policy"),
        "max_bytes": max_bytes,
    }
    if role == "hub":
        hub_id, origin = payload.get("expected_hub_id"), payload.get("expected_origin")
        if (
            not isinstance(hub_id, str)
            or not hub_id
            or len(hub_id) > 128
            or any(ord(c) < 32 for c in hub_id)
            or not isinstance(origin, str)
            or not origin
        ):
            raise _fail("policy", "invalid", EXIT_INVALID)
        result["expected_hub_id"], result["expected_origin"] = hub_id, origin
        if "shared_profiles_file" in payload:
            result["shared_profiles_file"] = _lexical(payload["shared_profiles_file"], "policy")
    else:
        result["known_hosts_file"] = _lexical(payload["known_hosts_file"], "policy")
        for key in ("profiles_file", "ca_file"):
            if key in payload:
                result[key] = _lexical(payload[key], "policy")
    return result


def _run_command(
    argv: list[str],
    *,
    timeout: float,
    step: str,
    max_stdout: int = MAX_SMALL_BYTES,
) -> tuple[int, bytes]:
    try:
        process = subprocess.Popen(
            argv,
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=subprocess.DEVNULL,
            env=_env(),
            start_new_session=True,
            close_fds=True,
        )
    except (FileNotFoundError, PermissionError):
        raise _fail(step, "invalid", EXIT_INVALID) from None
    deadline = time.monotonic() + timeout
    output = bytearray()
    try:
        while len(output) <= max_stdout:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                _kill_group(process)
                raise _fail(step, "io", EXIT_IO) from None
            try:
                ready, _, _ = select.select([process.stdout], [], [], remaining)
                if not ready:
                    _kill_group(process)
                    raise _fail(step, "io", EXIT_IO) from None
                chunk = os.read(process.stdout.fileno(), min(max_stdout + 1 - len(output), 65536))
            except OSError:
                _kill_group(process)
                raise _fail(step, "io", EXIT_IO) from None
            if not chunk:
                break
            output.extend(chunk)
        if len(output) > max_stdout:
            _kill_group(process)
            raise _fail(step, "integrity", EXIT_INTEGRITY) from None
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            _kill_group(process)
            raise _fail(step, "io", EXIT_IO) from None
        try:
            returncode = process.wait(timeout=remaining)
        except subprocess.TimeoutExpired:
            _kill_group(process)
            raise _fail(step, "io", EXIT_IO) from None
    finally:
        if process.poll() is None:
            _kill_group(process)
        if process.stdout is not None and not process.stdout.closed:
            try:
                process.stdout.close()
            except OSError:
                pass
    return returncode, bytes(output)


def _cli_json(cli: str, args: list[str], *, step: str = "capture") -> object:
    rc, output = _run_command([cli, *args], timeout=COMMAND_TIMEOUT, step=step)
    if rc != 0:
        raise _fail(step, "io", EXIT_IO)
    return _unique_json(output, step=step)


def _smtp_mapping_valid(payload: dict) -> bool:
    smtp, workers = payload.get("smtp"), payload.get("workers")
    if not isinstance(smtp, dict) or not isinstance(workers, dict) or not workers:
        return False
    mapping = smtp.get("password_env_by_sender")
    if not isinstance(mapping, dict) or not mapping:
        return False
    senders = 0
    for worker in workers.values():
        if not isinstance(worker, dict):
            return False
        dot, owner = worker.get("dot_email"), worker.get("owner_email")
        if dot or owner:
            if not isinstance(dot, str) or not isinstance(owner, str):
                return False
            variable = mapping.get(owner.lower())
            if not isinstance(variable, str) or not re.fullmatch(r"[A-Z_][A-Z0-9_]*", variable):
                return False
            senders += 1
    return senders > 0


def _doctor_report(cli: str, config_path: Path, *, profiles_path: Path | None = None) -> dict:
    argv = [cli, "--config", str(config_path)]
    if profiles_path is not None:
        argv.extend(["--profiles-file", str(profiles_path)])
    argv.extend(["doctor", "--json"])
    if profiles_path is not None:
        argv.append("--profiles")
    rc, output = _run_command(argv, timeout=COMMAND_TIMEOUT, step="config")
    report = _unique_json(output, step="config")
    checks = report.get("checks") if isinstance(report, dict) else None
    if (
        not isinstance(report, dict)
        or not isinstance(report.get("ok"), bool)
        or not isinstance(report.get("config"), str)
        or os.path.abspath(report["config"]) != str(config_path)
        or not isinstance(checks, list)
    ):
        raise _fail("config", "invalid", EXIT_INVALID)
    statuses: dict[str, str] = {}
    for check in checks:
        if (
            not isinstance(check, dict)
            or not isinstance(check.get("code"), str)
            or check.get("status") not in ("passed", "failed", "skipped")
        ):
            raise _fail("config", "invalid", EXIT_INVALID)
        statuses[check["code"]] = check["status"]
    if statuses.get("CONFIG_VALID") != "passed":
        raise _fail("config", "invalid", EXIT_INVALID)
    if profiles_path is not None and statuses.get("PROFILES_VALID") != "passed":
        raise _fail("config", "invalid", EXIT_INVALID)
    failed = {code for code, status in statuses.items() if status == "failed"}
    if failed - {"SMTP_PASSWORD_MISSING"} or (rc != 0 and failed != {"SMTP_PASSWORD_MISSING"}):
        raise _fail("config", "invalid", EXIT_INVALID)
    report["_failed"] = failed
    return report


def _validate_hub_inputs(policy: dict, cli: str) -> tuple[dict, bytes, Path | None, bytes | None]:
    config_path = policy["config_file"]
    config_bytes = _read_file(
        config_path,
        step="config",
        max_bytes=MAX_CONFIG_BYTES,
        trusted=True,
        private=True,
    )
    payload = _unique_json(config_bytes, step="config")
    hub = payload.get("hub") if isinstance(payload, dict) and payload.get("mode") == "hub" else None
    if not isinstance(hub, dict) or not isinstance(hub.get("key_file"), str) or not hub["key_file"]:
        raise _fail("config", "invalid", EXIT_INVALID)
    if hub.get("origin") != policy["expected_origin"]:
        raise _fail("policy", "invalid", EXIT_INVALID)
    policy_shared, config_shared = policy.get("shared_profiles_file"), hub.get(
        "shared_profiles_file"
    )
    shared_path = shared_bytes = None
    if config_shared is not None:
        shared_path = _resolve_path(config_shared, config_path, "config")
        if policy_shared != shared_path:
            raise _fail("policy", "invalid", EXIT_INVALID)
        shared_bytes = _read_file(
            shared_path,
            step="config",
            max_bytes=MAX_SMALL_BYTES,
            trusted=True,
        )
    elif policy_shared is not None:
        raise _fail("policy", "invalid", EXIT_INVALID)
    report = _doctor_report(cli, config_path, profiles_path=shared_path)
    if report["_failed"] == {"SMTP_PASSWORD_MISSING"}:
        if not _smtp_mapping_valid(payload):
            raise _fail("config", "invalid", EXIT_INVALID)
    elif report["_failed"]:
        raise _fail("config", "invalid", EXIT_INVALID)
    return payload, config_bytes, shared_path, shared_bytes


def _validate_dispatcher_inputs(
    policy: dict,
    cli: str,
) -> tuple[dict, bytes, dict[str, tuple[Path, bytes]], Path | None]:
    config_path = policy["config_file"]
    config_bytes = _read_file(
        config_path,
        step="config",
        max_bytes=MAX_CONFIG_BYTES,
        trusted=True,
        private=True,
    )
    payload = _unique_json(config_bytes, step="config")
    remote = (
        payload.get("remote")
        if isinstance(payload, dict) and payload.get("mode") == "remote"
        else None
    )
    if (
        not isinstance(remote, dict)
        or not isinstance(remote.get("credential_file"), str)
        or not remote["credential_file"]
    ):
        raise _fail("config", "invalid", EXIT_INVALID)
    config_ca, policy_ca = remote.get("ca_file"), policy.get("ca_file")
    ca_path = None
    if config_ca is not None:
        ca_path = _resolve_path(config_ca, config_path, "config")
        if policy_ca != ca_path:
            raise _fail("policy", "invalid", EXIT_INVALID)
    elif policy_ca is not None:
        raise _fail("policy", "invalid", EXIT_INVALID)
    known_path = policy["known_hosts_file"]
    profiles_path = policy.get("profiles_file")
    if profiles_path is None:
        candidate = config_path.with_name("profiles.json")
        if os.path.lexists(candidate):
            profiles_path = candidate
    _dispatcher_input_checks(config_path, payload, known_path, profiles_path, ca_path)
    known_bytes = _read_file(known_path, step="input", max_bytes=MAX_SMALL_BYTES, trusted=True)
    _validate_known_hosts(known_bytes, step="input", code=EXIT_INVALID)
    inputs: dict[str, tuple[Path, bytes]] = {"ssh-known-hosts": (known_path, known_bytes)}
    if profiles_path is not None:
        inputs["profiles.json"] = (
            profiles_path,
            _read_file(profiles_path, step="input", max_bytes=MAX_SMALL_BYTES, trusted=True),
        )
    if ca_path is not None:
        ca_bytes = _read_file(ca_path, step="input", max_bytes=MAX_SMALL_BYTES, trusted=True)
        _validate_ca(ca_bytes, step="input", code=EXIT_INVALID)
        inputs["node-ca.pem"] = (ca_path, ca_bytes)
    if _doctor_report(cli, config_path, profiles_path=profiles_path)["_failed"]:
        raise _fail("config", "invalid", EXIT_INVALID)
    return payload, config_bytes, inputs, profiles_path


def _validate_known_hosts(raw: bytes, *, step: str, code: int) -> None:
    try:
        text = raw.decode("utf-8")
    except UnicodeDecodeError:
        raise _bad(step, code) from None
    lines = 0
    for raw_line in text.splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#"):
            continue
        fields = line.split()
        if (
            "PRIVATE KEY" in line
            or len(fields) < 3
            or fields[0].startswith("@")
            or not _KEY_TYPE.fullmatch(fields[1])
        ):
            raise _bad(step, code)
        try:
            decoded = base64.b64decode(fields[2].encode("ascii"), validate=True)
        except (ValueError, UnicodeEncodeError):
            raise _bad(step, code) from None
        if not decoded:
            raise _bad(step, code)
        lines += 1
    if not lines:
        raise _bad(step, code)


def _validate_ca(raw: bytes, *, step: str, code: int) -> None:
    try:
        text = raw.decode("ascii")
    except UnicodeDecodeError:
        raise _bad(step, code) from None
    if "PRIVATE KEY" in text or "-----BEGIN CERTIFICATE-----" not in text:
        raise _bad(step, code)
    try:
        ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT).load_verify_locations(cadata=text)
    except (ssl.SSLError, ValueError):
        raise _bad(step, code) from None


def _validate_recipient(age_bin: str, recipient: str, step: str) -> None:
    if not _RECIPIENT.fullmatch(recipient):
        raise _fail(step, "invalid", EXIT_INVALID)
    rc, _ = _run_command(
        [age_bin, "-r", recipient],
        timeout=30.0,
        step=step,
        max_stdout=4096,
    )
    if rc != 0:
        raise _fail(step, "invalid", EXIT_INVALID)


def _require_private_dir(path: Path, step: str) -> None:
    target = _lexical(path, step)
    try:
        status = os.lstat(target)
    except OSError:
        raise _fail(step, "invalid", EXIT_INVALID) from None
    if (
        not stat.S_ISDIR(status.st_mode)
        or stat.S_ISLNK(status.st_mode)
        or status.st_uid != os.geteuid()
        or stat.S_IMODE(status.st_mode) != 0o700
    ):
        raise _fail(step, "invalid", EXIT_INVALID)
    _parents(target, step)


def _next_sequence(published_dir: Path, role: str, stage_root: Path) -> int:
    with _at("capture"):
        current = published_dir / "current"
        try:
            os.lstat(current)
            current_exists = True
        except FileNotFoundError:
            current_exists = False
        if not current_exists:
            try:
                os.lstat(stage_root / CAPTURE_INITIALIZED)
            except FileNotFoundError:
                return 1
            raise _fail("capture", "integrity", EXIT_INTEGRITY)
        raw = _read_file(
            current,
            step="capture",
            max_bytes=MAX_DESCRIPTOR_BYTES,
            missing_code=EXIT_INTEGRITY,
            missing_result="integrity",
            nlink_one=True,
        )
        descriptor = parse_descriptor(raw, role=role, step="capture")
        if descriptor.sequence + 1 >= SEQUENCE_LIMIT:
            raise _fail("capture", "integrity", EXIT_INTEGRITY)
        return descriptor.sequence + 1


def _finish_marker(stage_root: Path) -> None:
    marker = stage_root / CAPTURE_INITIALIZED

    def verify_existing() -> None:
        raw = _read_file(
            marker,
            step="capture",
            max_bytes=len(CAPTURE_INITIALIZED_BYTES),
            missing_code=EXIT_INTEGRITY,
            missing_result="integrity",
            nlink_one=True,
        )
        if raw != CAPTURE_INITIALIZED_BYTES:
            raise _fail("capture", "uncertain", EXIT_UNCERTAIN)

    try:
        os.lstat(marker)
        existing = True
    except FileNotFoundError:
        existing = False
    if existing:
        verify_existing()
        return
    temp = None
    try:
        temp = _write_temp(stage_root, CAPTURE_INITIALIZED_BYTES, 0o600)
        try:
            _rename_no_replace(temp, marker)
        except FileExistsError:
            verify_existing()
        _sync_dir(stage_root)
    except OSError:
        raise _fail("capture", "uncertain", EXIT_UNCERTAIN) from None
    finally:
        if temp is not None:
            try:
                os.unlink(temp)
            except OSError:
                pass


def _preflight_database(database: Path, now: float) -> None:
    target = _lexical(database, "preflight")
    try:
        status = os.lstat(target)
    except OSError:
        raise _fail("preflight", "deferred", EXIT_DEFERRED) from None
    if not stat.S_ISREG(status.st_mode) or status.st_nlink != 1:
        raise _fail("preflight", "deferred", EXIT_DEFERRED)
    uri = "file:" + urllib.parse.quote(str(target), safe="/") + "?mode=ro"
    try:
        connection = sqlite3.connect(uri, uri=True, timeout=0.25, isolation_level=None)
    except sqlite3.Error:
        raise _fail("preflight", "deferred", EXIT_DEFERRED) from None
    queries = (
        (
            "SELECT EXISTS(SELECT 1 FROM tasks WHERE state = 'claimed' AND lease_until > ?)",
            (int(now),),
        ),
        # Nothing sends a closed notice again, so waiting would not settle an `uncertain` one.
        ("SELECT EXISTS(SELECT 1 FROM notifications WHERE state IN ('pending', 'sending'))", ()),
        ("SELECT EXISTS(SELECT 1 FROM deliveries WHERE state = 'sending')", ()),
    )
    try:
        connection.execute("PRAGMA query_only = ON")
        connection.execute("PRAGMA busy_timeout = 250")
        for statement, parameters in queries:
            row = connection.execute(statement, parameters).fetchone()
            if row is not None and row[0]:
                raise _fail("preflight", "deferred", EXIT_DEFERRED)
    except sqlite3.Error:
        raise _fail("preflight", "deferred", EXIT_DEFERRED) from None
    finally:
        try:
            connection.close()
        except sqlite3.Error:
            pass


def _preflight_image_size(database: Path) -> int:
    try:
        status = os.lstat(database)
    except OSError:
        raise _fail("preflight", "deferred", EXIT_DEFERRED) from None
    if not stat.S_ISREG(status.st_mode) or status.st_nlink != 1:
        raise _fail("preflight", "deferred", EXIT_DEFERRED)
    image = status.st_size
    try:
        wal = os.lstat(Path(f"{database}-wal"))
    except FileNotFoundError:
        pass
    except OSError:
        raise _fail("preflight", "deferred", EXIT_DEFERRED) from None
    else:
        if not stat.S_ISREG(wal.st_mode) or wal.st_nlink != 1:
            raise _fail("preflight", "deferred", EXIT_DEFERRED)
        image += wal.st_size
    return max(image, 1)


def _check_preflight_space(path: Path, needed: int) -> None:
    stats = os.statvfs(path)
    if stats.f_bavail * stats.f_frsize < needed + _reserve(stats):
        raise _fail("preflight", "io", EXIT_IO)


def _require_enabled_marker(path: Path) -> None:
    target = _lexical(path, "preflight")
    try:
        status = os.lstat(target)
    except FileNotFoundError:
        raise _fail("preflight", "deferred", EXIT_DEFERRED) from None
    if (
        not stat.S_ISREG(status.st_mode)
        or stat.S_ISLNK(status.st_mode)
        or status.st_nlink != 1
        or status.st_uid not in (0, os.geteuid())
        or stat.S_IMODE(status.st_mode) & 0o022
    ):
        raise _fail("preflight", "invalid", EXIT_INVALID)
    _parents(target, "preflight")


def _capture_hub_preflight(
    *,
    policy_path: Path,
    cli: str,
    age_bin: str,
    export_root: Path,
    stage_root: Path,
    runtime_dir: Path,
    window_enabled: Path,
    now: float | None = None,
) -> None:
    with _at("preflight"):
        policy = _load_role_policy("hub", policy_path)
        _require_enabled_marker(window_enabled)
        payload, _, shared_path, _ = _validate_hub_inputs(policy, cli)
        _check_backup_aliases(
            _hub_backup_paths(policy, payload, shared_path),
            [stage_root, export_root / "published", runtime_dir],
        )
        _validate_recipient(age_bin, policy["hub_recipient"], "preflight")
        _validate_recipient(age_bin, policy["dispatcher_recipient"], "preflight")
        if not isinstance(payload.get("database"), str):
            raise _fail("config", "invalid", EXIT_INVALID)
        database = _resolve_path(payload["database"], policy["config_file"], "config")
        _preflight_database(database, time.time() if now is None else now)
        image = _preflight_image_size(database)
        _check_preflight_space(runtime_dir, 2 * image)
        _check_preflight_space(export_root / "published", image)


def _member_total(members: list[tuple[str, bytes | Path]]) -> int:
    total = 0
    for _, source in members:
        if isinstance(source, bytes):
            total += len(source)
        else:
            status = os.lstat(source)
            if not stat.S_ISREG(status.st_mode) or status.st_nlink != 1:
                raise _fail("capture", "integrity", EXIT_INTEGRITY)
            total += status.st_size
    return total


def _add_tar(archive: tarfile.TarFile, name: str, source: bytes | Path, max_bytes: int) -> None:
    info = tarfile.TarInfo(name)
    info.mtime = info.uid = info.gid = 0
    info.mode = 0o600
    info.uname = info.gname = ""
    info.type = tarfile.REGTYPE
    if isinstance(source, bytes):
        info.size = len(source)
        archive.addfile(info, io.BytesIO(source))
        return
    fd = _open_checked(
        source,
        step="capture",
        max_bytes=max_bytes,
        missing_code=EXIT_IO,
        missing_result="io",
        nlink_one=True,
    )
    try:
        info.size = os.fstat(fd).st_size
        with os.fdopen(fd, "rb", closefd=False) as handle:
            archive.addfile(info, handle)
    finally:
        os.close(fd)


def _encrypt_members(
    staging_dir: Path,
    age_bin: str,
    recipient: str,
    members: list[tuple[str, bytes | Path]],
    *,
    max_bytes: int,
    timeout: float,
) -> Path:
    if _member_total(members) > max_bytes:
        raise _fail("capture", "integrity", EXIT_INTEGRITY)
    fd, name = tempfile.mkstemp(prefix=".cipher-", dir=staging_dir)
    path = Path(name)
    try:
        os.fchmod(fd, 0o600)
        try:
            process = subprocess.Popen(
                [age_bin, "-r", recipient],
                stdin=subprocess.PIPE,
                stdout=fd,
                stderr=subprocess.DEVNULL,
                env=_env(),
                start_new_session=True,
                close_fds=True,
            )
        except (FileNotFoundError, PermissionError):
            raise _fail("capture", "invalid", EXIT_INVALID) from None
        finally:
            os.close(fd)
            fd = -1
        try:
            with tarfile.open(
                fileobj=process.stdin, mode="w|", format=tarfile.USTAR_FORMAT
            ) as archive:
                for member_name, source in members:
                    _add_tar(archive, member_name, source, max_bytes)
            try:
                process.stdin.close()
            except OSError:
                pass
            try:
                returncode = process.wait(timeout=timeout)
            except subprocess.TimeoutExpired:
                _kill_group(process)
                raise _fail("capture", "io", EXIT_IO) from None
        finally:
            if process.poll() is None:
                _kill_group(process)
        if returncode != 0:
            raise _fail("capture", "integrity", EXIT_INTEGRITY)
        check = os.open(path, os.O_RDONLY | _NOFOLLOW | _CLOEXEC)
        try:
            os.fsync(check)
        finally:
            os.close(check)
        return path
    except BaseException:
        if fd >= 0:
            try:
                os.close(fd)
            except OSError:
                pass
        try:
            os.unlink(path)
        except OSError:
            pass
        raise


def _publish_capture(
    ciphertext: Path,
    *,
    export_root: Path,
    role: str,
    sequence: int,
    stage_root: Path,
    max_bytes: int,
) -> None:
    published_dir = export_root / "published"
    objects_dir = published_dir / "objects"
    group = (
        os.lstat(objects_dir).st_gid
        if os.path.lexists(objects_dir)
        else os.lstat(stage_root).st_gid
    )
    publish_ciphertext(ciphertext, published_dir, role, sequence, group=group, max_bytes=max_bytes)
    _finish_marker(stage_root)


def _settled_unknown(entry: object) -> bool:
    """Tell whether a reported delivery is closed at both levels, with an unknown outcome."""
    if not isinstance(entry, dict) or not isinstance(entry.get("attempt_states"), list):
        return False
    states = [entry.get("state"), *entry["attempt_states"]]
    return "uncertain" in states and all(state in CLOSED_DELIVERY_STATES for state in states)


def _capture_hub(
    *,
    policy_path: Path,
    cli: str,
    age_bin: str,
    export_root: Path,
    stage_root: Path,
    runtime_dir: Path,
) -> None:
    with _at("capture"):
        policy = _load_role_policy("hub", policy_path)
        payload, config_bytes, shared_path, shared_bytes = _validate_hub_inputs(policy, cli)
        _validate_recipient(age_bin, policy["hub_recipient"], "capture")
        _validate_recipient(age_bin, policy["dispatcher_recipient"], "capture")
        _require_private_dir(stage_root, "capture")
        _require_private_dir(runtime_dir, "capture")
        _check_backup_aliases(
            _hub_backup_paths(policy, payload, shared_path),
            [stage_root, export_root / "published", runtime_dir],
        )
        lock = _lock_file(stage_root / "capture.lock")
        work = ciphertext = None
        try:
            sequence = _next_sequence(export_root / "published", "hub", stage_root)
            staging_dir = _prepare_capture_staging(export_root, stage_root)
            work = Path(tempfile.mkdtemp(prefix="hub-", dir=runtime_dir))
            os.chmod(work, 0o700)
            snapshot, config_copy, unused_stage = (
                work / "snapshot",
                work / "hub-config.json",
                work / "unused-stage",
            )
            report = _cli_json(
                cli,
                [
                    "--config",
                    str(policy["config_file"]),
                    "hub",
                    "backup",
                    "--out",
                    str(snapshot),
                    "--config-out",
                    str(config_copy),
                    "--stopped",
                ],
            )
            if (
                not isinstance(report, dict)
                or report.get("status") != "backed_up"
                or report.get("hub_id") != policy["expected_hub_id"]
                or report.get("origin") != policy["expected_origin"]
                or report.get("key_outside_backup") is not True
            ):
                raise _fail("capture", "invalid", EXIT_INVALID)
            deliveries = report.get("uncertain_deliveries")
            if (
                report.get("active_claims") != []
                or not isinstance(deliveries, list)
                or not all(map(_settled_unknown, deliveries))
                or report.get("pending_notifications") != 0
            ):
                raise _fail("capture", "deferred", EXIT_DEFERRED)
            if sorted(entry.name for entry in snapshot.iterdir()) != [
                "hub.sqlite3",
                "manifest.json",
            ]:
                raise _fail("capture", "integrity", EXIT_INTEGRITY)
            saved_config = _read_file(
                config_copy,
                step="capture",
                max_bytes=MAX_CONFIG_BYTES,
                trusted=True,
                private=True,
            )
            check = _cli_json(
                cli,
                [
                    "--config",
                    str(policy["config_file"]),
                    "hub",
                    "restore",
                    "--from",
                    str(snapshot),
                    "--stage",
                    str(unused_stage),
                    "--expected-hub-id",
                    policy["expected_hub_id"],
                    "--expected-origin",
                    policy["expected_origin"],
                    "--check-only",
                ],
            )
            if (
                not isinstance(check, dict)
                or check.get("status") != "checked"
                or check.get("check_only") is not True
                or check.get("hub_id") != policy["expected_hub_id"]
                or check.get("origin") != policy["expected_origin"]
                or os.path.lexists(unused_stage)
            ):
                raise _fail("capture", "integrity", EXIT_INTEGRITY)
            manifest_raw = _read_file(
                snapshot / "manifest.json",
                step="capture",
                max_bytes=MAX_SMALL_BYTES,
                trusted=True,
                private=True,
            )
            manifest = _unique_json(manifest_raw, step="capture")
            if not isinstance(manifest, dict) or manifest.get("config_sha256") != _sha256(
                saved_config
            ):
                raise _fail("capture", "integrity", EXIT_INTEGRITY)
            if (
                _read_file(
                    policy["config_file"],
                    step="capture",
                    max_bytes=MAX_CONFIG_BYTES,
                    trusted=True,
                    private=True,
                )
                != config_bytes
            ):
                raise _fail("capture", "integrity", EXIT_INTEGRITY)
            if (
                shared_path is not None
                and _read_file(
                    shared_path,
                    step="capture",
                    max_bytes=MAX_SMALL_BYTES,
                    trusted=True,
                )
                != shared_bytes
            ):
                raise _fail("capture", "integrity", EXIT_INTEGRITY)
            members: list[tuple[str, bytes | Path]] = [
                ("snapshot/hub.sqlite3", snapshot / "hub.sqlite3"),
                ("snapshot/manifest.json", manifest_raw),
                ("hub-config.json", saved_config),
            ]
            if shared_bytes is not None:
                members.append(("shared-profiles.json", shared_bytes))
            ciphertext = _encrypt_members(
                staging_dir,
                age_bin,
                policy["hub_recipient"],
                members,
                max_bytes=policy["max_bytes"],
                timeout=AGE_TIMEOUT,
            )
            _publish_capture(
                ciphertext,
                export_root=export_root,
                role="hub",
                sequence=sequence,
                stage_root=stage_root,
                max_bytes=policy["max_bytes"],
            )
        finally:
            os.close(lock)
            if ciphertext is not None:
                try:
                    ciphertext.unlink()
                except OSError:
                    pass
            if work is not None:
                shutil.rmtree(work, ignore_errors=True)


def _capture_dispatcher(
    *,
    policy_path: Path,
    cli: str,
    age_bin: str,
    export_root: Path,
    stage_root: Path,
    runtime_dir: Path,
) -> None:
    with _at("capture"):
        policy = _load_role_policy("dispatcher", policy_path)
        payload, config_bytes, inputs, profiles_path = _validate_dispatcher_inputs(policy, cli)
        _validate_recipient(age_bin, policy["hub_recipient"], "capture")
        _validate_recipient(age_bin, policy["dispatcher_recipient"], "capture")
        _require_private_dir(stage_root, "capture")
        _require_private_dir(runtime_dir, "capture")
        ca_input = inputs["node-ca.pem"][0] if "node-ca.pem" in inputs else None
        _check_backup_aliases(
            _dispatcher_backup_paths(policy, payload, inputs),
            [stage_root, export_root / "published", runtime_dir],
        )
        lock = _lock_file(stage_root / "capture.lock")
        ciphertext = None
        try:
            sequence = _next_sequence(export_root / "published", "dispatcher", stage_root)
            staging_dir = _prepare_capture_staging(export_root, stage_root)
            if (
                _read_file(
                    policy["config_file"],
                    step="capture",
                    max_bytes=MAX_CONFIG_BYTES,
                    trusted=True,
                    private=True,
                )
                != config_bytes
            ):
                raise _fail("capture", "integrity", EXIT_INTEGRITY)
            for path, expected in inputs.values():
                if (
                    _read_file(path, step="capture", max_bytes=MAX_SMALL_BYTES, trusted=True)
                    != expected
                ):
                    raise _fail("capture", "integrity", EXIT_INTEGRITY)
            _dispatcher_input_checks(
                policy["config_file"], payload, policy["known_hosts_file"], profiles_path, ca_input,
            )
            members: list[tuple[str, bytes | Path]] = [
                ("node-config.json", config_bytes),
                ("ssh-known-hosts", inputs["ssh-known-hosts"][1]),
            ]
            for name in ("profiles.json", "node-ca.pem"):
                if name in inputs:
                    members.append((name, inputs[name][1]))
            ciphertext = _encrypt_members(
                staging_dir,
                age_bin,
                policy["dispatcher_recipient"],
                members,
                max_bytes=policy["max_bytes"],
                timeout=AGE_TIMEOUT,
            )
            _publish_capture(
                ciphertext,
                export_root=export_root,
                role="dispatcher",
                sequence=sequence,
                stage_root=stage_root,
                max_bytes=policy["max_bytes"],
            )
        finally:
            os.close(lock)
            if ciphertext is not None:
                try:
                    ciphertext.unlink()
                except OSError:
                    pass


def run_capture(
    instance: str,
    *,
    policy_path: Path | None = None,
    cli: str = CLI_BIN,
    age_bin: str = AGE_BIN,
    export_root: Path | None = None,
    stage_root: Path | None = None,
    runtime_dir: Path | None = None,
    window_enabled: Path = WINDOW_ENABLED,
    now: float | None = None,
) -> int:
    role = "dispatcher" if instance == "dispatcher" else "hub"
    if instance not in ("hub-preflight", "hub", "dispatcher"):
        sys.stdout.write(_record(role, "args", "invalid"))
        return EXIT_INVALID
    policy_path = policy_path or (DISPATCHER_POLICY if role == "dispatcher" else HUB_POLICY)
    export_root = export_root or (EXPORT_ROOT / role)
    stage_root = stage_root or (STAGE_ROOT / role)
    runtime_dir = runtime_dir or (CAPTURE_RUNTIME_ROOT / f"bb-capture-{instance}")
    try:
        with _at("preflight" if instance == "hub-preflight" else "capture"):
            if instance == "hub-preflight":
                _capture_hub_preflight(
                    policy_path=policy_path,
                    cli=cli,
                    age_bin=age_bin,
                    export_root=export_root,
                    stage_root=stage_root,
                    runtime_dir=runtime_dir,
                    window_enabled=window_enabled,
                    now=now,
                )
            elif instance == "hub":
                _capture_hub(
                    policy_path=policy_path,
                    cli=cli,
                    age_bin=age_bin,
                    export_root=export_root,
                    stage_root=stage_root,
                    runtime_dir=runtime_dir,
                )
            else:
                _capture_dispatcher(
                    policy_path=policy_path,
                    cli=cli,
                    age_bin=age_bin,
                    export_root=export_root,
                    stage_root=stage_root,
                    runtime_dir=runtime_dir,
                )
    except ArchiveFailure as error:
        sys.stdout.write(_record(role, error.step, error.result))
        return error.code
    except Exception:
        sys.stdout.write(_record(role, "internal", "uncertain"))
        return EXIT_UNCERTAIN
    sys.stdout.write(_record(role, "preflight" if instance == "hub-preflight" else "capture", "ok"))
    return EXIT_OK


def _sha256(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def _rename_no_replace(source: Path, destination: Path) -> None:
    libc = ctypes.CDLL(None, use_errno=True)
    function = getattr(libc, "renameat2", None)
    if function is None:
        raise OSError(errno.ENOSYS, "renameat2 is unavailable")
    function.argtypes = [
        ctypes.c_int,
        ctypes.c_char_p,
        ctypes.c_int,
        ctypes.c_char_p,
        ctypes.c_uint,
    ]
    function.restype = ctypes.c_int
    if function(-100, os.fsencode(source), -100, os.fsencode(destination), 1) == 0:
        return
    error = ctypes.get_errno()
    if error in (errno.EEXIST, errno.ENOTEMPTY):
        raise FileExistsError(error, os.strerror(error), str(destination))
    raise OSError(error, os.strerror(error), str(destination))


def _decrypt_age_to_file(
    age_bin: str,
    identity: Path,
    archive: Path,
    destination: Path,
    *,
    max_bytes: int,
    timeout: float,
) -> None:
    fd = os.open(destination, os.O_WRONLY | os.O_CREAT | os.O_EXCL | _NOFOLLOW | _CLOEXEC, 0o600)
    os.fchmod(fd, 0o600)
    limit = max_bytes + 1

    def configure() -> None:
        os.umask(0o077)
        resource.setrlimit(resource.RLIMIT_FSIZE, (limit, limit))

    try:
        try:
            process = subprocess.Popen(
                [age_bin, "--decrypt", "-i", str(identity), str(archive)],
                stdin=subprocess.DEVNULL,
                stdout=fd,
                stderr=subprocess.DEVNULL,
                env=_env(),
                start_new_session=True,
                close_fds=True,
                preexec_fn=configure,
            )
        except (FileNotFoundError, PermissionError):
            raise _fail("unpack", "invalid", EXIT_INVALID) from None
    finally:
        os.close(fd)
    try:
        try:
            returncode = process.wait(timeout=timeout)
        except subprocess.TimeoutExpired:
            _kill_group(process)
            raise _fail("unpack", "io", EXIT_IO) from None
    finally:
        if process.poll() is None:
            _kill_group(process)
    if returncode != 0:
        raise _fail("unpack", "integrity", EXIT_INTEGRITY)


def _extract_tar(
    archive_path: Path,
    stage_dir: Path,
    allowed_limits: dict[str, int],
    *,
    step: str,
) -> set[str]:
    seen: set[str] = set()
    total = 0
    end = 0
    try:
        with tarfile.open(archive_path, mode="r:") as archive:
            for member in archive:
                if (
                    member.type != tarfile.REGTYPE
                    or member.name not in allowed_limits
                    or member.name in seen
                    or member.offset_data - member.offset != 512
                    or member.size < 0
                    or member.size > allowed_limits[member.name]
                ):
                    raise _fail(step, "integrity", EXIT_INTEGRITY)
                total += member.size
                if total > UNPACK_MAX_TOTAL_BYTES:
                    raise _fail(step, "integrity", EXIT_INTEGRITY)
                parts = Path(member.name).parts
                if any(part in ("", ".", "..") for part in parts):
                    raise _fail(step, "integrity", EXIT_INTEGRITY)
                parent = stage_dir.joinpath(*parts[:-1])
                if parent != stage_dir:
                    try:
                        os.mkdir(parent, 0o700)
                        os.chmod(parent, 0o700)
                    except FileExistsError:
                        info = os.lstat(parent)
                        if not stat.S_ISDIR(info.st_mode) or stat.S_ISLNK(info.st_mode):
                            raise _fail(step, "integrity", EXIT_INTEGRITY)
                source = archive.extractfile(member)
                if source is None:
                    raise _fail(step, "integrity", EXIT_INTEGRITY)
                destination = stage_dir / member.name
                output = os.open(
                    destination,
                    os.O_WRONLY | os.O_CREAT | os.O_EXCL | _NOFOLLOW | _CLOEXEC,
                    0o600,
                )
                try:
                    os.fchmod(output, 0o600)
                    remaining = member.size
                    while remaining:
                        chunk = source.read(min(CHUNK_SIZE, remaining))
                        if not chunk:
                            raise _fail(step, "integrity", EXIT_INTEGRITY)
                        _write_all(output, chunk)
                        remaining -= len(chunk)
                    os.fsync(output)
                finally:
                    os.close(output)
                seen.add(member.name)
                end = max(end, member.offset_data + ((member.size + 511) // 512) * 512)
    except (tarfile.TarError, EOFError):
        raise _fail(step, "integrity", EXIT_INTEGRITY) from None
    with archive_path.open("rb") as source:
        if os.fstat(source.fileno()).st_size < end:
            raise _fail(step, "integrity", EXIT_INTEGRITY)
        source.seek(end)
        while True:
            chunk = source.read(CHUNK_SIZE)
            if not chunk:
                break
            if any(chunk):
                raise _fail(step, "integrity", EXIT_INTEGRITY)
    return seen


def _staged(path: Path, max_bytes: int) -> bytes:
    return _read_file(
        path,
        step="unpack",
        max_bytes=max_bytes,
        missing_code=EXIT_INTEGRITY,
        missing_result="integrity",
        nlink_one=True,
    )


def _validate_unpacked_hub(stage_dir: Path) -> None:
    config_raw = _staged(stage_dir / "hub-config.json", MAX_CONFIG_BYTES)
    config = _unique_json(config_raw, step="unpack", code=EXIT_INTEGRITY, result="integrity")
    hub = config.get("hub") if isinstance(config, dict) and config.get("mode") == "hub" else None
    if not isinstance(hub, dict) or not isinstance(hub.get("key_file"), str) or not hub["key_file"]:
        raise _fail("unpack", "integrity", EXIT_INTEGRITY)
    manifest_raw = _staged(stage_dir / "snapshot" / "manifest.json", MAX_SMALL_BYTES)
    manifest = _unique_json(manifest_raw, step="unpack", code=EXIT_INTEGRITY, result="integrity")
    if (
        not isinstance(manifest, dict)
        or manifest.get("config_sha256") != _sha256(config_raw)
        or not isinstance(hub.get("origin"), str)
        or manifest.get("origin") != hub["origin"]
        or not isinstance(manifest.get("hub_id"), str)
        or not manifest["hub_id"]
        or not isinstance(manifest.get("image_sha256"), str)
        or type(manifest.get("image_bytes")) is not int
        or manifest["image_bytes"] <= 0
        or not isinstance(manifest.get("config_binding_sha256"), str)
    ):
        raise _fail("unpack", "integrity", EXIT_INTEGRITY)
    size, digest = _hash_file(
        stage_dir / "snapshot" / "hub.sqlite3",
        step="unpack",
        max_bytes=DEFAULT_MAX_BYTES,
        missing_code=EXIT_INTEGRITY,
        missing_result="integrity",
        nlink_one=True,
    )
    if size != manifest["image_bytes"] or digest != manifest["image_sha256"]:
        raise _fail("unpack", "integrity", EXIT_INTEGRITY)
    shared = stage_dir / "shared-profiles.json"
    configured = hub.get("shared_profiles_file")
    if configured is not None:
        if not isinstance(configured, str) or not configured or not shared.is_file():
            raise _fail("unpack", "integrity", EXIT_INTEGRITY)
    elif shared.exists():
        raise _fail("unpack", "integrity", EXIT_INTEGRITY)


def _validate_unpacked_dispatcher(stage_dir: Path) -> None:
    config_raw = _staged(stage_dir / "node-config.json", MAX_CONFIG_BYTES)
    config = _unique_json(config_raw, step="unpack", code=EXIT_INTEGRITY, result="integrity")
    remote = (
        config.get("remote")
        if isinstance(config, dict) and config.get("mode") == "remote"
        else None
    )
    if (
        not isinstance(remote, dict)
        or not isinstance(remote.get("credential_file"), str)
        or not remote["credential_file"]
    ):
        raise _fail("unpack", "integrity", EXIT_INTEGRITY)
    _validate_known_hosts(
        _staged(stage_dir / "ssh-known-hosts", MAX_SMALL_BYTES),
        step="unpack",
        code=EXIT_INTEGRITY,
    )
    ca_path = stage_dir / "node-ca.pem"
    if remote.get("ca_file") is not None:
        if not isinstance(remote["ca_file"], str) or not remote["ca_file"] or not ca_path.is_file():
            raise _fail("unpack", "integrity", EXIT_INTEGRITY)
        _validate_ca(_staged(ca_path, MAX_SMALL_BYTES), step="unpack", code=EXIT_INTEGRITY)
    elif ca_path.exists():
        raise _fail("unpack", "integrity", EXIT_INTEGRITY)


def _prepare_unpack_paths(out: Path, archive: Path, identity: Path) -> Path:
    out_path = _lexical(out, "unpack")
    archive_path, identity_path = _lexical(archive, "unpack"), _lexical(identity, "unpack")
    for path in (archive_path, identity_path):
        if out_path == path or out_path in path.parents or path in out_path.parents:
            raise _fail("unpack", "invalid", EXIT_INVALID)
    if os.path.lexists(out_path):
        raise _fail("unpack", "invalid", EXIT_INVALID)
    parent = out_path.parent
    if not os.path.lexists(parent):
        os.makedirs(parent, mode=0o700, exist_ok=True)
        os.chmod(parent, 0o700)
    _parents(out_path, "unpack")
    try:
        status = os.lstat(parent)
    except OSError:
        raise _fail("unpack", "invalid", EXIT_INVALID) from None
    if (
        not stat.S_ISDIR(status.st_mode)
        or stat.S_ISLNK(status.st_mode)
        or status.st_uid != os.geteuid()
        or stat.S_IMODE(status.st_mode) & 0o077
    ):
        raise _fail("unpack", "invalid", EXIT_INVALID)
    return out_path


def _unpack_archive(
    role: str,
    archive_path: Path,
    identity_path: Path,
    out_path: Path,
    *,
    age_bin: str = AGE_BIN,
    timeout: float = AGE_TIMEOUT,
) -> None:
    with _at("unpack"):
        if role not in ROLES:
            raise _fail("args", "invalid", EXIT_INVALID)
        out_path = _prepare_unpack_paths(out_path, archive_path, identity_path)
        archive = _lexical(archive_path, "unpack")
        _parents(archive, "unpack")
        try:
            status = os.lstat(archive)
        except OSError:
            raise _fail("unpack", "invalid", EXIT_INVALID) from None
        if (
            not stat.S_ISREG(status.st_mode)
            or stat.S_ISLNK(status.st_mode)
            or status.st_nlink != 1
            or status.st_uid not in (0, os.geteuid())
            or stat.S_IMODE(status.st_mode) & 0o022
            or status.st_size <= 0
            or status.st_size > UNPACK_MAX_TOTAL_BYTES + MAX_SMALL_BYTES
        ):
            raise _fail("unpack", "invalid", EXIT_INVALID)
        identity = _lexical(identity_path, "unpack")
        identity_raw = _read_file(
            identity,
            step="unpack",
            max_bytes=MAX_IDENTITY_BYTES,
            trusted=True,
            private=True,
        )
        try:
            identity_text = identity_raw.decode("ascii")
        except UnicodeDecodeError:
            raise _fail("unpack", "integrity", EXIT_INTEGRITY) from None
        lines = [
            line.strip()
            for line in identity_text.splitlines()
            if line.strip() and not line.strip().startswith("#")
        ]
        if len(lines) != 1 or not lines[0].startswith("AGE-SECRET-KEY-1"):
            raise _fail("unpack", "integrity", EXIT_INTEGRITY)
        work = None
        try:
            work = Path(tempfile.mkdtemp(prefix=f".{out_path.name}.tmp-", dir=out_path.parent))
            os.chmod(work, 0o700)
            tar_path, recovered = work / "archive.tar", work / "recovered"
            os.mkdir(recovered, 0o700)
            _decrypt_age_to_file(
                age_bin,
                identity,
                archive,
                tar_path,
                max_bytes=UNPACK_MAX_TOTAL_BYTES + MAX_SMALL_BYTES,
                timeout=timeout,
            )
            if role == "hub":
                limits = {
                    "snapshot/hub.sqlite3": DEFAULT_MAX_BYTES,
                    "snapshot/manifest.json": MAX_SMALL_BYTES,
                    "hub-config.json": MAX_CONFIG_BYTES,
                    "shared-profiles.json": MAX_SMALL_BYTES,
                }
                required = {"snapshot/hub.sqlite3", "snapshot/manifest.json", "hub-config.json"}
            else:
                limits = {
                    "node-config.json": MAX_CONFIG_BYTES,
                    "ssh-known-hosts": MAX_SMALL_BYTES,
                    "profiles.json": MAX_SMALL_BYTES,
                    "node-ca.pem": MAX_SMALL_BYTES,
                }
                required = {"node-config.json", "ssh-known-hosts"}
            seen = _extract_tar(tar_path, recovered, limits, step="unpack")
            if not required <= seen:
                raise _fail("unpack", "integrity", EXIT_INTEGRITY)
            if role == "hub":
                _validate_unpacked_hub(recovered)
            else:
                _validate_unpacked_dispatcher(recovered)
            for directory in (recovered, recovered / "snapshot"):
                if directory.is_dir():
                    _sync_dir(directory)
            try:
                _rename_no_replace(recovered, out_path)
            except FileExistsError:
                raise _fail("unpack", "invalid", EXIT_INVALID) from None
            try:
                _sync_dir(out_path.parent)
            except OSError:
                raise _fail("unpack", "uncertain", EXIT_UNCERTAIN) from None
        finally:
            if work is not None:
                shutil.rmtree(work, ignore_errors=True)


def run_unpack(
    arguments: list[str],
    *,
    age_bin: str = AGE_BIN,
    timeout: float = AGE_TIMEOUT,
) -> int:
    role = arguments[1] if len(arguments) > 1 and arguments[1] in ROLES else "hub"
    if (
        len(arguments) != 8
        or arguments[0] != "unpack"
        or arguments[1] not in ROLES
        or arguments[2] != "--archive"
        or arguments[4] != "--identity"
        or arguments[6] != "--out"
    ):
        sys.stdout.write(_record(role, "args", "invalid"))
        return EXIT_INVALID
    try:
        _unpack_archive(
            arguments[1],
            Path(arguments[3]),
            Path(arguments[5]),
            Path(arguments[7]),
            age_bin=age_bin,
            timeout=timeout,
        )
    except ArchiveFailure as error:
        sys.stdout.write(_record(role, error.step, error.result))
        return error.code
    except Exception:
        sys.stdout.write(_record(role, "internal", "uncertain"))
        return EXIT_UNCERTAIN
    sys.stdout.write(_record(role, "unpack", "ok"))
    return EXIT_OK


def run_pull(
    role: str,
    *,
    state_root: Path = MIRROR_STATE_ROOT,
    policy_path: Path = MIRROR_POLICY,
    ssh_config: Path = MIRROR_SSH_CONFIG,
    sftp_bin: str = SFTP_BIN,
    timeout: float = TRANSFER_TIMEOUT,
    remote_published: str = REMOTE_PUBLISHED,
) -> int:
    shown = role if role in ROLES else "hub"
    if role not in ROLES:
        sys.stdout.write(_record(shown, "args", "invalid"))
        return EXIT_INVALID
    try:
        with _at("pull"):
            result = _pull_source(
                role,
                state_root=Path(state_root),
                policy_path=Path(policy_path),
                ssh_config=Path(ssh_config),
                sftp_bin=sftp_bin,
                timeout=timeout,
                remote_published=remote_published,
            )
    except ArchiveFailure as error:
        sys.stdout.write(_record(shown, error.step, error.result))
        return error.code
    except Exception:
        sys.stdout.write(_record(shown, "internal", "uncertain"))
        return EXIT_UNCERTAIN
    sys.stdout.write(_record(shown, "pull", result))
    return EXIT_OK


def main(argv: list[str] | None = None) -> int:
    os.umask(0o077)
    arguments = list(sys.argv[1:] if argv is None else argv)
    if len(arguments) == 2 and arguments[0] == "capture":
        return run_capture(arguments[1])
    if len(arguments) >= 1 and arguments[0] == "unpack":
        return run_unpack(arguments)
    if len(arguments) == 2 and arguments[0] == "pull" and arguments[1] in ROLES:
        return run_pull(arguments[1])
    shown = arguments[1] if len(arguments) == 2 and arguments[1] in ROLES else "hub"
    sys.stdout.write(_record(shown, "args", "invalid"))
    return EXIT_INVALID


if __name__ == "__main__":
    sys.exit(main())
