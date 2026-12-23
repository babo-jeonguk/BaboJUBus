#!/usr/bin/env python3
"""Durable ciphertext publication and read-only mirror pull."""

from __future__ import annotations

from dataclasses import dataclass
import base64
import ctypes
import errno
import fcntl
import hashlib
import io
import json
import os
from pathlib import Path
import re
import resource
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

CONFIG_DIR = Path("/etc/bb")
MIRROR_CONFIG_DIR = CONFIG_DIR / "mirror"
MIRROR_POLICY = CONFIG_DIR / "backup" / "mirror.json"
HUB_POLICY = CONFIG_DIR / "backup" / "hub.json"
DISPATCHER_POLICY = CONFIG_DIR / "backup" / "dispatcher.json"
WINDOW_ENABLED = CONFIG_DIR / "backup" / "window-enabled"
MIRROR_SSH_CONFIG = MIRROR_CONFIG_DIR / "ssh_config"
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
EMPTY_MARKER = "empty"
EMPTY_MARKER_BYTES = b"v1\n"
CAPTURE_INITIALIZED = "initialized"
CAPTURE_INITIALIZED_BYTES = b"v1\n"
CHUNK_SIZE = 1024 * 1024
SEQUENCE_LIMIT = 10**20
_RECIPIENT_PATTERN = re.compile(r"age1[qpzry9x8gf2tvdw0s3jn54khce6mua7l]{58}\Z")
_IDENTIFIER_PATTERN = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,79}\Z")
_KEY_TYPE_PATTERN = re.compile(r"(ssh-ed25519|ssh-rsa|ecdsa-sha2-nistp(256|384|521)|sk-ssh-ed25519@openssh.com)\Z")

EXIT_OK = 0
EXIT_INVALID = 2
EXIT_DEFERRED = 3
EXIT_IO = 4
EXIT_INTEGRITY = 5
EXIT_UNCERTAIN = 6

_NOFOLLOW = getattr(os, "O_NOFOLLOW", 0)
_CLOEXEC = getattr(os, "O_CLOEXEC", 0)
_DIRECTORY = getattr(os, "O_DIRECTORY", 0)

_DESCRIPTOR_PATTERN = re.compile(rb"\Av1 (hub|dispatcher) ([0-9]{20}) ([1-9][0-9]*) ([0-9a-f]{64})\n\Z")
_DIGEST_PATTERN = re.compile(r"[0-9a-f]{64}\Z")


class ArchiveFailure(Exception):
    """A fixed, sanitized operation outcome."""

    def __init__(self, step: str, result: str, code: int):
        super().__init__(f"{step}:{result}")
        self.step = step
        self.result = result
        self.code = code


@dataclass(frozen=True)
class Descriptor:
    role: str
    sequence: int
    size: int
    digest: str
    raw: bytes


def format_descriptor(role: str, sequence: int, size: int, digest: str) -> bytes:
    if role not in ROLES:
        raise ValueError("invalid role")
    if type(sequence) is not int or not 0 <= sequence < SEQUENCE_LIMIT:
        raise ValueError("invalid sequence")
    if type(size) is not int or size <= 0:
        raise ValueError("invalid size")
    if type(digest) is not str or not _DIGEST_PATTERN.fullmatch(digest):
        raise ValueError("invalid digest")
    return f"v1 {role} {sequence:020d} {size} {digest}\n".encode("ascii")


def parse_descriptor(raw: bytes, *, role: str | None = None, step: str = "head") -> Descriptor:
    if not isinstance(raw, (bytes, bytearray)) or len(raw) > MAX_DESCRIPTOR_BYTES:
        raise ArchiveFailure(step, "integrity", EXIT_INTEGRITY)
    raw = bytes(raw)
    match = _DESCRIPTOR_PATTERN.fullmatch(raw)
    if match is None:
        raise ArchiveFailure(step, "integrity", EXIT_INTEGRITY)
    parsed_role = match.group(1).decode("ascii")
    if role is not None and parsed_role != role:
        raise ArchiveFailure(step, "integrity", EXIT_INTEGRITY)
    sequence = int(match.group(2))
    size = int(match.group(3))
    digest = match.group(4).decode("ascii")
    if sequence >= SEQUENCE_LIMIT:
        raise ArchiveFailure(step, "integrity", EXIT_INTEGRITY)
    if format_descriptor(parsed_role, sequence, size, digest) != raw:
        raise ArchiveFailure(step, "integrity", EXIT_INTEGRITY)
    return Descriptor(parsed_role, sequence, size, digest, raw)


def _format_record(role: str, step: str, result: str) -> str:
    return f"role={role} step={step} result={result}\n"


def _fail(step: str, result: str, code: int) -> ArchiveFailure:
    return ArchiveFailure(step, result, code)


def _open_checked(
    path: Path, *, step: str, max_bytes: int | None, missing_code: int = EXIT_IO,
    missing_result: str = "io", nlink_one: bool = True,
    unsafe_code: int = EXIT_INTEGRITY, unsafe_result: str = "integrity",
    forbidden_mode: int = 0,
) -> int:
    flags = os.O_RDONLY | _NOFOLLOW | _CLOEXEC
    try:
        descriptor = os.open(path, flags)
    except FileNotFoundError:
        raise _fail(step, missing_result, missing_code) from None
    except OSError as error:
        if error.errno in (errno.ELOOP, errno.EISDIR, errno.ENOTDIR):
            raise _fail(step, unsafe_result, unsafe_code) from None
        raise _fail(step, "io", EXIT_IO) from None
    try:
        status = os.fstat(descriptor)
        if (
            not stat.S_ISREG(status.st_mode)
            or (nlink_one and status.st_nlink != 1)
            or (max_bytes is not None and status.st_size > max_bytes)
            or (forbidden_mode and stat.S_IMODE(status.st_mode) & forbidden_mode)
        ):
            raise _fail(step, unsafe_result, unsafe_code)
    except BaseException:
        os.close(descriptor)
        raise
    return descriptor


def _read_checked(
    path: Path, *, step: str, max_bytes: int, missing_code: int = EXIT_IO,
    missing_result: str = "io", nlink_one: bool = True,
    unsafe_code: int = EXIT_INTEGRITY, unsafe_result: str = "integrity",
    forbidden_mode: int = 0,
) -> bytes:
    descriptor = _open_checked(
        path, step=step, max_bytes=max_bytes, missing_code=missing_code,
        missing_result=missing_result, nlink_one=nlink_one,
        unsafe_code=unsafe_code, unsafe_result=unsafe_result,
        forbidden_mode=forbidden_mode,
    )
    try:
        parts: list[bytes] = []
        total = 0
        while True:
            limit = min(CHUNK_SIZE, max_bytes + 1 - total)
            if limit <= 0:
                raise _fail(step, unsafe_result, unsafe_code)
            try:
                chunk = os.read(descriptor, limit)
            except OSError:
                raise _fail(step, "io", EXIT_IO) from None
            if not chunk:
                break
            total += len(chunk)
            if total > max_bytes:
                raise _fail(step, unsafe_result, unsafe_code)
            parts.append(chunk)
        return b"".join(parts)
    finally:
        os.close(descriptor)


def _hash_checked(
    path: Path, *, step: str, max_bytes: int, missing_code: int = EXIT_IO,
    missing_result: str = "io", nlink_one: bool = False,
) -> tuple[int, str]:
    descriptor = _open_checked(
        path, step=step, max_bytes=max_bytes, missing_code=missing_code,
        missing_result=missing_result, nlink_one=nlink_one,
    )
    digest = hashlib.sha256()
    total = 0
    try:
        while True:
            try:
                chunk = os.read(descriptor, CHUNK_SIZE)
            except OSError:
                raise _fail(step, "io", EXIT_IO) from None
            if not chunk:
                break
            total += len(chunk)
            if total > max_bytes:
                raise _fail(step, "integrity", EXIT_INTEGRITY)
            digest.update(chunk)
    finally:
        os.close(descriptor)
    return total, digest.hexdigest()


def _write_all(descriptor: int, data: bytes) -> None:
    view = memoryview(data)
    offset = 0
    while offset < len(view):
        written = os.write(descriptor, view[offset:])
        if written <= 0:
            raise OSError(errno.EIO, "short write")
        offset += written


def _sync_dir(path: Path) -> None:
    descriptor = os.open(path, os.O_RDONLY | _DIRECTORY | _NOFOLLOW | _CLOEXEC)
    try:
        os.fsync(descriptor)
    finally:
        os.close(descriptor)


def _write_temp(directory: Path, data: bytes, mode: int, group: int | None = None) -> Path:
    descriptor, name = tempfile.mkstemp(prefix=".tmp-", dir=directory)
    try:
        os.fchmod(descriptor, mode)
        if group is not None and os.fstat(descriptor).st_gid != group:
            os.fchown(descriptor, -1, group)
        _write_all(descriptor, data)
        os.fsync(descriptor)
        status = os.fstat(descriptor)
        if not stat.S_ISREG(status.st_mode) or stat.S_IMODE(status.st_mode) != mode:
            raise OSError(errno.EPERM, "mode verification failed")
        if group is not None and status.st_gid != group:
            raise OSError(errno.EPERM, "group verification failed")
        os.close(descriptor)
        return Path(name)
    except BaseException:
        try:
            os.close(descriptor)
        except OSError:
            pass
        try:
            os.unlink(name)
        except OSError:
            pass
        raise


def _verify_object_file(
    path: Path, descriptor: Descriptor, *, step: str,
    required_mode: int | None = None, required_gid: int | None = None,
) -> None:
    size, digest = _hash_checked(
        path, step=step, max_bytes=descriptor.size, missing_code=EXIT_INTEGRITY,
        missing_result="integrity", nlink_one=False,
    )
    if size != descriptor.size or digest != descriptor.digest:
        raise _fail(step, "integrity", EXIT_INTEGRITY)
    if required_mode is not None or required_gid is not None:
        try:
            status = os.lstat(path)
        except OSError:
            raise _fail(step, "integrity", EXIT_INTEGRITY) from None
        if not stat.S_ISREG(status.st_mode):
            raise _fail(step, "integrity", EXIT_INTEGRITY)
        if required_mode is not None and stat.S_IMODE(status.st_mode) != required_mode:
            raise _fail(step, "integrity", EXIT_INTEGRITY)
        if required_gid is not None and status.st_gid != required_gid:
            raise _fail(step, "integrity", EXIT_INTEGRITY)


def _ensure_publish_dir(path: Path, mode: int, group: int | None) -> None:
    try:
        status = os.lstat(path)
    except FileNotFoundError:
        try:
            os.mkdir(path, mode)
            os.chmod(path, mode)
            status = os.lstat(path)
            if group is not None and status.st_gid != group:
                os.chown(path, -1, group)
        except OSError:
            raise _fail("publish", "io", EXIT_IO) from None
        return
    except OSError:
        raise _fail("publish", "io", EXIT_IO) from None
    if not stat.S_ISDIR(status.st_mode):
        raise _fail("publish", "integrity", EXIT_INTEGRITY)


def _install_generation(
    staged_object: Path, *, stage_dir: Path, objects_dir: Path, current_dir: Path,
    descriptor: Descriptor, object_mode: int, group: int | None,
    identity: tuple[int, int], before_head=None, after_head=None,
) -> None:
    object_path = objects_dir / f"{descriptor.digest}.age"
    try:
        os.link(staged_object, object_path)
        linked = True
    except FileExistsError:
        linked = False
    except OSError:
        raise _fail("publish", "io", EXIT_IO) from None
    if linked:
        try:
            status = os.lstat(object_path)
        except OSError:
            raise _fail("publish", "io", EXIT_IO) from None
        if (
            (status.st_dev, status.st_ino) != identity
            or not stat.S_ISREG(status.st_mode)
            or stat.S_IMODE(status.st_mode) != object_mode
            or (group is not None and status.st_gid != group)
        ):
            raise _fail("publish", "integrity", EXIT_INTEGRITY)
    else:
        _verify_object_file(
            object_path, descriptor, step="publish",
            required_mode=object_mode, required_gid=group,
        )
    try:
        _sync_dir(objects_dir)
    except OSError:
        raise _fail("publish", "io", EXIT_IO) from None
    if before_head is not None:
        before_head()
    try:
        temp_head = _write_temp(stage_dir, descriptor.raw, object_mode, group)
    except OSError:
        raise _fail("publish", "io", EXIT_IO) from None
    current_path = current_dir / "current"
    try:
        try:
            os.replace(temp_head, current_path)
            temp_head = None
        except OSError:
            try:
                current_now = _read_checked(
                    current_path, step="publish", max_bytes=MAX_DESCRIPTOR_BYTES,
                    missing_code=EXIT_INTEGRITY, missing_result="integrity", nlink_one=True,
                )
            except ArchiveFailure:
                current_now = None
            if current_now == descriptor.raw:
                raise _fail("publish", "uncertain", EXIT_UNCERTAIN) from None
            raise _fail("publish", "io", EXIT_IO) from None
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
    staged_ciphertext: Path, published_dir: Path, role: str, sequence: int,
    *, group: int | None = None, max_bytes: int = DEFAULT_MAX_BYTES,
) -> Descriptor:
    """Durably install a complete ciphertext file and publish its descriptor."""
    staged_ciphertext = Path(staged_ciphertext)
    published_dir = Path(published_dir)
    if role not in ROLES:
        raise _fail("publish", "invalid", EXIT_INVALID)
    if type(sequence) is not int or not 0 <= sequence < SEQUENCE_LIMIT:
        raise _fail("publish", "invalid", EXIT_INVALID)

    descriptor = _open_checked(
        staged_ciphertext, step="publish", max_bytes=max_bytes,
        missing_code=EXIT_IO, missing_result="io", nlink_one=True,
    )
    hasher = hashlib.sha256()
    size = 0
    try:
        status = os.fstat(descriptor)
        target_gid = status.st_gid if group is None else group
        while True:
            try:
                chunk = os.read(descriptor, CHUNK_SIZE)
            except OSError:
                raise _fail("publish", "io", EXIT_IO) from None
            if not chunk:
                break
            size += len(chunk)
            if size > max_bytes:
                raise _fail("publish", "integrity", EXIT_INTEGRITY)
            hasher.update(chunk)
        if size <= 0:
            raise _fail("publish", "integrity", EXIT_INTEGRITY)
        digest = hasher.hexdigest()
        try:
            os.fchmod(descriptor, 0o640)
            if status.st_gid != target_gid:
                os.fchown(descriptor, -1, target_gid)
            os.fsync(descriptor)
            verified = os.fstat(descriptor)
        except OSError:
            raise _fail("publish", "io", EXIT_IO) from None
        if (
            not stat.S_ISREG(verified.st_mode)
            or verified.st_nlink != 1
            or stat.S_IMODE(verified.st_mode) != 0o640
            or verified.st_gid != target_gid
        ):
            raise _fail("publish", "integrity", EXIT_INTEGRITY)
        identity = (verified.st_dev, verified.st_ino)
    finally:
        os.close(descriptor)

    try:
        new_descriptor = parse_descriptor(
            format_descriptor(role, sequence, size, digest), role=role, step="publish",
        )
    except ValueError:
        raise _fail("publish", "invalid", EXIT_INVALID) from None

    _ensure_publish_dir(published_dir, 0o750, target_gid)
    objects_dir = published_dir / "objects"
    _ensure_publish_dir(objects_dir, 0o750, target_gid)

    current_path = published_dir / "current"
    try:
        os.lstat(current_path)
        current_exists = True
    except FileNotFoundError:
        current_exists = False
    except OSError:
        raise _fail("publish", "io", EXIT_IO) from None

    if current_exists:
        raw_current = _read_checked(
            current_path, step="publish", max_bytes=MAX_DESCRIPTOR_BYTES,
            missing_code=EXIT_INTEGRITY, missing_result="integrity", nlink_one=True,
        )
        current_descriptor = parse_descriptor(raw_current, role=role, step="publish")
        if current_descriptor.sequence > sequence:
            raise _fail("publish", "integrity", EXIT_INTEGRITY)
        if current_descriptor.sequence == sequence:
            if current_descriptor.raw != new_descriptor.raw:
                raise _fail("publish", "integrity", EXIT_INTEGRITY)
            _verify_object_file(
                objects_dir / f"{digest}.age", new_descriptor, step="publish",
                required_mode=0o640, required_gid=target_gid,
            )
            return current_descriptor

    _install_generation(
        staged_ciphertext, stage_dir=staged_ciphertext.parent,
        objects_dir=objects_dir, current_dir=published_dir,
        descriptor=new_descriptor, object_mode=0o640, group=target_gid,
        identity=identity,
    )
    return new_descriptor


def _load_policy(path: Path) -> int:
    raw = _read_checked(
        path, step="policy", max_bytes=MAX_POLICY_BYTES,
        missing_code=EXIT_INVALID, missing_result="invalid", nlink_one=True,
        unsafe_code=EXIT_INVALID, unsafe_result="invalid", forbidden_mode=0o022,
    )
    try:
        def unique_pairs(pairs):
            result = {}
            for key, value in pairs:
                if key in result:
                    raise ValueError("duplicate key")
                result[key] = value
            return result

        payload = json.loads(raw.decode("utf-8"), object_pairs_hook=unique_pairs)
    except (UnicodeDecodeError, ValueError):
        raise _fail("policy", "invalid", EXIT_INVALID) from None
    if not isinstance(payload, dict) or set(payload) - {"role", "max_bytes"}:
        raise _fail("policy", "invalid", EXIT_INVALID)
    if payload.get("role") != "mirror":
        raise _fail("policy", "invalid", EXIT_INVALID)
    max_bytes = payload.get("max_bytes", DEFAULT_MAX_BYTES)
    if type(max_bytes) is not int or max_bytes <= 0:
        raise _fail("policy", "invalid", EXIT_INVALID)
    return max_bytes


def _validate_ssh_config(path: Path) -> None:
    descriptor = _open_checked(
        path, step="policy", max_bytes=None, missing_code=EXIT_INVALID,
        missing_result="invalid", nlink_one=True, unsafe_code=EXIT_INVALID,
        unsafe_result="invalid", forbidden_mode=0o022,
    )
    os.close(descriptor)


def initialize_store(role_dir: Path) -> None:
    """Create an explicitly initialized, empty role store."""
    role_dir = Path(role_dir)
    try:
        role_dir.mkdir(parents=True, mode=0o700, exist_ok=True)
        os.chmod(role_dir, 0o700)
        for name in ("objects", "history"):
            directory = role_dir / name
            directory.mkdir(mode=0o700, exist_ok=True)
            os.chmod(directory, 0o700)
        marker = role_dir / EMPTY_MARKER
        descriptor = os.open(
            marker, os.O_WRONLY | os.O_CREAT | os.O_EXCL | _NOFOLLOW | _CLOEXEC, 0o600,
        )
        try:
            _write_all(descriptor, EMPTY_MARKER_BYTES)
            os.fchmod(descriptor, 0o600)
            os.fsync(descriptor)
        finally:
            os.close(descriptor)
        _sync_dir(role_dir)
    except FileExistsError:
        raise _fail("state", "integrity", EXIT_INTEGRITY) from None
    except OSError:
        raise _fail("state", "io", EXIT_IO) from None


def _validate_store(role_dir: Path) -> None:
    try:
        status = os.lstat(role_dir)
    except FileNotFoundError:
        raise _fail("state", "invalid", EXIT_INVALID) from None
    except OSError:
        raise _fail("state", "io", EXIT_IO) from None
    if not stat.S_ISDIR(status.st_mode) or stat.S_IMODE(status.st_mode) & 0o077:
        raise _fail("state", "integrity", EXIT_INTEGRITY)
    for name in ("objects", "history"):
        try:
            child = os.lstat(role_dir / name)
        except FileNotFoundError:
            raise _fail("state", "integrity", EXIT_INTEGRITY) from None
        except OSError:
            raise _fail("state", "io", EXIT_IO) from None
        if not stat.S_ISDIR(child.st_mode) or stat.S_IMODE(child.st_mode) & 0o077:
            raise _fail("state", "integrity", EXIT_INTEGRITY)


def _acquire_lock(path: Path) -> int:
    flags = os.O_RDWR | os.O_CREAT | _NOFOLLOW | _CLOEXEC
    try:
        descriptor = os.open(path, flags, 0o600)
    except OSError as error:
        if error.errno in (errno.ELOOP, errno.EISDIR, errno.ENOTDIR):
            raise _fail("lock", "integrity", EXIT_INTEGRITY) from None
        raise _fail("lock", "io", EXIT_IO) from None
    try:
        status = os.fstat(descriptor)
        if not stat.S_ISREG(status.st_mode) or status.st_nlink != 1:
            raise _fail("lock", "integrity", EXIT_INTEGRITY)
        if stat.S_IMODE(status.st_mode) & 0o077:
            raise _fail("lock", "integrity", EXIT_INTEGRITY)
        os.fchmod(descriptor, 0o600)
        try:
            fcntl.flock(descriptor, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise _fail("lock", "deferred", EXIT_DEFERRED) from None
        except OSError:
            raise _fail("lock", "io", EXIT_IO) from None
        return descriptor
    except BaseException:
        os.close(descriptor)
        raise


def _directory_is_empty(path: Path) -> bool:
    try:
        with os.scandir(path) as entries:
            return next(entries, None) is None
    except OSError:
        raise _fail("state", "io", EXIT_IO) from None


def _validate_empty_marker(role_dir: Path) -> None:
    marker = role_dir / EMPTY_MARKER
    raw = _read_checked(
        marker, step="state", max_bytes=len(EMPTY_MARKER_BYTES),
        missing_code=EXIT_INVALID, missing_result="invalid", nlink_one=True,
    )
    if raw != EMPTY_MARKER_BYTES:
        raise _fail("state", "integrity", EXIT_INTEGRITY)


def _clear_empty_marker(role_dir: Path, *, step: str) -> None:
    marker = role_dir / EMPTY_MARKER
    try:
        os.lstat(marker)
    except FileNotFoundError:
        return
    except OSError:
        raise _fail(step, "io", EXIT_IO) from None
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


def _kill_process_group(process: subprocess.Popen) -> None:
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


def _run_sftp(
    *, sftp_bin: str, ssh_config: Path, alias: str, batch: bytes, cwd: Path,
    fsize_limit: int, timeout: float, step: str,
) -> int:
    argv = [str(sftp_bin), "-q", "-F", str(ssh_config), "-b", "-", alias]
    environment = {"PATH": "/usr/bin:/bin", "LC_ALL": "C", "LANG": "C"}

    def configure_child() -> None:
        os.umask(0o077)
        resource.setrlimit(resource.RLIMIT_FSIZE, (fsize_limit, fsize_limit))

    try:
        process = subprocess.Popen(
            argv, cwd=str(cwd), env=environment, stdin=subprocess.PIPE,
            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
            start_new_session=True, preexec_fn=configure_child, close_fds=True,
        )
    except (FileNotFoundError, PermissionError):
        raise _fail(step, "invalid", EXIT_INVALID) from None
    except OSError:
        raise _fail(step, "io", EXIT_IO) from None
    try:
        try:
            process.communicate(input=batch, timeout=timeout)
        except subprocess.TimeoutExpired:
            _kill_process_group(process)
            raise _fail(step, "io", EXIT_IO) from None
    finally:
        if process.poll() is None:
            _kill_process_group(process)
    return process.returncode


def _oversized_file(path: Path, max_allowed: int) -> bool:
    try:
        status = os.lstat(path)
    except OSError:
        return False
    return stat.S_ISREG(status.st_mode) and status.st_size > max_allowed


def _fetch_remote(
    stage: Path, *, destination_name: str, remote_path: str, max_allowed: int,
    sftp_bin: str, ssh_config: Path, alias: str, timeout: float, step: str,
) -> Path:
    destination = stage / destination_name
    batch = f"get {remote_path} {destination_name}\n".encode("utf-8")
    returncode = _run_sftp(
        sftp_bin=sftp_bin, ssh_config=ssh_config, alias=alias, batch=batch,
        cwd=stage, fsize_limit=max_allowed + 1, timeout=timeout, step=step,
    )
    if returncode != 0:
        if returncode == -signal.SIGXFSZ or _oversized_file(destination, max_allowed):
            raise _fail(step, "integrity", EXIT_INTEGRITY)
        raise _fail(step, "io", EXIT_IO)
    return destination


def _require_free_space(path: Path, size: int) -> None:
    try:
        stats = os.statvfs(path)
    except OSError:
        raise _fail("object", "io", EXIT_IO) from None
    free = stats.f_bavail * stats.f_frsize
    total = stats.f_blocks * stats.f_frsize
    reserve = max(FREE_SPACE_RESERVE_MIN, total // 10)
    if free < size + reserve:
        raise _fail("object", "io", EXIT_IO)


def _prepare_private_file(path: Path) -> tuple[int, int]:
    try:
        descriptor = os.open(path, os.O_RDONLY | _NOFOLLOW | _CLOEXEC)
        try:
            status = os.fstat(descriptor)
            if not stat.S_ISREG(status.st_mode) or status.st_nlink != 1:
                raise _fail("publish", "integrity", EXIT_INTEGRITY)
            os.fchmod(descriptor, 0o600)
            os.fsync(descriptor)
            verified = os.fstat(descriptor)
            if not stat.S_ISREG(verified.st_mode) or stat.S_IMODE(verified.st_mode) != 0o600:
                raise _fail("publish", "integrity", EXIT_INTEGRITY)
            return verified.st_dev, verified.st_ino
        finally:
            os.close(descriptor)
    except OSError:
        raise _fail("publish", "io", EXIT_IO) from None


def _save_history(history_dir: Path, descriptor: Descriptor) -> None:
    target = history_dir / f"{descriptor.sequence:020d}.desc"
    try:
        os.lstat(target)
        exists = True
    except FileNotFoundError:
        exists = False
    except OSError:
        raise _fail("publish", "io", EXIT_IO) from None
    if exists:
        existing = _read_checked(
            target, step="publish", max_bytes=MAX_DESCRIPTOR_BYTES,
            missing_code=EXIT_INTEGRITY, missing_result="integrity", nlink_one=True,
        )
        if existing != descriptor.raw:
            raise _fail("publish", "integrity", EXIT_INTEGRITY)
        return
    try:
        temp = _write_temp(history_dir, descriptor.raw, 0o600)
    except OSError:
        raise _fail("publish", "io", EXIT_IO) from None
    try:
        try:
            os.link(temp, target)
        except FileExistsError:
            existing = _read_checked(
                target, step="publish", max_bytes=MAX_DESCRIPTOR_BYTES,
                missing_code=EXIT_INTEGRITY, missing_result="integrity", nlink_one=True,
            )
            if existing != descriptor.raw:
                raise _fail("publish", "integrity", EXIT_INTEGRITY)
        except OSError:
            raise _fail("publish", "io", EXIT_IO) from None
        try:
            _sync_dir(history_dir)
        except OSError:
            raise _fail("publish", "io", EXIT_IO) from None
    finally:
        try:
            os.unlink(temp)
        except OSError:
            pass


def _promote_mirror(
    role_dir: Path, old_descriptor: Descriptor | None, new_descriptor: Descriptor,
    staged_object: Path,
) -> None:
    identity = _prepare_private_file(staged_object)
    history_dir = role_dir / "history"
    _install_generation(
        staged_object, stage_dir=staged_object.parent,
        objects_dir=role_dir / "objects", current_dir=role_dir,
        descriptor=new_descriptor, object_mode=0o600, group=None,
        identity=identity,
        before_head=(
            (lambda: _save_history(history_dir, old_descriptor))
            if old_descriptor is not None else None
        ),
        after_head=lambda: _clear_empty_marker(role_dir, step="publish"),
    )


def _pull_source(
    role: str, *, state_root: Path, policy_path: Path, ssh_config: Path,
    sftp_bin: str, timeout: float, remote_published: str,
) -> str:
    if role not in ROLES:
        raise _fail("args", "invalid", EXIT_INVALID)
    max_bytes = _load_policy(Path(policy_path))
    _validate_ssh_config(Path(ssh_config))
    _remote_path(remote_published, "current")
    alias = SOURCE_ALIASES[role]
    role_dir = Path(state_root) / role
    _validate_store(role_dir)
    lock_descriptor = _acquire_lock(role_dir / "lock")
    try:
        current_path = role_dir / "current"
        local_descriptor: Descriptor | None = None
        try:
            os.lstat(current_path)
            current_exists = True
        except FileNotFoundError:
            current_exists = False
        except OSError:
            raise _fail("state", "io", EXIT_IO) from None
        if current_exists:
            raw_current = _read_checked(
                current_path, step="state", max_bytes=MAX_DESCRIPTOR_BYTES,
                missing_code=EXIT_INTEGRITY, missing_result="integrity", nlink_one=True,
            )
            local_descriptor = parse_descriptor(raw_current, role=role, step="state")
            _verify_object_file(
                role_dir / "objects" / f"{local_descriptor.digest}.age",
                local_descriptor, step="state", required_mode=0o600,
            )
            _clear_empty_marker(role_dir, step="state")
        else:
            marker = role_dir / EMPTY_MARKER
            try:
                os.lstat(marker)
                marker_exists = True
            except FileNotFoundError:
                marker_exists = False
            except OSError:
                raise _fail("state", "io", EXIT_IO) from None
            if marker_exists:
                _validate_empty_marker(role_dir)
            elif _directory_is_empty(role_dir / "objects") and _directory_is_empty(role_dir / "history"):
                raise _fail("state", "invalid", EXIT_INVALID)
            else:
                raise _fail("state", "integrity", EXIT_INTEGRITY)

        try:
            stage = Path(tempfile.mkdtemp(prefix="stage-", dir=role_dir))
            os.chmod(stage, 0o700)
        except OSError:
            raise _fail("state", "io", EXIT_IO) from None
        try:
            head_path = _fetch_remote(
                stage, destination_name="head",
                remote_path=_remote_path(remote_published, "current"),
                max_allowed=MAX_DESCRIPTOR_BYTES, sftp_bin=sftp_bin,
                ssh_config=Path(ssh_config), alias=alias, timeout=timeout, step="head",
            )
            raw_head = _read_checked(
                head_path, step="head", max_bytes=MAX_DESCRIPTOR_BYTES,
                missing_code=EXIT_INTEGRITY, missing_result="integrity", nlink_one=True,
            )
            remote_descriptor = parse_descriptor(raw_head, role=role, step="head")
            if remote_descriptor.size > max_bytes:
                raise _fail("head", "integrity", EXIT_INTEGRITY)
            if local_descriptor is not None:
                if remote_descriptor.sequence < local_descriptor.sequence:
                    raise _fail("head", "integrity", EXIT_INTEGRITY)
                if remote_descriptor.sequence == local_descriptor.sequence:
                    if remote_descriptor.raw != local_descriptor.raw:
                        raise _fail("head", "integrity", EXIT_INTEGRITY)
                    return "unchanged"
            _require_free_space(role_dir, remote_descriptor.size)
            object_path = _fetch_remote(
                stage, destination_name="object",
                remote_path=_remote_path(
                    remote_published, "objects", f"{remote_descriptor.digest}.age",
                ),
                max_allowed=remote_descriptor.size, sftp_bin=sftp_bin,
                ssh_config=Path(ssh_config), alias=alias, timeout=timeout, step="object",
            )
            object_size, object_digest = _hash_checked(
                object_path, step="object", max_bytes=remote_descriptor.size,
                missing_code=EXIT_INTEGRITY, missing_result="integrity", nlink_one=True,
            )
            if (
                object_size != remote_descriptor.size
                or object_digest != remote_descriptor.digest
                or object_size > max_bytes
            ):
                raise _fail("object", "integrity", EXIT_INTEGRITY)
            _promote_mirror(role_dir, local_descriptor, remote_descriptor, object_path)
            return "ok"
        finally:
            shutil.rmtree(stage, ignore_errors=True)
    finally:
        os.close(lock_descriptor)


def _sanitized_env() -> dict[str, str]:
    return {"PATH": "/usr/bin:/bin", "LC_ALL": "C", "LANG": "C"}


def _lexical_absolute(path: object, step: str) -> Path:
    raw = os.fspath(path) if isinstance(path, (str, os.PathLike)) else ""
    if (
        not isinstance(raw, str) or not raw or not os.path.isabs(raw)
        or "\x00" in raw or "\n" in raw or "\r" in raw
    ):
        raise _fail(step, "invalid", EXIT_INVALID)
    if ".." in Path(raw).parts:
        raise _fail(step, "invalid", EXIT_INVALID)
    return Path(os.path.normpath(raw))


def _check_parent_chain(path: Path, step: str, *, private_parent: bool = False) -> None:
    current = Path(path.anchor)
    for part in path.parent.parts[1:]:
        current /= part
        try:
            status = os.lstat(current)
        except OSError:
            raise _fail(step, "invalid", EXIT_INVALID) from None
        if not stat.S_ISDIR(status.st_mode) or stat.S_ISLNK(status.st_mode):
            raise _fail(step, "invalid", EXIT_INVALID)
        mode = stat.S_IMODE(status.st_mode)
        if private_parent and current == path.parent:
            if status.st_uid != os.geteuid() or mode != 0o700:
                raise _fail(step, "invalid", EXIT_INVALID)
        else:
            if status.st_uid not in (0, os.geteuid()):
                raise _fail(step, "invalid", EXIT_INVALID)
            if mode & 0o022 and not (status.st_uid == 0 and mode & 0o1000):
                raise _fail(step, "invalid", EXIT_INVALID)


def _read_input_bytes(path: Path, *, step: str, max_bytes: int, kind: str) -> tuple[Path, bytes]:
    target = _lexical_absolute(path, step)
    try:
        status = os.lstat(target)
    except OSError:
        raise _fail(step, "invalid", EXIT_INVALID) from None
    if not stat.S_ISREG(status.st_mode) or stat.S_ISLNK(status.st_mode) or status.st_nlink != 1:
        raise _fail(step, "invalid", EXIT_INVALID)
    _check_parent_chain(target, step, private_parent=kind in ("config", "identity", "private"))
    if kind == "config":
        if status.st_uid != os.geteuid() or stat.S_IMODE(status.st_mode) != 0o600:
            raise _fail(step, "invalid", EXIT_INVALID)
    elif kind == "identity":
        if status.st_uid != os.geteuid() or stat.S_IMODE(status.st_mode) != 0o600:
            raise _fail(step, "invalid", EXIT_INVALID)
    elif kind == "private":
        if status.st_uid != os.geteuid() or stat.S_IMODE(status.st_mode) != 0o600:
            raise _fail(step, "invalid", EXIT_INVALID)
    else:
        if status.st_uid not in (0, os.geteuid()) or stat.S_IMODE(status.st_mode) & 0o022:
            raise _fail(step, "invalid", EXIT_INVALID)
    if status.st_size > max_bytes:
        raise _fail(step, "invalid", EXIT_INVALID)
    flags = os.O_RDONLY | _NOFOLLOW | _CLOEXEC
    try:
        descriptor = os.open(target, flags)
    except OSError:
        raise _fail(step, "invalid", EXIT_INVALID) from None
    try:
        info = os.fstat(descriptor)
        if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1 or info.st_size > max_bytes:
            raise _fail(step, "invalid", EXIT_INVALID)
        parts: list[bytes] = []
        total = 0
        while True:
            try:
                chunk = os.read(descriptor, CHUNK_SIZE)
            except OSError:
                raise _fail(step, "io", EXIT_IO) from None
            if not chunk:
                break
            total += len(chunk)
            if total > max_bytes:
                raise _fail(step, "invalid", EXIT_INVALID)
            parts.append(chunk)
        return target, b"".join(parts)
    finally:
        os.close(descriptor)


def _parse_json_bytes(raw: bytes, *, step: str, code: int = EXIT_INVALID, result: str = "invalid"):
    def unique_pairs(pairs):
        result_document = {}
        for key, value in pairs:
            if key in result_document:
                raise ValueError("duplicate key")
            result_document[key] = value
        return result_document

    try:
        return json.loads(raw.decode("utf-8"), object_pairs_hook=unique_pairs)
    except (UnicodeDecodeError, ValueError, RecursionError):
        raise _fail(step, result, code) from None


def _sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def _canonical_origin(value: object, step: str, code: int = EXIT_INVALID) -> str:
    if not isinstance(value, str) or not value or any(ord(char) < 33 for char in value):
        raise _fail(step, "invalid", code)
    try:
        parts = urllib.parse.urlsplit(value)
        port = parts.port
    except ValueError:
        raise _fail(step, "invalid", code) from None
    if (
        parts.scheme != "https" or not parts.hostname or parts.username is not None
        or parts.password is not None or parts.query or parts.fragment
        or parts.path not in ("", "/")
    ):
        raise _fail(step, "invalid", code)
    host = parts.hostname.lower()
    if not host or any(char in host for char in "/\\@?#"):
        raise _fail(step, "invalid", code)
    try:
        host = host.encode("idna").decode("ascii")
    except UnicodeError:
        raise _fail(step, "invalid", code) from None
    if ":" in host:
        host = f"[{host}]"
    authority = host if port in (None, 443) else f"{host}:{port}"
    if value != f"https://{authority}":
        raise _fail(step, "invalid", code)
    return value


def _resolve_config_path_value(value: object, config_path: Path, step: str) -> Path:
    if not isinstance(value, str) or not value or "\x00" in value:
        raise _fail(step, "invalid", EXIT_INVALID)
    path = Path(value)
    if not path.is_absolute():
        path = config_path.parent / path
    return _lexical_absolute(path, step)


def _load_role_policy(role: str, path: Path) -> dict:
    if role not in ROLES:
        raise _fail("args", "invalid", EXIT_INVALID)
    _, raw = _read_input_bytes(path, step="policy", max_bytes=MAX_POLICY_BYTES, kind="policy")
    payload = _parse_json_bytes(raw, step="policy")
    if role == "hub":
        required = {
            "role", "hub_recipient", "dispatcher_recipient", "config_file",
            "expected_hub_id", "expected_origin",
        }
        allowed = required | {"shared_profiles_file", "max_bytes"}
    else:
        required = {
            "role", "hub_recipient", "dispatcher_recipient", "config_file",
            "known_hosts_file",
        }
        allowed = required | {"profiles_file", "ca_file", "max_bytes"}
    if (
        not isinstance(payload, dict) or set(payload) - allowed
        or not required <= set(payload) or payload.get("role") != role
    ):
        raise _fail("policy", "invalid", EXIT_INVALID)
    hub_recipient = payload.get("hub_recipient")
    dispatcher_recipient = payload.get("dispatcher_recipient")
    for value in (hub_recipient, dispatcher_recipient):
        if not isinstance(value, str) or not _RECIPIENT_PATTERN.fullmatch(value):
            raise _fail("policy", "invalid", EXIT_INVALID)
    if hub_recipient == dispatcher_recipient:
        raise _fail("policy", "invalid", EXIT_INVALID)
    max_bytes = payload.get("max_bytes", DEFAULT_MAX_BYTES)
    if type(max_bytes) is not int or max_bytes <= 0:
        raise _fail("policy", "invalid", EXIT_INVALID)
    result = {
        "role": role,
        "hub_recipient": hub_recipient,
        "dispatcher_recipient": dispatcher_recipient,
        "config_file": _lexical_absolute(payload["config_file"], "policy"),
        "max_bytes": max_bytes,
    }
    if role == "hub":
        hub_id = payload.get("expected_hub_id")
        if not isinstance(hub_id, str) or not hub_id or len(hub_id) > 128 or any(ord(c) < 32 for c in hub_id):
            raise _fail("policy", "invalid", EXIT_INVALID)
        result["expected_hub_id"] = hub_id
        result["expected_origin"] = _canonical_origin(payload.get("expected_origin"), "policy")
        if "shared_profiles_file" in payload:
            result["shared_profiles_file"] = _lexical_absolute(
                payload["shared_profiles_file"], "policy",
            )
    else:
        result["known_hosts_file"] = _lexical_absolute(payload["known_hosts_file"], "policy")
        for key in ("profiles_file", "ca_file"):
            if key in payload:
                result[key] = _lexical_absolute(payload[key], "policy")
    return result


def _run_command(
    argv: list[str], *, timeout: float, step: str, stdin_data: bytes | None = None,
    max_stdout: int = MAX_SMALL_BYTES,
) -> tuple[int, bytes]:
    try:
        process = subprocess.Popen(
            argv, stdin=subprocess.PIPE if stdin_data is not None else subprocess.DEVNULL,
            stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
            env=_sanitized_env(), start_new_session=True, close_fds=True,
        )
    except (FileNotFoundError, PermissionError):
        raise _fail(step, "invalid", EXIT_INVALID) from None
    except OSError:
        raise _fail(step, "io", EXIT_IO) from None
    try:
        try:
            output, _ = process.communicate(input=stdin_data, timeout=timeout)
        except subprocess.TimeoutExpired:
            _kill_process_group(process)
            raise _fail(step, "io", EXIT_IO) from None
    finally:
        if process.poll() is None:
            _kill_process_group(process)
    if len(output) > max_stdout:
        raise _fail(step, "integrity", EXIT_INTEGRITY)
    return process.returncode, output


def _smtp_mapping_valid(payload: dict) -> bool:
    smtp = payload.get("smtp")
    workers = payload.get("workers")
    if not isinstance(smtp, dict) or not isinstance(workers, dict) or not workers:
        return False
    mapping = smtp.get("password_env_by_sender")
    if not isinstance(mapping, dict) or not mapping:
        return False
    senders = 0
    for worker in workers.values():
        if not isinstance(worker, dict):
            return False
        dot_email = worker.get("dot_email")
        owner_email = worker.get("owner_email")
        if dot_email or owner_email:
            if not isinstance(dot_email, str) or not isinstance(owner_email, str):
                return False
            sender = owner_email.lower()
            variable = mapping.get(sender)
            if not isinstance(variable, str) or not re.fullmatch(r"[A-Z_][A-Z0-9_]*", variable):
                return False
            senders += 1
    return senders > 0


def _doctor_report(
    cli: str, config_path: Path, *, profiles_path: Path | None = None,
    step: str = "config",
) -> dict:
    argv = [cli, "--config", str(config_path)]
    if profiles_path is not None:
        argv.extend(["--profiles-file", str(profiles_path)])
    argv.extend(["doctor", "--json"])
    if profiles_path is not None:
        argv.append("--profiles")
    returncode, output = _run_command(argv, timeout=COMMAND_TIMEOUT, step=step)
    report = _parse_json_bytes(output, step=step)
    if not isinstance(report, dict) or not isinstance(report.get("ok"), bool):
        raise _fail(step, "invalid", EXIT_INVALID)
    if not isinstance(report.get("config"), str) or os.path.abspath(report["config"]) != str(config_path):
        raise _fail(step, "invalid", EXIT_INVALID)
    checks = report.get("checks")
    if not isinstance(checks, list):
        raise _fail(step, "invalid", EXIT_INVALID)
    statuses: dict[str, str] = {}
    for check in checks:
        if (
            not isinstance(check, dict) or not isinstance(check.get("code"), str)
            or check.get("status") not in ("passed", "failed", "skipped")
        ):
            raise _fail(step, "invalid", EXIT_INVALID)
        statuses[check["code"]] = check["status"]
    if statuses.get("CONFIG_VALID") != "passed":
        raise _fail(step, "invalid", EXIT_INVALID)
    if profiles_path is not None and statuses.get("PROFILES_VALID") != "passed":
        raise _fail(step, "invalid", EXIT_INVALID)
    failed = {code for code, status in statuses.items() if status == "failed"}
    if failed - {"SMTP_PASSWORD_MISSING"}:
        raise _fail(step, "invalid", EXIT_INVALID)
    if returncode != 0 and failed != {"SMTP_PASSWORD_MISSING"}:
        raise _fail(step, "invalid", EXIT_INVALID)
    report["_failed"] = failed
    return report


def _validate_hub_inputs(policy: dict, cli: str, step: str) -> tuple[dict, bytes, Path | None, bytes | None]:
    config_path = policy["config_file"]
    _, config_bytes = _read_input_bytes(
        config_path, step="config", max_bytes=MAX_CONFIG_BYTES, kind="config",
    )
    payload = _parse_json_bytes(config_bytes, step="config")
    if not isinstance(payload, dict) or payload.get("mode") != "hub":
        raise _fail("config", "invalid", EXIT_INVALID)
    hub = payload.get("hub")
    if not isinstance(hub, dict):
        raise _fail("config", "invalid", EXIT_INVALID)
    origin = _canonical_origin(hub.get("origin"), "config")
    if origin != policy["expected_origin"]:
        raise _fail("policy", "invalid", EXIT_INVALID)
    if not isinstance(hub.get("key_file"), str) or not hub.get("key_file"):
        raise _fail("config", "invalid", EXIT_INVALID)
    policy_shared = policy.get("shared_profiles_file")
    config_shared_raw = hub.get("shared_profiles_file")
    shared_path: Path | None = None
    shared_bytes: bytes | None = None
    if config_shared_raw is not None:
        shared_path = _resolve_config_path_value(config_shared_raw, config_path, "config")
        if policy_shared != shared_path:
            raise _fail("policy", "invalid", EXIT_INVALID)
        _, shared_bytes = _read_input_bytes(
            shared_path, step="config", max_bytes=MAX_SMALL_BYTES, kind="public",
        )
        _validate_profiles_json(shared_bytes, step="config", code=EXIT_INVALID)
    elif policy_shared is not None:
        raise _fail("policy", "invalid", EXIT_INVALID)
    report = _doctor_report(cli, config_path, profiles_path=shared_path, step="config")
    failed = report["_failed"]
    if failed == {"SMTP_PASSWORD_MISSING"}:
        if not _smtp_mapping_valid(payload):
            raise _fail("config", "invalid", EXIT_INVALID)
    elif failed:
        raise _fail("config", "invalid", EXIT_INVALID)
    return payload, config_bytes, shared_path, shared_bytes


def _validate_dispatcher_inputs(
    policy: dict, cli: str,
) -> tuple[dict, bytes, dict[str, tuple[Path, bytes]], Path | None]:
    config_path = policy["config_file"]
    _, config_bytes = _read_input_bytes(
        config_path, step="config", max_bytes=MAX_CONFIG_BYTES, kind="config",
    )
    payload = _parse_json_bytes(config_bytes, step="config")
    if not isinstance(payload, dict) or payload.get("mode") != "remote":
        raise _fail("config", "invalid", EXIT_INVALID)
    remote = payload.get("remote")
    if not isinstance(remote, dict):
        raise _fail("config", "invalid", EXIT_INVALID)
    _canonical_origin(remote.get("origin"), "config")
    if not isinstance(remote.get("credential_file"), str) or not remote.get("credential_file"):
        raise _fail("config", "invalid", EXIT_INVALID)
    config_ca_raw = remote.get("ca_file")
    policy_ca = policy.get("ca_file")
    ca_path: Path | None = None
    if config_ca_raw is not None:
        ca_path = _resolve_config_path_value(config_ca_raw, config_path, "config")
        if policy_ca != ca_path:
            raise _fail("policy", "invalid", EXIT_INVALID)
    elif policy_ca is not None:
        raise _fail("policy", "invalid", EXIT_INVALID)
    known_path = policy["known_hosts_file"]
    _, known_bytes = _read_input_bytes(
        known_path, step="input", max_bytes=MAX_SMALL_BYTES, kind="public",
    )
    _validate_known_hosts(known_bytes, step="input", code=EXIT_INVALID)
    inputs: dict[str, tuple[Path, bytes]] = {"ssh-known-hosts": (known_path, known_bytes)}
    profiles_path: Path | None = policy.get("profiles_file")
    if profiles_path is None:
        candidate = config_path.with_name("profiles.json")
        if os.path.lexists(candidate):
            profiles_path = candidate
    profiles_bytes: bytes | None = None
    if profiles_path is not None:
        _, profiles_bytes = _read_input_bytes(
            profiles_path, step="input", max_bytes=MAX_SMALL_BYTES, kind="public",
        )
        _validate_profiles_json(profiles_bytes, step="input", code=EXIT_INVALID)
        inputs["profiles.json"] = (profiles_path, profiles_bytes)
    if ca_path is not None:
        _, ca_bytes = _read_input_bytes(
            ca_path, step="input", max_bytes=MAX_SMALL_BYTES, kind="public",
        )
        _validate_ca_certificate(ca_bytes, step="input", code=EXIT_INVALID)
        inputs["node-ca.pem"] = (ca_path, ca_bytes)
    report = _doctor_report(cli, config_path, profiles_path=profiles_path, step="config")
    if report["_failed"]:
        raise _fail("config", "invalid", EXIT_INVALID)
    return payload, config_bytes, inputs, profiles_path


def _validate_profiles_json(raw: bytes, *, step: str, code: int) -> None:
    document = _parse_json_bytes(raw, step=step, code=code, result="integrity" if code == EXIT_INTEGRITY else "invalid")
    if (
        not isinstance(document, dict) or set(document) != {"version", "profiles"}
        or type(document.get("version")) is not int or document["version"] != 2
        or not isinstance(document.get("profiles"), dict)
        or len(document["profiles"]) > 100
    ):
        raise _fail(step, "integrity" if code == EXIT_INTEGRITY else "invalid", code)
    for name, profile in document["profiles"].items():
        if not isinstance(name, str) or not _IDENTIFIER_PATTERN.fullmatch(name):
            raise _fail(step, "integrity" if code == EXIT_INTEGRITY else "invalid", code)
        if (
            not isinstance(profile, dict) or not set(profile) <= {"model", "effort"}
            or not isinstance(profile.get("model"), str) or not profile["model"]
            or ("effort" in profile and (not isinstance(profile["effort"], str) or not profile["effort"]))
        ):
            raise _fail(step, "integrity" if code == EXIT_INTEGRITY else "invalid", code)


def _validate_known_hosts(raw: bytes, *, step: str, code: int) -> None:
    try:
        text = raw.decode("utf-8")
    except UnicodeDecodeError:
        raise _fail(step, "integrity" if code == EXIT_INTEGRITY else "invalid", code) from None
    lines = 0
    for raw_line in text.splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#"):
            continue
        if "PRIVATE KEY" in line:
            raise _fail(step, "integrity" if code == EXIT_INTEGRITY else "invalid", code)
        fields = line.split()
        if len(fields) < 3 or fields[0].startswith("@"):
            raise _fail(step, "integrity" if code == EXIT_INTEGRITY else "invalid", code)
        if not _KEY_TYPE_PATTERN.fullmatch(fields[1]):
            raise _fail(step, "integrity" if code == EXIT_INTEGRITY else "invalid", code)
        try:
            decoded = base64.b64decode(fields[2].encode("ascii"), validate=True)
        except (ValueError, UnicodeEncodeError):
            raise _fail(step, "integrity" if code == EXIT_INTEGRITY else "invalid", code) from None
        if not decoded:
            raise _fail(step, "integrity" if code == EXIT_INTEGRITY else "invalid", code)
        lines += 1
    if not lines:
        raise _fail(step, "integrity" if code == EXIT_INTEGRITY else "invalid", code)


def _validate_ca_certificate(raw: bytes, *, step: str, code: int) -> None:
    try:
        text = raw.decode("ascii")
    except UnicodeDecodeError:
        raise _fail(step, "integrity" if code == EXIT_INTEGRITY else "invalid", code) from None
    if "PRIVATE KEY" in text or "-----BEGIN CERTIFICATE-----" not in text:
        raise _fail(step, "integrity" if code == EXIT_INTEGRITY else "invalid", code)
    try:
        context = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
        context.load_verify_locations(cadata=text)
    except (ssl.SSLError, ValueError):
        raise _fail(step, "integrity" if code == EXIT_INTEGRITY else "invalid", code) from None


def _validate_recipient_with_age(age_bin: str, recipient: str, step: str) -> None:
    if not _RECIPIENT_PATTERN.fullmatch(recipient):
        raise _fail(step, "invalid", EXIT_INVALID)
    returncode, _ = _run_command(
        [age_bin, "-r", recipient], stdin_data=b"", timeout=30.0,
        step=step, max_stdout=4096,
    )
    if returncode != 0:
        raise _fail(step, "invalid", EXIT_INVALID)


def _require_private_dir(path: Path, step: str) -> None:
    target = _lexical_absolute(path, step)
    try:
        status = os.lstat(target)
    except OSError:
        raise _fail(step, "invalid", EXIT_INVALID) from None
    if (
        not stat.S_ISDIR(status.st_mode) or stat.S_ISLNK(status.st_mode)
        or status.st_uid != os.geteuid() or stat.S_IMODE(status.st_mode) != 0o700
    ):
        raise _fail(step, "invalid", EXIT_INVALID)
    _check_parent_chain(target, step)


def _acquire_capture_lock(stage_root: Path) -> int:
    _require_private_dir(stage_root, "capture")
    lock_path = stage_root / "capture.lock"
    flags = os.O_RDWR | os.O_CREAT | _NOFOLLOW | _CLOEXEC
    try:
        descriptor = os.open(lock_path, flags, 0o600)
    except OSError:
        raise _fail("lock", "io", EXIT_IO) from None
    try:
        status = os.fstat(descriptor)
        if not stat.S_ISREG(status.st_mode) or status.st_nlink != 1:
            raise _fail("lock", "integrity", EXIT_INTEGRITY)
        os.fchmod(descriptor, 0o600)
        try:
            fcntl.flock(descriptor, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise _fail("lock", "deferred", EXIT_DEFERRED) from None
        except OSError:
            raise _fail("lock", "io", EXIT_IO) from None
        return descriptor
    except BaseException:
        os.close(descriptor)
        raise


def _next_capture_sequence(published_dir: Path, role: str, stage_root: Path) -> int:
    current = published_dir / "current"
    try:
        os.lstat(current)
        current_exists = True
    except FileNotFoundError:
        current_exists = False
    except OSError:
        raise _fail("capture", "io", EXIT_IO) from None
    if not current_exists:
        marker = stage_root / CAPTURE_INITIALIZED
        try:
            os.lstat(marker)
        except FileNotFoundError:
            return 1
        except OSError:
            raise _fail("capture", "io", EXIT_IO) from None
        raise _fail("capture", "integrity", EXIT_INTEGRITY)
    raw = _read_checked(
        current, step="capture", max_bytes=MAX_DESCRIPTOR_BYTES,
        missing_code=EXIT_INTEGRITY, missing_result="integrity", nlink_one=True,
    )
    descriptor = parse_descriptor(raw, role=role, step="capture")
    if descriptor.sequence + 1 >= SEQUENCE_LIMIT:
        raise _fail("capture", "integrity", EXIT_INTEGRITY)
    return descriptor.sequence + 1


def _finish_capture_marker(stage_root: Path) -> None:
    marker = stage_root / CAPTURE_INITIALIZED
    try:
        os.lstat(marker)
        existing = True
    except FileNotFoundError:
        existing = False
    except OSError:
        raise _fail("capture", "uncertain", EXIT_UNCERTAIN) from None
    if existing:
        raw = _read_checked(
            marker, step="capture", max_bytes=len(CAPTURE_INITIALIZED_BYTES),
            missing_code=EXIT_INTEGRITY, missing_result="integrity", nlink_one=True,
        )
        if raw != CAPTURE_INITIALIZED_BYTES:
            raise _fail("capture", "uncertain", EXIT_UNCERTAIN)
        return
    try:
        descriptor = os.open(
            marker, os.O_WRONLY | os.O_CREAT | os.O_EXCL | _NOFOLLOW | _CLOEXEC, 0o600,
        )
        try:
            _write_all(descriptor, CAPTURE_INITIALIZED_BYTES)
            os.fchmod(descriptor, 0o600)
            os.fsync(descriptor)
        finally:
            os.close(descriptor)
        _sync_dir(stage_root)
    except OSError:
        raise _fail("capture", "uncertain", EXIT_UNCERTAIN) from None


def _preflight_database(database: Path, now: float) -> None:
    target = _lexical_absolute(database, "preflight")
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
    try:
        queries = (
            ("SELECT EXISTS(SELECT 1 FROM tasks WHERE state = 'claimed' AND lease_until > ?)", (int(now),)),
            ("SELECT EXISTS(SELECT 1 FROM notifications WHERE state IN ('pending', 'sending', 'uncertain'))", ()),
            ("SELECT EXISTS(SELECT 1 FROM deliveries WHERE state IN ('sending', 'uncertain'))", ()),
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
    wal = Path(f"{database}-wal")
    try:
        wal_status = os.lstat(wal)
    except FileNotFoundError:
        pass
    except OSError:
        raise _fail("preflight", "deferred", EXIT_DEFERRED) from None
    else:
        if not stat.S_ISREG(wal_status.st_mode) or wal_status.st_nlink != 1:
            raise _fail("preflight", "deferred", EXIT_DEFERRED)
        image += wal_status.st_size
    return max(image, 1)


def _check_preflight_space(path: Path, needed: int) -> None:
    try:
        stats = os.statvfs(path)
    except OSError:
        raise _fail("preflight", "io", EXIT_IO) from None
    free = stats.f_bavail * stats.f_frsize
    total = stats.f_blocks * stats.f_frsize
    reserve = max(FREE_SPACE_RESERVE_MIN, total // 10)
    if free < needed + reserve:
        raise _fail("preflight", "io", EXIT_IO)


def _require_enabled_marker(path: Path) -> None:
    target = _lexical_absolute(path, "preflight")
    try:
        status = os.lstat(target)
    except FileNotFoundError:
        raise _fail("preflight", "deferred", EXIT_DEFERRED) from None
    except OSError:
        raise _fail("preflight", "io", EXIT_IO) from None
    if not stat.S_ISREG(status.st_mode) or stat.S_ISLNK(status.st_mode) or status.st_nlink != 1:
        raise _fail("preflight", "invalid", EXIT_INVALID)
    if status.st_uid not in (0, os.geteuid()) or stat.S_IMODE(status.st_mode) & 0o022:
        raise _fail("preflight", "invalid", EXIT_INVALID)
    _check_parent_chain(target, "preflight")


def _capture_hub_preflight(
    *, policy_path: Path, cli: str, age_bin: str, export_root: Path, stage_root: Path,
    runtime_dir: Path, window_enabled: Path, now: float | None = None,
) -> None:
    policy = _load_role_policy("hub", policy_path)
    _require_enabled_marker(window_enabled)
    payload, _, _, _ = _validate_hub_inputs(policy, cli, "config")
    _validate_recipient_with_age(age_bin, policy["hub_recipient"], "preflight")
    _validate_recipient_with_age(age_bin, policy["dispatcher_recipient"], "preflight")
    if not isinstance(payload.get("database"), str):
        raise _fail("config", "invalid", EXIT_INVALID)
    database = _resolve_config_path_value(payload["database"], policy["config_file"], "config")
    _preflight_database(database, time.time() if now is None else now)
    image = _preflight_image_size(database)
    _check_preflight_space(runtime_dir, 2 * image)
    _check_preflight_space(stage_root, image)


def _member_total_size(members: list[tuple[str, bytes | Path]]) -> int:
    total = 0
    for _, source in members:
        if isinstance(source, bytes):
            total += len(source)
        else:
            try:
                status = os.lstat(source)
            except OSError:
                raise _fail("capture", "io", EXIT_IO) from None
            if not stat.S_ISREG(status.st_mode) or status.st_nlink != 1:
                raise _fail("capture", "integrity", EXIT_INTEGRITY)
            total += status.st_size
    return total


def _add_tar_member(
    archive: tarfile.TarFile, name: str, source: bytes | Path, *, max_bytes: int,
) -> None:
    if isinstance(source, bytes):
        info = tarfile.TarInfo(name)
        info.size = len(source)
        info.mtime = 0
        info.mode = 0o600
        info.uid = info.gid = 0
        info.uname = info.gname = ""
        info.type = tarfile.REGTYPE
        archive.addfile(info, io.BytesIO(source))
        return
    descriptor = _open_checked(
        source, step="capture", max_bytes=max_bytes,
        missing_code=EXIT_IO, missing_result="io", nlink_one=True,
    )
    try:
        status = os.fstat(descriptor)
        info = tarfile.TarInfo(name)
        info.size = status.st_size
        info.mtime = 0
        info.mode = 0o600
        info.uid = info.gid = 0
        info.uname = info.gname = ""
        info.type = tarfile.REGTYPE
        with os.fdopen(descriptor, "rb", closefd=False) as handle:
            archive.addfile(info, handle)
    finally:
        os.close(descriptor)


def _encrypt_members(
    stage_root: Path, age_bin: str, recipient: str, members: list[tuple[str, bytes | Path]],
    *, max_bytes: int, timeout: float,
) -> Path:
    if _member_total_size(members) > max_bytes:
        raise _fail("capture", "integrity", EXIT_INTEGRITY)
    try:
        descriptor, name = tempfile.mkstemp(prefix=".cipher-", dir=stage_root)
    except OSError:
        raise _fail("capture", "io", EXIT_IO) from None
    path = Path(name)
    try:
        os.fchmod(descriptor, 0o600)
        try:
            process = subprocess.Popen(
                [age_bin, "-r", recipient], stdin=subprocess.PIPE, stdout=descriptor,
                stderr=subprocess.DEVNULL, env=_sanitized_env(), start_new_session=True,
                close_fds=True,
            )
        except (FileNotFoundError, PermissionError):
            raise _fail("capture", "invalid", EXIT_INVALID) from None
        except OSError:
            raise _fail("capture", "io", EXIT_IO) from None
        finally:
            os.close(descriptor)
            descriptor = -1
        try:
            with tarfile.open(fileobj=process.stdin, mode="w|", format=tarfile.USTAR_FORMAT) as archive:
                for member_name, source in members:
                    _add_tar_member(archive, member_name, source, max_bytes=max_bytes)
            try:
                process.stdin.close()
            except OSError:
                pass
            try:
                returncode = process.wait(timeout=timeout)
            except subprocess.TimeoutExpired:
                _kill_process_group(process)
                raise _fail("capture", "io", EXIT_IO) from None
        except ArchiveFailure:
            if process.poll() is None:
                _kill_process_group(process)
            raise
        except (BrokenPipeError, OSError, tarfile.TarError, ValueError):
            if process.poll() is None:
                _kill_process_group(process)
            raise _fail("capture", "io", EXIT_IO) from None
        finally:
            if process.poll() is None:
                _kill_process_group(process)
        if returncode != 0:
            raise _fail("capture", "integrity", EXIT_INTEGRITY)
        try:
            check = os.open(path, os.O_RDONLY | _NOFOLLOW | _CLOEXEC)
            try:
                os.fsync(check)
            finally:
                os.close(check)
        except OSError:
            raise _fail("capture", "io", EXIT_IO) from None
        return path
    except BaseException:
        if descriptor >= 0:
            try:
                os.close(descriptor)
            except OSError:
                pass
        try:
            os.unlink(path)
        except OSError:
            pass
        raise


def _publish_capture(
    ciphertext: Path, *, export_root: Path, role: str, sequence: int,
    stage_root: Path, max_bytes: int,
) -> None:
    published_dir = export_root / "published"
    objects_dir = published_dir / "objects"
    try:
        group = os.lstat(objects_dir).st_gid if os.path.lexists(objects_dir) else os.lstat(stage_root).st_gid
    except OSError:
        raise _fail("capture", "io", EXIT_IO) from None
    publish_ciphertext(
        ciphertext, published_dir, role, sequence, group=group, max_bytes=max_bytes,
    )
    _finish_capture_marker(stage_root)


def _capture_hub(
    *, policy_path: Path, cli: str, age_bin: str, export_root: Path, stage_root: Path,
    runtime_dir: Path,
) -> None:
    policy = _load_role_policy("hub", policy_path)
    payload, config_bytes, shared_path, shared_bytes = _validate_hub_inputs(policy, cli, "config")
    _validate_recipient_with_age(age_bin, policy["hub_recipient"], "capture")
    _require_private_dir(stage_root, "capture")
    _require_private_dir(runtime_dir, "capture")
    lock_descriptor = _acquire_capture_lock(stage_root)
    work: Path | None = None
    ciphertext: Path | None = None
    try:
        published_dir = export_root / "published"
        sequence = _next_capture_sequence(published_dir, "hub", stage_root)
        try:
            work = Path(tempfile.mkdtemp(prefix="hub-", dir=runtime_dir))
            os.chmod(work, 0o700)
        except OSError:
            raise _fail("capture", "io", EXIT_IO) from None
        snapshot = work / "snapshot"
        config_copy = work / "hub-config.json"
        unused_stage = work / "unused-stage"
        returncode, output = _run_command(
            [
                cli, "--config", str(policy["config_file"]), "hub", "backup",
                "--out", str(snapshot), "--config-out", str(config_copy), "--stopped",
            ],
            timeout=COMMAND_TIMEOUT, step="capture",
        )
        if returncode != 0:
            raise _fail("capture", "io", EXIT_IO)
        report = _parse_json_bytes(output, step="capture")
        if (
            not isinstance(report, dict) or report.get("status") != "backed_up"
            or report.get("hub_id") != policy["expected_hub_id"]
            or report.get("origin") != policy["expected_origin"]
            or report.get("key_outside_backup") is not True
        ):
            raise _fail("capture", "invalid", EXIT_INVALID)
        if (
            report.get("active_claims") != [] or report.get("uncertain_deliveries") != []
            or report.get("pending_notifications") != 0
        ):
            raise _fail("capture", "deferred", EXIT_DEFERRED)
        try:
            entries = sorted(entry.name for entry in snapshot.iterdir())
        except OSError:
            raise _fail("capture", "io", EXIT_IO) from None
        if entries != ["hub.sqlite3", "manifest.json"]:
            raise _fail("capture", "integrity", EXIT_INTEGRITY)
        _, saved_config = _read_input_bytes(
            config_copy, step="capture", max_bytes=MAX_CONFIG_BYTES, kind="private",
        )
        if saved_config != config_bytes:
            raise _fail("capture", "integrity", EXIT_INTEGRITY)
        _, manifest_raw = _read_input_bytes(
            snapshot / "manifest.json", step="capture", max_bytes=MAX_SMALL_BYTES, kind="private",
        )
        manifest = _parse_json_bytes(manifest_raw, step="capture")
        if (
            not isinstance(manifest, dict)
            or manifest.get("config_sha256") != _sha256_bytes(saved_config)
            or manifest.get("image_file") != "hub.sqlite3"
            or not isinstance(manifest.get("image_sha256"), str)
            or type(manifest.get("image_bytes")) is not int or manifest["image_bytes"] <= 0
            or manifest["image_bytes"] > policy["max_bytes"]
        ):
            raise _fail("capture", "integrity", EXIT_INTEGRITY)
        backup_meta = manifest.get("config_backup")
        if backup_meta is not None and (
            not isinstance(backup_meta, dict)
            or backup_meta.get("sha256") != _sha256_bytes(saved_config)
        ):
            raise _fail("capture", "integrity", EXIT_INTEGRITY)
        try:
            db_status = os.lstat(snapshot / "hub.sqlite3")
        except OSError:
            raise _fail("capture", "io", EXIT_IO) from None
        if (
            not stat.S_ISREG(db_status.st_mode) or db_status.st_nlink != 1
            or db_status.st_uid != os.geteuid() or stat.S_IMODE(db_status.st_mode) != 0o600
            or db_status.st_size != manifest["image_bytes"]
        ):
            raise _fail("capture", "integrity", EXIT_INTEGRITY)
        returncode, output = _run_command(
            [
                cli, "--config", str(policy["config_file"]), "hub", "restore",
                "--from", str(snapshot), "--stage", str(unused_stage),
                "--expected-hub-id", policy["expected_hub_id"],
                "--expected-origin", policy["expected_origin"], "--check-only",
            ],
            timeout=COMMAND_TIMEOUT, step="capture",
        )
        if returncode != 0:
            raise _fail("capture", "io", EXIT_IO)
        check_report = _parse_json_bytes(output, step="capture")
        if (
            not isinstance(check_report, dict) or check_report.get("status") != "checked"
            or check_report.get("check_only") is not True
            or check_report.get("hub_id") != policy["expected_hub_id"]
            or check_report.get("origin") != policy["expected_origin"]
            or os.path.lexists(unused_stage)
        ):
            raise _fail("capture", "integrity", EXIT_INTEGRITY)
        _, current_config = _read_input_bytes(
            policy["config_file"], step="capture", max_bytes=MAX_CONFIG_BYTES, kind="config",
        )
        if current_config != config_bytes:
            raise _fail("capture", "integrity", EXIT_INTEGRITY)
        if shared_path is not None:
            _, current_shared = _read_input_bytes(
                shared_path, step="capture", max_bytes=MAX_SMALL_BYTES, kind="public",
            )
            if current_shared != shared_bytes:
                raise _fail("capture", "integrity", EXIT_INTEGRITY)
        members: list[tuple[str, bytes | Path]] = [
            ("snapshot/hub.sqlite3", snapshot / "hub.sqlite3"),
            ("snapshot/manifest.json", manifest_raw),
            ("hub-config.json", saved_config),
        ]
        if shared_bytes is not None:
            members.append(("shared-profiles.json", shared_bytes))
        ciphertext = _encrypt_members(
            stage_root, age_bin, policy["hub_recipient"], members,
            max_bytes=policy["max_bytes"], timeout=AGE_TIMEOUT,
        )
        _publish_capture(
            ciphertext, export_root=export_root, role="hub", sequence=sequence,
            stage_root=stage_root, max_bytes=policy["max_bytes"],
        )
    finally:
        os.close(lock_descriptor)
        if ciphertext is not None:
            try:
                ciphertext.unlink()
            except OSError:
                pass
        if work is not None:
            shutil.rmtree(work, ignore_errors=True)


def _capture_dispatcher(
    *, policy_path: Path, cli: str, age_bin: str, export_root: Path, stage_root: Path,
) -> None:
    policy = _load_role_policy("dispatcher", policy_path)
    _, config_bytes, inputs, _ = _validate_dispatcher_inputs(policy, cli)
    _validate_recipient_with_age(age_bin, policy["dispatcher_recipient"], "capture")
    _require_private_dir(stage_root, "capture")
    lock_descriptor = _acquire_capture_lock(stage_root)
    ciphertext: Path | None = None
    try:
        published_dir = export_root / "published"
        sequence = _next_capture_sequence(published_dir, "dispatcher", stage_root)
        _, current_config = _read_input_bytes(
            policy["config_file"], step="capture", max_bytes=MAX_CONFIG_BYTES, kind="config",
        )
        if current_config != config_bytes:
            raise _fail("capture", "integrity", EXIT_INTEGRITY)
        for _, (path, expected) in inputs.items():
            _, current = _read_input_bytes(
                path, step="capture", max_bytes=MAX_SMALL_BYTES, kind="public",
            )
            if current != expected:
                raise _fail("capture", "integrity", EXIT_INTEGRITY)
        members: list[tuple[str, bytes | Path]] = [
            ("node-config.json", config_bytes),
            ("ssh-known-hosts", inputs["ssh-known-hosts"][1]),
        ]
        if "profiles.json" in inputs:
            members.append(("profiles.json", inputs["profiles.json"][1]))
        if "node-ca.pem" in inputs:
            members.append(("node-ca.pem", inputs["node-ca.pem"][1]))
        ciphertext = _encrypt_members(
            stage_root, age_bin, policy["dispatcher_recipient"], members,
            max_bytes=policy["max_bytes"], timeout=AGE_TIMEOUT,
        )
        _publish_capture(
            ciphertext, export_root=export_root, role="dispatcher", sequence=sequence,
            stage_root=stage_root, max_bytes=policy["max_bytes"],
        )
    finally:
        os.close(lock_descriptor)
        if ciphertext is not None:
            try:
                ciphertext.unlink()
            except OSError:
                pass


def _capture_source(
    instance: str, *, policy_path: Path, cli: str, age_bin: str, export_root: Path,
    stage_root: Path, runtime_dir: Path, window_enabled: Path, now: float | None = None,
) -> str:
    if instance == "hub-preflight":
        _capture_hub_preflight(
            policy_path=policy_path, cli=cli, age_bin=age_bin, export_root=export_root,
            stage_root=stage_root, runtime_dir=runtime_dir,
            window_enabled=window_enabled, now=now,
        )
    elif instance == "hub":
        _capture_hub(
            policy_path=policy_path, cli=cli, age_bin=age_bin, export_root=export_root,
            stage_root=stage_root, runtime_dir=runtime_dir,
        )
    elif instance == "dispatcher":
        _capture_dispatcher(
            policy_path=policy_path, cli=cli, age_bin=age_bin,
            export_root=export_root, stage_root=stage_root,
        )
    else:
        raise _fail("args", "invalid", EXIT_INVALID)
    return instance


def run_capture(
    instance: str, *, policy_path: Path | None = None, cli: str = CLI_BIN,
    age_bin: str = AGE_BIN, export_root: Path | None = None, stage_root: Path | None = None,
    runtime_dir: Path | None = None, window_enabled: Path = WINDOW_ENABLED,
    now: float | None = None,
) -> int:
    role = "dispatcher" if instance == "dispatcher" else "hub"
    if instance not in ("hub-preflight", "hub", "dispatcher"):
        sys.stdout.write(_format_record(role, "args", "invalid"))
        return EXIT_INVALID
    if policy_path is None:
        policy_path = DISPATCHER_POLICY if role == "dispatcher" else HUB_POLICY
    if export_root is None:
        export_root = EXPORT_ROOT / role
    if stage_root is None:
        stage_root = STAGE_ROOT / role
    if runtime_dir is None:
        runtime_dir = CAPTURE_RUNTIME_ROOT / f"bb-capture-{instance}"
    try:
        _capture_source(
            instance, policy_path=policy_path, cli=cli, age_bin=age_bin,
            export_root=export_root, stage_root=stage_root, runtime_dir=runtime_dir,
            window_enabled=window_enabled, now=now,
        )
    except ArchiveFailure as error:
        sys.stdout.write(_format_record(role, error.step, error.result))
        return error.code
    except Exception:
        sys.stdout.write(_format_record(role, "internal", "uncertain"))
        return EXIT_UNCERTAIN
    step = "preflight" if instance == "hub-preflight" else "capture"
    sys.stdout.write(_format_record(role, step, "ok"))
    return EXIT_OK


def _rename_no_replace(source: Path, destination: Path) -> None:
    libc = ctypes.CDLL(None, use_errno=True)
    function = getattr(libc, "renameat2", None)
    if function is None:
        if os.path.lexists(destination):
            raise FileExistsError(errno.EEXIST, os.strerror(errno.EEXIST), str(destination))
        os.rename(source, destination)
        return
    function.argtypes = [
        ctypes.c_int, ctypes.c_char_p, ctypes.c_int, ctypes.c_char_p, ctypes.c_uint,
    ]
    function.restype = ctypes.c_int
    if function(-100, os.fsencode(source), -100, os.fsencode(destination), 1) == 0:
        return
    error = ctypes.get_errno()
    if error in (errno.EEXIST, errno.ENOTEMPTY):
        raise FileExistsError(error, os.strerror(error), str(destination))
    raise OSError(error, os.strerror(error), str(destination))


def _decrypt_age_to_file(
    age_bin: str, identity: Path, archive: Path, destination: Path,
    *, max_bytes: int, timeout: float,
) -> None:
    try:
        descriptor = os.open(
            destination, os.O_WRONLY | os.O_CREAT | os.O_EXCL | _NOFOLLOW | _CLOEXEC, 0o600,
        )
        os.fchmod(descriptor, 0o600)
    except OSError:
        raise _fail("unpack", "io", EXIT_IO) from None
    limit = max_bytes + 1

    def configure_child() -> None:
        os.umask(0o077)
        resource.setrlimit(resource.RLIMIT_FSIZE, (limit, limit))

    try:
        try:
            process = subprocess.Popen(
                [age_bin, "--decrypt", "-i", str(identity), str(archive)],
                stdin=subprocess.DEVNULL, stdout=descriptor, stderr=subprocess.DEVNULL,
                env=_sanitized_env(), start_new_session=True, close_fds=True,
                preexec_fn=configure_child,
            )
        except (FileNotFoundError, PermissionError):
            raise _fail("unpack", "invalid", EXIT_INVALID) from None
        except OSError:
            raise _fail("unpack", "io", EXIT_IO) from None
        finally:
            os.close(descriptor)
            descriptor = -1
        try:
            try:
                returncode = process.wait(timeout=timeout)
            except subprocess.TimeoutExpired:
                _kill_process_group(process)
                raise _fail("unpack", "io", EXIT_IO) from None
        finally:
            if process.poll() is None:
                _kill_process_group(process)
        if returncode != 0:
            raise _fail("unpack", "integrity", EXIT_INTEGRITY)
    except BaseException:
        if descriptor >= 0:
            os.close(descriptor)
        raise


def _parse_tar_octal(field: bytes, *, step: str) -> int:
    cleaned = field.strip(b"\x00 ")
    if not cleaned:
        return 0
    if any(byte < 0x30 or byte > 0x37 for byte in cleaned):
        raise _fail(step, "integrity", EXIT_INTEGRITY)
    try:
        return int(cleaned.decode("ascii"), 8)
    except ValueError:
        raise _fail(step, "integrity", EXIT_INTEGRITY) from None


def _extract_tar(
    archive_path: Path, stage_dir: Path, allowed_limits: dict[str, int], *, step: str,
) -> set[str]:
    seen: set[str] = set()
    total = 0
    ended = False
    try:
        with archive_path.open("rb") as source:
            while True:
                header = source.read(512)
                if len(header) == 0:
                    break
                if len(header) != 512:
                    raise _fail(step, "integrity", EXIT_INTEGRITY)
                if header == b"\x00" * 512:
                    if source.read(512) != b"\x00" * 512:
                        raise _fail(step, "integrity", EXIT_INTEGRITY)
                    remainder = 0
                    while True:
                        chunk = source.read(65536)
                        if not chunk:
                            break
                        if any(chunk):
                            raise _fail(step, "integrity", EXIT_INTEGRITY)
                        remainder += len(chunk)
                    if remainder % 512:
                        raise _fail(step, "integrity", EXIT_INTEGRITY)
                    ended = True
                    break
                try:
                    stored_checksum = _parse_tar_octal(header[148:156], step=step)
                except ArchiveFailure:
                    raise
                computed = sum(header[:148]) + sum(b" " * 8) + sum(header[156:])
                if stored_checksum != computed:
                    raise _fail(step, "integrity", EXIT_INTEGRITY)
                name_field = header[0:100].split(b"\x00", 1)[0]
                prefix = header[345:500].split(b"\x00", 1)[0]
                raw_name = prefix + b"/" + name_field if prefix else name_field
                try:
                    name = raw_name.decode("ascii")
                except UnicodeDecodeError:
                    raise _fail(step, "integrity", EXIT_INTEGRITY) from None
                if name not in allowed_limits or name in seen:
                    raise _fail(step, "integrity", EXIT_INTEGRITY)
                if header[156:157] not in (b"0", b"\x00"):
                    raise _fail(step, "integrity", EXIT_INTEGRITY)
                if header[257:263] != b"ustar\x00" or header[263:265] != b"00":
                    raise _fail(step, "integrity", EXIT_INTEGRITY)
                size = _parse_tar_octal(header[124:136], step=step)
                if size < 0 or size > allowed_limits[name]:
                    raise _fail(step, "integrity", EXIT_INTEGRITY)
                total += size
                if total > UNPACK_MAX_TOTAL_BYTES:
                    raise _fail(step, "integrity", EXIT_INTEGRITY)
                parts = Path(name).parts
                if any(part in ("", ".", "..") for part in parts):
                    raise _fail(step, "integrity", EXIT_INTEGRITY)
                parent = stage_dir.joinpath(*parts[:-1])
                if parent != stage_dir:
                    try:
                        os.mkdir(parent, 0o700)
                        os.chmod(parent, 0o700)
                    except FileExistsError:
                        try:
                            info = os.lstat(parent)
                        except OSError:
                            raise _fail(step, "integrity", EXIT_INTEGRITY) from None
                        if not stat.S_ISDIR(info.st_mode) or stat.S_ISLNK(info.st_mode):
                            raise _fail(step, "integrity", EXIT_INTEGRITY)
                    except OSError:
                        raise _fail(step, "io", EXIT_IO) from None
                destination = stage_dir / name
                try:
                    output = os.open(
                        destination, os.O_WRONLY | os.O_CREAT | os.O_EXCL | _NOFOLLOW | _CLOEXEC,
                        0o600,
                    )
                    os.fchmod(output, 0o600)
                except OSError:
                    raise _fail(step, "integrity", EXIT_INTEGRITY) from None
                try:
                    remaining = size
                    while remaining > 0:
                        chunk = source.read(min(CHUNK_SIZE, remaining))
                        if not chunk:
                            raise _fail(step, "integrity", EXIT_INTEGRITY)
                        _write_all(output, chunk)
                        remaining -= len(chunk)
                    padding = (-size) % 512
                    if padding:
                        pad = source.read(padding)
                        if len(pad) != padding or any(pad):
                            raise _fail(step, "integrity", EXIT_INTEGRITY)
                    os.fsync(output)
                except ArchiveFailure:
                    os.close(output)
                    raise
                except OSError:
                    os.close(output)
                    raise _fail(step, "io", EXIT_IO) from None
                os.close(output)
                seen.add(name)
    except ArchiveFailure:
        raise
    except OSError:
        raise _fail(step, "io", EXIT_IO) from None
    if not ended:
        raise _fail(step, "integrity", EXIT_INTEGRITY)
    return seen


def _staged_bytes(path: Path, *, step: str, max_bytes: int) -> bytes:
    return _read_checked(
        path, step=step, max_bytes=max_bytes, missing_code=EXIT_INTEGRITY,
        missing_result="integrity", nlink_one=True,
    )


def _validate_unpacked_hub(stage_dir: Path) -> None:
    config_raw = _staged_bytes(stage_dir / "hub-config.json", step="unpack", max_bytes=MAX_CONFIG_BYTES)
    config = _parse_json_bytes(config_raw, step="unpack", code=EXIT_INTEGRITY, result="integrity")
    if not isinstance(config, dict) or config.get("mode") != "hub" or not isinstance(config.get("hub"), dict):
        raise _fail("unpack", "integrity", EXIT_INTEGRITY)
    hub = config["hub"]
    origin = _canonical_origin(hub.get("origin"), "unpack", EXIT_INTEGRITY)
    if not isinstance(hub.get("key_file"), str) or not hub.get("key_file"):
        raise _fail("unpack", "integrity", EXIT_INTEGRITY)
    manifest_raw = _staged_bytes(
        stage_dir / "snapshot" / "manifest.json", step="unpack", max_bytes=MAX_SMALL_BYTES,
    )
    manifest = _parse_json_bytes(manifest_raw, step="unpack", code=EXIT_INTEGRITY, result="integrity")
    if not isinstance(manifest, dict):
        raise _fail("unpack", "integrity", EXIT_INTEGRITY)
    if (
        manifest.get("config_sha256") != _sha256_bytes(config_raw)
        or manifest.get("origin") != origin
        or not isinstance(manifest.get("hub_id"), str) or not manifest.get("hub_id")
        or not isinstance(manifest.get("image_sha256"), str)
        or type(manifest.get("image_bytes")) is not int or manifest["image_bytes"] <= 0
        or not isinstance(manifest.get("config_binding_sha256"), str)
    ):
        raise _fail("unpack", "integrity", EXIT_INTEGRITY)
    image_size, image_digest = _hash_checked(
        stage_dir / "snapshot" / "hub.sqlite3", step="unpack",
        max_bytes=DEFAULT_MAX_BYTES, missing_code=EXIT_INTEGRITY,
        missing_result="integrity", nlink_one=True,
    )
    if image_size != manifest["image_bytes"] or image_digest != manifest["image_sha256"]:
        raise _fail("unpack", "integrity", EXIT_INTEGRITY)
    configured_shared = hub.get("shared_profiles_file")
    shared_path = stage_dir / "shared-profiles.json"
    if configured_shared is not None:
        if not isinstance(configured_shared, str) or not configured_shared or not shared_path.is_file():
            raise _fail("unpack", "integrity", EXIT_INTEGRITY)
        shared_raw = _staged_bytes(shared_path, step="unpack", max_bytes=MAX_SMALL_BYTES)
        _validate_profiles_json(shared_raw, step="unpack", code=EXIT_INTEGRITY)
    elif shared_path.exists():
        raise _fail("unpack", "integrity", EXIT_INTEGRITY)


def _validate_unpacked_dispatcher(stage_dir: Path) -> None:
    config_raw = _staged_bytes(stage_dir / "node-config.json", step="unpack", max_bytes=MAX_CONFIG_BYTES)
    config = _parse_json_bytes(config_raw, step="unpack", code=EXIT_INTEGRITY, result="integrity")
    if not isinstance(config, dict) or config.get("mode") != "remote" or not isinstance(config.get("remote"), dict):
        raise _fail("unpack", "integrity", EXIT_INTEGRITY)
    remote = config["remote"]
    _canonical_origin(remote.get("origin"), "unpack", EXIT_INTEGRITY)
    if not isinstance(remote.get("credential_file"), str) or not remote.get("credential_file"):
        raise _fail("unpack", "integrity", EXIT_INTEGRITY)
    known_raw = _staged_bytes(stage_dir / "ssh-known-hosts", step="unpack", max_bytes=MAX_SMALL_BYTES)
    _validate_known_hosts(known_raw, step="unpack", code=EXIT_INTEGRITY)
    profiles = stage_dir / "profiles.json"
    if profiles.exists():
        _validate_profiles_json(
            _staged_bytes(profiles, step="unpack", max_bytes=MAX_SMALL_BYTES),
            step="unpack", code=EXIT_INTEGRITY,
        )
    ca_path = stage_dir / "node-ca.pem"
    configured_ca = remote.get("ca_file")
    if configured_ca is not None:
        if not isinstance(configured_ca, str) or not configured_ca or not ca_path.is_file():
            raise _fail("unpack", "integrity", EXIT_INTEGRITY)
        _validate_ca_certificate(
            _staged_bytes(ca_path, step="unpack", max_bytes=MAX_SMALL_BYTES),
            step="unpack", code=EXIT_INTEGRITY,
        )
    elif ca_path.exists():
        raise _fail("unpack", "integrity", EXIT_INTEGRITY)


def _prepare_unpack_paths(out: Path, archive: Path, identity: Path) -> Path:
    out_path = _lexical_absolute(out, "unpack")
    archive_path = _lexical_absolute(archive, "unpack")
    identity_path = _lexical_absolute(identity, "unpack")
    for path in (archive_path, identity_path):
        if out_path == path or out_path in path.parents or path in out_path.parents:
            raise _fail("unpack", "invalid", EXIT_INVALID)
    if os.path.lexists(out_path):
        raise _fail("unpack", "invalid", EXIT_INVALID)
    parent = out_path.parent
    if not os.path.lexists(parent):
        try:
            os.makedirs(parent, mode=0o700, exist_ok=True)
            os.chmod(parent, 0o700)
        except OSError:
            raise _fail("unpack", "io", EXIT_IO) from None
    _check_parent_chain(out_path, "unpack")
    try:
        status = os.lstat(parent)
    except OSError:
        raise _fail("unpack", "invalid", EXIT_INVALID) from None
    if (
        not stat.S_ISDIR(status.st_mode) or stat.S_ISLNK(status.st_mode)
        or status.st_uid != os.geteuid() or stat.S_IMODE(status.st_mode) & 0o077
    ):
        raise _fail("unpack", "invalid", EXIT_INVALID)
    return out_path


def _unpack_archive(
    role: str, archive_path: Path, identity_path: Path, out_path: Path, *,
    age_bin: str = AGE_BIN, timeout: float = AGE_TIMEOUT,
) -> None:
    if role not in ROLES:
        raise _fail("args", "invalid", EXIT_INVALID)
    out_path = _prepare_unpack_paths(out_path, archive_path, identity_path)
    archive = _lexical_absolute(archive_path, "unpack")
    _check_parent_chain(archive, "unpack")
    try:
        archive_status = os.lstat(archive)
    except OSError:
        raise _fail("unpack", "invalid", EXIT_INVALID) from None
    if (
        not stat.S_ISREG(archive_status.st_mode) or stat.S_ISLNK(archive_status.st_mode)
        or archive_status.st_nlink != 1
        or archive_status.st_uid not in (0, os.geteuid())
        or stat.S_IMODE(archive_status.st_mode) & 0o022
        or archive_status.st_size <= 0
        or archive_status.st_size > UNPACK_MAX_TOTAL_BYTES + MAX_SMALL_BYTES
    ):
        raise _fail("unpack", "invalid", EXIT_INVALID)
    identity, identity_raw = _read_input_bytes(
        identity_path, step="unpack", max_bytes=MAX_IDENTITY_BYTES, kind="identity",
    )
    try:
        identity_text = identity_raw.decode("ascii")
    except UnicodeDecodeError:
        raise _fail("unpack", "integrity", EXIT_INTEGRITY) from None
    identity_lines = [
        line.strip() for line in identity_text.splitlines()
        if line.strip() and not line.strip().startswith("#")
    ]
    if len(identity_lines) != 1 or not identity_lines[0].startswith("AGE-SECRET-KEY-1"):
        raise _fail("unpack", "integrity", EXIT_INTEGRITY)
    parent = out_path.parent
    work: Path | None = None
    try:
        work = Path(tempfile.mkdtemp(prefix=f".{out_path.name}.tmp-", dir=parent))
        os.chmod(work, 0o700)
        tar_path = work / "archive.tar"
        recovered = work / "recovered"
        os.mkdir(recovered, 0o700)
        _decrypt_age_to_file(
            age_bin, identity, archive, tar_path,
            max_bytes=UNPACK_MAX_TOTAL_BYTES + MAX_SMALL_BYTES, timeout=timeout,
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
        try:
            for directory in (recovered, recovered / "snapshot"):
                if directory.is_dir():
                    _sync_dir(directory)
        except OSError:
            raise _fail("unpack", "io", EXIT_IO) from None
        try:
            _rename_no_replace(recovered, out_path)
        except FileExistsError:
            raise _fail("unpack", "invalid", EXIT_INVALID) from None
        except OSError:
            raise _fail("unpack", "io", EXIT_IO) from None
        try:
            _sync_dir(parent)
        except OSError:
            raise _fail("unpack", "uncertain", EXIT_UNCERTAIN) from None
    finally:
        if work is not None:
            shutil.rmtree(work, ignore_errors=True)


def run_unpack(
    arguments: list[str], *, age_bin: str = AGE_BIN, timeout: float = AGE_TIMEOUT,
) -> int:
    role = arguments[1] if len(arguments) > 1 and arguments[1] in ROLES else "hub"
    if (
        len(arguments) != 8 or arguments[0] != "unpack" or arguments[1] not in ROLES
        or arguments[2] != "--archive" or arguments[4] != "--identity" or arguments[6] != "--out"
    ):
        sys.stdout.write(_format_record(role, "args", "invalid"))
        return EXIT_INVALID
    try:
        _unpack_archive(
            arguments[1], Path(arguments[3]), Path(arguments[5]), Path(arguments[7]),
            age_bin=age_bin, timeout=timeout,
        )
    except ArchiveFailure as error:
        sys.stdout.write(_format_record(role, error.step, error.result))
        return error.code
    except Exception:
        sys.stdout.write(_format_record(role, "internal", "uncertain"))
        return EXIT_UNCERTAIN
    sys.stdout.write(_format_record(role, "unpack", "ok"))
    return EXIT_OK


def run_pull(
    role: str, *, state_root: Path = MIRROR_STATE_ROOT,
    policy_path: Path = MIRROR_POLICY, ssh_config: Path = MIRROR_SSH_CONFIG,
    sftp_bin: str = SFTP_BIN, timeout: float = TRANSFER_TIMEOUT,
    remote_published: str = REMOTE_PUBLISHED,
) -> int:
    shown_role = role if role in ROLES else "hub"
    if role not in ROLES:
        sys.stdout.write(_format_record(shown_role, "args", "invalid"))
        return EXIT_INVALID
    try:
        result = _pull_source(
            role, state_root=Path(state_root), policy_path=Path(policy_path),
            ssh_config=Path(ssh_config), sftp_bin=sftp_bin, timeout=timeout,
            remote_published=remote_published,
        )
    except ArchiveFailure as error:
        sys.stdout.write(_format_record(shown_role, error.step, error.result))
        return error.code
    except Exception:
        sys.stdout.write(_format_record(shown_role, "internal", "uncertain"))
        return EXIT_UNCERTAIN
    sys.stdout.write(_format_record(shown_role, "pull", result))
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
    shown_role = arguments[1] if len(arguments) == 2 and arguments[1] in ROLES else "hub"
    sys.stdout.write(_format_record(shown_role, "args", "invalid"))
    return EXIT_INVALID


if __name__ == "__main__":
    sys.exit(main())
