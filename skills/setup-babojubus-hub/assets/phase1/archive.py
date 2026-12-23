#!/usr/bin/env python3
"""Durable ciphertext publication and read-only mirror pull."""

from __future__ import annotations

from dataclasses import dataclass
import errno
import fcntl
import hashlib
import json
import os
from pathlib import Path
import re
import resource
import shutil
import signal
import stat
import subprocess
import sys
import tempfile

CONFIG_DIR = Path("/etc/bb")
MIRROR_CONFIG_DIR = CONFIG_DIR / "mirror"
MIRROR_POLICY = CONFIG_DIR / "backup" / "mirror.json"
MIRROR_SSH_CONFIG = MIRROR_CONFIG_DIR / "ssh_config"
MIRROR_STATE_ROOT = Path("/var/lib/bb-mirror")
SFTP_BIN = "/usr/bin/sftp"
REMOTE_PUBLISHED = "/published"

ROLES = ("hub", "dispatcher")
SOURCE_ALIASES = {"hub": "bb-export-hub", "dispatcher": "bb-export-dispatcher"}
DEFAULT_MAX_BYTES = 4 * 1024 * 1024 * 1024
MAX_DESCRIPTOR_BYTES = 256
MAX_POLICY_BYTES = 4096
TRANSFER_TIMEOUT = 600.0
FREE_SPACE_RESERVE_MIN = 256 * 1024 * 1024
EMPTY_MARKER = "empty"
EMPTY_MARKER_BYTES = b"v1\n"
CHUNK_SIZE = 1024 * 1024
SEQUENCE_LIMIT = 10**20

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
) -> int:
    flags = os.O_RDONLY | _NOFOLLOW | _CLOEXEC
    try:
        descriptor = os.open(path, flags)
    except FileNotFoundError:
        raise _fail(step, missing_result, missing_code) from None
    except OSError as error:
        if error.errno in (errno.ELOOP, errno.EISDIR, errno.ENOTDIR):
            raise _fail(step, "integrity", EXIT_INTEGRITY) from None
        raise _fail(step, "io", EXIT_IO) from None
    try:
        status = os.fstat(descriptor)
        if not stat.S_ISREG(status.st_mode):
            raise _fail(step, "integrity", EXIT_INTEGRITY)
        if nlink_one and status.st_nlink != 1:
            raise _fail(step, "integrity", EXIT_INTEGRITY)
        if max_bytes is not None and status.st_size > max_bytes:
            raise _fail(step, "integrity", EXIT_INTEGRITY)
    except BaseException:
        os.close(descriptor)
        raise
    return descriptor


def _read_checked(
    path: Path, *, step: str, max_bytes: int, missing_code: int = EXIT_IO,
    missing_result: str = "io", nlink_one: bool = True,
) -> bytes:
    descriptor = _open_checked(
        path, step=step, max_bytes=max_bytes, missing_code=missing_code,
        missing_result=missing_result, nlink_one=nlink_one,
    )
    try:
        parts: list[bytes] = []
        total = 0
        while True:
            limit = min(CHUNK_SIZE, max_bytes + 1 - total)
            if limit <= 0:
                raise _fail(step, "integrity", EXIT_INTEGRITY)
            try:
                chunk = os.read(descriptor, limit)
            except OSError:
                raise _fail(step, "io", EXIT_IO) from None
            if not chunk:
                break
            total += len(chunk)
            if total > max_bytes:
                raise _fail(step, "integrity", EXIT_INTEGRITY)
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


def _fsync_fd(descriptor: int) -> None:
    os.fsync(descriptor)


def _sync_dir(path: Path) -> None:
    descriptor = os.open(path, os.O_RDONLY | _DIRECTORY | _NOFOLLOW | _CLOEXEC)
    try:
        _fsync_fd(descriptor)
    finally:
        os.close(descriptor)


def _link_noreplace(source: Path, destination: Path) -> None:
    os.link(source, destination)


def _replace_path(source: Path, destination: Path) -> None:
    os.replace(source, destination)


def _write_temp(directory: Path, data: bytes, mode: int, group: int | None = None) -> Path:
    descriptor, name = tempfile.mkstemp(prefix=".tmp-", dir=directory)
    try:
        os.fchmod(descriptor, mode)
        if group is not None and os.fstat(descriptor).st_gid != group:
            os.fchown(descriptor, -1, group)
        _write_all(descriptor, data)
        _fsync_fd(descriptor)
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
    try:
        size, digest = _hash_checked(
            path, step=step, max_bytes=descriptor.size, missing_code=EXIT_INTEGRITY,
            missing_result="integrity", nlink_one=False,
        )
    except ArchiveFailure:
        raise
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
            _fsync_fd(descriptor)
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

    object_path = objects_dir / f"{digest}.age"
    try:
        _link_noreplace(staged_ciphertext, object_path)
        linked = True
    except FileExistsError:
        linked = False
    except OSError:
        raise _fail("publish", "io", EXIT_IO) from None
    if linked:
        try:
            final_status = os.lstat(object_path)
        except OSError:
            raise _fail("publish", "io", EXIT_IO) from None
        if (
            (final_status.st_dev, final_status.st_ino) != identity
            or not stat.S_ISREG(final_status.st_mode)
            or stat.S_IMODE(final_status.st_mode) != 0o640
            or final_status.st_gid != target_gid
        ):
            raise _fail("publish", "integrity", EXIT_INTEGRITY)
    else:
        _verify_object_file(
            object_path, new_descriptor, step="publish",
            required_mode=0o640, required_gid=target_gid,
        )
    try:
        _sync_dir(objects_dir)
    except OSError:
        raise _fail("publish", "io", EXIT_IO) from None

    try:
        temp_head = _write_temp(staged_ciphertext.parent, new_descriptor.raw, 0o640, target_gid)
    except OSError:
        raise _fail("publish", "io", EXIT_IO) from None
    try:
        try:
            _replace_path(temp_head, current_path)
            temp_head = None
        except OSError:
            try:
                current_now = _read_checked(
                    current_path, step="publish", max_bytes=MAX_DESCRIPTOR_BYTES,
                    missing_code=EXIT_INTEGRITY, missing_result="integrity", nlink_one=True,
                )
            except ArchiveFailure:
                current_now = None
            if current_now == new_descriptor.raw:
                raise _fail("publish", "uncertain", EXIT_UNCERTAIN) from None
            raise _fail("publish", "io", EXIT_IO) from None
        try:
            _sync_dir(published_dir)
        except OSError:
            raise _fail("publish", "uncertain", EXIT_UNCERTAIN) from None
    finally:
        if temp_head is not None:
            try:
                os.unlink(temp_head)
            except OSError:
                pass
    return new_descriptor


def _load_policy(path: Path) -> int:
    try:
        raw = _read_checked(
            path, step="policy", max_bytes=MAX_POLICY_BYTES,
            missing_code=EXIT_INVALID, missing_result="invalid", nlink_one=True,
        )
    except ArchiveFailure as error:
        if error.code == EXIT_INTEGRITY:
            raise _fail("policy", "invalid", EXIT_INVALID) from None
        raise
    try:
        status = os.lstat(path)
    except OSError:
        raise _fail("policy", "invalid", EXIT_INVALID) from None
    if (
        not stat.S_ISREG(status.st_mode)
        or status.st_nlink != 1
        or stat.S_IMODE(status.st_mode) & 0o022
    ):
        raise _fail("policy", "invalid", EXIT_INVALID)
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
    flags = os.O_RDONLY | _NOFOLLOW | _CLOEXEC
    try:
        descriptor = os.open(path, flags)
    except FileNotFoundError:
        raise _fail("policy", "invalid", EXIT_INVALID) from None
    except OSError as error:
        if error.errno in (errno.ELOOP, errno.EISDIR, errno.ENOTDIR):
            raise _fail("policy", "invalid", EXIT_INVALID) from None
        raise _fail("policy", "io", EXIT_IO) from None
    try:
        status = os.fstat(descriptor)
    finally:
        os.close(descriptor)
    if (
        not stat.S_ISREG(status.st_mode)
        or status.st_nlink != 1
        or stat.S_IMODE(status.st_mode) & 0o022
    ):
        raise _fail("policy", "invalid", EXIT_INVALID)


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
            _fsync_fd(descriptor)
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


def _prepare_private_file(path: Path) -> None:
    try:
        descriptor = os.open(path, os.O_RDONLY | _NOFOLLOW | _CLOEXEC)
        try:
            status = os.fstat(descriptor)
            if not stat.S_ISREG(status.st_mode) or status.st_nlink != 1:
                raise _fail("publish", "integrity", EXIT_INTEGRITY)
            os.fchmod(descriptor, 0o600)
            _fsync_fd(descriptor)
            verified = os.fstat(descriptor)
            if not stat.S_ISREG(verified.st_mode) or stat.S_IMODE(verified.st_mode) != 0o600:
                raise _fail("publish", "integrity", EXIT_INTEGRITY)
        finally:
            os.close(descriptor)
    except ArchiveFailure:
        raise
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
            _link_noreplace(temp, target)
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
    objects_dir = role_dir / "objects"
    history_dir = role_dir / "history"
    object_path = objects_dir / f"{new_descriptor.digest}.age"
    _prepare_private_file(staged_object)
    try:
        _link_noreplace(staged_object, object_path)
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
        if not stat.S_ISREG(status.st_mode) or stat.S_IMODE(status.st_mode) != 0o600:
            raise _fail("publish", "integrity", EXIT_INTEGRITY)
    else:
        _verify_object_file(
            object_path, new_descriptor, step="publish",
            required_mode=0o600,
        )
    try:
        _sync_dir(objects_dir)
    except OSError:
        raise _fail("publish", "io", EXIT_IO) from None
    if old_descriptor is not None:
        _save_history(history_dir, old_descriptor)
    try:
        temp_head = _write_temp(staged_object.parent, new_descriptor.raw, 0o600)
    except OSError:
        raise _fail("publish", "io", EXIT_IO) from None
    current_path = role_dir / "current"
    try:
        try:
            _replace_path(temp_head, current_path)
            temp_head = None
        except OSError:
            try:
                current_now = _read_checked(
                    current_path, step="publish", max_bytes=MAX_DESCRIPTOR_BYTES,
                    missing_code=EXIT_INTEGRITY, missing_result="integrity", nlink_one=True,
                )
            except ArchiveFailure:
                current_now = None
            if current_now == new_descriptor.raw:
                raise _fail("publish", "uncertain", EXIT_UNCERTAIN) from None
            raise _fail("publish", "io", EXIT_IO) from None
        try:
            _sync_dir(role_dir)
        except OSError:
            raise _fail("publish", "uncertain", EXIT_UNCERTAIN) from None
    finally:
        if temp_head is not None:
            try:
                os.unlink(temp_head)
            except OSError:
                pass
    _clear_empty_marker(role_dir, step="publish")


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
    if len(arguments) != 2 or arguments[0] != "pull" or arguments[1] not in ROLES:
        shown_role = arguments[1] if len(arguments) == 2 and arguments[1] in ROLES else "hub"
        sys.stdout.write(_format_record(shown_role, "args", "invalid"))
        return EXIT_INVALID
    return run_pull(arguments[1])


if __name__ == "__main__":
    sys.exit(main())
