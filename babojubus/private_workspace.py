"""POSIX access to private task workspaces and their immediate children."""

import os
import stat
import tempfile
from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path


MANIFEST_NAME = "manifest.json"


def create_task_files(payloads: Sequence[bytes], *, parent: Path | None) -> tuple[Path, ...]:
    """Publish private files in a new directory, rolling back only files we create."""
    parent = Path(tempfile.gettempdir() if parent is None else parent).resolve()
    work = Path(tempfile.mkdtemp(prefix="babojubus-", dir=parent))
    created = []

    def create(path: str, flags: int) -> int:
        descriptor = os.open(path, flags, 0o600)
        created.append(Path(path))
        return descriptor

    try:
        work.chmod(0o700)
        for index, payload in enumerate(payloads, start=1):
            path = work / f"task-{index}.json"
            with open(path, "xb", opener=create) as file:
                os.fchmod(file.fileno(), 0o600)
                if stat.S_IMODE(os.fstat(file.fileno()).st_mode) != 0o600:
                    raise OSError("Could not secure the prepared task file.")
                file.write(payload)
    except BaseException:
        cleanup_failed = False
        for path in created:
            try:
                path.unlink(missing_ok=True)
            except OSError:
                cleanup_failed = True
        try:
            work.rmdir()
        except OSError:
            cleanup_failed = True
        if cleanup_failed:
            raise OSError(f"Could not clean up the incomplete prepared workspace at {work}.") from None
        raise
    return tuple(created)


@dataclass(frozen=True)
class CheckedWork:
    root: Path

    def read_child(self, path: Path, *, label: str, max_bytes: int) -> bytes:
        try:
            info = os.lstat(path)
        except OSError as error:
            raise ValueError(f"Cannot inspect {label}: {error.strerror or error}.") from None
        if stat.S_ISLNK(info.st_mode) or not stat.S_ISREG(info.st_mode):
            raise ValueError(f"{label} must be a regular file (not a symlink).")
        if info.st_uid != os.geteuid():
            raise ValueError(f"{label} must be owned by the current user.")
        if info.st_size > max_bytes:
            raise ValueError(f"{label} exceeds the allowed size.")
        try:
            resolved_parent = path.parent.resolve(strict=True)
        except OSError as error:
            raise ValueError(f"Cannot resolve {label} parent: {error.strerror or error}.") from None
        if resolved_parent != self.root:
            raise ValueError(f"{label} must be directly inside the approved work directory.")
        flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0)
        try:
            descriptor = os.open(path, flags)
        except OSError as error:
            raise ValueError(f"Cannot open {label}: {error.strerror or error}.") from None
        try:
            opened = os.fstat(descriptor)
            if not stat.S_ISREG(opened.st_mode):
                raise ValueError(f"{label} must be a regular file.")
            if opened.st_uid != os.geteuid():
                raise ValueError(f"{label} must be owned by the current user.")
            if opened.st_size > max_bytes:
                raise ValueError(f"{label} exceeds the allowed size.")
            chunks = []
            total = 0
            while True:
                chunk = os.read(descriptor, min(65536, max_bytes + 1 - total))
                if not chunk:
                    break
                chunks.append(chunk)
                total += len(chunk)
                if total > max_bytes:
                    raise ValueError(f"{label} exceeds the allowed size.")
            return b"".join(chunks)
        except OSError as error:
            raise ValueError(f"Cannot read {label}: {error.strerror or error}.") from None
        finally:
            os.close(descriptor)

    def create_manifest_exclusive(self, content: bytes) -> Path:
        path = self.root / MANIFEST_NAME
        try:
            descriptor = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        except FileExistsError:
            raise ValueError(f"Manifest already exists: {path}") from None
        except OSError as error:
            raise ValueError(f"Cannot create manifest: {error.strerror or error}.") from None
        try:
            if hasattr(os, "fchmod"):
                os.fchmod(descriptor, 0o600)
            with os.fdopen(descriptor, "wb") as handle:
                descriptor = -1
                handle.write(content)
        finally:
            if descriptor >= 0:
                os.close(descriptor)
        return path


def inspect_work(work: Path) -> CheckedWork:
    """Check the identity and permissions of an existing work directory."""
    if not work.is_absolute():
        raise ValueError("The work directory must be an absolute path.")
    try:
        before = os.lstat(work)
    except OSError as error:
        raise ValueError(f"Cannot inspect work directory: {error.strerror or error}.") from None
    if stat.S_ISLNK(before.st_mode):
        raise ValueError("The work directory must not be a symlink.")
    if not stat.S_ISDIR(before.st_mode):
        raise ValueError("The work path must be a directory.")
    if before.st_uid != os.geteuid():
        raise ValueError("The work directory must be owned by the current user.")
    if stat.S_IMODE(before.st_mode) & 0o077:
        raise ValueError("The work directory must not grant group or other permissions.")
    resolved = work.resolve(strict=True)
    after = os.lstat(resolved)
    if not stat.S_ISDIR(after.st_mode) or after.st_ino != before.st_ino or after.st_dev != before.st_dev:
        raise ValueError("The work directory identity changed during validation.")
    return CheckedWork(resolved)
