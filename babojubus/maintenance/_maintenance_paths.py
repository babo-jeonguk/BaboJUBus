"""Decide which paths offline maintenance may read, reserve, create and write privately.

Each check is a separate decision that the caller sequences.  An absent destination is
neither authorized for creation nor published here.  Paths are absolute and lexical:
symbolic links are refused, never resolved.
"""

from __future__ import annotations

import os
import shutil
import stat
import tempfile
from collections.abc import Callable, Sequence
from pathlib import Path

from . import _maintenance_publication as publication
from ._maintenance_errors import MaintenanceError, _fail
from ..configuration.settings import Config
from ..hub import hub_instance


def lexical(path: str | os.PathLike[str]) -> Path:
    return Path(os.path.abspath(os.fspath(path)))


def reject_parent_traversal(path: str | os.PathLike[str], label: str) -> None:
    if ".." in Path(os.fspath(path)).parts:
        raise _fail("MAINTENANCE_UNSAFE_PATH", f"{label} path must not contain parent traversal.")


def reject_links(path: Path, label: str) -> None:
    """Refuse a link in any component, root first, even when it dangles."""
    target = lexical(path)
    for component in reversed((target, *target.parents)):
        try:
            info = os.lstat(component)
        except FileNotFoundError:
            continue
        except OSError:
            raise _fail("MAINTENANCE_UNSAFE_PATH", f"{label} path is inaccessible.") from None
        if stat.S_ISLNK(info.st_mode):
            raise _fail("MAINTENANCE_UNSAFE_PATH", f"{label} path must not contain symbolic links.")


def overlaps(first: Path, second: Path) -> bool:
    """Report whether either path is, or lies inside, the other."""
    left, right = lexical(first), lexical(second)
    return left == right or left in right.parents or right in left.parents


def _existing(path: str | os.PathLike[str], label: str, is_kind: Callable[[int], bool], kind: str) -> Path:
    target = lexical(path)
    reject_links(target, label)
    try:
        info = os.lstat(target)
    except FileNotFoundError:
        raise _fail("MAINTENANCE_MISSING", f"{label} is missing.") from None
    except OSError:
        raise _fail("MAINTENANCE_IO", f"{label} is inaccessible.") from None
    if not is_kind(info.st_mode):
        raise _fail("MAINTENANCE_UNSAFE_PATH", f"{label} must be a {kind}.")
    return target


def regular(path: str | os.PathLike[str], label: str) -> Path:
    """Return the lexical path of an existing regular file reached without links."""
    return _existing(path, label, stat.S_ISREG, "regular file")


def directory(path: str | os.PathLike[str], label: str) -> Path:
    """Return the lexical path of an existing directory reached without links."""
    return _existing(path, label, stat.S_ISDIR, "directory")


def read_bounded(path: Path, label: str, limit: int) -> bytes:
    """Read one regular file, checking the opened descriptor again."""
    target = regular(path, label)
    flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_BINARY", 0)
    descriptor = -1
    try:
        descriptor = os.open(target, flags)
        info = os.fstat(descriptor)
        if not stat.S_ISREG(info.st_mode):
            raise _fail("MAINTENANCE_UNSAFE_PATH", f"{label} must be a regular file.")
        if info.st_size > limit:
            raise _fail("MAINTENANCE_INVALID", f"{label} exceeds the allowed size.")
        with os.fdopen(descriptor, "rb", closefd=False) as handle:
            data = handle.read(limit + 1)
        if len(data) > limit:
            raise _fail("MAINTENANCE_INVALID", f"{label} exceeds the allowed size.")
        return data
    except MaintenanceError:
        raise
    except OSError:
        raise _fail("MAINTENANCE_IO", f"{label} could not be read.") from None
    finally:
        if descriptor >= 0:
            os.close(descriptor)


def absent_output(path: Path, label: str) -> None:
    """Refuse a destination that exists or that would adopt a SQLite sidecar."""
    target = lexical(path)
    reject_links(target, label)
    if os.path.lexists(target):
        raise _fail("MAINTENANCE_CONFLICT", f"{label} already exists; refusing to overwrite it.")
    for sidecar in hub_instance.sidecar_paths(target):
        if os.path.lexists(sidecar):
            raise _fail("MAINTENANCE_CONFLICT", f"{label} has a conflicting SQLite sidecar path.")


def distinct_inputs(entries: Sequence[tuple[str, Path]]) -> None:
    """Refuse one file that is named twice, by path or by hardlink."""
    seen_paths: dict[Path, str] = {}
    seen_inodes: dict[tuple[int, int], str] = {}
    for label, raw in entries:
        path = regular(raw, label)
        if path in seen_paths:
            raise _fail("MAINTENANCE_CONFLICT", f"{label} aliases another maintenance input.")
        seen_paths[path] = label
        info = os.stat(path)
        key = (info.st_dev, info.st_ino)
        if key in seen_inodes and info.st_nlink > 1:
            raise _fail("MAINTENANCE_CONFLICT", f"{label} is a hardlink alias of another maintenance input.")
        seen_inodes[key] = label


def outside_inputs(
    output: Path, entries: Sequence[tuple[str, Path]], input_dirs: Sequence[tuple[str, Path]] = (),
) -> None:
    """Refuse an output that would contain an input file or lie inside an input directory."""
    out = lexical(output)
    for _label, raw in entries:
        source = lexical(raw)
        if out == source or out in source.parents:
            raise _fail("MAINTENANCE_CONFLICT", "Output path overlaps a maintenance input.")
    for _label, raw in input_dirs:
        source = lexical(raw)
        if out == source or source in out.parents:
            raise _fail("MAINTENANCE_CONFLICT", "Output path overlaps a maintenance input directory.")


def _reserved_live_paths(config: Config) -> list[tuple[str, Path]]:
    reject_parent_traversal(config.database, "Hub database")
    database = lexical(config.database)
    reserved = [
        ("live Hub database", database),
        ("live Hub instance lock", lexical(hub_instance.hub_lock_path(config))),
    ]
    for sidecar in hub_instance.sidecar_paths(database):
        reserved.append(("live Hub SQLite sidecar", lexical(sidecar)))
    for label, path in reserved:
        reject_links(path, label)
    return reserved


def outside_live(outputs: Sequence[tuple[str, Path]], config: Config) -> None:
    """Reserve the live database, instance lock and sidecars, whether or not they exist."""
    reserved = _reserved_live_paths(config)
    for label, raw in outputs:
        output = lexical(raw)
        reject_links(output, label)
        for reserved_label, reserved_path in reserved:
            if overlaps(output, reserved_path):
                raise _fail(
                    "MAINTENANCE_CONFLICT",
                    f"{label} overlaps the {reserved_label}; reserve live Hub paths and sidecars.",
                )


def safe_sidecars(database: Path, label: str) -> None:
    """Require every existing SQLite sidecar to be a single-link regular file."""
    for sidecar in hub_instance.sidecar_paths(database):
        target = lexical(sidecar)
        reject_links(target, f"{label} SQLite sidecar")
        try:
            info = os.lstat(target)
        except FileNotFoundError:
            continue
        except OSError:
            raise _fail("MAINTENANCE_UNSAFE_PATH", f"{label} SQLite sidecar path is inaccessible.") from None
        if not stat.S_ISREG(info.st_mode):
            raise _fail("MAINTENANCE_UNSAFE_PATH", f"{label} SQLite sidecar path must be a regular file.")
        if info.st_nlink != 1:
            raise _fail("MAINTENANCE_UNSAFE_PATH", f"{label} SQLite sidecar path must not be a hardlink.")


def output_parent(output: Path, *, create: bool) -> Path:
    """Return the output's parent, creating missing directories durably when asked."""
    parent = lexical(output).parent
    reject_links(parent, "Output parent")
    if create:
        missing: list[Path] = []
        cursor = parent
        while not os.path.lexists(cursor):
            missing.append(cursor)
            if cursor.parent == cursor:
                break
            cursor = cursor.parent
        created: list[tuple[Path, os.stat_result]] = []
        try:
            for entry in reversed(missing):
                try:
                    os.mkdir(entry, 0o700)
                    made = True
                except FileExistsError:
                    made = False
                except OSError:
                    raise _fail("MAINTENANCE_IO", "Output parent directory is unavailable.") from None
                try:
                    info = os.lstat(entry)
                except OSError:
                    raise _fail("MAINTENANCE_IO", "Output parent directory is unavailable.") from None
                if stat.S_ISLNK(info.st_mode):
                    raise _fail(
                        "MAINTENANCE_UNSAFE_PATH",
                        "Output parent path must not contain symbolic links.",
                    )
                if not stat.S_ISDIR(info.st_mode):
                    raise _fail("MAINTENANCE_IO", "Output parent directory is unavailable.")
                if made:
                    created.append((entry, info))
                publication.sync_path(entry.parent, directory=True)
        except BaseException:
            for entry, info in reversed(created):
                try:
                    # Another owner may have taken the name since; leave that directory alone.
                    if os.path.samestat(info, os.lstat(entry)):
                        os.rmdir(entry)
                except OSError:
                    pass
            raise
    if not parent.is_dir():
        raise _fail("MAINTENANCE_MISSING", "Output parent directory is missing.")
    reject_links(parent, "Output parent")
    return parent


def write_private(path: Path, data: bytes) -> None:
    """Create one new owner-only file and sync its contents."""
    descriptor = -1
    try:
        descriptor = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        os.fchmod(descriptor, 0o600)
        with os.fdopen(descriptor, "wb") as handle:
            descriptor = -1
            handle.write(data)
            handle.flush()
            os.fsync(handle.fileno())
    except FileExistsError:
        raise _fail("MAINTENANCE_CONFLICT", "Publication target already exists; refusing to overwrite it.") from None
    except OSError:
        raise _fail("MAINTENANCE_IO", "Protected maintenance output could not be written.") from None
    finally:
        if descriptor >= 0:
            os.close(descriptor)


def stage_private(parent: Path, prefix: str, data: bytes) -> Path:
    """Write a synced owner-only temporary file beside its later destination."""
    descriptor = -1
    path: Path | None = None
    try:
        descriptor, name = tempfile.mkstemp(prefix=prefix, dir=str(parent))
        path = Path(name)
        os.fchmod(descriptor, 0o600)
        with os.fdopen(descriptor, "wb") as handle:
            descriptor = -1
            handle.write(data)
            handle.flush()
            os.fsync(handle.fileno())
        return path
    except OSError:
        if path is not None:
            try:
                path.unlink()
            except OSError:
                pass
        raise _fail("MAINTENANCE_IO", "Protected maintenance output could not be written.") from None
    finally:
        if descriptor >= 0:
            os.close(descriptor)


def remove_tree(path: Path) -> None:
    """Remove a private file or tree if possible; a failure is not reported."""
    try:
        if path.is_dir() and not path.is_symlink():
            shutil.rmtree(path)
        elif os.path.lexists(path):
            path.unlink()
    except OSError:
        pass
