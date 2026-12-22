"""Publish finished maintenance output durably without replacing anything."""

from __future__ import annotations

import ctypes
import errno
import os
from pathlib import Path

from ._maintenance_errors import MaintenanceError, _fail


def sync_path(path: Path, *, directory: bool = False) -> None:
    flags = os.O_RDONLY | (getattr(os, "O_DIRECTORY", 0) if directory else 0)
    descriptor = -1
    try:
        descriptor = os.open(path, flags)
        os.fsync(descriptor)
    except OSError:
        raise _fail("MAINTENANCE_IO", "Maintenance output could not be made durable.") from None
    finally:
        if descriptor >= 0:
            os.close(descriptor)


def _rename_no_replace(source: Path, destination: Path) -> None:
    renameat2 = None
    try:
        libc = ctypes.CDLL(None, use_errno=True)
        renameat2 = libc.renameat2
        renameat2.argtypes = [
            ctypes.c_int, ctypes.c_char_p, ctypes.c_int, ctypes.c_char_p, ctypes.c_uint,
        ]
        renameat2.restype = ctypes.c_int
    except (AttributeError, OSError):
        renameat2 = None
    if renameat2 is not None:
        at_fdcwd = -100
        rename_noreplace = 1
        if renameat2(
            at_fdcwd, os.fsencode(source), at_fdcwd, os.fsencode(destination), rename_noreplace,
        ) == 0:
            return
        error = ctypes.get_errno()
        if error not in (errno.ENOSYS, errno.EINVAL):
            if error in (errno.EEXIST, errno.ENOTEMPTY):
                raise FileExistsError(error, os.strerror(error), str(destination))
            raise OSError(error, os.strerror(error), str(destination))
    # A check followed by POSIX rename can overwrite a concurrently created target.
    if os.name == "nt":
        os.rename(source, destination)
        return
    raise OSError(errno.ENOTSUP, "Atomic no-replace publication is unavailable.")


def publish_no_clobber(staged: Path, final: Path) -> None:
    """Publish a synced file or a complete directory in its final parent."""
    sync_path(staged, directory=staged.is_dir())
    try:
        _rename_no_replace(staged, final)
    except FileExistsError:
        raise _fail("MAINTENANCE_CONFLICT", "Publication target already exists; refusing to overwrite it.") from None
    except OSError:
        raise _fail("MAINTENANCE_IO", "Maintenance output could not be published.") from None
    try:
        sync_path(final.parent, directory=True)
    except MaintenanceError:
        try:
            _rename_no_replace(final, staged)
        except OSError:
            pass
        raise
