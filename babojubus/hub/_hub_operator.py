"""Local Hub operator authority: the owner-only key and protected output files."""

from __future__ import annotations

import os
import stat
from pathlib import Path

from . import hub_instance
from ..storage._hub_storage import generate_hub_key
from ..configuration.settings import Config
from ..core.errors import BridgeError


def require_hub_operator(config: Config) -> None:
    """Require local access to an owner-only Hub encryption key (POSIX verified)."""
    if config.mode != "hub" or config.hub is None:
        raise BridgeError("HUB_MODE_REQUIRED", "Hub mode configuration is required for this command.")
    if os.name != "posix":
        raise BridgeError(
            "HUB_KEY_PROTECTION_UNSUPPORTED",
            "Hub key ownership and access protection cannot be verified on this platform; use POSIX owner-only key storage.",
        )
    key_path = Path(config.hub.key_file)
    try:
        info = key_path.lstat()
    except FileNotFoundError:
        raise BridgeError("HUB_KEY_MISSING", "Hub encryption key is missing.") from None
    except OSError:
        raise BridgeError("HUB_KEY_INACCESSIBLE", "Hub encryption key is inaccessible.") from None
    if (
        not stat.S_ISREG(info.st_mode) or info.st_uid != os.geteuid()
        or stat.S_IMODE(info.st_mode) != 0o600
    ):
        raise BridgeError(
            "HUB_KEY_PERMISSIONS",
            "Hub encryption key must be a regular owner-only file (mode 0600) owned by the current user.",
        )


def write_protected_output(path: str | os.PathLike[str], payload: bytes) -> str:
    return _write_secret(path, payload, "INVITATION_OUTPUT_FAILED", "invitation output")


def initialize_hub_key(config: Config) -> None:
    """Create the storage key before the first Hub database open."""
    if config.mode != "hub" or config.hub is None:
        raise BridgeError("HUB_MODE_REQUIRED", "Hub mode configuration is required.")
    key = Path(config.hub.key_file)
    database = Path(config.database)
    reserved = [database, *hub_instance.sidecar_paths(config.database)]
    if any(os.path.lexists(path) for path in reserved):
        raise BridgeError("HUB_DATABASE_EXISTS", "Recover the original key for existing Hub state.")
    reserved.extend((hub_instance.hub_state_path(config), hub_instance.hub_lock_path(config)))
    listen = config.hub.listen
    if listen.tls:
        reserved.extend((Path(listen.tls.key_file), Path(listen.tls.cert_file)))
    if listen.unix_socket:
        reserved.append(Path(listen.unix_socket))
    try:
        target = key.resolve()
        paths = [path.resolve() for path in reserved]
    except (RuntimeError, OSError):
        raise BridgeError("HUB_KEY_PATH_CONFLICT", "Cannot resolve Hub storage paths.") from None
    if any(target.is_relative_to(path) or path.is_relative_to(target) for path in paths):
        raise BridgeError("HUB_KEY_PATH_CONFLICT", "Choose a separate Hub key path.")
    _write_secret(key, generate_hub_key(), "HUB_KEY_OUTPUT_FAILED", "Hub key", expected=target)


def _write_secret(
    path: str | os.PathLike[str], payload: bytes, code: str, label: str, *, expected: Path | None = None,
) -> str:
    if os.name != "posix":
        raise BridgeError(code, f"Protected {label} requires owner-only POSIX file permissions.")
    target = Path(path)
    directory = descriptor = None
    try:
        target.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
        directory = os.open(target.parent, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
        parent = os.fstat(directory)
        if parent.st_uid != os.geteuid() or stat.S_IMODE(parent.st_mode) != 0o700:
            raise BridgeError(code, f"Protected {label} directory must be owner-only (0700).")
        if expected is not None and not os.path.samestat(parent, expected.parent.stat()):
            raise BridgeError(code, "Hub key directory changed.")

        descriptor = os.open(
            target.name, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600, dir_fd=directory,
        )
        os.fchmod(descriptor, 0o600)
        info = os.fstat(descriptor)
        if info.st_uid != os.geteuid() or stat.S_IMODE(info.st_mode) != 0o600:
            raise BridgeError(code, f"Protected {label} requires owner-only access (0600).")
        with os.fdopen(descriptor, "wb", closefd=False) as handle:
            handle.write(payload)
            handle.flush()
            os.fsync(descriptor)
        if not os.path.samestat(parent, target.parent.lstat()) or not os.path.samestat(info, target.lstat()):
            raise BridgeError(code, f"Protected {label} path changed.")
    except (OSError, BridgeError) as error:
        if descriptor is not None:
            try:
                current = os.stat(target.name, dir_fd=directory, follow_symlinks=False)
                if os.path.samestat(os.fstat(descriptor), current):
                    os.unlink(target.name, dir_fd=directory)
            except OSError:
                pass
        if isinstance(error, BridgeError):
            raise
        if isinstance(error, FileExistsError):
            raise BridgeError(code, f"Protected {label} path already exists.") from None
        raise BridgeError(code, f"Protected {label} could not be written.") from None
    finally:
        if descriptor is not None:
            os.close(descriptor)
        if directory is not None:
            os.close(directory)
    return str(target)
