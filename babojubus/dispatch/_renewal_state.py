"""Private local renewal state and filesystem primitives beside a node credential."""

from __future__ import annotations

import errno
import json
import os
import re
import stat
import time
from contextlib import contextmanager
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from ..core._encoding import load_unique_json
from ..core._node_protocol import CREDENTIAL_PATTERN

try:
    import fcntl
except ImportError:  # pragma: no cover - non-POSIX
    fcntl = None


_CREDENTIAL_LOCK_NAME = ".babojubus-credential.lock"
_MAX_STATE_BYTES = 16 * 1024
_LOCK_TIMEOUT_SECONDS = 15.0
_ID_PATTERN = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,127}\Z")
_DIGEST_PATTERN = re.compile(r"[0-9a-f]{64}\Z")
_RESERVED_NAME_PATTERNS = (
    re.compile(r"\..+\.renewal\Z"),
    re.compile(r"\..+\.\d+\.[0-9a-f]+\.tmp\Z"),
)
_READY_KEYS = frozenset({
    "v", "state", "config", "origin", "hub_id", "node_id", "generation", "expires_at",
})
_INTENT_KEYS = frozenset({
    "v", "state", "config", "origin", "hub_id", "node_id",
    "from_generation", "old_tag", "candidate",
})


class _LocalCredentialError(ValueError):
    pass


class _CredentialLockBusy(_LocalCredentialError):
    """The credential lock was still held when the bounded wait expired."""


@dataclass(frozen=True)
class RenewalReady:
    config: str
    origin: str
    hub_id: str
    node_id: str
    generation: int
    expires_at: int


@dataclass(frozen=True)
class RenewalIntent:
    config: str
    origin: str
    hub_id: str
    node_id: str
    from_generation: int
    old_tag: str
    candidate: str = field(repr=False)


def _private_parent(path: Path) -> None:
    if os.name != "posix":
        raise _LocalCredentialError("Local credential protection cannot be verified on this platform.")
    parent = path.parent
    try:
        parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    except OSError:
        raise _LocalCredentialError("Local credential directory is unavailable.") from None
    _verify_private_parent(parent)


def _verify_private_parent(parent: Path) -> None:
    if os.name != "posix":
        raise _LocalCredentialError("Local credential protection cannot be verified on this platform.")
    try:
        info = parent.lstat()
    except OSError:
        raise _LocalCredentialError("Local credential directory is unavailable.") from None
    if (
        not stat.S_ISDIR(info.st_mode) or stat.S_ISLNK(info.st_mode)
        or info.st_uid != os.geteuid() or stat.S_IMODE(info.st_mode) != 0o700
    ):
        raise _LocalCredentialError(
            "Local credential directory must be an owner-only private directory (0700).",
        )


def _private_file(path: Path) -> None:
    if os.name != "posix":
        raise _LocalCredentialError("Local credential protection cannot be verified on this platform.")
    try:
        info = path.lstat()
    except FileNotFoundError:
        raise _LocalCredentialError("Local credential file is missing.") from None
    except OSError:
        raise _LocalCredentialError("Local credential file is inaccessible.") from None
    if (
        not stat.S_ISREG(info.st_mode) or stat.S_ISLNK(info.st_mode)
        or info.st_uid != os.geteuid() or stat.S_IMODE(info.st_mode) != 0o600
        or info.st_nlink != 1
    ):
        raise _LocalCredentialError(
            "Local credential file must be an owner-only private regular file (0600).",
        )


def _read_private_bytes(path: Path, *, max_bytes: int) -> bytes | None:
    """Read one private single-link regular file without following symlinks."""
    if os.name != "posix":
        raise _LocalCredentialError("Local credential protection cannot be verified on this platform.")
    flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_CLOEXEC", 0)
    try:
        descriptor = os.open(path, flags)
    except FileNotFoundError:
        return None
    except OSError as error:
        if error.errno == errno.ELOOP:
            raise _LocalCredentialError(
                "Local credential file must be an owner-only private regular file (0600).",
            ) from None
        raise _LocalCredentialError("Local credential file is inaccessible.") from None
    try:
        info = os.fstat(descriptor)
        if (
            not stat.S_ISREG(info.st_mode)
            or info.st_uid != os.geteuid() or stat.S_IMODE(info.st_mode) != 0o600
            or info.st_nlink != 1 or info.st_size > max_bytes
        ):
            raise _LocalCredentialError(
                "Local credential file must be an owner-only private regular file (0600).",
            )
        chunks: list[bytes] = []
        total = 0
        while True:
            chunk = os.read(descriptor, min(64 * 1024, max_bytes + 1 - total))
            if not chunk:
                break
            total += len(chunk)
            if total > max_bytes:
                raise _LocalCredentialError("Local credential file is invalid.")
            chunks.append(chunk)
        return b"".join(chunks)
    finally:
        os.close(descriptor)


def _reserved_credential_name(name: str) -> bool:
    return name == _CREDENTIAL_LOCK_NAME or any(
        pattern.fullmatch(name) for pattern in _RESERVED_NAME_PATTERNS
    )


def _credential_sibling_paths(target: Path) -> tuple[Path, Path]:
    try:
        parent = target.parent.resolve(strict=True)
    except OSError:
        parent = Path(os.path.normpath(os.path.abspath(os.fspath(target.parent))))
    return parent / _CREDENTIAL_LOCK_NAME, parent / f".{target.name}.renewal"


def _credential_lock_path(target: Path) -> Path:
    return _credential_sibling_paths(target)[0]


def _renewal_state_path(target: Path) -> Path:
    return _credential_sibling_paths(target)[1]


def _open_credential_lock(path: Path, *, create: bool) -> int | None:
    if os.name != "posix" or fcntl is None:
        raise _LocalCredentialError("Local credential locking requires POSIX flock.")
    flags = os.O_RDWR | getattr(os, "O_NOFOLLOW", 0)
    try:
        if create:
            try:
                descriptor = os.open(path, flags | os.O_CREAT | os.O_EXCL, 0o600)
                try:
                    os.fchmod(descriptor, 0o600)
                except OSError:
                    os.close(descriptor)
                    raise
            except FileExistsError:
                descriptor = os.open(path, flags)
        else:
            descriptor = os.open(path, flags)
    except FileNotFoundError:
        if not create:
            return None
        raise _LocalCredentialError("Local credential lock file is unavailable.") from None
    except OSError:
        raise _LocalCredentialError("Local credential lock file is unavailable or not private.") from None
    try:
        info = os.fstat(descriptor)
        if (
            not stat.S_ISREG(info.st_mode) or info.st_uid != os.geteuid()
            or stat.S_IMODE(info.st_mode) != 0o600 or info.st_nlink != 1
        ):
            raise _LocalCredentialError(
                "Local credential lock file must be an owner-only private regular file (0600).",
            )
    except BaseException:
        os.close(descriptor)
        raise
    return descriptor


@contextmanager
def _credential_lock(target: Path):
    """Serialize node credential replacement and renewal for one credential path."""
    _private_parent(target)
    lock_path = _credential_lock_path(target)
    descriptor = _open_credential_lock(lock_path, create=True)
    if descriptor is None:  # pragma: no cover - create=True returns a descriptor or raises
        raise _LocalCredentialError("Local credential lock file is unavailable.")
    try:
        deadline = time.monotonic() + _LOCK_TIMEOUT_SECONDS
        while True:
            try:
                fcntl.flock(descriptor, fcntl.LOCK_EX | fcntl.LOCK_NB)
                break
            except BlockingIOError:
                if time.monotonic() >= deadline:
                    raise _CredentialLockBusy("Local credential lock is busy.") from None
                time.sleep(0.02)
            except OSError:
                raise _LocalCredentialError("Local credential lock could not be acquired.") from None
        yield
    finally:
        try:
            fcntl.flock(descriptor, fcntl.LOCK_UN)
        except OSError:
            pass
        os.close(descriptor)


def _sync_directory(parent: Path) -> None:
    try:
        descriptor = os.open(
            parent,
            os.O_RDONLY | getattr(os, "O_DIRECTORY", 0) | getattr(os, "O_NOFOLLOW", 0),
        )
    except OSError:
        raise _LocalCredentialError("Local credential directory could not be synced.") from None
    try:
        os.fsync(descriptor)
    except OSError:
        raise _LocalCredentialError("Local credential directory could not be synced.") from None
    finally:
        os.close(descriptor)


def _write_credential_file(target: Path, payload: bytes, *, replacing: bool) -> None:
    temp = target.with_name(f".{target.name}.{os.getpid()}.{os.urandom(6).hex()}.tmp")
    descriptor = -1
    temp_exists = False
    try:
        descriptor = os.open(temp, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        temp_exists = True
        os.fchmod(descriptor, 0o600)
        info = os.fstat(descriptor)
        if info.st_uid != os.geteuid() or stat.S_IMODE(info.st_mode) != 0o600 or info.st_nlink != 1:
            raise _LocalCredentialError("Local credential protection could not be established.")
        with os.fdopen(descriptor, "wb") as handle:
            descriptor = -1
            handle.write(payload)
            handle.flush()
            os.fsync(handle.fileno())
        if replacing:
            os.replace(temp, target)
            temp_exists = False
        else:
            try:
                os.link(temp, target)
            except FileExistsError:
                raise _LocalCredentialError(
                    "Local credential path appeared before first save; refusing to overwrite it.",
                ) from None
            os.unlink(temp)
            temp_exists = False
        _sync_directory(target.parent)
    except _LocalCredentialError:
        raise
    except OSError:
        message = (
            "Local credential could not be saved atomically."
            if replacing else "Local credential could not be created atomically."
        )
        raise _LocalCredentialError(message) from None
    finally:
        if descriptor >= 0:
            os.close(descriptor)
        if temp_exists:
            try:
                temp.unlink()
            except OSError:
                pass


def _remove_private_file(target: Path, *, missing_ok: bool = True) -> bool:
    try:
        info = target.lstat()
    except FileNotFoundError:
        if missing_ok:
            return False
        raise _LocalCredentialError("Local credential file is missing.") from None
    except OSError:
        raise _LocalCredentialError("Local credential file is inaccessible.") from None
    if (
        not stat.S_ISREG(info.st_mode) or stat.S_ISLNK(info.st_mode)
        or info.st_uid != os.geteuid() or stat.S_IMODE(info.st_mode) != 0o600
        or info.st_nlink != 1
    ):
        raise _LocalCredentialError(
            "Local credential file must be an owner-only private regular file (0600).",
        )
    try:
        target.unlink()
    except FileNotFoundError:
        return False
    except OSError:
        raise _LocalCredentialError("Local credential file could not be removed.") from None
    _sync_directory(target.parent)
    return True


def _checked_binding(
    document: dict[str, Any], *, config: str, origin: str,
) -> tuple[str, str, str, str]:
    binding_config = document.get("config")
    binding_origin = document.get("origin")
    hub_id = document.get("hub_id")
    node_id = document.get("node_id")
    if (
        binding_config != config or binding_origin != origin
        or not isinstance(hub_id, str) or not _ID_PATTERN.fullmatch(hub_id)
        or not isinstance(node_id, str) or not _ID_PATTERN.fullmatch(node_id)
    ):
        raise _LocalCredentialError("Local renewal state does not match this remote configuration.")
    return binding_config, binding_origin, hub_id, node_id


def read_renewal_state(
    target: Path, *, config: str, origin: str,
) -> RenewalReady | RenewalIntent | None:
    parent = target.parent
    try:
        parent.lstat()
    except FileNotFoundError:
        return None
    except OSError:
        raise _LocalCredentialError("Local credential directory is unavailable.") from None
    _verify_private_parent(parent)
    path = _renewal_state_path(target)
    raw = _read_private_bytes(path, max_bytes=_MAX_STATE_BYTES)
    if raw is None:
        return None
    try:
        document = load_unique_json(raw.decode("utf-8"), document="Local renewal state")
    except (UnicodeError, ValueError):
        raise _LocalCredentialError("Local renewal state is invalid.") from None
    if (
        not isinstance(document, dict)
        or type(document.get("v")) is not int or document.get("v") != 1
    ):
        raise _LocalCredentialError("Local renewal state is invalid.")
    config_value, origin_value, hub_id, node_id = _checked_binding(
        document, config=config, origin=origin,
    )
    state = document.get("state")
    if state == "ready":
        if set(document) != _READY_KEYS:
            raise _LocalCredentialError("Local renewal state is invalid.")
        generation = document.get("generation")
        expires_at = document.get("expires_at")
        if (
            type(generation) is not int or generation < 1
            or type(expires_at) is not int or expires_at <= 0 or expires_at >= 10**19
        ):
            raise _LocalCredentialError("Local renewal state is invalid.")
        return RenewalReady(
            config=config_value, origin=origin_value, hub_id=hub_id, node_id=node_id,
            generation=generation, expires_at=expires_at,
        )
    if state == "intent":
        if set(document) != _INTENT_KEYS:
            raise _LocalCredentialError("Local renewal state is invalid.")
        from_generation = document.get("from_generation")
        old_tag = document.get("old_tag")
        candidate = document.get("candidate")
        if (
            type(from_generation) is not int or from_generation < 1
            or not isinstance(old_tag, str) or not _DIGEST_PATTERN.fullmatch(old_tag)
            or not isinstance(candidate, str) or not CREDENTIAL_PATTERN.fullmatch(candidate)
        ):
            raise _LocalCredentialError("Local renewal state is invalid.")
        return RenewalIntent(
            config=config_value, origin=origin_value, hub_id=hub_id, node_id=node_id,
            from_generation=from_generation, old_tag=old_tag, candidate=candidate,
        )
    raise _LocalCredentialError("Local renewal state is invalid.")


def _state_document(state: RenewalReady | RenewalIntent) -> dict[str, Any]:
    if isinstance(state, RenewalReady):
        return {
            "v": 1, "state": "ready", "config": state.config, "origin": state.origin,
            "hub_id": state.hub_id, "node_id": state.node_id,
            "generation": state.generation, "expires_at": state.expires_at,
        }
    if isinstance(state, RenewalIntent):
        return {
            "v": 1, "state": "intent", "config": state.config, "origin": state.origin,
            "hub_id": state.hub_id, "node_id": state.node_id,
            "from_generation": state.from_generation, "old_tag": state.old_tag,
            "candidate": state.candidate,
        }
    raise TypeError("Unsupported renewal state.")


def write_renewal_state(target: Path, state: RenewalReady | RenewalIntent) -> None:
    _private_parent(target)
    path = _renewal_state_path(target)
    payload = json.dumps(
        _state_document(state), ensure_ascii=False, sort_keys=True, separators=(",", ":"),
    ).encode("utf-8")
    if len(payload) > _MAX_STATE_BYTES:
        raise _LocalCredentialError("Local renewal state is too large.")
    try:
        path.lstat()
    except FileNotFoundError:
        replacing = False
    except OSError:
        raise _LocalCredentialError("Local renewal state is inaccessible.") from None
    else:
        _private_file(path)
        replacing = True
    _write_credential_file(path, payload, replacing=replacing)


def remove_renewal_state(target: Path) -> bool:
    try:
        path = _renewal_state_path(target)
    except FileNotFoundError:
        return False
    return _remove_private_file(path)
