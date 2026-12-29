"""User-defined request profiles and the protected profiles catalog loader."""

import errno
import json
import os
import stat
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from json import JSONDecodeError
from pathlib import Path, PurePath
from types import MappingProxyType
from typing import Final, Literal

from pydantic import BaseModel, ConfigDict, Field, ValidationError, field_validator

from ..configuration.settings import Config, resolve_config_path
from ..core._encoding import DuplicateJsonKeyError, load_unique_json
from ..core._model_ids import EffortId, ModelId
from ..core._profile_contract import MAX_PROFILES_BYTES
from ..core._wire_rules import IDENTIFIER
from ..core.errors import PublicBridgeError


Effort = EffortId

DEFAULT_MODEL: Final = "gpt-6.3-astra"
DEFAULT_EFFORT: Final = "high"
MAX_PROFILES: Final = 100
PROFILES_FILENAME: Final = "profiles.json"
_BUILTIN_NAMES: Final = frozenset(("reviewer", "design-checker", "analyst"))


@dataclass(frozen=True)
class ResolvedProfile:
    profile_id: str
    model: ModelId
    effort: Effort
    source: Literal["local", "shared", "builtin"] = "local"


BUILTIN_PROFILES: Final[Mapping[str, ResolvedProfile]] = MappingProxyType({
    name: ResolvedProfile(profile_id=name, model=DEFAULT_MODEL, effort=DEFAULT_EFFORT, source="builtin")
    for name in _BUILTIN_NAMES
})

PROFILES_V1_MIGRATION: Final = (
    "Profiles file version 1 is no longer supported. Migration: retain each profile's model and "
    "effort (default high), remove role, move any intended framing into task instructions, set "
    "version to 2, and validate."
)


class Profile(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True, hide_input_in_errors=True)
    model: ModelId = Field(description="Opaque requested model identifier.")
    effort: Effort = Field(default=DEFAULT_EFFORT, description="Requested reasoning effort.")


class Catalog(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True, hide_input_in_errors=True)
    version: Literal[2]
    profiles: dict[str, Profile]

    @field_validator("version", mode="before")
    @classmethod
    def validate_version(cls, value):
        if type(value) is not int:
            raise ValueError("Expected an integer version.")
        return value

    @field_validator("profiles")
    @classmethod
    def validate_profiles(cls, value: dict[str, Profile]):
        if len(value) > MAX_PROFILES:
            raise ValueError(f"Use at most {MAX_PROFILES} profiles.")
        for profile_id in value:
            if not IDENTIFIER.fullmatch(profile_id):
                raise ValueError("Use 1–80 ASCII letters, digits, dots, underscores or hyphens for profile IDs.")
        return value


def resolve_profiles_path(
    explicit: str | os.PathLike[str] | None = None,
    *,
    config: str | os.PathLike[str] | None = None,
    env: Mapping[str, str] | None = None,
    platform: str | None = None,
    cwd: PurePath | None = None,
    home: PurePath | None = None,
) -> Path | PurePath:
    """Select the profiles catalog path lexically without reading anything."""
    if explicit is not None:
        raw = os.fspath(explicit)
        if not raw.strip() or "\x00" in raw or any(ord(char) < 32 for char in raw):
            raise ValueError("The profiles path must be a non-blank path without control characters.")
        if raw.startswith("~") or not Path(raw).is_absolute():
            raise ValueError("The profiles path must be an absolute path.")
        return Path(raw)
    return resolve_config_path(config, env=env, platform=platform, cwd=cwd, home=home).with_name(PROFILES_FILENAME)


def _validation_reason(error: ValidationError) -> str:
    details = error.errors(include_input=False, include_context=False, include_url=False)
    if details[0]["type"] == "json_invalid":
        return "Profiles file is not valid JSON."
    issues = []
    for issue in details:
        location = issue["loc"]
        if location and location[0] == "version":
            field = "version"
        elif location and location[0] == "profiles":
            if len(location) == 1:
                field = "profiles"
            elif len(location) == 2:
                field = "profiles.<profile>"
            else:
                nested = location[2] if isinstance(location[2], str) and location[2] in Profile.model_fields else None
                field = f"profiles.<profile>.{nested}" if nested else "profiles.<profile>"
        else:
            field = "profiles"
        issue_text = f"{field} ({issue['type']})"
        if issue_text not in issues:
            issues.append(issue_text)
    return "Invalid profiles file fields: " + ", ".join(issues) + "."


def _open_private_catalog_posix(path: Path) -> int:
    directory_flags = os.O_RDONLY | getattr(os, "O_DIRECTORY", 0) | getattr(os, "O_NOFOLLOW", 0)
    try:
        current = os.open("/", directory_flags)
    except OSError as error:
        raise ValueError(f"Cannot open profiles directory: {error.strerror or error}.") from None
    try:
        for part in path.parent.parts[1:]:
            try:
                next_descriptor = os.open(part, directory_flags, dir_fd=current)
            except OSError as error:
                if error.errno in (errno.ELOOP, errno.ENOTDIR):
                    raise ValueError("The profiles path must not contain symlinks.") from None
                if error.errno == errno.ENOENT:
                    raise ValueError(f"Profiles directory not found: {path.parent}.") from None
                raise ValueError(f"Cannot open profiles directory: {error.strerror or error}.") from None
            os.close(current)
            current = next_descriptor
        parent = os.fstat(current)
        if not stat.S_ISDIR(parent.st_mode):
            raise ValueError("The profiles parent must be a directory.")
        if parent.st_uid != os.geteuid():
            raise ValueError("The profiles directory must be owned by the current user.")
        if stat.S_IMODE(parent.st_mode) != 0o700:
            raise ValueError("The profiles directory must have mode 0700.")
        try:
            leaf = os.stat(path.name, dir_fd=current, follow_symlinks=False)
        except FileNotFoundError:
            raise ValueError(f"Profiles file not found: {path}.") from None
        except OSError as error:
            raise ValueError(f"Cannot inspect profiles file: {error.strerror or error}.") from None
        if stat.S_ISLNK(leaf.st_mode):
            raise ValueError("The profiles path must not contain symlinks.")
        if not stat.S_ISREG(leaf.st_mode):
            raise ValueError("The profiles path must be a regular file.")
        if leaf.st_uid != os.geteuid() or stat.S_IMODE(leaf.st_mode) != 0o600:
            raise ValueError("The profiles file must be owned by the current user with mode 0600.")
        flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_NONBLOCK", 0)
        try:
            descriptor = os.open(path.name, flags, dir_fd=current)
        except OSError as error:
            if error.errno == errno.ELOOP:
                raise ValueError("The profiles path must not contain symlinks.") from None
            if error.errno == errno.ENOENT:
                raise ValueError(f"Profiles file not found: {path}.") from None
            if error.errno == errno.EISDIR:
                raise ValueError("The profiles path must be a regular file.") from None
            raise ValueError(f"Cannot open profiles file: {error.strerror or error}.") from None
        try:
            info = os.fstat(descriptor)
            if not stat.S_ISREG(info.st_mode):
                raise ValueError("The profiles path must be a regular file.")
            if info.st_uid != os.geteuid() or stat.S_IMODE(info.st_mode) != 0o600:
                raise ValueError("The profiles file must be owned by the current user with mode 0600.")
            return descriptor
        except BaseException:
            os.close(descriptor)
            raise
    finally:
        os.close(current)


def _open_private_catalog_other(path: Path) -> int:
    for candidate in (*reversed(path.parents), path):
        try:
            info = os.lstat(candidate)
        except FileNotFoundError:
            if candidate == path:
                raise ValueError(f"Profiles file not found: {path}.") from None
            raise ValueError(f"Profiles directory not found: {candidate}.") from None
        except OSError as error:
            raise ValueError(f"Cannot inspect profiles path: {error.strerror or error}.") from None
        if stat.S_ISLNK(info.st_mode):
            raise ValueError("The profiles path must not contain symlinks.")
    info = os.lstat(path)
    if not stat.S_ISREG(info.st_mode):
        raise ValueError("The profiles path must be a regular file.")
    flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0)
    try:
        descriptor = os.open(path, flags)
    except OSError as error:
        raise ValueError(f"Cannot open profiles file: {error.strerror or error}.") from None
    try:
        opened = os.fstat(descriptor)
        if not stat.S_ISREG(opened.st_mode):
            raise ValueError("The profiles path must be a regular file.")
        return descriptor
    except BaseException:
        os.close(descriptor)
        raise


def _read_private_catalog(path: Path) -> bytes:
    if not path.is_absolute():
        raise ValueError("The profiles path must be an absolute path.")
    if any(part == ".." for part in path.parts):
        raise ValueError("The profiles path must not contain '..'.")
    if any(ord(char) < 32 for char in str(path)):
        raise ValueError("The profiles path must not contain control characters.")
    descriptor = (
        _open_private_catalog_posix(path) if os.name == "posix" else _open_private_catalog_other(path)
    )
    try:
        chunks = []
        total = 0
        while True:
            chunk = os.read(descriptor, min(65536, MAX_PROFILES_BYTES + 1 - total))
            if not chunk:
                break
            chunks.append(chunk)
            total += len(chunk)
            if total > MAX_PROFILES_BYTES:
                raise ValueError(f"The profiles file exceeds the allowed size of {MAX_PROFILES_BYTES} bytes.")
        return b"".join(chunks)
    except OSError as error:
        raise ValueError(f"Cannot read profiles file: {error.strerror or error}.") from None
    finally:
        os.close(descriptor)


def load_catalog(path: str | os.PathLike[str]) -> dict[str, ResolvedProfile]:
    """Load a private profiles catalog and return immutable resolved profiles."""
    catalog_path = Path(path)
    data = _read_private_catalog(catalog_path)
    try:
        text = data.decode("utf-8")
    except UnicodeDecodeError:
        raise ValueError("The profiles file must be valid UTF-8.") from None
    try:
        parsed = load_unique_json(text, document="Profiles file")
    except JSONDecodeError:
        raise ValueError("The profiles file is not valid JSON.") from None
    except RecursionError:
        raise ValueError("The profiles file is not valid JSON.") from None
    except DuplicateJsonKeyError:
        raise ValueError("The profiles file contains a duplicate JSON key.") from None
    if isinstance(parsed, dict) and type(parsed.get("version")) is int and parsed["version"] == 1:
        raise ValueError(PROFILES_V1_MIGRATION)
    try:
        catalog = Catalog.model_validate(parsed)
    except ValidationError as error:
        raise ValueError(_validation_reason(error)) from None
    return {
        profile_id: ResolvedProfile(
            profile_id=profile_id, model=profile.model, effort=profile.effort,
        )
        for profile_id, profile in catalog.profiles.items()
    }


def shared_document(path: str | None) -> dict:
    """Publish only the explicitly configured catalog to authenticated nodes."""
    profiles = load_catalog(path) if path is not None else {}
    return {"version": 2, "profiles": {
        name: {"model": p.model, "effort": p.effort} for name, p in profiles.items()
    }}


def _present(path: Path) -> bool:
    try:
        path.lstat()
    except FileNotFoundError:
        return False
    except OSError:
        raise ValueError("Cannot inspect profile or configuration path.") from None
    return True


def _shared_profiles(path: Path, *, optional: bool) -> dict[str, ResolvedProfile]:
    if optional and not _present(path):
        return {}
    config = Config.load_verified(path)
    if config.mode == "standalone":
        return {}
    if config.mode == "hub":
        document = shared_document(config.hub.shared_profiles_file)
    else:
        from . import _node_credential, remote

        destination = _node_credential.bound_destination(config, path)
        document = remote.work_call(config, path, destination, "profiles", {})
    try:
        catalog = Catalog.model_validate(document, strict=True)
        if any("effort" not in p.model_fields_set for p in catalog.profiles.values()):
            raise ValueError
    except ValueError:
        raise PublicBridgeError("REMOTE_HUB_ERROR", "Invalid Hub profiles response.") from None
    return {
        name: ResolvedProfile(name, p.model, p.effort, "shared")
        for name, p in catalog.profiles.items()
    }


def resolve_profiles(
    names: Iterable[str] | None,
    *,
    profiles_file: str | os.PathLike[str] | None = None,
    config: str | os.PathLike[str] | None = None,
    env: Mapping[str, str] | None = None,
    platform: str | None = None,
    cwd: PurePath | None = None,
    home: PurePath | None = None,
) -> dict[str, ResolvedProfile]:
    """Resolve requested names or list all winners (None), reading each layer at most once."""
    ordered: list[str] = []
    for name in (() if names is None else names):
        if not isinstance(name, str) or not IDENTIFIER.fullmatch(name):
            raise ValueError("Use 1–80 ASCII letters, digits, dots, underscores or hyphens for profile IDs.")
        if name not in ordered:
            ordered.append(name)
    if names is not None and not ordered:
        return {}
    path = Path(resolve_config_path(config, env=env, platform=platform, cwd=cwd, home=home))
    local_path = Path(resolve_profiles_path(profiles_file, config=path))
    local = load_catalog(local_path) if profiles_file is not None or _present(local_path) else {}
    shared = {}
    if names is None or any(name not in local for name in ordered):
        implicit = config is None and "BABOJUBUS_CONFIG" not in (os.environ if env is None else env)
        shared = _shared_profiles(path, optional=implicit)
    effective = {**BUILTIN_PROFILES, **shared, **local}
    if names is None:
        return dict(sorted(effective.items()))
    unknown = [name for name in ordered if name not in effective]
    if unknown:
        label = "profile" if len(unknown) == 1 else "profiles"
        raise ValueError(f"Unknown {label}: {', '.join(unknown)}.")
    return {name: effective[name] for name in ordered}


def resolve_profile(
    name: str,
    *,
    profiles_file: str | os.PathLike[str] | None = None,
    config: str | os.PathLike[str] | None = None,
    env: Mapping[str, str] | None = None,
    platform: str | None = None,
    cwd: PurePath | None = None,
    home: PurePath | None = None,
) -> ResolvedProfile:
    return resolve_profiles(
        [name], profiles_file=profiles_file, config=config, env=env, platform=platform, cwd=cwd, home=home,
    )[name]
