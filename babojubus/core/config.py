import json
import os
import re
import stat
import sys
from collections.abc import Mapping
from dataclasses import dataclass, field
from pathlib import Path, PurePath, PurePosixPath, PureWindowsPath
from typing import Annotated, Any, Literal
from urllib.parse import urlsplit

from pydantic import AfterValidator, BaseModel, ConfigDict, Field, ValidationError, field_validator, model_validator

from ._encoding import DuplicateJsonKeyError, load_unique_json
from ._node_protocol import (
    CREDENTIAL_LIFETIME_DEFAULT_DAYS,
    CREDENTIAL_LIFETIME_MAX_DAYS,
    CREDENTIAL_LIFETIME_MIN_DAYS,
)
from ._retention_policy import DEFAULT_COMPLETED_RETENTION, valid_completed_retention
from ._wire_rules import IDENTIFIER, valid_display_name
from .errors import BridgeError, BridgeRejection, PublicBridgeError


CONFIG_OVERRIDE_HINT = "Pass --config PATH or set BABOJUBUS_CONFIG."
MAX_CONFIG_BYTES = 1024 * 1024


def _read_bounded_config(path: Path) -> bytes:
    flags = os.O_RDONLY | getattr(os, "O_NONBLOCK", 0) | getattr(os, "O_BINARY", 0)
    descriptor = os.open(path, flags)
    try:
        info = os.fstat(descriptor)
        if not stat.S_ISREG(info.st_mode):
            raise ValueError("Config must be a regular file.")
        if info.st_size > MAX_CONFIG_BYTES:
            raise ValueError("Config exceeds the allowed size.")
        with os.fdopen(descriptor, "rb", closefd=False) as handle:
            raw = handle.read(MAX_CONFIG_BYTES + 1)
        if len(raw) > MAX_CONFIG_BYTES:
            raise ValueError("Config exceeds the allowed size.")
        return raw
    finally:
        os.close(descriptor)


def _resolve_database_path(value: str, directory: PurePath) -> str:
    """Resolve a database path lexically using the config directory's path flavor."""
    if not value.strip() or "\x00" in value:
        raise ValueError("The database must be a non-blank path without NUL characters.")
    path = type(directory)(value)
    if path.is_absolute():
        return value
    if path.drive or path.root:
        raise ValueError("The database must be an absolute path or a relative path without a drive or root.")
    return str(directory / path)


def _resolve_config_path_value(value: str, directory: PurePath, field: str) -> str:
    """Resolve a private path field lexically relative to the config directory."""
    if not isinstance(value, str) or not value.strip() or "\x00" in value:
        raise ValueError(f"{field} must be a non-blank path without NUL characters.")
    path = type(directory)(value)
    if path.is_absolute():
        return value
    if path.drive or path.root:
        raise ValueError(f"{field} must be an absolute path or a relative path without a drive or root.")
    return str(directory / path)


def canonical_https_origin(value: str) -> str:
    """Return a canonical HTTPS origin without path, query, fragment or credentials."""
    if not isinstance(value, str) or not value or any(ord(char) < 33 for char in value):
        raise ValueError("Expected a canonical HTTPS origin without credentials, path, query or fragment.")
    try:
        parts = urlsplit(value)
        port = parts.port
    except ValueError:
        raise ValueError("Expected a canonical HTTPS origin with a valid port.") from None
    if (
        parts.scheme != "https" or not parts.hostname or parts.username is not None
        or parts.password is not None or parts.query or parts.fragment
        or parts.path not in ("", "/") or value.endswith("?") or value.endswith("#")
        or value.endswith("@")
    ):
        raise ValueError("Expected a canonical HTTPS origin without credentials, path, query or fragment.")
    host = parts.hostname.lower()
    if not host or any(char in host for char in "/\\@?#") or host.endswith("."):
        raise ValueError("Expected a canonical HTTPS origin with a valid hostname.")
    try:
        host = host.encode("idna").decode("ascii")
    except UnicodeError:
        raise ValueError("Expected a canonical HTTPS origin with a valid hostname.") from None
    if ":" in host:
        host = f"[{host}]"
    authority = host if port in (None, 443) else f"{host}:{port}"
    return f"https://{authority}"


def resolve_config_path(
    explicit: str | os.PathLike[str] | None = None,
    *,
    env: Mapping[str, str] | None = None,
    platform: str | None = None,
    cwd: PurePath | None = None,
    home: PurePath | None = None,
) -> PurePath:
    """Select a config path lexically, using a pure path for a non-native path flavor."""
    env = os.environ if env is None else env
    platform = sys.platform if platform is None else platform
    windows = platform == "win32"
    if windows == (sys.platform == "win32"):
        path_type = Path
    else:
        path_type = PureWindowsPath if windows else PurePosixPath

    def home_directory() -> PurePath:
        try:
            directory = path_type(Path.home() if home is None else home)
        except RuntimeError:
            raise ValueError(f"Cannot determine the home directory. {CONFIG_OVERRIDE_HINT}") from None
        if not directory.is_absolute() or "\x00" in str(directory):
            raise ValueError(f"The home directory must be a valid absolute path. {CONFIG_OVERRIDE_HINT}")
        return directory

    raw = os.fspath(explicit) if explicit is not None else env.get("BABOJUBUS_CONFIG")
    if raw is not None:
        source = "--config" if explicit is not None else "BABOJUBUS_CONFIG"
        if not raw.strip() or "\x00" in raw:
            raise ValueError(f"{source} must be a non-blank path without NUL characters. {CONFIG_OVERRIDE_HINT}")
        if raw.startswith("~"):
            separators = ("/", "\\") if windows else ("/",)
            if raw != "~" and raw[1] not in separators:
                raise ValueError(f"{source} only supports ~ for the current user. {CONFIG_OVERRIDE_HINT}")
            directory = home_directory()
            tail = raw[1:].lstrip("".join(separators))
            if not tail:
                return directory
            prefix = str(directory)
            separator = "" if prefix.endswith(separators) else "/"
            return path_type(f"{prefix}{separator}{tail}")

        path = path_type(raw)
        if path.is_absolute():
            return path
        if explicit is None or (windows and (path.drive or path.root)):
            raise ValueError(f"{source} must be an absolute path. {CONFIG_OVERRIDE_HINT}")
        directory = path_type(Path.cwd() if cwd is None else cwd)
        if not directory.is_absolute():
            raise ValueError(f"Cannot anchor --config without an absolute working directory. {CONFIG_OVERRIDE_HINT}")
        return directory / path

    if windows:
        appdata = env.get("APPDATA")
        if appdata:
            base = path_type(appdata)
            if not base.is_absolute() or "\x00" in appdata:
                raise ValueError(f"APPDATA must be an absolute path without NUL characters. {CONFIG_OVERRIDE_HINT}")
        else:
            base = home_directory() / "AppData" / "Roaming"
    elif platform == "darwin":
        base = home_directory() / "Library" / "Application Support"
    else:
        xdg = env.get("XDG_CONFIG_HOME", "")
        if "\x00" in xdg:
            raise ValueError(f"XDG_CONFIG_HOME must not contain NUL characters. {CONFIG_OVERRIDE_HINT}")
        base = path_type(xdg)
        if not base.is_absolute():
            base = home_directory() / ".config"
    return base / "babojubus" / "config.json"


def identifier(value: str) -> str:
    if not IDENTIFIER.fullmatch(value):
        raise BridgeRejection("Use 1–80 letters, digits, dots, underscores or hyphens for IDs.")
    return value


def _optional_identifier(value: str | None) -> str | None:
    return None if value is None else identifier(value)


# A preference may name a Worker that is not registered. Admission decides that, so the ID stays readable.
DefaultWorker = Annotated[str | None, AfterValidator(_optional_identifier)]


def address(value: str) -> str:
    if not re.fullmatch(r"[A-Za-z0-9.!#$%&'*+/=?^_`{|}~-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}", value):
        raise ValueError("Expected one plain email address.")
    return value


class Worker(BaseModel):
    model_config = ConfigDict(extra="forbid")
    token_env: str | None = Field(default=None, pattern=r"^[A-Z_][A-Z0-9_]*$")
    oauth_subject: str | None = Field(default=None, min_length=1)
    dot_email: str | None = None
    owner_email: str | None = None
    # Shown beside the Worker ID. It never selects, authorizes or identifies a Worker.
    display_name: str | None = None

    @field_validator("display_name", mode="before")
    @classmethod
    def validate_display_name(cls, value: Any) -> Any:
        if not valid_display_name(value):
            raise ValueError("Worker display_name must be null or 1–80 plain display characters without @.")
        return value

    @model_validator(mode="after")
    def validate_mail(self):
        if bool(self.dot_email) != bool(self.owner_email):
            raise ValueError("Configure both dot_email and its ChatGPT owner_email.")
        if self.dot_email and self.owner_email:
            domain = address(self.dot_email).lower().split("@")[1]
            if domain != "dotmail.com" and not domain.endswith(".dotmail.com"):
                raise ValueError("Expected a Dot Mail inbox.")
            address(self.owner_email)
        return self


class Smtp(BaseModel):
    model_config = ConfigDict(extra="forbid")
    host: str
    port: int = Field(default=465, ge=1, le=65535)
    implicit_tls: bool = True
    # Each owner uses their own sender account. Values are environment variable names.
    password_env_by_sender: dict[str, str]

    @field_validator("password_env_by_sender")
    @classmethod
    def normalize_senders(cls, senders):
        normalized = {address(sender).lower(): variable for sender, variable in senders.items()}
        if len(normalized) != len(senders):
            raise ValueError("Duplicate SMTP sender.")
        if any(not re.fullmatch(r"[A-Z_][A-Z0-9_]*", name) for name in normalized.values()):
            raise ValueError("SMTP credentials must be environment variable names.")
        return normalized


class OAuth(BaseModel):
    model_config = ConfigDict(extra="forbid")
    issuer: str
    jwks_url: str
    resource_url: str
    scope: str = Field(default="bridge:worker", pattern=r"^[a-zA-Z0-9:_.-]+$")

    @field_validator("issuer", "jwks_url", "resource_url")
    @classmethod
    def validate_https(cls, value):
        url = urlsplit(value)
        if url.scheme != "https" or not url.hostname or url.username or url.password or url.fragment or url.query:
            raise ValueError("OAuth URLs must use HTTPS without credentials, query or fragment.")
        return value

    @field_validator("resource_url")
    @classmethod
    def validate_resource(cls, value):
        if urlsplit(value).path != "/mcp":
            raise ValueError("The public MCP resource URL path must be /mcp.")
        return value


class HubTls(BaseModel):
    model_config = ConfigDict(extra="forbid")
    cert_file: str
    key_file: str


class HubListen(BaseModel):
    model_config = ConfigDict(extra="forbid")
    mode: Literal["direct-tls", "ingress"] = "direct-tls"
    host: str = "127.0.0.1"
    port: int = Field(default=8743, ge=1, le=65535)
    unix_socket: str | None = None
    trusted_upstream: bool = False
    tls: HubTls | None = None

    @field_validator("host")
    @classmethod
    def validate_host(cls, value: str) -> str:
        if not value or value != value.strip() or any(char.isspace() for char in value):
            raise ValueError("Hub listen host must be a non-blank address or hostname.")
        return value

    @model_validator(mode="after")
    def validate_listen(self):
        if self.mode == "direct-tls":
            if self.tls is None:
                raise ValueError("Direct TLS Hub listeners require tls.cert_file and tls.key_file.")
            if self.unix_socket is not None or self.trusted_upstream:
                raise ValueError("A direct TLS Hub listener cannot use unix_socket or trusted_upstream.")
        else:
            if self.tls is not None:
                raise ValueError("An ingress Hub listener must terminate TLS at the trusted ingress, not in tls settings.")
            if not self.trusted_upstream:
                raise ValueError("An ingress Hub listener requires trusted_upstream=true for its isolated upstream.")
            if self.unix_socket is not None:
                if self.unix_socket.strip() == "":
                    raise ValueError("unix_socket must be a non-blank path.")
            elif self.host not in ("127.0.0.1", "::1", "localhost"):
                raise ValueError("An ingress Hub listener requires a loopback host (127.0.0.1, ::1 or localhost) or a unix_socket.")
        return self


class HubSettings(BaseModel):
    model_config = ConfigDict(extra="forbid")
    origin: str
    key_file: str
    shared_profiles_file: str | None = None
    listen: HubListen = Field(default_factory=HubListen)
    node_credential_lifetime_days: int = Field(
        default=CREDENTIAL_LIFETIME_DEFAULT_DAYS,
        ge=CREDENTIAL_LIFETIME_MIN_DAYS,
        le=CREDENTIAL_LIFETIME_MAX_DAYS,
    )

    @field_validator("node_credential_lifetime_days", mode="before")
    @classmethod
    def validate_lifetime_days(cls, value) -> int:
        if (
            isinstance(value, bool) or not isinstance(value, int)
            or not CREDENTIAL_LIFETIME_MIN_DAYS <= value <= CREDENTIAL_LIFETIME_MAX_DAYS
        ):
            raise ValueError(
                "node_credential_lifetime_days must be an integer from "
                f"{CREDENTIAL_LIFETIME_MIN_DAYS} to {CREDENTIAL_LIFETIME_MAX_DAYS}."
            )
        return value

    @field_validator("origin")
    @classmethod
    def validate_origin(cls, value: str) -> str:
        return canonical_https_origin(value)

    @field_validator("key_file")
    @classmethod
    def validate_key_file(cls, value: str) -> str:
        if not value.strip() or "\x00" in value:
            raise ValueError("Hub key_file must be a non-blank path without NUL characters.")
        return value


class ResidualReminderSettings(BaseModel):
    model_config = ConfigDict(extra="forbid")
    enabled: bool = True

    @field_validator("enabled", mode="before")
    @classmethod
    def validate_enabled(cls, value):
        if not isinstance(value, bool):
            raise ValueError("residual_reminder.enabled must be true or false.")
        return value


class RemoteSettings(BaseModel):
    model_config = ConfigDict(extra="forbid")
    origin: str
    ca_file: str | None = None
    credential_file: str
    default_worker: DefaultWorker = None

    @field_validator("origin")
    @classmethod
    def validate_origin(cls, value: str) -> str:
        return canonical_https_origin(value)

    @field_validator("ca_file")
    @classmethod
    def validate_ca_file(cls, value: str | None) -> str | None:
        if value is not None and (not value.strip() or "\x00" in value):
            raise ValueError("Remote ca_file must be a non-blank path without NUL characters.")
        return value

    @field_validator("credential_file")
    @classmethod
    def validate_credential_file(cls, value: str) -> str:
        if not value.strip() or "\x00" in value:
            raise ValueError("Remote credential_file must be a non-blank path without NUL characters.")
        return value


class Config(BaseModel):
    model_config = ConfigDict(extra="forbid")
    mode: Literal["standalone", "hub", "remote"] = "standalone"
    database: str = "state.sqlite3"
    workers: dict[str, Worker] = Field(default_factory=dict)
    default_worker: DefaultWorker = None
    smtp: Smtp | None = None
    oauth: OAuth | None = None
    lease_seconds: int = Field(default=1800, ge=60, le=86400)
    completed_retention: int | None = Field(default=DEFAULT_COMPLETED_RETENTION)
    residual_reminder: ResidualReminderSettings = Field(default_factory=ResidualReminderSettings)
    hub: HubSettings | None = None
    remote: RemoteSettings | None = None

    @field_validator("residual_reminder", mode="before")
    @classmethod
    def validate_residual_reminder(cls, value):
        if isinstance(value, bool):
            return {"enabled": value}
        return value

    @field_validator("completed_retention", mode="before")
    @classmethod
    def validate_completed_retention(cls, value):
        if not valid_completed_retention(value):
            raise ValueError(
                "completed_retention must be a positive integer number of seconds or null to disable.",
            )
        return value

    @model_validator(mode="after")
    def validate_mode_selection(self):
        if self.hub is not None and self.remote is not None:
            raise ValueError("Choose either hub or remote settings, not both.")
        if self.mode == "standalone":
            if self.hub is not None or self.remote is not None:
                raise ValueError("Standalone mode cannot include hub or remote settings.")
            if not self.workers:
                raise ValueError("Register at least one worker.")
        elif self.mode == "hub":
            if self.hub is None:
                raise ValueError("Hub mode requires hub settings.")
            if self.remote is not None:
                raise ValueError("Hub mode cannot include remote settings.")
            if "default_worker" in self.model_fields_set:
                raise ValueError("Hub mode cannot include default_worker; each Dispatcher keeps its own.")
            if not self.workers:
                raise ValueError("Register at least one worker.")
        else:
            if self.remote is None:
                raise ValueError("Remote mode requires remote settings.")
            if self.hub is not None:
                raise ValueError("Remote mode cannot include hub settings.")
            forbidden = sorted(set(self.model_fields_set) & {
                "database", "workers", "default_worker", "smtp", "oauth", "lease_seconds", "completed_retention",
                "residual_reminder",
            })
            if forbidden:
                raise ValueError(
                    "Remote mode cannot include local Hub, Worker or notification settings: "
                    + ", ".join(forbidden) + "."
                )
        for worker_id in self.workers:
            identifier(worker_id)
        for name in ("token_env", "oauth_subject", "dot_email"):
            values = [getattr(worker, name) for worker in self.workers.values() if getattr(worker, name)]
            if name == "dot_email":
                values = [value.lower() for value in values]
            if len(values) != len(set(values)):
                raise ValueError(f"Each worker needs its own {name}.")
        return self

    @field_validator("workers")
    @classmethod
    def validate_workers(cls, workers):
        for worker_id in workers:
            identifier(worker_id)
        return workers

    def _resolve_paths(self, path: Path) -> None:
        if self.mode != "remote":
            self.database = _resolve_database_path(self.database, path.parent)
        if self.hub is not None:
            self.hub.key_file = _resolve_config_path_value(
                self.hub.key_file, path.parent, "hub.key_file",
            )
            if self.hub.shared_profiles_file is not None:
                self.hub.shared_profiles_file = _resolve_config_path_value(
                    self.hub.shared_profiles_file, path.parent, "hub.shared_profiles_file",
                )
            listen = self.hub.listen
            if listen.unix_socket is not None:
                listen.unix_socket = _resolve_config_path_value(
                    listen.unix_socket, path.parent, "hub.listen.unix_socket",
                )
            if listen.tls is not None:
                listen.tls.cert_file = _resolve_config_path_value(
                    listen.tls.cert_file, path.parent, "hub.listen.tls.cert_file",
                )
                listen.tls.key_file = _resolve_config_path_value(
                    listen.tls.key_file, path.parent, "hub.listen.tls.key_file",
                )
        if self.remote is not None:
            self.remote.credential_file = _resolve_config_path_value(
                self.remote.credential_file, path.parent, "remote.credential_file",
            )
            if self.remote.ca_file is not None:
                self.remote.ca_file = _resolve_config_path_value(
                    self.remote.ca_file, path.parent, "remote.ca_file",
                )

    @classmethod
    def load(cls, path: Path) -> "Config":
        try:
            config = cls.model_validate_json(path.read_text(encoding="utf-8"))
        except OSError as error:
            reason = error.strerror or type(error).__name__
        except UnicodeDecodeError:
            reason = "The config file must be UTF-8."
        except ValidationError as error:
            details = error.errors(include_input=False, include_context=False, include_url=False)
            if details[0]["type"] == "json_invalid":
                reason = "Invalid JSON."
            else:
                issues = ", ".join(
                    f"{cls._validation_location(issue['loc'])} ({issue['type']})" for issue in details
                )
                reason = f"Invalid config fields: {issues}."
        else:
            try:
                config._resolve_paths(path)
            except ValueError as error:
                reason = str(error)
            else:
                return config

        raise BridgeError("CONFIG_INVALID", f"Could not load config at {path}: {reason} {CONFIG_OVERRIDE_HINT}")

    @classmethod
    def parse_verified(cls, raw: bytes, path: Path) -> "Config":
        """Validate one bounded config buffer using the supplied path as its context."""
        try:
            document = load_unique_json(raw.decode("utf-8"), document="Config")
        except UnicodeDecodeError:
            reason = "The config file must be UTF-8."
        except DuplicateJsonKeyError:
            reason = "Invalid JSON: duplicate keys are not allowed."
        except (json.JSONDecodeError, RecursionError):
            reason = "Invalid JSON."
        except ValueError as error:
            reason = str(error)
        else:
            try:
                config = cls.model_validate(document)
            except ValidationError as error:
                details = error.errors(include_input=False, include_context=False, include_url=False)
                if details[0]["type"] == "json_invalid":
                    reason = "Invalid JSON."
                else:
                    issues = ", ".join(
                        f"{cls._validation_location(issue['loc'])} ({issue['type']})" for issue in details
                    )
                    reason = f"Invalid config fields: {issues}."
            else:
                try:
                    config._resolve_paths(path)
                except ValueError as error:
                    reason = str(error)
                else:
                    return config

        raise BridgeError("CONFIG_INVALID", f"Could not load config at {path}: {reason} {CONFIG_OVERRIDE_HINT}")

    @classmethod
    def load_verified(cls, path: Path) -> "Config":
        """Load a bounded regular config file with unique JSON keys before verification."""
        try:
            raw = _read_bounded_config(path)
        except OSError as error:
            reason = error.strerror or type(error).__name__
        except ValueError as error:
            reason = str(error)
        else:
            return cls.parse_verified(raw, path)
        raise BridgeError("CONFIG_INVALID", f"Could not load config at {path}: {reason} {CONFIG_OVERRIDE_HINT}")

    @classmethod
    def _validation_location(cls, location: tuple[str | int, ...]) -> str:
        # Dictionary keys and unknown fields in a Pydantic location come from the input.
        if not location or location[0] not in cls.model_fields:
            return "config"
        field, *nested = location
        if field == "workers" and nested:
            field = "workers.<worker>"
            nested = nested[1:]
        model = {
            "workers.<worker>": Worker, "smtp": Smtp, "oauth": OAuth,
            "residual_reminder": ResidualReminderSettings,
            "hub": HubSettings, "remote": RemoteSettings,
        }.get(field)
        if model is not None and nested and nested[0] in model.model_fields:
            return f"{field}.{nested[0]}"
        if field == "hub" and nested and nested[0] == "listen" and len(nested) > 1:
            return f"hub.listen.{nested[1]}"
        if field == "hub" and nested and nested[0] == "listen" and len(nested) > 3:
            return f"hub.listen.{nested[2]}.{nested[3]}"
        return str(field)

    def worker(self, worker_id: str) -> Worker:
        if worker_id not in self.workers:
            raise PublicBridgeError("UNKNOWN_WORKER", "Unknown worker.")
        return self.workers[worker_id]

    def sole_worker(self) -> str:
        """Name the only registered Worker, whether or not it is connected or suspended."""
        if len(self.workers) != 1:
            raise PublicBridgeError("WORKER_REQUIRED", "Several Workers are registered; pass the exact ID of one.")
        return next(iter(self.workers))


@dataclass(frozen=True)
class OAuthWorker:
    worker_id: str
    subject: str | None = field(repr=False)


def oauth_workers(config: Config) -> tuple[OAuthWorker, ...]:
    return tuple(
        OAuthWorker(worker_id, worker.oauth_subject if config.oauth else None)
        for worker_id, worker in config.workers.items()
    )


@dataclass(frozen=True)
class SmtpFacts:
    config: Smtp | None
    sender: str | None
    recipient: str | None
    password_env: str | None

    def credential(self, env: Mapping[str, str]) -> str | None:
        return (env.get(self.password_env) or None) if self.password_env else None


def smtp_facts(config: Config, worker: Worker) -> SmtpFacts:
    smtp = config.smtp
    sender = worker.owner_email or None
    password_env = smtp.password_env_by_sender.get(sender.lower()) if smtp and sender else None
    return SmtpFacts(smtp, sender, worker.dot_email or None, password_env)


@dataclass(frozen=True)
class WorkerToken:
    worker_id: str
    value: bytes


def worker_tokens(config: Config, selected: list[str] | None = None) -> list[WorkerToken]:
    tokens = []
    for worker_id in selected or config.workers:
        variable = config.worker(worker_id).token_env
        if variable is None:
            raise ValueError(f"Configure a token_env for worker {worker_id} in bearer mode.")
        value = os.environ.get(variable, "")
        if len(value) < 32 or not re.fullmatch(r"[A-Za-z0-9_~+./=-]+", value):
            raise ValueError(f"Set {variable} to a random bearer token of at least 32 characters.")
        tokens.append(WorkerToken(worker_id, value.encode("ascii")))
    if len({token.value for token in tokens}) != len(tokens):
        raise ValueError("Worker bearer tokens must be unique.")
    return tokens
