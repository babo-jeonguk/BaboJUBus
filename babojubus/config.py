import json
import os
import re
from dataclasses import dataclass
from pathlib import Path
from urllib.parse import urlsplit

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator


IDENTIFIER = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,79}")


def identifier(value: str) -> str:
    if not IDENTIFIER.fullmatch(value):
        raise ValueError("Use 1–80 letters, digits, dots, underscores or hyphens for IDs.")
    return value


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
            raise ValueError("The public MCP resource URL must end with /mcp.")
        return value


class Config(BaseModel):
    model_config = ConfigDict(extra="forbid")
    database: str = "state.sqlite3"
    workers: dict[str, Worker]
    smtp: Smtp | None = None
    oauth: OAuth | None = None
    lease_seconds: int = Field(default=1800, ge=60, le=86400)

    @field_validator("workers")
    @classmethod
    def validate_workers(cls, workers):
        if not workers:
            raise ValueError("Register at least one worker.")
        for worker_id in workers:
            identifier(worker_id)
        for name in ("token_env", "oauth_subject", "dot_email"):
            values = [getattr(worker, name) for worker in workers.values() if getattr(worker, name)]
            if name == "dot_email":
                values = [value.lower() for value in values]
            if len(values) != len(set(values)):
                raise ValueError(f"Each worker needs its own {name}.")
        return workers

    @classmethod
    def load(cls, path: Path):
        config = cls.model_validate_json(path.read_text(encoding="utf-8"))
        config.database = str(path.parent / config.database)
        return config

    def worker(self, worker_id: str) -> Worker:
        if worker_id not in self.workers:
            raise ValueError("Unknown worker.")
        return self.workers[worker_id]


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
