"""V2 task snapshot model, validation, canonical form and artifact access.

The module owns the task wire model and the contracts applied to a captured
snapshot. Repository capture and workspace I/O remain in ``prepare``; batch
identity, storage order, leases and revisions remain in ``queue``.
"""

from __future__ import annotations

import re
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from json import JSONDecodeError
from pathlib import PurePosixPath
from typing import Annotated, Any, Final, Literal, NotRequired, TypedDict

from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    StringConstraints,
    ValidationError,
    ValidationInfo,
    field_validator,
    model_serializer,
    model_validator,
)

from ._encoding import MAX_TASK_BYTES, encoded, load_unique_json
from ._profile_contract import ProfileId
from ._task_outcome import Instruction
from .errors import BridgeRejection
from .model_catalog import EffortId, ModelId


LEGACY_TASK_ERROR: Final = "Legacy task format; prepare and approve a new v2 task."
MAX_TASK_PATHS = 100
MAX_ARTIFACT_BYTES: Final = 512 * 1024
MAX_ARTIFACT_READ_BYTES: Final = 16 * 1024
_UTF8_CHUNK_CHARS = 8192
DIFF_ARTIFACT = ".dot-bridge/diff.patch"
_SERIALIZED_LIMIT_ERROR = "Task exceeds the 2 MiB serialized limit."
_ADMISSION_SERIALIZED_LIMIT_ERROR = "Task payload exceeds the 2 MiB serialized limit."
_SKIP_INDEXED_SIZE: Final = object()


def validate_path(path: str):
    relative = PurePosixPath(path)
    if (
        relative.is_absolute() or not relative.parts or str(relative) != path
        or ".." in relative.parts or "\\" in path or any(ord(char) < 32 for char in path)
    ):
        raise ValueError("allowed_paths must contain normalized project-relative file paths.")


class Task(BaseModel):
    model_config = ConfigDict(extra="forbid", hide_input_in_errors=True)
    task_version: Literal[2] = Field(
        description="Application task wire version. Must be 2; legacy tasks must be reprepared and approved.",
    )
    project: Annotated[str, StringConstraints(strip_whitespace=True, min_length=1, max_length=160)] = Field(
        description="Project label only; not a repository locator or access grant.",
    )
    instruction: Instruction = Field(
        description="Approved objective and reporting contract; cannot expand repository, commit or path scope.",
    )
    model: ModelId = Field(description="Requested model, not execution evidence.")
    effort: EffortId = Field(description="Requested reasoning effort, not execution evidence.")
    allowed_paths: list[str] = Field(
        min_length=1, max_length=MAX_TASK_PATHS,
        description="1–100 unique normalized project-relative POSIX paths limiting artifact keys; not a permission boundary or sandbox and does not restrict independent access.",
    )
    artifacts: dict[str, str] = Field(
        min_length=1, max_length=MAX_TASK_PATHS,
        description="1–100 supplied untrusted primary review inputs keyed by allowed_paths; subset allowed, at most 512 KiB combined UTF-8 unless indexed is true, when it must fit the 2 MiB serialized task limit.",
    )
    committed_paths: list[str] = Field(
        default_factory=list, max_length=MAX_TASK_PATHS,
        description="Subset of allowed_paths recorded by prepare from committed includes; scope metadata, not proof of repository identity or path provenance.",
    )
    profile_id: ProfileId | None = Field(
        default=None,
        description="Optional informational request-profile provenance resolved before approval; not a permission grant or execution evidence.",
    )
    indexed: Literal[True] | None = Field(
        default=None,
        description="Indexed artifact mode: get_task returns an artifact index and artifacts={} instead of raw content. Prepared tasks set it above 512 KiB or when forced; only true enables indexed mode, and prepared inline payloads omit the field.",
    )

    @field_validator("indexed", mode="before")
    @classmethod
    def reject_non_boolean_indexed(cls, value):
        if value is not None and value is not True:
            raise ValueError("indexed must be true when present.")
        return value

    @model_validator(mode="before")
    @classmethod
    def reject_legacy_shape(cls, data):
        if isinstance(data, dict):
            version = data.get("task_version")
            if "role" in data or "profile" in data:
                if version == 2:
                    raise ValueError("Task format v2 does not allow role or profile.")
                raise ValueError(LEGACY_TASK_ERROR)
            if "task_version" not in data or version == 1:
                raise ValueError(LEGACY_TASK_ERROR)
        return data

    @model_validator(mode="after")
    def validate_artifacts(self, info: ValidationInfo):
        if len(set(self.allowed_paths)) != len(self.allowed_paths):
            raise ValueError("allowed_paths contains duplicates.")
        for path in self.allowed_paths:
            validate_path(path)
        if set(self.artifacts) - set(self.allowed_paths):
            raise ValueError("Every artifact must be within the exact list of allowed_paths.")
        if len(set(self.committed_paths)) != len(self.committed_paths):
            raise ValueError("committed_paths contains duplicates.")
        for path in self.committed_paths:
            validate_path(path)
        if set(self.committed_paths) - set(self.allowed_paths):
            raise ValueError("Every committed path must be within allowed_paths.")
        if DIFF_ARTIFACT in self.committed_paths:
            raise ValueError("committed_paths cannot include the generated diff path.")
        if self.committed_paths:
            diff = self.artifacts.get(DIFF_ARTIFACT, "")
            match = re.match(r"Base commit ([0-9a-f]+)\nHead commit ([0-9a-f]+)\n", diff)
            if not match or len(match.group(1)) not in (40, 64) or len(match.group(1)) != len(match.group(2)):
                raise ValueError("committed_paths requires a valid prepared diff preamble.")
        if self.indexed is not True:
            if _combined_content_bytes(self.artifacts, stop_above=MAX_ARTIFACT_BYTES) > MAX_ARTIFACT_BYTES:
                raise ValueError("Keep the task's text artifacts within 512 KiB.")
        elif not _skip_indexed_size(info.context):
            _require_indexed_canonical_size(self)
        return self

    @model_serializer(mode="wrap")
    def serialize_wire_payload(self, handler):
        data = handler(self)
        if self.profile_id is None:
            data.pop("profile_id", None)
        if self.indexed is None:
            data.pop("indexed", None)
        return data


class ArtifactIndexEntry(TypedDict):
    path: str
    bytes: int


class ArtifactChunk(TypedDict):
    path: str
    offset: int
    next_offset: int
    eof: bool
    content: str


@dataclass(frozen=True, slots=True)
class ArtifactProjection:
    artifacts: dict[str, str]
    index: list[ArtifactIndexEntry] | None = None

    @property
    def indexed(self) -> bool:
        return self.index is not None


@dataclass(frozen=True, slots=True)
class FrozenTask:
    payload: dict[str, Any]
    canonical_json: str


def task_wire_payload(task: Task) -> dict[str, Any]:
    """Return the canonical v2 task payload without absent optional fields."""
    payload = task.model_dump()
    if payload.get("profile_id") is None:
        payload.pop("profile_id", None)
    if payload.get("indexed") is None:
        payload.pop("indexed", None)
    if not payload.get("committed_paths"):
        payload.pop("committed_paths", None)
    return payload


def _canonical_task_json(task: Task) -> str:
    return encoded(task_wire_payload(task))


def _combined_content_bytes(
    artifacts: Mapping[str, str], *, stop_above: int | None = None,
) -> int:
    total = 0
    for content in artifacts.values():
        for start in range(0, len(content), _UTF8_CHUNK_CHARS):
            total += len(content[start:start + _UTF8_CHUNK_CHARS].encode("utf-8"))
            if stop_above is not None and total > stop_above:
                return total
    return total


def _skip_indexed_size(context: object) -> bool:
    return isinstance(context, Mapping) and context.get(_SKIP_INDEXED_SIZE) is _SKIP_INDEXED_SIZE


def _within_serialized_limit(canonical: str) -> bool:
    return len(canonical.encode("utf-8")) <= MAX_TASK_BYTES


def _require_indexed_canonical_size(task: Task) -> None:
    if task.indexed is not True:
        return
    if _combined_content_bytes(task.artifacts, stop_above=MAX_TASK_BYTES) > MAX_TASK_BYTES:
        raise ValueError(_SERIALIZED_LIMIT_ERROR)
    if not _within_serialized_limit(_canonical_task_json(task)):
        raise ValueError(_SERIALIZED_LIMIT_ERROR)


def build_task(
    *,
    project: str,
    instruction: str,
    model: ModelId,
    effort: EffortId,
    allowed_paths: Sequence[str],
    artifacts: Mapping[str, str],
    committed_paths: Sequence[str] = (),
    profile_id: str | None = None,
    force_indexed: bool = False,
) -> Task:
    """Build a v2 task from captured fields and an explicit forced-index flag.

    Indexing is enabled only by a literal true force flag or when combined
    UTF-8 artifact content is strictly above the inline threshold.
    """
    content_bytes = 0 if force_indexed is True else _combined_content_bytes(
        artifacts, stop_above=MAX_ARTIFACT_BYTES,
    )
    indexed = force_indexed is True or content_bytes > MAX_ARTIFACT_BYTES
    kwargs: dict[str, Any] = {
        "task_version": 2,
        "project": project,
        "instruction": instruction,
        "model": model,
        "effort": effort,
        "allowed_paths": list(allowed_paths),
        "artifacts": dict(artifacts),
        "committed_paths": list(committed_paths),
    }
    if profile_id is not None:
        kwargs["profile_id"] = profile_id
    if indexed:
        kwargs["indexed"] = True
    return Task(**kwargs)


def _is_legacy_error(error: ValidationError) -> bool:
    return any(
        issue.get("type") == "value_error" and LEGACY_TASK_ERROR in issue.get("msg", "")
        for issue in error.errors()
    )


def _task_validation_reason(error: ValidationError) -> str:
    details = error.errors(include_input=False, include_context=False, include_url=False)
    if details and details[0]["type"] == "json_invalid":
        return "Task JSON is not valid JSON."
    issues: list[str] = []
    for issue in details:
        location = ".".join(str(part) for part in issue["loc"]) or "task"
        message = issue["msg"]
        if message.startswith("Value error, "):
            message = message[len("Value error, "):]
        entry = f"{location}: {message}"
        if entry not in issues:
            issues.append(entry)
    return "Invalid task JSON: " + "; ".join(issues) + "."


def _parse_task_json(raw: str | bytes, *, validate_indexed_size: bool) -> Task:
    text = raw.decode("utf-8") if isinstance(raw, bytes) else raw
    context = None if validate_indexed_size else {_SKIP_INDEXED_SIZE: _SKIP_INDEXED_SIZE}
    try:
        load_unique_json(text, document="Task JSON")
    except JSONDecodeError:
        try:
            return Task.model_validate_json(text, context=context)
        except ValidationError as error:
            raise ValueError(_task_validation_reason(error)) from None
    except RecursionError:
        raise ValueError("Task JSON is not valid JSON.") from None
    try:
        return Task.model_validate_json(text, context=context)
    except ValidationError as error:
        if _is_legacy_error(error):
            raise ValueError(LEGACY_TASK_ERROR) from None
        raise ValueError(_task_validation_reason(error)) from None


def parse_task_json(raw: str | bytes) -> Task:
    """Parse strict v2 task JSON, rejecting duplicate keys and legacy tasks."""
    return _parse_task_json(raw, validate_indexed_size=True)


def parse_stored_task_json(raw: str | bytes) -> Task:
    """Parse a stored v2 task strictly without regenerating canonical JSON."""
    return _parse_task_json(raw, validate_indexed_size=False)


def freeze_task(task: Task) -> FrozenTask:
    """Canonicalize and strictly revalidate one task for immutable admission."""
    if not isinstance(task, Task):
        raise BridgeRejection(LEGACY_TASK_ERROR)
    if getattr(task, "task_version", None) != 2:
        raise BridgeRejection("Task wire version must be 2.")
    payload = task_wire_payload(task)
    canonical_json = encoded(payload)
    validated = _parse_task_json(canonical_json, validate_indexed_size=False)
    if validated.indexed is True and not _within_serialized_limit(canonical_json):
        raise BridgeRejection(_ADMISSION_SERIALIZED_LIMIT_ERROR)
    return FrozenTask(payload, canonical_json)


def project_claim_artifacts(task: Task) -> ArtifactProjection:
    """Return the indexed artifact index or inline artifact map for a claim."""
    if task.indexed is True:
        return ArtifactProjection(
            artifacts={},
            index=[
                {"path": path, "bytes": len(content.encode("utf-8"))}
                for path, content in task.artifacts.items()
            ],
        )
    return ArtifactProjection(artifacts=dict(task.artifacts))


def read_artifact_range(task: Task, path: str, offset: int, limit: int) -> ArtifactChunk:
    """Read one bounded UTF-8 byte range from an authorized snapshot."""
    if not isinstance(path, str):
        raise BridgeRejection("Artifact path must be an exact supplied path.")
    if type(offset) is not int or offset < 0:
        raise BridgeRejection("Artifact offset must be a non-negative integer.")
    if type(limit) is not int or not 1 <= limit <= MAX_ARTIFACT_READ_BYTES:
        raise BridgeRejection("Artifact limit must be between 1 and 16384 bytes.")
    if task.indexed is not True:
        raise BridgeRejection("Artifact reads require an indexed task.")
    if path not in task.artifacts:
        raise BridgeRejection("Artifact path is not supplied by this task.")
    data = task.artifacts[path].encode("utf-8")
    if offset > len(data):
        raise BridgeRejection("Artifact offset is past the end of the artifact.")
    if offset < len(data) and data[offset] & 0xC0 == 0x80:
        raise BridgeRejection("Artifact offset must align to a UTF-8 character boundary.")
    end = min(len(data), offset + limit)
    while end < len(data) and data[end] & 0xC0 == 0x80:
        end -= 1
    if end == offset and offset < len(data):
        raise BridgeRejection("Artifact limit is too small to fit the next UTF-8 character.")
    return {
        "path": path,
        "offset": offset,
        "next_offset": end,
        "eof": end == len(data),
        "content": data[offset:end].decode("utf-8"),
    }
