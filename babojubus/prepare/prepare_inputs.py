"""Translate single-task options and JSON specs into preparation inputs."""

from collections.abc import Sequence
from dataclasses import dataclass
from json import JSONDecodeError
from pathlib import Path

from pydantic import BaseModel, ConfigDict, StrictBool, TypeAdapter, ValidationError, model_validator

from ..core._encoding import load_unique_json
from ..core._profile_contract import ProfileId
from .bounded_file import read_text
from ..core.model_catalog import EffortId, ModelId


MAX_SPEC_BYTES = 2 * 1024 * 1024


@dataclass(frozen=True)
class GitSource:
    repo: Path
    base: str
    head: str = "HEAD"
    single_commit: bool = False


class Attachment(BaseModel):
    model_config = ConfigDict(extra="forbid", hide_input_in_errors=True)
    path: str
    file: Path


class TaskSpec(BaseModel):
    model_config = ConfigDict(extra="forbid", hide_input_in_errors=True)
    project: str
    profile: ProfileId | None = None
    model: ModelId | None = None
    effort: EffortId | None = None
    instruction_file: Path
    include: tuple[str, ...]
    artifacts: tuple[Attachment, ...] = ()
    indexed: StrictBool = False

    @model_validator(mode="after")
    def validate_selector(self):
        fields = self.model_fields_set
        for name in ("profile", "model", "effort"):
            if name in fields and getattr(self, name) is None:
                raise ValueError(f"{name} must not be null.")
        if self.profile is not None:
            if any(name in fields for name in ("model", "effort")):
                raise ValueError("Provide either profile or model/effort, not both.")
            return self
        if self.model is not None:
            return self
        if self.effort is not None:
            raise ValueError("Provide profile or model; effort alone is not a selector.")
        raise ValueError("Provide profile or model.")


def selector_fields(
    profile: str | None, model: str | None, effort: str | None,
) -> dict[str, str]:
    if profile is not None:
        if model is not None or effort is not None:
            raise ValueError("--profile cannot be combined with --model or --effort.")
        return {"profile": profile}
    if model is None:
        if effort is not None:
            raise ValueError("--effort requires --model NAME.")
        raise ValueError("Choose --profile NAME or --model NAME.")
    fields = {"model": model}
    if effort is not None:
        fields["effort"] = effort
    return fields


def git_source(repo: Path, *, at: str | None, base: str | None, head: str | None) -> GitSource:
    if at is not None:
        if base is not None or head is not None:
            raise ValueError("--at cannot be combined with --base or --head.")
        return GitSource(repo, at, at, single_commit=True)
    if base is None:
        if head is not None:
            raise ValueError("--head requires --base.")
        raise ValueError("Choose --at REF or --base REF.")
    return GitSource(repo, base, "HEAD" if head is None else head)


def single_spec(
    project: str, instruction: Path, includes: Sequence[str], attachments: list[str] | None,
    selectors: dict[str, str], *, indexed: bool = False,
) -> TaskSpec:
    artifacts = []
    for attachment in attachments or ():
        destination, separator, source_file = attachment.partition("=")
        if not separator or not source_file:
            raise ValueError("Pass attachments as --artifact ARTIFACT_PATH=LOCAL_FILE.")
        artifacts.append(Attachment(path=destination, file=Path(source_file)))
    try:
        fields = {"indexed": True} if indexed else {}
        return TaskSpec(
            **selectors, project=project, instruction_file=instruction, include=includes,
            artifacts=artifacts, **fields,
        )
    except ValidationError as error:
        raise ValueError(_spec_validation_reason(error)) from None


_specs = TypeAdapter(list[TaskSpec])


def _spec_validation_reason(error: ValidationError) -> str:
    details = error.errors(include_input=False, include_context=False, include_url=False)
    if details and details[0]["type"] == "json_invalid":
        return "Invalid JSON in task spec file."
    issues: list[str] = []
    for issue in details:
        location = ".".join(str(part) for part in issue["loc"]) or "task"
        message = issue["msg"]
        if message.startswith("Value error, "):
            message = message[len("Value error, "):]
        entry = f"{location}: {message}"
        if entry not in issues:
            issues.append(entry)
    return "Invalid task spec: " + "; ".join(issues) + "."


def load_task_specs(path: Path) -> tuple[TaskSpec, ...]:
    parent = path.absolute().parent
    text = read_text(path, MAX_SPEC_BYTES, "Task spec file exceeds the allowed size.")
    try:
        load_unique_json(text, document="Task spec file")
    except JSONDecodeError as error:
        try:
            _specs.validate_json(text)
        except ValidationError as validation:
            raise ValueError(_spec_validation_reason(validation)) from error
        raise ValueError("Task spec file is not valid JSON.") from error
    except RecursionError as error:
        raise ValueError("Task spec file is not valid JSON.") from error
    # Keep the task schema's JSON validation, including rejection of lone surrogates.
    try:
        specs = _specs.validate_json(text)
    except ValidationError as error:
        raise ValueError(_spec_validation_reason(error)) from None
    return tuple(spec.model_copy(update={
        "instruction_file": parent / spec.instruction_file,
        "artifacts": tuple(artifact.model_copy(update={"file": parent / artifact.file}) for artifact in spec.artifacts),
    }) for spec in specs)
