"""Generated Codex model/effort catalog and authoring-time selection validation."""

import hashlib
import json
import os
from importlib.resources import files
from json import JSONDecodeError
from pathlib import Path
from typing import Annotated, BinaryIO, Final, Literal

from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    StrictInt,
    StringConstraints,
    ValidationError,
    field_validator,
    model_validator,
)

from ._encoding import load_unique_json


ModelId = Annotated[str, StringConstraints(pattern=r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$")]
EffortId = Annotated[str, StringConstraints(pattern=r"^[a-z][a-z0-9_-]{0,31}$")]

DEFAULT_MODEL: Final = "gpt-6.3-astra"
DEFAULT_EFFORT: Final = "high"
LEGACY_EFFORTS: Final = frozenset(("medium", "high"))
EFFORT_ORDER: Final = ("low", "medium", "high", "xhigh", "max", "ultra", "persistent")
CATALOG_RESOURCE: Final = "codex_models.json"
MAX_CATALOG_BYTES: Final = 8 * 1024 * 1024
MAX_MODELS: Final = 512
MAX_EFFORTS_PER_MODEL: Final = 64
MAX_PRIORITY: Final = 10000


class CatalogSource(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)
    kind: Literal["codex-bundled"]
    version: Annotated[str, StringConstraints(pattern=r"^[0-9A-Za-z][0-9A-Za-z._+-]{0,63}$")]
    artifact_sha256: Annotated[str, StringConstraints(pattern=r"^[0-9a-f]{64}$")]


class ModelRecord(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)
    id: ModelId
    visibility: Literal["list", "hide"]
    default_effort: EffortId
    supported_efforts: tuple[EffortId, ...] = Field(min_length=1, max_length=MAX_EFFORTS_PER_MODEL)
    priority: StrictInt | None = Field(default=None, ge=0, le=MAX_PRIORITY)

    @field_validator("supported_efforts")
    @classmethod
    def validate_efforts(cls, value: tuple[str, ...]):
        if len(set(value)) != len(value):
            raise ValueError("supported_efforts contains duplicates.")
        return value

    @model_validator(mode="after")
    def validate_default(self):
        if self.default_effort not in self.supported_efforts:
            raise ValueError("default_effort must be one of supported_efforts.")
        return self


class ModelCatalog(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)
    schema_version: Literal[1]
    source: CatalogSource
    models: tuple[ModelRecord, ...] = Field(min_length=1, max_length=MAX_MODELS)

    @field_validator("models")
    @classmethod
    def validate_unique_ids(cls, value: tuple[ModelRecord, ...]):
        identifiers = [model.id for model in value]
        if len(set(identifiers)) != len(identifiers):
            raise ValueError("Model catalog contains duplicate model IDs.")
        return value

    def describe(self) -> str:
        return f"{self.source.kind} {self.source.version}"

    def find(self, model_id: str) -> ModelRecord | None:
        for model in self.models:
            if model.id == model_id:
                return model
        return None


def _validation_reason(error: ValidationError) -> str:
    details = error.errors(include_input=False, include_context=False, include_url=False)
    if details[0]["type"] == "json_invalid":
        return "Model catalog is not valid JSON."
    known = {
        "schema_version", "source", "models", "kind", "version", "artifact_sha256",
        "id", "visibility", "default_effort", "supported_efforts", "priority",
    }
    issues = []
    for issue in details:
        location = issue["loc"]
        parts = []
        for part in location:
            if isinstance(part, int):
                if not parts or parts[-1] != "models":
                    parts.append("<item>")
                elif parts[-1] == "models":
                    parts.append("<model>")
            elif isinstance(part, str) and part in known:
                parts.append(part)
            else:
                parts.append("<field>")
        field_name = ".".join(parts) or "catalog"
        issue_text = f"{field_name} ({issue['type']})"
        if issue_text not in issues:
            issues.append(issue_text)
    return "Invalid model catalog fields: " + ", ".join(issues) + "."


def read_bounded_stream(stream: BinaryIO, *, limit: int | None = None) -> bytes:
    """Read a binary stream without accepting more than the catalog size cap."""
    maximum = MAX_CATALOG_BYTES if limit is None else limit
    chunks = []
    total = 0
    while True:
        chunk = stream.read(min(65536, maximum + 1 - total))
        if not chunk:
            break
        chunks.append(chunk)
        total += len(chunk)
        if total > maximum:
            raise ValueError(f"Model catalog exceeds the allowed size of {maximum} bytes.")
    return b"".join(chunks)


def read_bounded_file(path: str | os.PathLike[str], *, limit: int | None = None) -> bytes:
    try:
        with open(path, "rb") as handle:
            return read_bounded_stream(handle, limit=limit)
    except OSError as error:
        raise ValueError(f"Cannot read model catalog: {error.strerror or error}.") from None


def parse_model_catalog(data: bytes) -> ModelCatalog:
    if not data:
        raise ValueError("Model catalog is empty.")
    if len(data) > MAX_CATALOG_BYTES:
        raise ValueError("Model catalog exceeds the allowed size.")
    try:
        text = data.decode("utf-8")
    except UnicodeDecodeError:
        raise ValueError("Model catalog must be valid UTF-8.") from None
    try:
        parsed = load_unique_json(text, document="Model catalog")
    except JSONDecodeError:
        raise ValueError("Model catalog is not valid JSON.") from None
    except RecursionError:
        raise ValueError("Model catalog is not valid JSON.") from None
    except ValueError as error:
        raise ValueError(str(error)) from None
    try:
        catalog = ModelCatalog.model_validate(parsed)
    except ValidationError as error:
        raise ValueError(_validation_reason(error)) from None
    return catalog


def _bundled_catalog_bytes() -> bytes:
    resource = files("babojubus").joinpath(CATALOG_RESOURCE)
    with resource.open("rb") as handle:
        return read_bounded_stream(handle)


def load_bundled_catalog() -> ModelCatalog:
    try:
        data = _bundled_catalog_bytes()
    except (OSError, ModuleNotFoundError):
        raise ValueError("The bundled Codex model catalog is missing or unreadable.") from None
    except ValueError as error:
        raise ValueError(f"The bundled Codex model catalog is invalid: {error}") from None
    try:
        return parse_model_catalog(data)
    except ValueError as error:
        raise ValueError(f"The bundled Codex model catalog is invalid: {error}") from None


def _effort_sort_key(effort: str) -> tuple[int, str]:
    try:
        return EFFORT_ORDER.index(effort), effort
    except ValueError:
        return len(EFFORT_ORDER), effort


def normalize_codex_catalog(raw: bytes, *, codex_version: str) -> ModelCatalog:
    """Project raw `codex debug models --bundled` JSON to the bounded catalog schema."""
    if not raw:
        raise ValueError("Raw Codex model catalog is empty.")
    if len(raw) > MAX_CATALOG_BYTES:
        raise ValueError("Raw Codex model catalog exceeds the allowed size.")
    try:
        text = raw.decode("utf-8")
    except UnicodeDecodeError:
        raise ValueError("Raw Codex model catalog must be valid UTF-8.") from None
    try:
        parsed = load_unique_json(text, document="Codex model catalog")
    except JSONDecodeError:
        raise ValueError("Raw Codex model catalog is not valid JSON.") from None
    except RecursionError:
        raise ValueError("Raw Codex model catalog is not valid JSON.") from None
    except ValueError as error:
        raise ValueError(str(error)) from None
    if not isinstance(parsed, dict) or not isinstance(parsed.get("models"), list):
        raise ValueError("Raw Codex model catalog must contain a models array.")
    raw_models = parsed["models"]
    if not 1 <= len(raw_models) <= MAX_MODELS:
        raise ValueError(f"Raw Codex model catalog must contain 1–{MAX_MODELS} models.")

    records = []
    seen = set()
    for index, entry in enumerate(raw_models, start=1):
        if not isinstance(entry, dict):
            raise ValueError(f"Raw Codex model entry {index} must be an object.")
        slug = entry.get("slug")
        visibility = entry.get("visibility")
        default_effort = entry.get("default_reasoning_level")
        levels = entry.get("supported_reasoning_levels")
        if not isinstance(slug, str) or slug in seen:
            raise ValueError(f"Raw Codex model entry {index} has a missing or duplicate slug.")
        if visibility not in ("list", "hide"):
            raise ValueError(f"Raw Codex model entry {index} has an unknown visibility.")
        if not isinstance(levels, list) or not 1 <= len(levels) <= MAX_EFFORTS_PER_MODEL:
            raise ValueError(f"Raw Codex model entry {index} has invalid supported reasoning levels.")
        efforts = []
        for level in levels:
            if not isinstance(level, dict) or not isinstance(level.get("effort"), str):
                raise ValueError(f"Raw Codex model entry {index} has an invalid reasoning level.")
            efforts.append(level["effort"])
        if len(set(efforts)) != len(efforts):
            raise ValueError(f"Raw Codex model entry {index} has duplicate reasoning levels.")
        efforts = tuple(sorted(efforts, key=_effort_sort_key))
        priority = entry.get("priority")
        if isinstance(priority, bool) or (priority is not None and type(priority) is not int):
            raise ValueError(f"Raw Codex model entry {index} has an invalid priority.")
        try:
            record = ModelRecord(
                id=slug, visibility=visibility, default_effort=default_effort,
                supported_efforts=efforts, priority=priority,
            )
        except ValidationError as error:
            raise ValueError(f"Invalid Codex model entry {index}: {_validation_reason(error)}") from None
        seen.add(slug)
        records.append(record)
    source = CatalogSource(
        kind="codex-bundled", version=codex_version,
        artifact_sha256=hashlib.sha256(raw).hexdigest(),
    )
    try:
        return ModelCatalog(
            schema_version=1, source=source, models=tuple(sorted(records, key=lambda record: record.id)),
        )
    except ValidationError as error:
        raise ValueError(_validation_reason(error)) from None


def catalog_payload(catalog: ModelCatalog) -> dict:
    models = []
    for model in sorted(catalog.models, key=lambda record: record.id):
        entry = {
            "id": model.id,
            "visibility": model.visibility,
            "default_effort": model.default_effort,
            "supported_efforts": list(model.supported_efforts),
        }
        if model.priority is not None:
            entry["priority"] = model.priority
        models.append(entry)
    return {
        "schema_version": catalog.schema_version,
        "source": {
            "kind": catalog.source.kind,
            "version": catalog.source.version,
            "artifact_sha256": catalog.source.artifact_sha256,
        },
        "models": models,
    }


def render_model_catalog(catalog: ModelCatalog) -> str:
    return json.dumps(catalog_payload(catalog), ensure_ascii=False, indent=2) + "\n"


def semantic_model_records(catalog: ModelCatalog) -> tuple:
    return tuple(
        (model.id, model.visibility, model.default_effort, model.supported_efforts, model.priority)
        for model in sorted(catalog.models, key=lambda record: record.id)
    )


def visible_models(catalog: ModelCatalog, *, include_hidden: bool = False) -> list[ModelRecord]:
    models = [model for model in catalog.models if include_hidden or model.visibility == "list"]
    return sorted(
        models,
        key=lambda model: (
            model.priority is None,
            model.priority if model.priority is not None else 0,
            model.id,
        ),
    )


def _valid_efforts_text(record: ModelRecord) -> str:
    return ", ".join(record.supported_efforts)


def validate_model_selection(
    catalog: ModelCatalog, model_id: str, *, effort: str | None = None, role: str = "reviewer",
) -> tuple[str, str, str]:
    record = catalog.find(model_id)
    if record is None:
        raise ValueError(
            f"Unknown model '{model_id}' in catalog {catalog.describe()}. "
            "Use --profile or a raw task for private/custom requests."
        )
    if record.visibility != "list":
        raise ValueError(
            f"Model '{model_id}' is hidden in catalog {catalog.describe()}; direct --model selection requires a listed model. "
            "Use a custom profile or raw task for private/custom requests."
        )
    selected_effort = effort if effort is not None else record.default_effort
    if selected_effort not in record.supported_efforts:
        raise ValueError(
            f"Unsupported effort '{selected_effort}' for model '{model_id}' in catalog {catalog.describe()}; "
            f"valid efforts: {_valid_efforts_text(record)}."
        )
    return role, model_id, selected_effort


def validate_legacy_role_selection(
    catalog: ModelCatalog, *, role: str, effort: str | None = None,
) -> tuple[str, str, str]:
    selected_effort = effort if effort is not None else DEFAULT_EFFORT
    if selected_effort in LEGACY_EFFORTS:
        return role, DEFAULT_MODEL, selected_effort
    record = catalog.find(DEFAULT_MODEL)
    if record is None:
        raise ValueError(
            f"Default model '{DEFAULT_MODEL}' is missing from catalog {catalog.describe()}; "
            f"legacy efforts are limited to: {', '.join(sorted(LEGACY_EFFORTS))}."
        )
    if selected_effort not in record.supported_efforts:
        raise ValueError(
            f"Unsupported effort '{selected_effort}' for model '{DEFAULT_MODEL}' in catalog {catalog.describe()}; "
            f"valid efforts: {_valid_efforts_text(record)}."
        )
    return role, DEFAULT_MODEL, selected_effort


def validate_profile_selection(catalog: ModelCatalog, model_id: str, effort: str) -> None:
    record = catalog.find(model_id)
    if record is None:
        return
    if effort in LEGACY_EFFORTS:
        return
    if effort not in record.supported_efforts:
        raise ValueError(
            f"Unsupported effort '{effort}' for model '{model_id}' in catalog {catalog.describe()}; "
            f"valid efforts: {_valid_efforts_text(record)}."
        )
