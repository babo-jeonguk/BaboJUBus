"""Resolve batch profiles, validate path scopes and freeze requested model settings."""

import os
from collections.abc import Sequence
from dataclasses import dataclass

from ..core._model_ids import EffortId, ModelId
from .model_catalog import (
    ModelCatalog, load_bundled_catalog, validate_model_selection, validate_profile_selection,
)
from .prepare_inputs import TaskSpec
from ..dispatch.profiles import ResolvedProfile, resolve_profiles
from ..core.task_snapshot import DIFF_ARTIFACT, MAX_TASK_PATHS, validate_path


@dataclass(frozen=True)
class PreparedSelection:
    paths: tuple[str, ...]
    model: ModelId
    effort: EffortId
    profile_id: str | None = None


def _resolve_spec_selection(
    spec: TaskSpec, paths: tuple[str, ...], catalog: ModelCatalog,
    resolved_profiles: dict[str, ResolvedProfile],
) -> PreparedSelection:
    if spec.profile is not None:
        profile = resolved_profiles[spec.profile]
        validate_profile_selection(
            catalog, profile.model, profile.effort,
            builtin_profile=spec.profile if profile.source == "builtin" else None,
        )
        return PreparedSelection(
            paths, model=profile.model, effort=profile.effort, profile_id=profile.profile_id,
        )
    assert spec.model is not None
    model, effort = validate_model_selection(catalog, spec.model, effort=spec.effort)
    return PreparedSelection(paths, model=model, effort=effort)


def resolve_batch_selections(
    specs: Sequence[TaskSpec], *,
    profiles_file: str | os.PathLike[str] | None,
    config: str | os.PathLike[str] | None,
    catalog: ModelCatalog | None,
) -> tuple[PreparedSelection, ...]:
    # Preserve error precedence: profile lookup, all path scopes, then model validation.
    profile_names = [spec.profile for spec in specs if spec.profile is not None]
    resolved_profiles = (
        resolve_profiles(profile_names, profiles_file=profiles_file, config=config)
        if profile_names else {}
    )
    scopes = []
    for spec in specs:
        if not spec.include:
            raise ValueError("Include at least one Git file.")
        paths = [*spec.include, DIFF_ARTIFACT, *(artifact.path for artifact in spec.artifacts)]
        if len(paths) != len(set(paths)):
            raise ValueError("Provide distinct file paths and leave the bridge's generated diff path free.")
        if len(paths) > MAX_TASK_PATHS:
            raise ValueError(f"Use at most {MAX_TASK_PATHS} allowed paths per task, including the diff and attachments.")
        for path in paths:
            validate_path(path)
        scopes.append(tuple(paths))
    selected_catalog = load_bundled_catalog() if catalog is None else catalog
    return tuple(
        _resolve_spec_selection(spec, paths, selected_catalog, resolved_profiles)
        for spec, paths in zip(specs, scopes)
    )
