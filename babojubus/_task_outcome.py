"""Task outcome and progress contracts shared by storage and Hub status."""

from typing import Annotated, Final, Literal, get_args

from pydantic import BaseModel, ConfigDict, Field, StringConstraints

from .model_catalog import EffortId, ModelId


Instruction = Annotated[str, StringConstraints(strip_whitespace=True, min_length=1, max_length=16000)]
TerminalOutcome = Literal["completed", "unverified", "blocked"]
TaskState = Literal["queued", "claimed", "expired"] | TerminalOutcome
# A result exists only in RESULT_STATES; expiry is terminal but erases it.
RESULT_STATES: Final[frozenset[str]] = frozenset(get_args(TerminalOutcome))
TERMINAL_STATES: Final[frozenset[str]] = RESULT_STATES | {"expired"}
ACTIVE_TASK_STATES: Final[frozenset[str]] = frozenset({"queued", "claimed"})
TASK_STATES: Final[frozenset[str]] = ACTIVE_TASK_STATES | TERMINAL_STATES


class Result(BaseModel):
    model_config = ConfigDict(extra="forbid", hide_input_in_errors=True)
    outcome: TerminalOutcome = Field(
        description="completed requires a substantive answer with independently verified matching actual model, effort and a verifiable completed-run reference. "
        "Use unverified when an answer exists but evidence is missing, partial or mismatched. "
        "Use blocked only when no answer was produced.",
    )
    body: Annotated[str, StringConstraints(strip_whitespace=True, min_length=1, max_length=100000)] = Field(
        description="Substantive findings or the blocker and any partial findings. "
        "Report start, answer, sources used, conflicts or limits, and evidence verification separately, explaining missing or mismatched evidence.",
    )
    model: ModelId | None = Field(
        default=None,
        description="Independently verified actual model. Omit if unknown or unsupported and explain mismatches in body.",
    )
    effort: EffortId | None = Field(
        default=None,
        description="Independently verified actual reasoning effort. Omit if unknown and explain mismatches in body.",
    )
    run_reference: Annotated[str, StringConstraints(strip_whitespace=True, min_length=1, max_length=500)] | None = Field(
        default=None, description="Verifiable completed-run reference, not a task ID or claim token; omit if unavailable.",
    )
