"""What a notice is, how its delivery is reported, and which details are safe to show.

Stored details pass an allowlist so that a transport error cannot leak its text.

The three ranked attempt outcomes are listed strongest first; each reader owns its tie order.
"""

import re
from dataclasses import dataclass
from typing import Final, Literal, TypedDict, get_args

from ._wire_rules import DELIVERY_STATES, NOTIFICATION_STATES


Channel = Literal["auto", "events", "smtp", "none"]
Transport = Literal["mcp-events", "smtp"]
CHANNELS: Final[frozenset[str]] = frozenset(get_args(Channel))
TRANSPORTS: Final[frozenset[str]] = frozenset(get_args(Transport))
NOTICE_KINDS: Final[frozenset[str]] = frozenset({"new", "manual", "update", "new_assignment", "revoked"})
# Neither text claims that nothing was sent or that any work finished.
SUSPENDED_NOTICE_DETAIL: Final = "Notification suppressed while Worker access was suspended."
SUSPENDED_ATTEMPT_DETAIL: Final = "Delivery may have started before Worker access was suspended."
DELIVERY_FAILED_DETAIL: Final = "Notification delivery failed."
_SAFE_DETAILS = frozenset({
    SUSPENDED_NOTICE_DETAIL,
    SUSPENDED_ATTEMPT_DETAIL,
    "Notification suppressed by channel=none.",
    "SMTP notification is disabled.",
    "No active MCP Events subscription.",
    "SMTP is not configured for this worker and no MCP Events subscription is active.",
    "No SMTP credential is configured for this Dot's ChatGPT owner address.",
    "SMTP accepted the message. Check task claim status separately.",
    "MCP event delivery was not acknowledged.",
    "MCP event destination failed validation.",
    DELIVERY_FAILED_DETAIL,
    "Worker is not registered; notification failed.",
    "Residual reminder canceled because the batch state changed.",
})
_SAFE_EXCEPTION_NAMES = frozenset({
    "OSError", "SSLError", "SMTPServerDisconnected", "SMTPDataError",
    "SMTPRecipientsRefused", "SMTPSenderRefused", "TimeoutError",
    "ConnectionError", "ConnectionResetError", "BrokenPipeError",
    "RuntimeError", "TypeError", "ValueError",
})
_SAFE_DETAIL_PATTERNS = (
    re.compile(r"^MCP event acknowledged \(HTTP (?:200|201|202|203|204|205|206)\)\.$"),
    re.compile(r"^MCP event rejected \(HTTP [1-5][0-9]{2}\)\.$"),
    re.compile(
        r"^SMTP (?:rejected the message|did not confirm delivery) \((?:"
        r"OSError|SSLError|SMTPServerDisconnected|SMTPDataError|SMTPRecipientsRefused|"
        r"SMTPSenderRefused|TimeoutError|ConnectionError|ConnectionResetError|"
        r"BrokenPipeError|RuntimeError|TypeError|ValueError)\)\.$"
    ),
)


@dataclass(frozen=True)
class Notice:
    id: str
    worker: str
    batch: str
    kind: str
    task: str | None
    reserved_at: int


@dataclass(frozen=True)
class Outcome:
    state: Literal["accepted", "failed", "uncertain"]
    detail: str


ATTEMPT_STATES_STRONGEST_FIRST: Final[tuple[str, str, str]] = ("accepted", "uncertain", "failed")


@dataclass(frozen=True)
class EventOutcome(Outcome):
    retryable: bool = False


class DeliveryReceipt(TypedDict):
    id: str
    state: str
    detail: str | None


class AttemptStatus(TypedDict):
    transport: str
    state: str
    detail: str | None
    updated_at: int


class NotificationStatus(DeliveryReceipt):
    worker: str
    kind: str
    task: str | None
    updated_at: int
    attempts: list[AttemptStatus]


def safe_transport(transport: object) -> str:
    return transport if isinstance(transport, str) and transport in TRANSPORTS else "unknown"


def safe_state(state: object, *, delivery: bool) -> str:
    allowed = DELIVERY_STATES if delivery else NOTIFICATION_STATES
    return state if isinstance(state, str) and state in allowed else "failed"


def safe_detail(state: str, detail: object) -> str | None:
    if detail is None:
        return None
    if isinstance(detail, str) and (
        detail in _SAFE_DETAILS or detail in _SAFE_EXCEPTION_NAMES
        or any(pattern.fullmatch(detail) for pattern in _SAFE_DETAIL_PATTERNS)
    ):
        return detail
    return DELIVERY_FAILED_DETAIL


def is_stored_detail(state: str, detail: object) -> bool:
    """Accept only a detail that storage could have written after redaction."""
    return detail is None or (isinstance(detail, str) and safe_detail(state, detail) == detail)
