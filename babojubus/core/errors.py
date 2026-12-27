class BridgeRejection(ValueError):
    """Expected client or domain rejection whose message is safe to return to callers."""


class BridgeError(ValueError):
    """Expected CLI failure with a stable code; its message may contain local details."""

    def __init__(self, code: str, message: str):
        self.code = code
        super().__init__(message)


class PublicBridgeError(BridgeError, BridgeRejection):
    """Stable CLI code whose message is also safe to expose to remote callers."""


class RemoteOutcomeUnknown(PublicBridgeError):
    """The Hub may have committed the operation, but no valid response arrived.

    A submission also carries the Worker it was sent to, which an identical retry must name.
    """

    def __init__(self, message: str, *, worker: str | None = None):
        self.worker = worker
        super().__init__("REMOTE_OUTCOME_UNKNOWN", message)
