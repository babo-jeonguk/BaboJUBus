class BridgeRejection(ValueError):
    """Expected client or domain rejection whose message is safe to return to callers."""


class BridgeError(BridgeRejection):
    """Expected failures with stable CLI codes and backwards-compatible messages."""

    def __init__(self, code: str, message: str):
        self.code = code
        super().__init__(message)
