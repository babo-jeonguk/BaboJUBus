class BridgeError(ValueError):
    """Expected failures with stable CLI codes and backwards-compatible messages."""

    def __init__(self, code: str, message: str):
        self.code = code
        super().__init__(message)
