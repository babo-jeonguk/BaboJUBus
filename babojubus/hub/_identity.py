from mcp.server.auth.middleware.auth_context import get_access_token

from ..core.errors import BridgeRejection


def authenticated_worker() -> str:
    """Return the verified worker subject or reject a missing auth context."""
    token = get_access_token()
    subject = token.subject if token is not None else None
    if subject is None:
        raise BridgeRejection("Worker authentication required.")
    return subject
