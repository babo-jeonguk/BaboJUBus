"""Shared by the Dispatcher and Worker MCP servers: tool hints and how a bridge call is answered."""

import inspect
from typing import Any

from mcp.server.mcpserver.exceptions import ToolError
from mcp.types import ToolAnnotations

from ..core.errors import BridgeRejection, PublicBridgeError


READ_ONLY = ToolAnnotations(readOnlyHint=True, openWorldHint=False)
LOCAL_IDEMPOTENT_WRITE = ToolAnnotations(
    readOnlyHint=False, destructiveHint=False, idempotentHint=True, openWorldHint=False,
)
LOCAL_DESTRUCTIVE_WRITE = ToolAnnotations(
    readOnlyHint=False, destructiveHint=True, idempotentHint=False, openWorldHint=False,
)


async def bridge_call(function, *args: Any, **kwargs: Any) -> Any:
    """Map expected bridge-domain rejections to MCP tool errors instead of server crashes."""
    try:
        result = function(*args, **kwargs)
        if inspect.isawaitable(result):
            result = await result
        return result
    except BridgeRejection as error:
        if isinstance(error, PublicBridgeError):
            # Tool clients decide on the code, so the message starts with it.
            raise ToolError(f"{error.code}: {error}") from error
        raise ToolError(str(error)) from error
