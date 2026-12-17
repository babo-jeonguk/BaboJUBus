import asyncio
import json
import logging
from typing import Any, Literal, TypedDict, cast

from mcp.server.auth.middleware.auth_context import get_access_token
from mcp.server.auth.middleware.bearer_auth import RequireAuthMiddleware
from mcp.server.mcpserver import MCPServer
from mcp.server.transport_security import (
    DEFAULT_MAX_REQUEST_BODY_SIZE,
    RequestBodyLimitMiddleware,
    TransportSecurityMiddleware,
)
from mcp.types import JSONRPCRequest
from starlette.requests import Request
from starlette.responses import JSONResponse

from ._delivery import EventOutcome as EventOutcome
from ._encoding import encoded
from ._subscriptions import (
    EVENT as EVENT,
    CallbackError as CallbackError,
    EventSubscriptions as EventSubscriptions,
    Subscription as Subscription,
    event_time as event_time,
)
from ._webhook import (
    Callback as Callback,
    PreparedEvent as PreparedEvent,
    PublicHTTPSConnection as PublicHTTPSConnection,
    SendEvent as SendEvent,
    post_callback as post_callback,
)


EVENT_DEFINITION = {
    "name": EVENT,
    "description": "A review task is available or has changed in the authenticated worker's queue.",
    "delivery": ["webhook"],
    "inputSchema": {"type": "object", "properties": {}, "additionalProperties": False},
    "payloadSchema": {
        "type": "object",
        "properties": {"batch_id": {"type": "string"}, "task_id": {"type": "string"}, "kind": {"type": "string"}},
        "required": ["batch_id", "kind"],
        "additionalProperties": False,
    },
}
logger = logging.getLogger(__name__)

EventMethod = Literal["events/list", "events/subscribe", "events/unsubscribe"]


class EventCatalog(TypedDict):
    events: list[dict[str, Any]]


class SubscriptionReceipt(TypedDict):
    id: str
    refreshBefore: str
    cursor: None
    truncated: Literal[False]


class UnsubscribeReceipt(TypedDict):
    pass


EventResult = EventCatalog | SubscriptionReceipt | UnsubscribeReceipt


class EventRequests:
    """Handle the draft event methods outside the SDK's fixed JSON-RPC method set."""

    def __init__(self, app, events: EventSubscriptions, security):
        self.app = app
        self.events = events
        self.security = TransportSecurityMiddleware(security)

    async def __call__(self, scope, receive, send):
        if scope["method"] != "POST":
            return await self.app(scope, receive, send)
        request = Request(scope, receive)
        body = await request.body()
        try:
            raw = json.loads(body)
        except (ValueError, UnicodeError):
            raw = {}
        method = raw.get("method") if isinstance(raw, dict) else None
        if method in ("events/list", "events/subscribe", "events/unsubscribe"):
            response = await self.respond(request, raw)
            return await response(scope, receive, send)

        replayed = False

        async def replay():
            nonlocal replayed
            if replayed:
                return await receive()
            replayed = True
            return {"type": "http.request", "body": body, "more_body": False}

        if method not in ("initialize", "server/discover"):
            return await self.app(scope, replay, send)

        async def advertise(message):
            if message["type"] == "http.response.start":
                start.update(message)
                return
            data = message.get("body", b"")
            if start["status"] == 200:
                result = json.loads(data)
                capabilities = result.get("result", {}).get("capabilities")
                if capabilities is not None:
                    capabilities["events"] = {}
                    data = encoded(result).encode()
                    start["headers"] = [
                        (key, value) for key, value in start["headers"] if key != b"content-length"
                    ] + [(b"content-length", str(len(data)).encode())]
            await send(start)
            await send({**message, "body": data})

        start = {}
        await self.app(scope, replay, advertise)

    async def _dispatch(self, worker: str, method: EventMethod, params: dict[str, Any] | None) -> EventResult:
        if method == "events/list":
            return {"events": [EVENT_DEFINITION]}
        params = params or {}
        if params.get("name") != EVENT or params.get("arguments", {}) != {}:
            raise ValueError("Expected the worker's bridge.work_available event without filters.")
        delivery = params.get("delivery")
        if not isinstance(delivery, dict) or delivery.get("mode") != "webhook":
            raise ValueError("Expected webhook delivery.")
        url = delivery.get("url")
        if method == "events/unsubscribe":
            await asyncio.to_thread(self.events.unsubscribe, worker, url=url)
            return {}
        subscription = await self.events.subscribe(
            worker, url=url, secret=delivery.get("secret"), ttl_ms=params.get("ttlMs"),
        )
        return {
            "id": subscription.id, "refreshBefore": event_time(subscription.expires_at),
            "cursor": None, "truncated": False,
        }

    async def respond(self, request, raw):
        error = await self.security.validate_request(request, is_post=True)
        if error is not None:
            return error
        if "application/json" not in request.headers.get("accept", ""):
            return JSONResponse({"error": "Client must accept application/json."}, status_code=406)
        response = {"jsonrpc": "2.0", "id": None}
        try:
            call = JSONRPCRequest.model_validate(raw)
            response["id"] = call.id
            response["result"] = await self._dispatch(get_access_token().subject, cast(EventMethod, call.method), call.params)
        except ValueError as error:
            response["error"] = {"code": -32602, "message": str(error) if type(error) is ValueError else "Invalid request."}
        except CallbackError as error:
            logger.warning("MCP event webhook verification failed: %s", error)
            response["error"] = {
                "code": -32015, "message": "Webhook verification failed.", "data": {"reason": error.reason},
            }
        return JSONResponse(response)


class EventsMCPServer(MCPServer):
    _TRANSPORT_OPTIONS = frozenset({
        "host", "port", "streamable_http_path", "json_response", "stateless_http", "event_store",
        "retry_interval", "max_request_body_size", "session_idle_timeout", "max_sessions",
        "transport_security",
    })

    def __init__(self, *args: Any, events: EventSubscriptions, **kwargs: Any) -> None:
        self._transport_options = {
            key: kwargs.pop(key) for key in tuple(kwargs) if key in self._TRANSPORT_OPTIONS
        }
        super().__init__(*args, **kwargs)
        self._events = events

    def streamable_http_app(self, **kwargs: Any):
        options = {**self._transport_options, **kwargs}
        app_options = {key: value for key, value in options.items() if key != "port"}
        app = super().streamable_http_app(**app_options)
        path = app_options.get("streamable_http_path", "/mcp")
        routes = [route for route in app.routes if getattr(route, "path", None) == path]
        if len(routes) != 1 or not isinstance(routes[0].app, RequireAuthMiddleware):
            raise RuntimeError("MCP event subscriptions require an authenticated worker endpoint.")
        route = routes[0]
        route.app.app = RequestBodyLimitMiddleware(
            EventRequests(route.app.app, self._events, app_options.get("transport_security")),
            app_options.get("max_request_body_size", DEFAULT_MAX_REQUEST_BODY_SIZE),
        )
        return app

    def run(self, transport: Literal["stdio", "sse", "streamable-http"] = "stdio", **kwargs: Any) -> None:
        if transport == "streamable-http":
            super().run(transport, **{**self._transport_options, **kwargs})
        else:
            super().run(transport, **kwargs)
