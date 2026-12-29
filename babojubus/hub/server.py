import asyncio
import inspect
import json
from collections.abc import Awaitable, Callable
from typing import Any, get_args
from urllib.parse import urlsplit

from pydantic import TypeAdapter
from starlette.requests import Request
from starlette.responses import JSONResponse
from starlette.routing import Route

from ..core import _work_protocol
from ..core._batch_admission import MAX_BATCH_TASKS
from ..core._batch_admission import TaskAdmissionError, admit_task_documents
from ..core._delivery import Channel, DeliveryReceipt
from ..dispatch._dispatch_target import registered_workers
from ..core._encoding import (
    MAX_TASK_BYTES,
    MAX_WORK_REQUEST_BYTES,
    bounded_utf8,
    load_unique_json,
)
from ._hub_nodes import (
    HubNodes,
    NodeAuthenticationError,
    NodeDestinationMismatch,
    NodeRenewalConflict,
    NodeRenewalError,
)
from ..core._hub_status import REVIEW_HEADER, announced_status_representation, status_reply_for_node
from ..core._incident_review import INCIDENT_ERRORS
from ..core._node_protocol import (
    CREDENTIAL_PATTERN,
    ENROLL_PATH,
    EXPIRES_AT_HEADER,
    GENERATION_HEADER,
    LEASE_HEADER,
    RENEWAL_HEADER,
    RENEW_PATH,
    SERVER_TIME_HEADER,
    WHOAMI_PATH,
)
from ..core._task_outcome import Instruction
from ..core._wire_rules import identifier
from ..configuration.settings import Config
from ..core.errors import BridgeRejection, PublicBridgeError
from ..dispatch.profiles import shared_document


class HubASGIErrorShield:
    """Never expose unhandled Hub exception details to logs or clients."""

    def __init__(self, app):
        self.app = app

    async def __call__(self, scope, receive, send):
        if scope["type"] != "http":
            return await self.app(scope, receive, send)
        started = False

        async def guarded_send(message):
            nonlocal started
            if message["type"] == "http.response.start":
                started = True
            await send(message)

        try:
            await self.app(scope, receive, guarded_send)
        except Exception:
            if started:
                raise
            body = json.dumps({"error": {"code": "HUB_ERROR", "message": "Hub request failed."}}).encode()
            await send({
                "type": "http.response.start",
                "status": 500,
                "headers": [
                    (b"content-type", b"application/json"),
                    (b"content-length", str(len(body)).encode()),
                    (b"cache-control", b"no-store"),
                ],
            })
            await send({"type": "http.response.body", "body": body})


def _hub_bearer(request: Request) -> str | None:
    header = request.headers.get("authorization")
    if not isinstance(header, str):
        return None
    prefix, separator, token = header.partition(" ")
    if not separator or prefix.lower() != "bearer":
        return None
    if not token or token != token.strip() or any(char.isspace() for char in token):
        return None
    return token


def _hub_json_error(status: int, code: str, message: str) -> JSONResponse:
    return JSONResponse(
        {"error": {"code": code, "message": message}},
        status_code=status,
        headers={"Cache-Control": "no-store", "Pragma": "no-cache"},
    )


def _node_lease_headers(principal) -> dict[str, str]:
    headers = {
        "Cache-Control": "no-store",
        RENEWAL_HEADER: "1",
        GENERATION_HEADER: str(principal.generation),
        LEASE_HEADER: principal.lease,
        SERVER_TIME_HEADER: str(principal.server_time),
    }
    if principal.expires_at is not None:
        headers[EXPIRES_AT_HEADER] = str(principal.expires_at)
    return headers


def hub_node_routes(nodes: HubNodes) -> list[Route]:
    """Versioned node identity endpoints; separate from Worker and operator authority."""
    authority = urlsplit(nodes.origin).netloc

    def host_error(request: Request) -> JSONResponse | None:
        if request.headers.get("host") != authority:
            return _hub_json_error(421, "HOST_MISMATCH", "Request host does not match the Hub origin.")
        return None

    async def enroll(request: Request) -> JSONResponse:
        rejected = host_error(request)
        if rejected is not None:
            return rejected
        token = _hub_bearer(request)
        if token is None:
            return _hub_json_error(401, "AUTH_REQUIRED", "Bearer invitation required.")
        try:
            enrollment = await asyncio.to_thread(nodes.redeem, token)
        except BridgeRejection:
            return _hub_json_error(401, "INVITE_INVALID", "Invitation is invalid or expired.")
        except Exception:
            return _hub_json_error(500, "HUB_ERROR", "Hub request failed.")
        return JSONResponse(
            enrollment.response(),
            headers={"Cache-Control": "no-store", "Pragma": "no-cache"},
        )

    async def whoami(request: Request) -> JSONResponse:
        rejected = host_error(request)
        if rejected is not None:
            return rejected
        token = _hub_bearer(request)
        if token is None:
            return _hub_json_error(401, "AUTH_REQUIRED", "Node authentication required.")
        try:
            principal = await asyncio.to_thread(nodes.authenticate, token)
        except (BridgeRejection, ValueError):
            return _hub_json_error(401, "NODE_AUTH_REQUIRED", "Node authentication required.")
        except Exception:
            return _hub_json_error(500, "HUB_ERROR", "Hub request failed.")
        return JSONResponse(principal.public(), headers=_node_lease_headers(principal))

    async def renew(request: Request) -> JSONResponse:
        rejected = host_error(request)
        if rejected is not None:
            return rejected
        if request.url.query:
            return _hub_json_error(400, "RENEW_INVALID", "Invalid renewal request.")
        token = _hub_bearer(request)
        if token is None:
            return _hub_json_error(401, "NODE_AUTH_REQUIRED", "Node authentication required.")
        media_type = request.headers.get("content-type", "").partition(";")[0].strip().lower()
        if media_type != "application/json":
            return _hub_json_error(415, "RENEW_INVALID", "Renew request must be JSON.")
        try:
            destination, generation, candidate = await _read_renew_body(request)
        except _WorkRequestError as error:
            return _hub_json_error(error.status, error.code, error.message)
        try:
            principal = await asyncio.to_thread(
                nodes.renew, token, destination, generation, candidate,
            )
        except NodeAuthenticationError:
            return _hub_json_error(401, "NODE_AUTH_REQUIRED", "Node authentication required.")
        except NodeDestinationMismatch:
            return _hub_json_error(
                409, "DESTINATION_MISMATCH",
                "Request destination does not match this authenticated Hub node.",
            )
        except NodeRenewalConflict:
            return _hub_json_error(
                409, "RENEW_CONFLICT", "Node renewal conflicts with the current credential.",
            )
        except NodeRenewalError:
            return _hub_json_error(400, "RENEW_INVALID", "Invalid renewal request.")
        except Exception:
            return _hub_json_error(500, "HUB_ERROR", "Hub request failed.")
        return JSONResponse(principal.public(), headers=_node_lease_headers(principal))

    return [
        Route(ENROLL_PATH, enroll, methods=["POST"]),
        Route(WHOAMI_PATH, whoami, methods=["GET"]),
        Route(RENEW_PATH, renew, methods=["POST"]),
    ]


class _WorkRequestError(Exception):
    def __init__(self, status: int, code: str, message: str):
        self.status = status
        self.code = code
        self.message = message
        super().__init__(message)


def _work_rejection_code(error: BridgeRejection) -> str:
    return error.code if isinstance(error, PublicBridgeError) else "REQUEST_REJECTED"


def _work_json_error(status: int, code: str, message: str) -> JSONResponse:
    return _hub_json_error(status, code, message)


_instruction_adapter = TypeAdapter(Instruction)


def _work_channel(value: Any) -> str:
    if not isinstance(value, str) or value not in get_args(Channel):
        raise _WorkRequestError(400, "INVALID_REQUEST", "Invalid notification channel.")
    return value


def _work_identifier(value: Any) -> str:
    if not isinstance(value, str):
        raise _WorkRequestError(400, "INVALID_REQUEST", "Invalid request fields.")
    try:
        return identifier(value)
    except BridgeRejection:
        raise _WorkRequestError(400, "INVALID_REQUEST", "Invalid request fields.") from None


def _work_task_id(value: Any) -> str:
    if (
        not isinstance(value, str) or not 1 <= len(value) <= 512
        or not bounded_utf8(value)
        or any(ord(char) < 32 or ord(char) == 127 for char in value)
    ):
        raise _WorkRequestError(400, "INVALID_REQUEST", "Invalid request fields.")
    return value


def _work_worker_id(value: Any) -> str:
    if not isinstance(value, str) or not value or not bounded_utf8(value):
        raise _WorkRequestError(400, "INVALID_REQUEST", "Invalid request fields.")
    return value


async def _read_work_body(request: Request) -> dict[str, Any]:
    length_header = request.headers.get("content-length")
    if length_header is not None:
        try:
            length = int(length_header)
        except ValueError:
            raise _WorkRequestError(400, "INVALID_REQUEST", "Invalid request body.") from None
        if length < 0:
            raise _WorkRequestError(400, "INVALID_REQUEST", "Invalid request body.")
        if length > MAX_WORK_REQUEST_BYTES:
            raise _WorkRequestError(413, "REQUEST_TOO_LARGE", "Request body is too large.")
    chunks: list[bytes] = []
    total = 0
    async for chunk in request.stream():
        if not isinstance(chunk, (bytes, bytearray)):
            raise _WorkRequestError(400, "INVALID_REQUEST", "Invalid request body.")
        total += len(chunk)
        if total > MAX_WORK_REQUEST_BYTES:
            raise _WorkRequestError(413, "REQUEST_TOO_LARGE", "Request body is too large.")
        chunks.append(bytes(chunk))
    raw = b"".join(chunks)
    if not raw:
        raise _WorkRequestError(400, "INVALID_REQUEST", "Invalid request body.")
    try:
        document = load_unique_json(raw.decode("utf-8"), document="Work request")
    except (UnicodeError, ValueError, RecursionError):
        raise _WorkRequestError(400, "INVALID_REQUEST", "Invalid request body.") from None
    if not isinstance(document, dict):
        raise _WorkRequestError(400, "INVALID_REQUEST", "Invalid request body.")
    return document


_MAX_RENEW_REQUEST_BYTES = 2 * 1024
_RENEW_DOCUMENT_KEYS = frozenset({"destination", "generation", "next_credential"})
_RENEW_DESTINATION_KEYS = frozenset({
    "kind", "origin", "hub_id", "node_id", "protocol_version",
})


async def _read_renew_body(request: Request) -> tuple[dict[str, Any], int, str]:
    chunks: list[bytes] = []
    total = 0
    async for chunk in request.stream():
        if not isinstance(chunk, (bytes, bytearray)):
            raise _WorkRequestError(400, "RENEW_INVALID", "Invalid renewal request.")
        total += len(chunk)
        if total > _MAX_RENEW_REQUEST_BYTES:
            raise _WorkRequestError(413, "RENEW_INVALID", "Renew request is too large.")
        chunks.append(bytes(chunk))
    raw = b"".join(chunks)
    if not raw:
        raise _WorkRequestError(400, "RENEW_INVALID", "Invalid renewal request.")
    try:
        document = load_unique_json(raw.decode("utf-8"), document="Renew request")
    except (UnicodeError, ValueError, RecursionError):
        raise _WorkRequestError(400, "RENEW_INVALID", "Invalid renewal request.") from None
    if not isinstance(document, dict) or set(document) != _RENEW_DOCUMENT_KEYS:
        raise _WorkRequestError(400, "RENEW_INVALID", "Invalid renewal request.")
    destination = document["destination"]
    if not isinstance(destination, dict) or set(destination) != _RENEW_DESTINATION_KEYS:
        raise _WorkRequestError(400, "RENEW_INVALID", "Invalid renewal request.")
    if any(
        not bounded_utf8(destination.get(field))
        for field in ("kind", "origin", "hub_id", "node_id")
    ) or type(destination.get("protocol_version")) is not int:
        raise _WorkRequestError(400, "RENEW_INVALID", "Invalid renewal request.")
    generation = document["generation"]
    if type(generation) is not int or generation < 1:
        raise _WorkRequestError(400, "RENEW_INVALID", "Invalid renewal request.")
    candidate = document["next_credential"]
    if not isinstance(candidate, str) or not CREDENTIAL_PATTERN.fullmatch(candidate):
        raise _WorkRequestError(400, "RENEW_INVALID", "Invalid renewal request.")
    return destination, generation, candidate


def _check_work_destination(document: dict[str, Any], principal, nodes: HubNodes) -> None:
    destination = document.get("destination")
    if not isinstance(destination, dict) or set(destination) != {
        "kind", "origin", "hub_id", "node_id", "protocol_version",
    }:
        raise _WorkRequestError(400, "INVALID_REQUEST", "Invalid request fields.")
    if any(
        not bounded_utf8(destination.get(field))
        for field in ("kind", "origin", "hub_id", "node_id")
    ):
        raise _WorkRequestError(400, "INVALID_REQUEST", "Invalid request fields.")
    if (
        destination.get("kind") != "remote"
        or destination.get("origin") != nodes.origin
        or destination.get("hub_id") != nodes.hub_id
        or destination.get("node_id") != principal.node_id
        or type(destination.get("protocol_version")) is not int
        or destination.get("protocol_version") != principal.protocol_version
    ):
        raise _WorkRequestError(
            409, "DESTINATION_MISMATCH", "Request destination does not match this authenticated Hub node.",
        )


def hub_work_routes(
    nodes: HubNodes, config: Config, *, read_receipt: Callable[[str], DeliveryReceipt],
    read_suspended: Callable[[], set[str]], clock: Callable[[], float],
    wake: Callable[[], Awaitable[None] | None] | None = None,
) -> list[Route]:
    """Authenticated node-to-Dispatcher work API; owner authority comes only from the bearer."""
    authority = urlsplit(nodes.origin).netloc

    def host_error(request: Request) -> JSONResponse | None:
        if request.headers.get("host") != authority:
            return _work_json_error(421, "HOST_MISMATCH", "Request host does not match the Hub origin.")
        return None

    async def receipt(notification_id: str):
        return await asyncio.to_thread(read_receipt, notification_id)

    async def wake_delivery() -> None:
        if wake is None:
            return
        try:
            result = wake()
            if inspect.isawaitable(result):
                await result
        except Exception:
            pass

    async def acknowledge(operation: str, notification_ids: list[str], *, batch_id=None):
        receipts = [await receipt(item) for item in notification_ids]
        if operation == "submit":
            result = _work_protocol.submission_reply(batch_id, receipts[0])
        elif operation == "ring":
            result = receipts[0]
        elif operation in ("instruction", "reassign"):
            result = _work_protocol.change_reply(receipts)
        else:
            raise ValueError("Unknown work acknowledgement operation.")
        await wake_delivery()
        return result

    async def handle(request: Request, operation: str) -> JSONResponse:
        rejected = host_error(request)
        if rejected is not None:
            return rejected
        token = _hub_bearer(request)
        if token is None:
            return _work_json_error(401, "AUTH_REQUIRED", "Node authentication required.")
        try:
            principal = await asyncio.to_thread(nodes.authenticate, token)
        except (BridgeRejection, ValueError):
            return _work_json_error(401, "NODE_AUTH_REQUIRED", "Node authentication required.")
        except Exception:
            return _work_json_error(500, "HUB_ERROR", "Hub request failed.")
        try:
            document = await _read_work_body(request)
            try:
                _work_protocol.check_fields(operation, document, enveloped=True)
            except ValueError:
                raise _WorkRequestError(400, "INVALID_REQUEST", "Invalid request fields.") from None
            _check_work_destination(document, principal, nodes)
            if operation == "profiles":
                try:
                    catalog = await asyncio.to_thread(shared_document, config.hub.shared_profiles_file)
                except (OSError, ValueError):
                    return _work_json_error(503, "PROFILES_UNAVAILABLE", "Shared profiles unavailable.")
                return JSONResponse(catalog, headers={"Cache-Control": "no-store", "Pragma": "no-cache"})
            if operation == "resolve_worker":
                try:
                    worker = config.sole_worker()
                except PublicBridgeError as error:
                    return _work_json_error(409, error.code, str(error))
                return JSONResponse(
                    _work_protocol.sole_worker_reply(worker),
                    headers={"Cache-Control": "no-store", "Pragma": "no-cache"},
                )
            if operation == "list_workers":
                suspended = await asyncio.to_thread(read_suspended)
                return JSONResponse(
                    {"workers": registered_workers(config, suspended=suspended)},
                    headers={"Cache-Control": "no-store", "Pragma": "no-cache"},
                )
            queue = nodes.queue_for(principal, clock=clock)
            if operation == "submit":
                batch_id = _work_identifier(document["batch_id"])
                worker = _work_worker_id(document["worker"])
                channel = _work_channel(document["channel"])
                raw_tasks = document["tasks"]
                if not isinstance(raw_tasks, list) or not 1 <= len(raw_tasks) <= MAX_BATCH_TASKS:
                    raise _WorkRequestError(400, "INVALID_TASK", "A batch must contain 1–6 tasks.")

                def bounded_task_documents():
                    for raw_task in raw_tasks:
                        if not bounded_utf8(raw_task, max_bytes=MAX_TASK_BYTES):
                            raise _WorkRequestError(400, "INVALID_TASK", "Invalid task payload.")
                        yield raw_task

                try:
                    admitted = admit_task_documents(batch_id, bounded_task_documents())
                except TaskAdmissionError as failure:
                    if failure.stage == "parse":
                        raise _WorkRequestError(
                            400, "INVALID_TASK", "Invalid task payload.",
                        ) from None
                    if isinstance(failure.cause, BridgeRejection):
                        raise _WorkRequestError(
                            400, _work_rejection_code(failure.cause), str(failure.cause),
                        ) from None
                    raise failure.cause from None
                notification_id = await asyncio.to_thread(
                    queue.enqueue_admitted, admitted, worker, channel,
                    validate_worker=config.worker,
                )
                result = await acknowledge("submit", [notification_id], batch_id=batch_id)
                return JSONResponse(
                    result, headers={"Cache-Control": "no-store", "Pragma": "no-cache"},
                )
            if operation == "status":
                batch_id = _work_identifier(document["batch_id"])
                representation = announced_status_representation(request.headers.getlist(REVIEW_HEADER))
                if representation is None:
                    raise _WorkRequestError(400, "INVALID_REQUEST", "Invalid request headers.")
                body, review_headers = status_reply_for_node(
                    await asyncio.to_thread(queue.status, batch_id), batch_id, representation=representation,
                )
                return JSONResponse(
                    body, headers={"Cache-Control": "no-store", "Pragma": "no-cache", **review_headers},
                )
            if operation == "find_results":
                result = await asyncio.to_thread(
                    queue.find_results, _work_identifier(document["worker"]),
                    document["from_utc"], document["until_utc"],
                    limit=document["limit"], cursor=document["cursor"],
                )
                return JSONResponse(result, headers={"Cache-Control": "no-store", "Pragma": "no-cache"})
            if operation == "set_result_review":
                result = await asyncio.to_thread(
                    queue.set_result_review, document["task_id"], flagged=document["flagged"],
                    expected_generation=document["expected_generation"], expected_epoch=document["expected_epoch"],
                )
                return JSONResponse(result, headers={"Cache-Control": "no-store", "Pragma": "no-cache"})
            if operation == "ring":
                batch_id = _work_identifier(document["batch_id"])
                worker = _work_worker_id(document["worker"])
                request_id = _work_identifier(document["request_id"])
                channel = _work_channel(document["channel"])
                notification_id = await asyncio.to_thread(
                    queue.ring, batch_id, worker, request_id, channel,
                    validate_worker=config.worker,
                )
                result = await acknowledge("ring", [notification_id])
                return JSONResponse(
                    result, headers={"Cache-Control": "no-store", "Pragma": "no-cache"},
                )
            task_id = _work_task_id(document["task_id"])
            request_id = _work_identifier(document["request_id"])
            if operation == "instruction":
                try:
                    value = _instruction_adapter.validate_python(document["instruction"])
                except Exception:
                    raise _WorkRequestError(400, "INVALID_REQUEST", "Invalid instruction.") from None
                notification_ids = await asyncio.to_thread(
                    queue.change, task_id, request_id, "instruction", value,
                )
            else:
                worker = _work_worker_id(document["worker"])
                notification_ids = await asyncio.to_thread(
                    queue.change, task_id, request_id, "reassign", worker,
                    validate_worker=config.worker,
                )
            result = await acknowledge(operation, notification_ids)
            return JSONResponse(
                result, headers={"Cache-Control": "no-store", "Pragma": "no-cache"},
            )
        except NodeAuthenticationError:
            return _work_json_error(401, "NODE_AUTH_REQUIRED", "Node authentication required.")
        except _WorkRequestError as error:
            return _work_json_error(error.status, error.code, error.message)
        except BridgeRejection as error:
            code = _work_rejection_code(error)
            return _work_json_error(INCIDENT_ERRORS.get(code, (400,))[0], code, str(error))
        except Exception:
            return _work_json_error(500, "HUB_ERROR", "Hub request failed.")

    def endpoint(operation: str):
        async def call(request: Request) -> JSONResponse:
            return await handle(request, operation)
        return call

    return [
        Route(_work_protocol.WORK_PATHS[name], endpoint(name), methods=["POST"])
        for name in _work_protocol.WORK_PATHS
    ]
