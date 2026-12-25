import base64
import hmac
import http.client
import ipaddress
import socket
import ssl
import time
from collections.abc import Awaitable, Callable, Sequence
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing, suppress
from dataclasses import dataclass, field
from typing import Any, Protocol
from urllib.parse import SplitResult, urlsplit

from ..core._delivery import EventOutcome
from ..core._encoding import encoded
from ..core.errors import BridgeRejection


CALLBACK_TIMEOUT = 5
MAX_CHALLENGE_BYTES = 4096
MAX_RESPONSE_BYTES = 65_536  # status line, headers, framing and body of one connection

# Listed here because the ipaddress classification flags change between Python releases.
_GLOBAL_IPV6 = ipaddress.ip_network("2000::/3")
_BLOCKED_NETWORKS = tuple(map(ipaddress.ip_network, (
    "0.0.0.0/8",
    "10.0.0.0/8",
    "100.64.0.0/10",  # shared address space, including Alibaba Cloud metadata
    "127.0.0.0/8",
    "168.63.129.16/32",  # Azure platform endpoint on a public address
    "169.254.0.0/16",  # link-local, including cloud metadata
    "172.16.0.0/12",
    "192.0.0.0/24",
    "192.0.2.0/24",
    "192.88.99.0/24",
    "192.168.0.0/16",
    "198.18.0.0/15",
    "198.51.100.0/24",
    "203.0.113.0/24",
    "224.0.0.0/4",
    "240.0.0.0/4",
    "2001::/23",  # IETF special purpose, including Teredo
    "2001:db8::/32",
    "2002::/16",  # 6to4 embeds an IPv4 destination
    "3fff::/20",
)))


class Callback(Protocol):
    def __call__(
        self, url: str, subscription_id: str, event_id: str, payload: dict[str, Any],
        keys: Sequence[bytes], *, read_challenge: bool = False,
    ) -> tuple[int, bytes]: ...


Clock = Callable[[], float]


def _callback_url(value: object) -> SplitResult:
    if not isinstance(value, str) or len(value) > 4096 or any(
        char.isspace() or ord(char) < 32 or 127 <= ord(char) <= 159 for char in value
    ):
        raise BridgeRejection("Expected an HTTPS webhook URL.")
    try:
        target = urlsplit(value)
        port = target.port
        value.encode()
    except ValueError:
        raise BridgeRejection("Invalid webhook URL.") from None
    if (
        target.scheme != "https" or not target.hostname or "#" in value
        or target.username is not None or target.password is not None
    ):
        raise BridgeRejection("Expected an HTTPS webhook URL without credentials or a fragment.")
    if port == 0 or target.netloc.endswith(":"):
        raise BridgeRejection("Invalid webhook port.")
    return target


def _remaining(deadline: float) -> float:
    remaining = deadline - time.monotonic()
    if remaining <= 0:
        raise TimeoutError("Webhook callback deadline exceeded.")
    return remaining


# These threads run only getaddrinfo, which cannot be interrupted.
_lookups = ThreadPoolExecutor(8, thread_name_prefix="webhook-dns")


def _resolve(host: str, port: int, deadline: float):
    _remaining(deadline)
    lookup = _lookups.submit(socket.getaddrinfo, host, port, type=socket.SOCK_STREAM)
    try:
        return lookup.result(_remaining(deadline))
    finally:
        # A queued lookup never starts, and nobody reads the answer of a running one.
        lookup.cancel()
        _remaining(deadline)


def _allowed_address(value: str) -> bool:
    ip = ipaddress.ip_address(value)
    if ip.version == 6 and ip not in _GLOBAL_IPV6:
        return False
    return not any(ip in network for network in _BLOCKED_NETWORKS)


class _DeadlineSocket(ssl.SSLSocket):
    _deadline: float
    _received = 0

    def do_handshake(self, block=False):
        self.settimeout(_remaining(self._deadline))
        super().do_handshake(block)
        _remaining(self._deadline)

    # SSLSocket.sendall calls send for each partial TLS write.
    def send(self, data, flags=0):
        self.settimeout(_remaining(self._deadline))
        written = super().send(data, flags)
        _remaining(self._deadline)
        return written

    # SSLSocket.recv and recv_into (including socket.makefile) call read.
    def read(self, size=1024, buffer=None):
        self.settimeout(_remaining(self._deadline))
        data = super().read(size, buffer)
        _remaining(self._deadline)
        self._received += len(data) if buffer is None else data
        if self._received > MAX_RESPONSE_BYTES:
            raise http.client.HTTPException("Webhook response is too large.")
        return data


class PublicHTTPSConnection(http.client.HTTPSConnection):
    def __init__(self, host: str, port: int | None = None, *, timeout: float = CALLBACK_TIMEOUT):
        self._deadline = time.monotonic() + timeout
        super().__init__(host, port, timeout=timeout)
        self._context.sslsocket_class = _DeadlineSocket

    def connect(self):
        addresses = _resolve(self.host, self.port, self._deadline)
        if not all(_allowed_address(address[0]) for *_, address in addresses):
            raise BridgeRejection("Webhook address must resolve only to public IP addresses.")
        last_error = OSError("No webhook addresses found.")
        for family, socktype, proto, _, address in addresses:
            _remaining(self._deadline)
            connection = None
            try:
                connection = socket.socket(family, socktype, proto)
                connection.settimeout(_remaining(self._deadline))
                connection.connect(address)
                _remaining(self._deadline)
                connection = self._context.wrap_socket(
                    connection, server_hostname=self.host, do_handshake_on_connect=False,
                )
                connection._deadline = self._deadline
                connection.do_handshake()
                _remaining(self._deadline)
                self.sock = connection
                return
            except OSError as error:
                last_error = error
            finally:
                if connection is not None and connection is not self.sock:
                    with suppress(OSError):
                        connection.close()
        _remaining(self._deadline)
        raise last_error


def post_callback(
    url: str, subscription_id: str, event_id: str, payload: dict[str, Any],
    keys: Sequence[bytes], *, read_challenge: bool = False, clock: Clock = time.time,
) -> tuple[int, bytes]:
    target = _callback_url(url)
    body = encoded(payload).encode()
    timestamp = str(int(clock()))
    signed = f"{event_id}.{timestamp}.".encode() + body
    signatures = [b"v1," + base64.b64encode(hmac.digest(key, signed, "sha256")) for key in keys]
    headers = {
        "Content-Type": "application/json",
        "webhook-id": event_id,
        "webhook-timestamp": timestamp,
        "webhook-signature": b" ".join(signatures).decode(),
        "X-MCP-Subscription-Id": subscription_id,
    }
    path = target.path or "/"
    if "?" in url:
        path += "?" + target.query
    with closing(PublicHTTPSConnection(target.hostname, target.port or 443, timeout=CALLBACK_TIMEOUT)) as connection:
        connection.request("POST", path, body, headers)
        with closing(connection.getresponse()) as response:
            _remaining(connection._deadline)
            challenge = response.read(MAX_CHALLENGE_BYTES + 1) if read_challenge else b""
            _remaining(connection._deadline)
            if len(challenge) > MAX_CHALLENGE_BYTES:
                raise http.client.HTTPException("Webhook challenge response is too large.")
            return response.status, challenge


@dataclass(frozen=True)
class PreparedEvent:
    _callback: Callback = field(repr=False)
    _url: str = field(repr=False)
    _subscription_id: str = field(repr=False)
    _event_id: str = field(repr=False)
    _payload: dict[str, Any] = field(repr=False)
    _keys: tuple[bytes, ...] = field(repr=False)

    def post(self) -> EventOutcome:
        try:
            status, _ = self._callback(
                self._url, self._subscription_id, self._event_id, self._payload, self._keys, read_challenge=False,
            )
        except ValueError:
            return EventOutcome("failed", "MCP event destination failed validation.")
        except (OSError, http.client.HTTPException):
            return EventOutcome("uncertain", "MCP event delivery was not acknowledged.", retryable=True)
        if 200 <= status < 300:
            return EventOutcome("accepted", f"MCP event acknowledged (HTTP {status}).")
        return EventOutcome(
            "failed", f"MCP event rejected (HTTP {status}).",
            retryable=status in (408, 429) or status >= 500,
        )


# None means the notice was closed before this attempt, so nothing was sent.
SendEvent = Callable[[PreparedEvent], Awaitable[EventOutcome | None]]
