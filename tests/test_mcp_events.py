import asyncio
import base64
import errno
import hashlib
import hmac
import http.client
import json
import os
import socket
import sqlite3
import ssl
import tempfile
import threading
import unittest
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing, contextmanager
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, patch

import httpx
import jwt
from cryptography.hazmat.primitives.asymmetric import rsa

from mcp.server.auth.provider import AccessToken
from mcp.server.mcpserver import MCPServer
from mcp.server.transport_security import TransportSecuritySettings

from babojubus.core._delivery import Notice, Outcome
from babojubus.hub import mcp_events
from babojubus.hub._identity import authenticated_worker
from babojubus.notify import _subscriptions
from babojubus.storage._storage import STORAGE_APPLICATION_ID, _Store
from babojubus.storage._worker_access import set_suspended_in
from babojubus.configuration.settings import Config
from babojubus.core.errors import BridgeRejection, PublicBridgeError
from babojubus.hub.mcp_events import (
    EVENT, EVENT_DEFINITION, CallbackError, EventRequests, EventSubscriptions, EventsMCPServer, PreparedEvent,
    PublicHTTPSConnection, Subscription, event_time, post_callback,
)
from babojubus.queue.queue import Queue
from babojubus.core._encoding import encoded
from babojubus.hub.worker_mcp import worker_server


URL = "https://receiver.example.com/callback"
KEY = b"k" * 32
NEW_KEY = b"n" * 32
TOKEN = "test-worker-token-for-events-123456"


class ScriptedCallback:
    def __init__(self, *, verification=None, delivery=None):
        self.verification = verification
        self.delivery = delivery
        self.calls = []

    def __call__(self, url, subscription_id, event_id, payload, keys, *, read_challenge=False):
        call = (url, subscription_id, event_id, payload.copy(), keys, read_challenge)
        self.calls.append(call)
        if read_challenge:
            if self.verification:
                return self.verification(*call)
            return 200, json.dumps({"challenge": payload["challenge"]}).encode()
        if self.delivery:
            return self.delivery(*call)
        return 202, b""


def signing_secret(key=KEY):
    return "whsec_" + base64.b64encode(key).decode()


def params(key=KEY, *, url=URL, **extra):
    delivery = {"mode": "webhook", "url": url}
    if key is not None:
        delivery["secret"] = signing_secret(key)
    return {"name": EVENT, "delivery": delivery, **extra}


def dns_answer(ip):
    if ":" in ip:
        return socket.AF_INET6, socket.SOCK_STREAM, 6, "", (ip, 443, 0, 0)
    return socket.AF_INET, socket.SOCK_STREAM, 6, "", (ip, 443)


@contextmanager
def simulated_receiver(*attempts):
    """Script one DNS answer and one TLS reply per attempt; a reply of None allows no connection."""
    calls = SimpleNamespace(destinations=[], hostnames=[], requests=[])
    replies = [reply for _, reply in attempts if reply is not None]
    pairs = [socket.socketpair() for _ in replies]

    class Client(socket.socket):
        def connect(self, address):
            calls.destinations.append(address)

    clients = [Client(fileno=client.detach()) for client, _ in pairs]
    unused = iter(clients)

    def create(*_):
        sock = next(unused, None)
        if sock is None:
            raise AssertionError("Unexpected webhook connection")
        return sock

    def wrap(context, sock, server_side, hostname, **_):
        reply = replies[len(calls.requests)]
        request, pending = bytearray(), None
        calls.hostnames.append(hostname)
        calls.requests.append(request)

        def write(data):
            request.extend(data)
            return len(data)

        def read(size, buffer):
            nonlocal pending
            if pending is None:
                pending = bytearray(reply(request) if callable(reply) else reply)
            chunk = pending[:size]
            del pending[:len(chunk)]
            buffer[:len(chunk)] = chunk
            return len(chunk)

        return Mock(do_handshake=lambda: None, write=write, read=read)

    try:
        with (
            patch("babojubus.notify._webhook.socket.getaddrinfo", side_effect=[
                [dns_answer(ip) for ip in ips] for ips, _ in attempts
            ]) as calls.lookup,
            patch("babojubus.notify._webhook.socket.socket", side_effect=create),
            patch.object(ssl.SSLContext, "_wrap_socket", new=wrap),
        ):
            yield calls
    finally:
        for sock in (*clients, *(peer for _, peer in pairs)):
            sock.close()


def echo_challenge(request):
    body = json.dumps({"challenge": json.loads(request.partition(b"\r\n\r\n")[2])["challenge"]}).encode()
    return b"HTTP/1.1 200 OK\r\nContent-Length: %d\r\n\r\n%b" % (len(body), body)


async def during_reserved_write(database, operation, *, writes):
    """A second connection releases its writer lock only after the loop runs."""
    loop = asyncio.get_running_loop()
    ready = asyncio.Event()
    heartbeat = asyncio.Event()
    release = threading.Event()
    connect = sqlite3.connect

    def hold():
        with closing(connect(database)) as db:
            db.execute("BEGIN IMMEDIATE")
            loop.call_soon_threadsafe(ready.set)
            timely = release.wait(3)
            db.rollback()
            return timely

    def beat():
        heartbeat.set()
        release.set()

    def observe(*args, **kwargs):
        db = connect(*args, **kwargs)

        def trace(statement):
            if statement == "BEGIN IMMEDIATE":
                loop.call_soon_threadsafe(beat)

        db.set_trace_callback(trace)
        return db

    holder = asyncio.create_task(asyncio.to_thread(hold))
    try:
        await asyncio.wait_for(ready.wait(), 2)
        with patch("sqlite3.connect", side_effect=observe if writes else connect):
            result = await asyncio.wait_for(operation(), 2)
        if writes != heartbeat.is_set() or (not writes and holder.done()):
            raise AssertionError("Unexpected writer-lock use")
        return result
    finally:
        release.set()
        if not await holder:
            raise AssertionError("The writer released on its external safety timeout")


class LogChannelTests(unittest.TestCase):
    def test_log_names_do_not_follow_the_folders(self):
        self.assertEqual(mcp_events.logger.name, "babojubus.mcp_events")
        self.assertEqual(_subscriptions.logger.name, "babojubus._subscriptions")


class EventSubscriptionsTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        directory = self.enterContext(tempfile.TemporaryDirectory())
        self.now = 10_000
        self.store = _Store(str(Path(directory) / "queue.sqlite"))
        self.callback = ScriptedCallback()
        self.sleeps = []
        self.attempts = []
        self.events = self.open_events(self.store)

    def open_events(self, store, *, sleeper=None):
        return EventSubscriptions(
            store, clock=lambda: self.now, callback=self.callback,
            sleeper=self.advance_time if sleeper is None else sleeper,
        )

    async def advance_time(self, seconds):
        self.sleeps.append(seconds)
        self.now += seconds

    async def send_event(self, prepared: PreparedEvent):
        self.assertEqual(repr(prepared), "PreparedEvent()")
        outcome = await asyncio.to_thread(prepared.post)
        self.attempts.append(outcome)
        return outcome

    async def deliver(self, *, worker="dot", events=None, notice=None):
        events = self.events if events is None else events
        notice = Notice("notice", worker, "batch", "new", None, 9000) if notice is None else notice
        return await events.deliver(notice, send=self.send_event)

    async def subscribe(self, key=KEY, *, url=URL, ttl_ms=None):
        return await self.events.subscribe("dot", url=url, secret=signing_secret(key), ttl_ms=ttl_ms)

    async def assert_delivery_keys(self, subscription_id, keys):
        start = len(self.callback.calls)
        self.assertEqual(await self.deliver(), Outcome("accepted", "MCP event acknowledged (HTTP 202)."))
        call, = self.callback.calls[start:]
        self.assertEqual((call[1], call[4], call[5]), (subscription_id, keys, False))

    async def test_url_and_key_validation(self):
        bad_urls = (
            "http://example.com", "https:///x", "https://user@example.com", "https://:pass@example.com",
            URL + "#", URL + "#fragment", URL + "\x7f", URL + "\n", URL + " ",
            "https://example.com:0", "https://example.com:bad", "https://example.com:65536",
            "https://example.com:", URL + "a" * 4096, "https://[sensitive-url", None,
        )
        bad_keys = (
            None, "other", "whsec_%%%", "whsec_😀", "whsec_" + "a" * 95,
            signing_secret(b"k" * 23), signing_secret(b"k" * 65),
        )
        for url, secret in (
            *((url, signing_secret()) for url in bad_urls),
            *((URL, secret) for secret in bad_keys),
        ):
            with self.subTest(url=url, secret=secret), self.assertRaises(ValueError) as error:
                await self.events.subscribe("dot", url=url, secret=secret)
            self.assertNotIn("sensitive-url", str(error.exception))
        self.assertEqual(self.callback.calls, [])
        self.assertIsNone(await self.deliver())
        raw_url = "https://Receiver.example.com:443/callback"
        subscription = await self.subscribe(b"k" * 24, url=raw_url)
        digest = hashlib.sha256(encoded(["dot", EVENT, raw_url]).encode()).hexdigest()
        self.assertEqual(subscription.id, "sub_" + digest)
        self.assertEqual(self.callback.calls[0][0], raw_url)
        self.assertNotEqual((await self.subscribe(b"k" * 64)).id, subscription.id)

    async def test_ttl_and_expiry(self):
        for ttl in (True, False, 0, -1, "1000", 1000.0):
            with self.subTest(ttl=ttl), self.assertRaisesRegex(ValueError, "ttlMs"):
                await self.subscribe(ttl_ms=ttl)
        self.assertEqual(self.callback.calls, [])
        for ttl, seconds in ((None, 86400), (1, 1), (2999, 2), (86400001, 86400)):
            with self.subTest(ttl=ttl):
                receipt = await self.subscribe(ttl_ms=ttl)
                self.assertEqual(receipt, Subscription(receipt.id, self.now + seconds))
                self.now += seconds - 1
                await self.assert_delivery_keys(receipt.id, (KEY,))
                self.now += 1
                self.assertIsNone(await self.deliver())
        self.assertEqual(len(self.callback.calls), 8)
        self.assertEqual(len(self.attempts), 4)

    async def test_cache_is_not_sliding(self):
        first = await self.subscribe()
        self.now += 3600
        renewed = await self.subscribe()
        self.assertEqual(renewed.id, first.id)
        self.assertNotEqual(renewed.expires_at, first.expires_at)
        self.assertEqual(len(self.callback.calls), 1)
        self.now += 1
        await self.subscribe()
        await self.subscribe(NEW_KEY)
        self.assertEqual([call[4] for call in self.callback.calls], [(KEY,), (KEY,), (NEW_KEY,)])

    async def test_rotation_order_and_deadline(self):
        sub = (await self.subscribe()).id
        await self.subscribe(NEW_KEY)
        self.now += 299
        await self.subscribe(NEW_KEY)
        await self.assert_delivery_keys(sub, (NEW_KEY, KEY))
        self.now += 1
        await self.assert_delivery_keys(sub, (NEW_KEY,))
        third_key = b"t" * 32
        await self.subscribe(third_key)
        await self.subscribe(KEY)
        await self.assert_delivery_keys(sub, (KEY, third_key))
        self.now += 86400
        await self.subscribe(NEW_KEY)
        await self.assert_delivery_keys(sub, (NEW_KEY,))

    async def test_verification_failures_preserve_subscription(self):
        sub = (await self.subscribe()).id
        for failure in (
            TimeoutError("sensitive"), OSError("sensitive"), http.client.HTTPException("sensitive"),
            ValueError("sensitive"), (302, b"sensitive"), (200, b"invalid"), (200, b"[]"),
            (200, b"{}"), (200, b'{"challenge":5}'), (200, b'{"challenge":"sensitive"}'),
        ):
            def verify(*_):
                if isinstance(failure, Exception):
                    raise failure
                return failure

            self.callback.verification = verify
            with self.subTest(failure=failure), self.assertRaises(CallbackError) as error:
                await self.subscribe(NEW_KEY)
            reason = "timeout" if isinstance(failure, TimeoutError) else "challenge_failed"
            self.assertEqual((error.exception.reason, str(error.exception)), (reason, reason))
            with self.assertRaises(CallbackError):
                await self.subscribe(NEW_KEY, url=URL + "/new")
            await self.assert_delivery_keys(sub, (KEY,))
        self.now += 86400
        self.assertIsNone(await self.deliver())

    async def test_owner_and_reopened_store(self):
        sub = (await self.subscribe()).id
        other = self.open_events(_Store(self.store.database))
        self.assertIsNone(await self.deliver(worker="other", events=other))
        self.assertEqual(other.unsubscribe("other", url=URL), None)
        self.assertEqual(await self.deliver(events=other), Outcome("accepted", "MCP event acknowledged (HTTP 202)."))
        self.assertEqual(self.callback.calls[-1][1], sub)
        self.assertEqual(other.unsubscribe("dot", url=URL), None)
        reopened = self.open_events(_Store(self.store.database))
        self.assertIsNone(await self.deliver(events=reopened))
        self.assertEqual(reopened.unsubscribe("dot", url=URL), None)

    async def test_subscription_discovery_and_preparation_read_through_reserved_writer(self):
        await self.subscribe()
        result = await during_reserved_write(self.store.database, self.deliver, writes=False)
        self.assertEqual(result, Outcome("accepted", "MCP event acknowledged (HTTP 202)."))
        self.assertEqual(len(self.attempts), 1)
        renewal = await during_reserved_write(self.store.database, self.subscribe, writes=True)
        self.assertEqual(renewal.id, self.callback.calls[-1][1])
        self.assertEqual(len(self.callback.calls), 2)

    async def test_concurrent_verified_renewals(self):
        sub = (await self.subscribe()).id
        third_key = b"t" * 32
        first_started = asyncio.Event()
        second_started = asyncio.Event()
        first_release = threading.Event()
        second_release = threading.Event()
        loop = asyncio.get_running_loop()
        independent = self.open_events(_Store(self.store.database))

        def verify(url, sub_id, event_id, payload, keys, read_challenge):
            started, release = (
                (first_started, first_release) if keys == (NEW_KEY,) else (second_started, second_release)
            )
            loop.call_soon_threadsafe(started.set)
            if not release.wait(3):
                raise AssertionError("Verification was not released")
            return 200, json.dumps({"challenge": payload["challenge"]}).encode()

        self.callback.verification = verify
        first = asyncio.create_task(self.subscribe(NEW_KEY))
        second = asyncio.create_task(independent.subscribe("dot", url=URL, secret=signing_secret(third_key)))
        try:
            await asyncio.wait_for(asyncio.gather(first_started.wait(), second_started.wait()), 2)
            await self.assert_delivery_keys(sub, (KEY,))
            self.now += 10
            second_release.set()
            self.assertEqual((await second).expires_at, self.now + 86400)
            await self.assert_delivery_keys(sub, (third_key, KEY))
            self.now += 7
            first_release.set()
            self.assertEqual((await first).expires_at, self.now + 86400)
            await self.assert_delivery_keys(sub, (NEW_KEY, third_key))
        finally:
            first_release.set()
            second_release.set()
            await asyncio.gather(first, second, return_exceptions=True)

    async def test_failed_concurrent_renewal_preserves_committed_rotation(self):
        original = await self.subscribe()
        started = asyncio.Event()
        release = threading.Event()
        loop = asyncio.get_running_loop()
        third_key = b"t" * 32
        independent = self.open_events(_Store(self.store.database))

        def verify(url, sub_id, event_id, payload, keys, read_challenge):
            if keys == (third_key,):
                loop.call_soon_threadsafe(started.set)
                if not release.wait(3):
                    raise AssertionError("Verification was not released")
                return 200, b"{}"
            return 200, json.dumps({"challenge": payload["challenge"]}).encode()

        self.callback.verification = verify
        losing = asyncio.create_task(independent.subscribe("dot", url=URL, secret=signing_secret(third_key)))
        try:
            await asyncio.wait_for(started.wait(), 2)
            winner = await self.subscribe(NEW_KEY, ttl_ms=120_000)
            release.set()
            with self.assertRaises(CallbackError) as error:
                await asyncio.wait_for(losing, 2)
            self.assertEqual(error.exception.reason, "challenge_failed")
            self.assertEqual(winner.id, original.id)
            await self.assert_delivery_keys(winner.id, (NEW_KEY, KEY))
            self.now = winner.expires_at
            self.assertIsNone(await self.deliver())
        finally:
            release.set()
            await asyncio.gather(losing, return_exceptions=True)

    async def test_unsubscribe_fences_every_pending_verification(self):
        independent = self.open_events(_Store(self.store.database))
        loop = asyncio.get_running_loop()
        for renewal in (False, True):
            with self.subTest(renewal=renewal):
                self.events.unsubscribe("dot", url=URL)
                if renewal:
                    original = await self.subscribe()
                    self.assertEqual((await self.subscribe()).id, original.id)
                    self.now += 3601

                started = {key: asyncio.Event() for key in (KEY, NEW_KEY)}
                release = threading.Event()

                def verify(url, sub, event, payload, keys, read_challenge):
                    loop.call_soon_threadsafe(started[keys[0]].set)
                    if not release.wait(3):
                        raise AssertionError("Verification was not released")
                    return 200, json.dumps({"challenge": payload["challenge"]}).encode()

                self.callback.verification = verify
                pending = [
                    asyncio.create_task(events.subscribe("dot", url=URL, secret=signing_secret(key)))
                    for events, key in ((self.events, KEY), (independent, NEW_KEY))
                ]
                try:
                    await asyncio.wait_for(asyncio.gather(*(event.wait() for event in started.values())), 2)
                    independent.unsubscribe("dot", url=URL)
                    self.assertIsNone(await self.deliver())
                    self.callback.verification = None
                    if renewal:
                        fresh_key = b"f" * 32
                        fresh = await self.subscribe(fresh_key)
                        self.assertEqual(fresh.id, original.id)
                    release.set()
                    for verification in pending:
                        with self.assertRaisesRegex(ValueError, "Subscription verification was superseded"):
                            await verification
                    if renewal:
                        await self.assert_delivery_keys(fresh.id, (fresh_key,))
                    else:
                        self.assertIsNone(await self.deliver())
                finally:
                    release.set()
                    self.callback.verification = None
                    await asyncio.gather(*pending, return_exceptions=True)

    def open_hub_events(self, name="hub.sqlite"):
        self.store = self.hub_store(name)
        self.events = self.open_events(self.store)

    def hub_store(self, name="hub.sqlite"):
        path = Path(self.store.database).with_name(name)
        return _Store(str(path), mode="hub", key_source=bytes(range(32)), clock=lambda: self.now)

    def set_suspended(self, suspended, worker="dot"):
        """Change the hold from a connection the service does not share, as the operator does."""
        with self.hub_store(Path(self.store.database).name).transaction() as db:
            self.assertTrue(set_suspended_in(db, worker, suspended, self.now))

    def grant_owners(self):
        with closing(sqlite3.connect(self.store.database)) as db:
            return [
                [row[0] for row in db.execute(f"SELECT worker FROM {table} ORDER BY worker")]
                for table in ("event_subscriptions", "event_verifications")
            ]

    async def test_suspension_removes_subscriptions_that_no_cached_check_can_restore(self):
        self.open_hub_events()
        await self.subscribe()
        await self.subscribe(NEW_KEY)  # The old key stays valid for a while after a rotation.
        await self.events.subscribe("other", url=URL, secret=signing_secret())
        await self.subscribe(url=URL + "/lapsed", ttl_ms=1000)
        self.now += 1
        self.set_suspended(True)
        self.assertEqual(self.grant_owners(), [["other"], []])
        self.callback.calls.clear()

        async def unsubscribe():
            self.events.unsubscribe("dot", url=URL)

        async def list_events():
            self.events.require_catalog_access("dot")

        for label, call in (
            ("cached", lambda: self.subscribe(NEW_KEY)), ("new", lambda: self.subscribe(url=URL + "/new")),
            ("unsubscribe", unsubscribe), ("list", list_events),
        ):
            with self.subTest(call=label):
                with self.assertRaises(PublicBridgeError) as denied:
                    await call()
                self.assertEqual(denied.exception.code, "WORKER_SUSPENDED")
        self.assertEqual(self.callback.calls, [])
        self.assertIsNone(await self.deliver())
        self.events.require_catalog_access("other")
        self.assertEqual((await self.deliver(worker="other")).state, "accepted")

        self.set_suspended(False)
        self.assertIsNone(await self.deliver())
        fresh_key = b"f" * 32
        fresh = await self.subscribe(fresh_key)
        await self.assert_delivery_keys(fresh.id, (fresh_key,))

    async def test_suspension_fences_every_pending_verification(self):
        loop = asyncio.get_running_loop()
        fresh_key = b"f" * 32
        for recovered in (False, True):
            with self.subTest(recovered=recovered):
                self.open_hub_events(f"hub-{recovered}.sqlite")
                independent = self.open_events(self.hub_store(Path(self.store.database).name))
                started = {key: asyncio.Event() for key in (KEY, NEW_KEY)}
                release = threading.Event()

                def verify(url, sub, event, payload, keys, read_challenge):
                    loop.call_soon_threadsafe(started[keys[0]].set)
                    if not release.wait(3):
                        raise AssertionError("Verification was not released")
                    return 200, json.dumps({"challenge": payload["challenge"]}).encode()

                self.callback.verification = verify
                pending = [
                    asyncio.create_task(events.subscribe("dot", url=URL, secret=signing_secret(key)))
                    for events, key in ((self.events, KEY), (independent, NEW_KEY))
                ]
                try:
                    await asyncio.wait_for(asyncio.gather(*(event.wait() for event in started.values())), 2)
                    self.set_suspended(True)
                    self.assertEqual(self.grant_owners(), [[], []])
                    self.callback.verification = None
                    if recovered:
                        self.set_suspended(False)
                        fresh = await self.subscribe(fresh_key)
                    release.set()
                    for verification in pending:
                        with self.assertRaisesRegex(BridgeRejection, "superseded" if recovered else "suspended"):
                            await verification
                    if recovered:
                        await self.assert_delivery_keys(fresh.id, (fresh_key,))
                    else:
                        self.assertEqual(self.grant_owners(), [[], []])
                finally:
                    release.set()
                    self.callback.verification = None
                    await asyncio.gather(*pending, return_exceptions=True)

    async def test_suspension_before_the_challenge_sends_nothing(self):
        for recovered in (False, True):
            with self.subTest(recovered=recovered):
                self.open_hub_events(f"hub-{recovered}.sqlite")
                begin = self.events._begin_verification

                def begin_then_suspend(*args):
                    self.assertIsNone(begin(*args))
                    self.set_suspended(True)
                    if recovered:
                        self.set_suspended(False)

                with patch.object(self.events, "_begin_verification", begin_then_suspend):
                    with self.assertRaisesRegex(BridgeRejection, "superseded" if recovered else "suspended"):
                        await self.subscribe()
                self.assertEqual(self.callback.calls, [])
                self.assertEqual(self.grant_owners(), [[], []])

    async def test_held_worker_is_denied_however_it_authenticated(self):
        self.open_hub_events()
        resource = "https://review.example.com/mcp"
        oauth = {
            "issuer": "https://login.example.com", "jwks_url": "https://login.example.com/jwks",
            "resource_url": resource,
        }
        private = await asyncio.to_thread(rsa.generate_private_key, public_exponent=65537, key_size=2048)
        public = jwt.PyJWK.from_json(jwt.algorithms.RSAAlgorithm.to_jwk(private.public_key()))

        def signed(subject):
            return jwt.encode({
                "iss": oauth["issuer"], "aud": resource, "sub": subject, "exp": 4102444800,
                "scope": "bridge:worker",
            }, private, algorithm="RS256")

        other_token = "other-worker-token-for-events-123456"
        identities = (
            ("bearer", Config(database=self.store.database, workers={
                "dot": {"token_env": "EVENT_TEST_TOKEN"}, "other": {"token_env": "EVENT_OTHER_TOKEN"},
            }), "http://localhost:8731", (TOKEN, other_token, "unknown-worker-token-1234567890123")),
            ("oauth", Config(database=self.store.database, workers={
                "dot": {"oauth_subject": "subject-dot"}, "other": {"oauth_subject": "subject-other"},
            }, oauth=oauth), "https://review.example.com",
             (signed("subject-dot"), signed("subject-other"), signed("subject-unknown"))),
        )
        self.set_suspended(True)
        self.enterContext(patch.dict(os.environ, {"EVENT_TEST_TOKEN": TOKEN, "EVENT_OTHER_TOKEN": other_token}))
        self.enterContext(patch.object(jwt.PyJWKClient, "get_signing_key_from_jwt", return_value=public))
        for label, config, base_url, (held, other, unknown) in identities:
            app = worker_server(
                Queue(self.store, 1800), config, 8731, events=self.events, oauth=label == "oauth",
            ).streamable_http_app()
            async with app.router.lifespan_context(app), httpx.AsyncClient(
                transport=httpx.ASGITransport(app), base_url=base_url,
            ) as http:
                async def request(token, method, params):
                    return await http.post("/mcp", headers={
                        "Authorization": f"Bearer {token}", "Accept": "application/json",
                    }, json={"jsonrpc": "2.0", "id": 1, "method": method, "params": params})

                claim = ("tools/call", {"name": "bridge_claim_tasks", "arguments": {}})
                with self.subTest(identity=label):
                    denied = (await request(held, *claim)).json()["result"]
                    self.assertTrue(denied["isError"])
                    self.assertIn("Worker access is suspended.", denied["content"][0]["text"])
                    self.assertEqual((await request(held, "events/list", {})).json()["error"], {
                        "code": -32602, "message": "Worker access is suspended.",
                    })
                    # Static connection metadata stays available.
                    self.assertIn("tools", (await request(held, "tools/list", {})).json()["result"])
                    self.assertIn("capabilities", (await request(held, "initialize", {
                        "protocolVersion": "2025-11-25", "capabilities": {},
                        "clientInfo": {"name": "test", "version": "1"},
                    })).json()["result"])
                    allowed = (await request(other, *claim)).json()["result"]
                    self.assertEqual(allowed["structuredContent"], {"tasks": []})
                    self.assertEqual(
                        (await request(other, "events/list", {})).json()["result"], {"events": [EVENT_DEFINITION]},
                    )
                    self.assertEqual((await request(unknown, *claim)).status_code, 401)

    async def test_subscription_quota_admission_rotation_and_expiry(self):
        urls = [f"{URL}/{index}" for index in range(9)]
        for index, url in enumerate(urls[:8]):
            await self.subscribe(url=url, ttl_ms=1000 if index == 1 else None)
        before = len(self.callback.calls)
        with self.assertRaisesRegex(ValueError, "Active webhook subscription limit"):
            await self.subscribe(url=urls[8])
        await self.subscribe(url=urls[0])
        self.assertEqual(len(self.callback.calls), before)
        rotated = await self.subscribe(NEW_KEY, url=urls[0])
        await self.events.subscribe("other", url=urls[8], secret=signing_secret())
        self.now += 1
        await self.subscribe(url=urls[8])
        with self.assertRaisesRegex(ValueError, "Active webhook subscription limit"):
            await self.subscribe(url=urls[1])
        self.events.unsubscribe("dot", url=urls[8])
        await self.subscribe(url=urls[1])
        start = len(self.callback.calls)
        self.assertEqual((await self.deliver()).state, "accepted")
        self.assertEqual(len(self.callback.calls[start:]), 8)
        self.assertIn((rotated.id, (NEW_KEY, KEY)), [(call[1], call[4]) for call in self.callback.calls[start:]])
        self.assertEqual((await self.deliver(worker="other")).state, "accepted")
        self.assertEqual(self.callback.calls[-1][0], urls[8])

    async def test_independent_verifications_race_for_the_last_slot(self):
        for index in range(7):
            await self.subscribe(url=f"{URL}/{index}")
        independent = self.open_events(_Store(self.store.database))
        loop = asyncio.get_running_loop()
        urls = (URL + "/winner", URL + "/loser")
        started = {url: asyncio.Event() for url in urls}
        release = {url: threading.Event() for url in urls}

        def verify(url, sub, event, payload, keys, read_challenge):
            loop.call_soon_threadsafe(started[url].set)
            if not release[url].wait(3):
                raise AssertionError("Verification was not released")
            return 200, json.dumps({"challenge": payload["challenge"]}).encode()

        self.callback.verification = verify
        winner, loser = pending = [
            asyncio.create_task(events.subscribe("dot", url=url, secret=signing_secret()))
            for url, events in zip(urls, (self.events, independent))
        ]
        try:
            await asyncio.wait_for(asyncio.gather(*(event.wait() for event in started.values())), 2)
            release[urls[0]].set()
            await winner
            release[urls[1]].set()
            with self.assertRaisesRegex(ValueError, "Active webhook subscription limit"):
                await loser
            with closing(sqlite3.connect(self.store.database)) as db:
                self.assertEqual(db.execute("SELECT COUNT(*) FROM event_verifications").fetchone(), (0,))
        finally:
            for event in release.values():
                event.set()
            await asyncio.gather(*pending, return_exceptions=True)

    async def test_cancelled_verification_discards_only_its_ticket(self):
        original = await self.subscribe()
        started = asyncio.Event()
        release = threading.Event()
        loop = asyncio.get_running_loop()

        def verify(url, sub, event, payload, keys, read_challenge):
            loop.call_soon_threadsafe(started.set)
            if not release.wait(3):
                raise AssertionError("Verification was not released")
            return 200, json.dumps({"challenge": payload["challenge"]}).encode()

        self.callback.verification = verify
        pending = asyncio.create_task(self.subscribe(NEW_KEY))
        try:
            await asyncio.wait_for(started.wait(), 2)
            pending.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await pending
            with closing(sqlite3.connect(self.store.database)) as db:
                self.assertEqual(db.execute("SELECT COUNT(*) FROM event_verifications").fetchone(), (0,))
            await self.assert_delivery_keys(original.id, (KEY,))
        finally:
            release.set()
            await asyncio.gather(pending, return_exceptions=True)

    async def test_foreign_application_id_is_refused_and_fresh_store_claims_it(self):
        root = Path(self.store.database).parent
        foreign = str(root / "foreign-application.sqlite")
        with closing(sqlite3.connect(foreign)) as db, db:
            db.execute("PRAGMA application_id = 123456789")
        raw_before = Path(foreign).read_bytes()
        with self.assertRaisesRegex(ValueError, "Foreign queue database application ID 123456789"):
            _Store(foreign)
        self.assertEqual(Path(foreign).read_bytes(), raw_before)
        with closing(sqlite3.connect(foreign)) as db:
            self.assertEqual(db.execute("PRAGMA application_id").fetchone()[0], 123456789)
            self.assertEqual(db.execute("PRAGMA user_version").fetchone()[0], 0)
            self.assertEqual(list(db.execute("SELECT name FROM sqlite_schema WHERE type = 'table'")), [])

        fresh = str(root / "fresh-application.sqlite")
        _Store(fresh)
        with closing(sqlite3.connect(fresh)) as db:
            self.assertEqual(db.execute("PRAGMA application_id").fetchone()[0], STORAGE_APPLICATION_ID)
            self.assertEqual(db.execute("PRAGMA user_version").fetchone()[0], 3)
        _Store(fresh)

        relabeled = str(root / "relabeled-v2.sqlite")
        _Store(relabeled)
        with closing(sqlite3.connect(relabeled)) as db, db:
            db.execute("PRAGMA application_id = 987654321")
        relabeled_before = Path(relabeled).read_bytes()
        with self.assertRaisesRegex(ValueError, "Foreign queue database application ID 987654321"):
            _Store(relabeled)
        self.assertEqual(Path(relabeled).read_bytes(), relabeled_before)

    async def test_concurrent_fresh_store_startup_succeeds_once(self):
        database = str(Path(self.store.database).parent / "concurrent-start.sqlite")
        barrier = threading.Barrier(4)
        errors: list[BaseException] = []

        def open_store():
            barrier.wait(timeout=3)
            try:
                _Store(database)
            except BaseException as error:
                errors.append(error)

        threads = [threading.Thread(target=open_store) for _ in range(4)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(timeout=10)
        self.assertEqual(errors, [])
        with closing(sqlite3.connect(database)) as db:
            self.assertEqual(db.execute("PRAGMA user_version").fetchone()[0], 3)
            self.assertEqual(db.execute("PRAGMA application_id").fetchone()[0], STORAGE_APPLICATION_ID)

    async def test_unrelated_schema_objects_are_never_initialized(self):
        root = Path(self.store.database).parent
        cases = {
            "view": "CREATE VIEW unrelated AS SELECT 1",
            "trigger-table": (
                "CREATE TABLE unrelated (x INTEGER);"
                "CREATE TRIGGER unrelated_trigger AFTER INSERT ON unrelated BEGIN SELECT 1; END;"
            ),
            "literal-prefix-table": "CREATE TABLE sqliteXevil (x INTEGER)",
            "index-table": "CREATE TABLE unrelated (id INTEGER); CREATE INDEX unrelated_idx ON unrelated(id)",
        }
        for name, script in cases.items():
            with self.subTest(case=name):
                database = str(root / f"{name}.sqlite")
                with closing(sqlite3.connect(database)) as db, db:
                    db.executescript(script)
                    objects_before = list(db.execute(
                        "SELECT type, name FROM sqlite_schema ORDER BY type, name",
                    ))
                raw_before = Path(database).read_bytes()
                with self.assertRaisesRegex(ValueError, "Legacy queue database format"):
                    _Store(database)
                self.assertEqual(Path(database).read_bytes(), raw_before)
                with closing(sqlite3.connect(database)) as db:
                    self.assertEqual(
                        list(db.execute("SELECT type, name FROM sqlite_schema ORDER BY type, name")),
                        objects_before,
                    )

    async def test_malformed_v2_schema_is_rejected_without_repair(self):
        root = Path(self.store.database).parent
        cases = {
            "missing-column": (
                'DROP TABLE tasks; '
                'CREATE TABLE tasks ('
                'id TEXT PRIMARY KEY, batch TEXT NOT NULL, worker TEXT NOT NULL, payload TEXT NOT NULL, '
                "state TEXT NOT NULL DEFAULT 'queued', revision INTEGER NOT NULL DEFAULT 1, "
                'claim_token TEXT, claimed_at INTEGER, lease_until INTEGER, result TEXT); '
                'CREATE INDEX worker_queue ON tasks(worker, state, batch)'
            ),
            "missing-index": "DROP INDEX worker_queue",
            "missing-unique": (
                'DROP TABLE notifications; '
                'CREATE TABLE notifications ('
                'id TEXT PRIMARY KEY, event TEXT NOT NULL, batch TEXT NOT NULL, worker TEXT NOT NULL, '
                'kind TEXT NOT NULL, channel TEXT NOT NULL, task TEXT, '
                "state TEXT NOT NULL DEFAULT 'pending', detail TEXT, updated_at INTEGER NOT NULL)"
            ),
            "extra-trigger": (
                'CREATE TRIGGER unexpected AFTER INSERT ON tasks BEGIN SELECT 1; END'
            ),
            "wrong-index-columns": (
                'DROP INDEX event_verifications_age; '
                'CREATE INDEX event_verifications_age ON event_verifications(worker)'
            ),
            "fk-action-drift": (
                'DROP TABLE changes; '
                'CREATE TABLE changes ('
                'request_id TEXT PRIMARY KEY, task TEXT NOT NULL REFERENCES tasks(id) ON DELETE CASCADE, '
                'operation TEXT NOT NULL, value TEXT NOT NULL, revision INTEGER NOT NULL, created_at INTEGER NOT NULL)'
            ),
            "index-collation-drift": (
                'DROP INDEX worker_queue; '
                'CREATE INDEX worker_queue ON tasks(worker COLLATE NOCASE, state, batch)'
            ),
            "check-constraint-drift": (
                'DROP TABLE event_subscriptions; '
                'CREATE TABLE event_subscriptions ('
                'id TEXT PRIMARY KEY, worker TEXT NOT NULL, url TEXT NOT NULL, secret BLOB NOT NULL, '
                'verified_at INTEGER NOT NULL, expires_at INTEGER NOT NULL, '
                'previous_secret BLOB, rotate_until INTEGER, CHECK(length(worker) > 0)); '
                'CREATE INDEX event_subscriptions_worker ON event_subscriptions(worker, expires_at)'
            ),
            "generated-column-drift": (
                'DROP TABLE tasks; '
                'CREATE TABLE tasks ('
                'id TEXT PRIMARY KEY, batch TEXT NOT NULL REFERENCES batches(id), worker TEXT NOT NULL, '
                'payload TEXT NOT NULL, state TEXT NOT NULL DEFAULT \'queued\', '
                'revision INTEGER NOT NULL DEFAULT 1, claim_token TEXT, claimed_at INTEGER, '
                'lease_until INTEGER, progress TEXT, result TEXT, '
                'generated TEXT GENERATED ALWAYS AS (state) VIRTUAL); '
                'CREATE INDEX worker_queue ON tasks(worker, state, batch)'
            ),
            "unique-collation-drift": (
                'DROP TABLE notifications; '
                'CREATE TABLE notifications ('
                'id TEXT PRIMARY KEY, event TEXT NOT NULL, batch TEXT NOT NULL REFERENCES batches(id), '
                'worker TEXT NOT NULL, kind TEXT NOT NULL, channel TEXT NOT NULL, '
                'task TEXT REFERENCES tasks(id), state TEXT NOT NULL DEFAULT \'pending\', detail TEXT, '
                'updated_at INTEGER NOT NULL, UNIQUE(event COLLATE NOCASE, worker))'
            ),
        }
        for name, mutation in cases.items():
            with self.subTest(case=name):
                database = str(root / f"malformed-{name}.sqlite")
                _Store(database)
                with closing(sqlite3.connect(database)) as db, db:
                    db.executescript(mutation)
                raw_before = Path(database).read_bytes()
                with self.assertRaisesRegex(ValueError, "Unrecognized v2 queue database schema"):
                    _Store(database)
                self.assertEqual(Path(database).read_bytes(), raw_before)

    async def test_legacy_and_unknown_databases_are_rejected_without_mutation(self):
        database = str(Path(self.store.database).with_name("pre-upgrade.sqlite"))
        with closing(sqlite3.connect(database)) as db, db:
            db.executescript("""
                CREATE TABLE batches (id TEXT PRIMARY KEY, submission_hash TEXT NOT NULL, created_at INTEGER NOT NULL);
                CREATE TABLE tasks (
                    id TEXT PRIMARY KEY, batch TEXT NOT NULL REFERENCES batches(id), worker TEXT NOT NULL,
                    payload TEXT NOT NULL, state TEXT NOT NULL DEFAULT 'queued', revision INTEGER NOT NULL DEFAULT 1,
                    claim_token TEXT, claimed_at INTEGER, lease_until INTEGER, progress TEXT, result TEXT
                );
                CREATE TABLE event_subscriptions (
                    id TEXT PRIMARY KEY, worker TEXT NOT NULL, url TEXT NOT NULL, secret BLOB NOT NULL,
                    verified_at INTEGER NOT NULL, expires_at INTEGER NOT NULL,
                    previous_secret BLOB, rotate_until INTEGER
                );
                INSERT INTO batches VALUES ('legacy', 'fingerprint', 10000);
            """)
        original = Path(database).read_bytes()
        with self.assertRaisesRegex(ValueError, "Legacy queue database format"):
            _Store(database)
        self.assertEqual(Path(database).read_bytes(), original)

        terminal_only = str(Path(self.store.database).with_name("terminal-only.sqlite"))
        with closing(sqlite3.connect(terminal_only)) as db, db:
            db.executescript("""
                CREATE TABLE batches (id TEXT PRIMARY KEY, submission_hash TEXT NOT NULL, created_at INTEGER NOT NULL);
                CREATE TABLE tasks (id TEXT PRIMARY KEY, batch TEXT NOT NULL, worker TEXT NOT NULL, payload TEXT NOT NULL);
                INSERT INTO batches VALUES ('done', 'hash', 1);
            """)
        terminal_bytes = Path(terminal_only).read_bytes()
        with self.assertRaisesRegex(ValueError, "Legacy queue database format"):
            _Store(terminal_only)
        self.assertEqual(Path(terminal_only).read_bytes(), terminal_bytes)

        future = str(Path(self.store.database).with_name("future.sqlite"))
        with closing(sqlite3.connect(future)) as db, db:
            db.execute("PRAGMA user_version = 99")
        future_bytes = Path(future).read_bytes()
        with self.assertRaisesRegex(ValueError, "Unsupported queue database version 99"):
            _Store(future)
        self.assertEqual(Path(future).read_bytes(), future_bytes)

        empty_v2 = str(Path(self.store.database).with_name("empty-v2.sqlite"))
        with closing(sqlite3.connect(empty_v2)) as db, db:
            db.execute("PRAGMA user_version = 2")
        empty_bytes = Path(empty_v2).read_bytes()
        with self.assertRaisesRegex(ValueError, "Unrecognized v2 queue database schema"):
            _Store(empty_v2)
        self.assertEqual(Path(empty_v2).read_bytes(), empty_bytes)

    def test_callback_fallback_and_shared_budget_at_the_socket(self):
        ipv6 = (socket.AF_INET6, socket.SOCK_STREAM, 6, "", ("2606:4700::1111", 443, 0, 0))
        ipv4 = (socket.AF_INET, socket.SOCK_STREAM, 6, "", ("8.8.8.8", 443))
        for slow_read in (False, True):
            with self.subTest(slow_read=slow_read):
                now = 10.0
                stages = []
                writes = bytearray()
                reply = bytearray(b"HTTP/1.1 200 OK\r\nContent-Length: 4096\r\n\r\n" + b"x" * 4096)
                destinations = []
                wrapped = []

                def record(stage, owner, elapsed):
                    nonlocal now
                    stages.append((stage, owner.gettimeout()))
                    now += elapsed

                class Candidate(socket.socket):
                    def connect(self, address):
                        destinations.append(address)
                        record("connect", self, 0.25)

                def wrap(sock, server_side, hostname, *, owner, session):
                    attempt = len(wrapped)
                    wrapped.append(owner)
                    self.assertEqual(hostname, "receiver.example.com")
                    self.assertFalse(server_side)
                    self.assertTrue(sock.context.check_hostname)
                    self.assertEqual(sock.context.verify_mode, ssl.CERT_REQUIRED)

                    def handshake():
                        record("handshake", owner, 0.25)
                        if attempt == 0:
                            raise ssl.SSLError("handshake failed")

                    def write(data):
                        record("write", owner, 0.125)
                        chunk = data[:80]
                        writes.extend(chunk)
                        return len(chunk)

                    def read(size, buffer):
                        record("read", owner, 2 if slow_read else 0.125)
                        chunk = reply[:min(size, 1100)]
                        del reply[:len(chunk)]
                        buffer[:len(chunk)] = chunk
                        return len(chunk)

                    return Mock(do_handshake=handshake, write=write, read=read)

                def resolve(*args, **kwargs):
                    nonlocal now
                    now += 0.25
                    return [ipv6, ipv6, ipv4, ipv4]

                raw_failure = Mock()
                raw_failure.connect.side_effect = OSError(errno.ECONNREFUSED, "connect refused")
                client_a, peer_a = socket.socketpair()
                client_b, peer_b = socket.socketpair()
                with (
                    closing(peer_a), closing(peer_b),
                    closing(Candidate(fileno=client_a.detach())) as a,
                    closing(Candidate(fileno=client_b.detach())) as b,
                    patch("babojubus.notify._webhook.time") as clock,
                    patch("babojubus.notify._webhook.socket.getaddrinfo", side_effect=resolve) as dns,
                    patch("babojubus.notify._webhook.socket.socket", side_effect=[
                        OSError(errno.EAFNOSUPPORT, "unsupported family"), raw_failure, a, b,
                    ]) as create,
                    patch.object(ssl.SSLContext, "_wrap_socket", new=lambda ctx, *args, **kw: wrap(*args, **kw)),
                ):
                    clock.monotonic.side_effect = lambda: now
                    payload = {"eventId": "evt_1", "data": {"batch_id": "테스트"}}
                    args = (URL + "?q=one%20two", "sub_1", "evt_1", payload, (KEY, NEW_KEY))
                    if slow_read:
                        with self.assertRaises(TimeoutError):
                            post_callback(*args, read_challenge=True, clock=lambda: 12345.9)
                    else:
                        self.assertEqual(post_callback(*args, read_challenge=True, clock=lambda: 12345.9),
                                         (200, b"x" * 4096))
                    self.assertEqual((a.fileno(), b.fileno()), (-1, -1))
                dns.assert_called_once_with("receiver.example.com", 443, type=socket.SOCK_STREAM)
                self.assertEqual([call.args[0] for call in create.call_args_list],
                                 [socket.AF_INET6, socket.AF_INET6, socket.AF_INET, socket.AF_INET])
                raw_failure.connect.assert_called_once_with(ipv6[4])
                raw_failure.close.assert_called_once_with()
                self.assertEqual(destinations, [ipv4[4], ipv4[4]])
                self.assertEqual([sock.fileno() for sock in wrapped], [-1, -1])
                names, budgets = zip(*stages)
                self.assertGreater(names.count("write"), 2)
                self.assertGreater(names.count("read"), 1)
                self.assertEqual(names[:4], ("connect", "handshake", "connect", "handshake"))
                self.assertEqual(budgets[0], 4.75)
                self.assertTrue(all(earlier > later > 0 for earlier, later in zip(budgets, budgets[1:])))
                head, body = writes.split(b"\r\n\r\n", 1)
                self.assertTrue(head.startswith(b"POST /callback?q=one%20two HTTP/1.1\r\n"))
                self.assertEqual(body, encoded(payload).encode())
                signed = b"evt_1.12345." + body
                signatures = b" ".join(b"v1," + base64.b64encode(hmac.digest(key, signed, "sha256"))
                                       for key in (KEY, NEW_KEY))
                self.assertIn(b"webhook-signature: " + signatures, head)
                self.assertIn(b"X-MCP-Subscription-Id: sub_1", head)

    def test_callback_ipv6_literal_default_port(self):
        with simulated_receiver((["2606:4700::1111"], b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n")) as receiver:
            result = post_callback(
                "https://[2606:4700::1111]/callback", "sub_1", "evt_1", {"eventId": "evt_1"}, (KEY,),
            )
        self.assertEqual(result, (200, b""))
        receiver.lookup.assert_called_once_with("2606:4700::1111", 443, type=socket.SOCK_STREAM)
        self.assertEqual(receiver.destinations, [("2606:4700::1111", 443, 0, 0)])
        self.assertEqual(receiver.hostnames, ["2606:4700::1111"])
        self.assertIn(b"Host: [2606:4700::1111]\r\n", receiver.requests[0])

    def test_callback_refuses_oversized_responses(self):
        # A chunked challenge without a declared length, then headers within the parser's own line and count limits.
        for reply, read_challenge in (
            (b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n1001\r\n" + b"x" * 4097 + b"\r\n0\r\n\r\n", True),
            (b"HTTP/1.1 200 OK\r\n" + (b"X-Padding: " + b"x" * 33_000 + b"\r\n") * 2 + b"\r\n", False),
        ):
            with (
                self.subTest(read_challenge=read_challenge), simulated_receiver((["8.8.8.8"], reply)),
                self.assertRaisesRegex(http.client.HTTPException, "too large"),
            ):
                post_callback(URL, "sub", "event", {}, (KEY,), read_challenge=read_challenge)

    def test_callback_validates_all_addresses_and_charges_dns(self):
        # Loading the system certificates dominates the table and TLS is never reached.
        self.enterContext(patch.object(ssl.SSLContext, "load_default_certs"))
        public = dns_answer("8.8.8.8")
        for ip in (
            "0.0.0.1", "10.0.0.1", "100.100.100.200", "127.0.0.1", "168.63.129.16", "169.254.169.254", "172.16.0.1",
            "192.0.0.9", "192.0.2.1", "192.88.99.1", "192.168.0.1", "198.18.0.1", "198.51.100.1", "203.0.113.1",
            "224.0.0.1", "240.0.0.1", "::1", "::ffff:8.8.8.8", "::ffff:127.0.0.1", "64:ff9b::808:808",
            "fd00:ec2::254", "fe80::1", "ff02::1", "2001::1", "2001:1::1", "2001:db8::1", "2002:808:808::1", "3fff::1",
        ):
            for answers in ([public, dns_answer(ip)], [dns_answer(ip), public]):
                with (
                    self.subTest(blocked=ip),
                    patch("babojubus.notify._webhook.socket.getaddrinfo", return_value=answers),
                    patch("babojubus.notify._webhook.socket.socket") as create_socket,
                ):
                    with self.assertRaisesRegex(ValueError, "public IP"):
                        post_callback(URL, "sub", "event", {}, (KEY,))
                    create_socket.assert_not_called()
        # The system resolver parses these literals without a network query.
        for host in ("127.0.0.1", "168.63.129.16", "[::ffff:127.0.0.1]", "[fd00:ec2::254]", "[3fff::1]"):
            with self.subTest(literal=host), patch("babojubus.notify._webhook.socket.socket") as create_socket:
                with self.assertRaisesRegex(ValueError, "public IP"):
                    post_callback(f"https://{host}/callback", "sub", "event", {}, (KEY,))
                create_socket.assert_not_called()
        for ip in ("168.63.129.17", "192.0.1.1", "2001:200::1", "2606:4700::1111", "3fff:1000::1"):
            with (
                self.subTest(allowed=ip),
                patch("babojubus.notify._webhook.socket.getaddrinfo", return_value=[dns_answer(ip)]),
                patch("babojubus.notify._webhook.socket.socket", side_effect=OSError("reached the socket")),
                self.assertRaisesRegex(OSError, "reached the socket"),
            ):
                post_callback(URL, "sub", "event", {}, (KEY,))
        now = 10

        def slow_lookup(*_, **__):
            nonlocal now
            now = 15.1
            return [public]

        with (
            patch("babojubus.notify._webhook.socket.getaddrinfo", side_effect=slow_lookup),
            patch("babojubus.notify._webhook.socket.socket") as create_socket,
            patch("babojubus.notify._webhook.time") as clock,
        ):
            clock.monotonic.side_effect = lambda: now
            with self.assertRaises(TimeoutError):
                post_callback(URL, "sub", "event", {}, (KEY,))
            create_socket.assert_not_called()

    def test_stuck_lookup_releases_the_caller_and_never_sends(self):
        release = threading.Event()
        self.addCleanup(release.set)
        answered = []

        def resolve(*args, **kwargs):
            release.wait(5)
            answered.append(args)
            return [dns_answer("8.8.8.8")]

        with (
            ThreadPoolExecutor(1) as lookups,
            patch("babojubus.notify._webhook._lookups", lookups),
            patch("babojubus.notify._webhook.CALLBACK_TIMEOUT", 0.2),
            patch.object(ssl.SSLContext, "load_default_certs"),
            patch("babojubus.notify._webhook.socket.getaddrinfo", side_effect=resolve) as dns,
            patch("babojubus.notify._webhook.socket.socket") as create_socket,
        ):
            # The second attempt waits for the only thread and also gives up.
            for _ in range(2):
                with self.assertRaises(TimeoutError):
                    post_callback(URL, "sub", "event", {}, (KEY,))
            self.assertEqual(answered, [])
            release.set()
            lookups.shutdown()
            dns.assert_called_once()
            create_socket.assert_not_called()

    async def test_event_retry_matrix(self):
        subscription = (await self.subscribe()).id

        def rejected(status):
            return Outcome("failed", f"MCP event rejected (HTTP {status}).")

        accepted = Outcome("accepted", "MCP event acknowledged (HTTP 204).")
        uncertain = Outcome("uncertain", "MCP event delivery was not acknowledged.")
        invalid = Outcome("failed", "MCP event destination failed validation.")
        for index, (script, expected, receipt) in enumerate((
            ([204], [accepted], accepted), ([302], [rejected(302)], rejected(302)),
            ([400], [rejected(400)], rejected(400)),
            ([TimeoutError(), 400], [uncertain, rejected(400)], uncertain),
            ([408, OSError(), 503], [rejected(408), uncertain, rejected(503)], uncertain),
            ([TimeoutError(), 204], [uncertain, accepted], accepted),
            ([408, 429, 503], [rejected(408), rejected(429), rejected(503)], rejected(503)),
            ([ValueError("sensitive URL")], [invalid], invalid),
            ([TimeoutError(), http.client.HTTPException(), OSError()], [uncertain] * 3, uncertain),
        )):
            with self.subTest(script=script):
                responses = iter(script)

                def send(*_):
                    response = next(responses)
                    if isinstance(response, Exception):
                        raise response
                    return response, b"response body is private"

                self.callback.delivery = send
                self.callback.calls.clear()
                self.sleeps.clear()
                self.attempts.clear()
                notice = Notice(f"notice-{index}", "dot", "batch", "update", "batch:1", 9000)
                self.assertEqual(await self.deliver(notice=notice), receipt)
                self.assertEqual([Outcome(a.state, a.detail) for a in self.attempts], expected)
                self.assertEqual(self.sleeps, [1, 2][:len(expected) - 1])
                event_id = "evt_" + hashlib.sha256(f"{notice.id}/{subscription}".encode()).hexdigest()
                payload = {
                    "eventId": event_id, "name": EVENT, "timestamp": event_time(9000),
                    "data": {"batch_id": "batch", "kind": "update", "task_id": "batch:1"}, "cursor": None,
                }
                self.assertEqual(len(self.callback.calls), len(expected))
                self.assertTrue(all(call[2:4] == (event_id, payload) for call in self.callback.calls))

    async def test_concurrent_subscription_priority(self):
        urls = (URL, URL + "/second")
        subscriptions = (
            (await self.subscribe(ttl_ms=60_000)).id,
            (await self.subscribe(url=urls[1], ttl_ms=120_000)).id,
        )
        loop = asyncio.get_running_loop()
        for index, (statuses, expected) in enumerate((
            ((400, 204), "MCP event acknowledged (HTTP 204)."),
            ((400, OSError()), "MCP event delivery was not acknowledged."),
            ((201, OSError()), "MCP event acknowledged (HTTP 201)."),
            ((400, 401), "MCP event rejected (HTTP 400)."),
            ((201, 204), "MCP event acknowledged (HTTP 201)."),
        )):
            with self.subTest(statuses=statuses):
                first_started = asyncio.Event()
                first_release = threading.Event()
                second_finished = asyncio.Event()
                completed = []
                self.callback.calls.clear()

                def send(url, *_):
                    if url == urls[0]:
                        loop.call_soon_threadsafe(first_started.set)
                        if not first_release.wait(3):
                            raise AssertionError("First delivery was not released")
                        return statuses[0], b""
                    if isinstance(statuses[1], Exception):
                        raise statuses[1]
                    return statuses[1], b""

                async def send_event(prepared):
                    outcome = await asyncio.to_thread(prepared.post)
                    completed.append(outcome)
                    if len(completed) == (3 if isinstance(statuses[1], Exception) else 1):
                        second_finished.set()
                    return outcome

                self.callback.delivery = send
                notice = Notice(f"priority-{index}", "dot", "batch", "new", None, 9000)
                running = asyncio.create_task(self.events.deliver(notice, send=send_event))
                try:
                    await asyncio.wait_for(first_started.wait(), 2)
                    await asyncio.wait_for(second_finished.wait(), 2)
                    self.assertFalse(running.done())
                finally:
                    first_release.set()
                    result = await running
                self.assertEqual(result.detail, expected)
                for subscription, url in zip(subscriptions, urls):
                    event_id = "evt_" + hashlib.sha256(f"{notice.id}/{subscription}".encode()).hexdigest()
                    calls = [call for call in self.callback.calls if call[0] == url]
                    self.assertTrue(calls)
                    for call in calls:
                        self.assertEqual(call[2:4], (event_id, {
                            "eventId": event_id, "name": EVENT, "timestamp": event_time(9000),
                            "data": {"batch_id": "batch", "kind": "new"}, "cursor": None,
                        }))

    async def test_expiry_revocation_and_rotation_during_backoff(self):
        for change in ("expiry", "revoke", "rotate"):
            with self.subTest(change=change):
                await self.subscribe(ttl_ms=1000)
                first_call = len(self.callback.calls)
                self.sleeps.clear()
                self.attempts.clear()

                def send(url, subscription_id, event_id, payload, keys, read_challenge):
                    return (204 if keys[0] == NEW_KEY else 503), b""

                async def during_backoff(seconds):
                    if change == "rotate":
                        await self.subscribe(NEW_KEY)
                    elif change == "revoke":
                        self.events.unsubscribe("dot", url=URL)
                    await self.advance_time(seconds)

                self.callback.delivery = send
                events = self.open_events(self.store, sleeper=during_backoff)
                result = await self.deliver(events=events)
                deliveries = [call for call in self.callback.calls[first_call:] if not call[-1]]
                self.assertEqual(self.sleeps, [1])
                self.assertEqual(deliveries[0][4], (KEY,))
                if change == "rotate":
                    self.assertEqual(result, Outcome("accepted", "MCP event acknowledged (HTTP 204)."))
                    self.assertEqual(len(deliveries), 2)
                    self.assertEqual(deliveries[1][2:4], deliveries[0][2:4])
                    self.assertEqual(deliveries[1][4], (NEW_KEY, KEY))
                else:
                    self.assertEqual(result, Outcome("failed", "MCP event rejected (HTTP 503)."))
                    self.assertEqual(len(deliveries), 1)
                self.assertEqual(len(self.attempts), len(deliveries))

    async def test_no_prepared_attempt_returns_none(self):
        self.assertIsNone(await self.deliver())
        await self.subscribe(ttl_ms=1000)
        times = iter((self.now, self.now + 1))
        events = EventSubscriptions(self.store, clock=times.__next__, callback=self.callback)
        self.assertIsNone(await self.deliver(events=events))
        self.assertEqual(self.attempts, [])
        self.assertEqual(self.sleeps, [])
        self.assertEqual(len(self.callback.calls), 1)

    async def test_executor_failure_is_not_transport_failure(self):
        await self.subscribe()
        await self.subscribe(url=URL + "/second")
        notice = Notice("notice", "dot", "batch", "new", None, 9000)
        for error in (OSError("executor failure"), ValueError("executor failure"), asyncio.CancelledError()):
            with self.subTest(error=type(error)):
                sibling_started = asyncio.Event()
                sibling_reaped = asyncio.Event()
                calls = []

                async def fail(prepared):
                    calls.append(prepared)
                    if len(calls) == 1:
                        await sibling_started.wait()
                        raise error
                    sibling_started.set()
                    try:
                        await asyncio.Future()
                    finally:
                        sibling_reaped.set()

                with self.assertRaises(type(error)) as caught:
                    await asyncio.wait_for(self.events.deliver(notice, send=fail), 2)
                if not isinstance(error, asyncio.CancelledError):
                    self.assertIs(caught.exception, error)
                self.assertTrue(sibling_reaped.is_set())
                self.assertEqual(len(calls), 2)
                self.assertEqual(self.sleeps, [])
                self.assertEqual(len(self.callback.calls), 2)

    async def test_cancellation_during_backoff(self):
        await self.subscribe()
        self.callback.delivery = lambda *_: (503, b"")
        sleeping = asyncio.Event()
        reaped = asyncio.Event()

        async def wait(seconds):
            self.assertEqual(seconds, 1)
            sleeping.set()
            try:
                await asyncio.Future()
            finally:
                reaped.set()

        running = asyncio.create_task(self.deliver(events=self.open_events(self.store, sleeper=wait)))
        try:
            await asyncio.wait_for(sleeping.wait(), 2)
        finally:
            running.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await running
        self.assertTrue(reaped.is_set())
        self.assertEqual(len(self.attempts), 1)
        self.assertEqual(len(self.callback.calls), 2)

    async def test_default_callback_signs_verification_and_each_retry_with_injected_clock(self):
        events = EventSubscriptions(self.store, clock=lambda: self.now, sleeper=self.advance_time)
        notice = Notice("notice", "dot", "batch", "new", None, 9000)
        requests = []
        connections = []
        response = Mock(status=200)

        def request(connection, method, path, body, headers):
            connection.connect()
            connections.append(connection)
            requests.append((method, path, body, headers))

        def challenge(_):
            body = requests[-1][2]
            return json.dumps({"challenge": json.loads(body)["challenge"]}).encode()

        public = (socket.AF_INET, socket.SOCK_STREAM, 6, "", ("8.8.8.8", 443))
        with (
            patch.object(PublicHTTPSConnection, "request", new=request),
            patch.object(PublicHTTPSConnection, "getresponse", return_value=response),
            patch("babojubus.notify._webhook.socket.getaddrinfo", return_value=[public]) as resolve,
            patch("babojubus.notify._webhook.socket.socket") as create_socket,
            patch.object(ssl.SSLContext, "wrap_socket"),
        ):
            response.read.side_effect = challenge
            subscription = await events.subscribe("dot", url=URL, secret=signing_secret())
            response.read.assert_called_once_with(4097)
            response.read.reset_mock()
            response.status = 503

            async def advance(seconds):
                await self.advance_time(seconds)
                response.status = 204

            events = EventSubscriptions(self.store, clock=lambda: self.now, sleeper=advance)
            self.now += 7
            self.assertEqual(await self.deliver(events=events, notice=notice),
                             Outcome("accepted", "MCP event acknowledged (HTTP 204)."))
            self.assertEqual(len(set(connections)), 3)
            self.assertEqual(resolve.call_count, 3)
            self.assertEqual(create_socket.call_count, 3)
            response.read.assert_not_called()
            bodies = [body for _, _, body, _ in requests]
            self.assertEqual(bodies[1], bodies[2])
            self.assertEqual(json.loads(bodies[1])["timestamp"], event_time(notice.reserved_at))
            self.assertEqual([headers["webhook-timestamp"] for _, _, _, headers in requests],
                             ["10000", "10007", "10008"])
            for _, _, body, headers in requests:
                self.assertEqual(headers["X-MCP-Subscription-Id"], subscription.id)
                signed = f"{headers['webhook-id']}.{headers['webhook-timestamp']}.".encode() + body
                signature = base64.b64encode(hmac.new(KEY, signed, hashlib.sha256).digest()).decode()
                self.assertEqual(headers["webhook-signature"], "v1," + signature)

    async def test_default_callback_reaches_each_family_and_follows_no_redirect(self):
        self.events = EventSubscriptions(self.store, clock=lambda: self.now)
        redirect = b"HTTP/1.1 302 Found\r\nLocation: https://receiver.example.com/next\r\nContent-Length: 0\r\n\r\n"
        for ip in ("8.8.8.8", "2606:4700::1111"):
            with self.subTest(ip=ip), simulated_receiver(
                ([ip], echo_challenge), ([ip], b"HTTP/1.1 204 No Content\r\n\r\n"), ([ip], redirect),
            ) as receiver:
                await self.subscribe()
                self.assertEqual(await self.deliver(), Outcome("accepted", "MCP event acknowledged (HTTP 204)."))
                self.assertEqual(await self.deliver(), Outcome("failed", "MCP event rejected (HTTP 302)."))
                self.assertEqual(receiver.destinations, [dns_answer(ip)[4]] * 3)
                self.assertEqual(receiver.hostnames, ["receiver.example.com"] * 3)
                self.events.unsubscribe("dot", url=URL)

    async def test_blocked_verification_activates_nothing(self):
        original = await self.subscribe()
        events = EventSubscriptions(self.store, clock=lambda: self.now)
        blocked = ["8.8.8.8", "168.63.129.16"]
        with simulated_receiver((blocked, None), (blocked, None)):
            for url in (URL, URL + "/new"):
                with self.assertRaises(CallbackError) as error:
                    await events.subscribe("dot", url=url, secret=signing_secret(NEW_KEY))
                self.assertEqual(error.exception.reason, "challenge_failed")
        # One delivery with the first key: neither the rotation nor the new URL took effect.
        await self.assert_delivery_keys(original.id, (KEY,))

    async def test_event_capability_advertisement_buffers_complete_json_response(self):
        async def run(inner, method="initialize", *, body=b"", cap=1024 * 1024, chunk_cap=256):
            app = EventRequests(
                inner, self.events, TransportSecuritySettings(enable_dns_rebinding_protection=False),
                max_advertised_response_bytes=cap, max_advertised_response_chunks=chunk_cap,
            )
            payload = json.dumps({"jsonrpc": "2.0", "id": 1, "method": method, "params": {}}).encode()
            delivered = False

            async def receive():
                nonlocal delivered
                if not delivered:
                    delivered = True
                    return {"type": "http.request", "body": payload, "more_body": False}
                return {"type": "http.request", "body": b"", "more_body": False}

            sent = []

            async def send(message):
                sent.append(message)

            scope = {
                "type": "http", "asgi": {"version": "3.0"}, "http_version": "1.1", "method": "POST",
                "scheme": "http", "path": "/mcp", "raw_path": b"/mcp", "query_string": b"", "root_path": "",
                "headers": [
                    (b"host", b"localhost:8731"), (b"content-type", b"application/json"),
                    (b"accept", b"application/json"),
                ],
                "client": ("127.0.0.1", 1234), "server": ("localhost", 8731),
            }
            await app(scope, receive, send)
            return sent

        def inner_for(messages):
            async def inner(scope, receive, send):
                for message in messages:
                    await send(message)
            return inner

        document = b'{"jsonrpc":"2.0","id":1,"result":{"capabilities":{"tools":{}}}}'
        start = {
            "type": "http.response.start", "status": 200,
            "headers": [(b"content-type", b"application/json"), (b"content-length", str(len(document)).encode())],
        }
        split = [
            start,
            {"type": "http.response.body", "body": document[:17], "more_body": True},
            {"type": "http.response.body", "body": document[17:], "more_body": True},
            {"type": "http.response.body", "body": b"", "more_body": False},
        ]
        for method in ("initialize", "server/discover"):
            with self.subTest(method=method):
                sent = await run(inner_for(split), method)
                self.assertEqual([message["type"] for message in sent],
                                 ["http.response.start", "http.response.body"])
                self.assertEqual(json.loads(sent[1]["body"])["result"]["capabilities"]["events"], {})
                headers = dict(sent[0]["headers"])
                self.assertEqual(int(headers[b"content-length"]), len(sent[1]["body"]))
                self.assertEqual(sent[1]["more_body"], False)

        passthrough = (
            ("error-status", {
                "type": "http.response.start", "status": 500,
                "headers": [(b"content-type", b"application/json"), (b"content-length", str(len(document)).encode())],
            }, document),
            ("event-stream", {
                "type": "http.response.start", "status": 200,
                "headers": [(b"content-type", b"text/event-stream; charset=utf-8")],
            }, b"data: one\n\n"),
            ("gzip", {
                "type": "http.response.start", "status": 200,
                "headers": [(b"content-type", b"application/json"), (b"content-encoding", b"gzip")],
            }, document),
            ("malformed", {
                "type": "http.response.start", "status": 200,
                "headers": [(b"content-type", b"application/json")],
            }, b"not-json"),
            ("non-json", {
                "type": "http.response.start", "status": 200,
                "headers": [(b"content-type", b"text/plain")],
            }, document),
        )
        for name, response_start, response_body in passthrough:
            with self.subTest(name=name):
                messages = [
                    response_start,
                    {"type": "http.response.body", "body": response_body[:5], "more_body": True},
                    {"type": "http.response.body", "body": response_body[5:], "more_body": False},
                ]
                self.assertEqual(await run(inner_for(messages)), messages)

        oversized = [
            {"type": "http.response.start", "status": 200,
             "headers": [(b"content-type", b"application/json"), (b"content-length", str(len(document)).encode())]},
            {"type": "http.response.body", "body": document[:3], "more_body": True},
            {"type": "http.response.body", "body": document[3:], "more_body": False},
        ]
        self.assertEqual(await run(inner_for(oversized), cap=8), oversized)

        many_chunks = [
            {"type": "http.response.start", "status": 200,
             "headers": [(b"content-type", b"application/json"), (b"content-length", str(len(document)).encode())]},
            {"type": "http.response.body", "body": b"", "more_body": True},
            {"type": "http.response.body", "body": b"", "more_body": True},
            {"type": "http.response.body", "body": document, "more_body": True},
            {"type": "http.response.body", "body": b"", "more_body": False},
        ]
        self.assertEqual(await run(inner_for(many_chunks), chunk_cap=2), many_chunks)

    async def test_event_auth_and_error_classification(self):
        for token in (
            None,
            AccessToken(token="token", client_id="dot", subject=None, scopes=[]),
        ):
            with self.subTest(token=token), patch("babojubus.hub._identity.get_access_token", return_value=token), \
                    self.assertRaisesRegex(BridgeRejection, "Worker authentication required."):
                authenticated_worker()

        config = Config(database=self.store.database, workers={"dot": {"token_env": "EVENT_TEST_TOKEN"}})
        with patch.dict(os.environ, {"EVENT_TEST_TOKEN": TOKEN}):
            app = worker_server(Queue(self.store, 1800), config, 8731, events=self.events).streamable_http_app()
        async with app.router.lifespan_context(app), httpx.AsyncClient(
            transport=httpx.ASGITransport(app), base_url="http://localhost:8731",
        ) as http:
            headers = {
                "Authorization": f"Bearer {TOKEN}", "Accept": "application/json", "Content-Type": "application/json",
            }
            payload = {"jsonrpc": "2.0", "id": "request-id", "method": "events/subscribe", "params": params()}

            with patch.object(self.events, "subscribe", side_effect=ValueError("sensitive internal detail")):
                internal = await http.post("/mcp", headers=headers, json=payload)
            self.assertEqual(internal.json(), {
                "jsonrpc": "2.0", "id": "request-id",
                "error": {"code": -32602, "message": "Invalid request."},
            })
            self.assertNotIn("sensitive", internal.text)

            with patch.object(self.events, "subscribe", side_effect=BridgeRejection("Public validation rejection.")):
                public = await http.post("/mcp", headers=headers, json=payload)
            self.assertEqual(public.json(), {
                "jsonrpc": "2.0", "id": "request-id",
                "error": {"code": -32602, "message": "Public validation rejection."},
            })

            with patch(
                "babojubus.hub.mcp_events.authenticated_worker",
                side_effect=BridgeRejection("Worker authentication required."),
            ), patch.object(self.events, "subscribe") as subscribe:
                unauthenticated = await http.post("/mcp", headers=headers, json=payload)
                subscribe.assert_not_called()
            self.assertEqual(unauthenticated.json(), {
                "jsonrpc": "2.0", "id": "request-id",
                "error": {"code": -32602, "message": "Worker authentication required."},
            })

    async def test_worker_modern_event_methods_and_validation(self):
        config = Config(database=self.store.database, workers={"dot": {"token_env": "EVENT_TEST_TOKEN"}})
        with patch.dict(os.environ, {"EVENT_TEST_TOKEN": TOKEN}):
            app = worker_server(Queue(self.store, 1800), config, 8731, events=self.events).streamable_http_app()
        meta = {
            "io.modelcontextprotocol/protocolVersion": "2026-07-28",
            "io.modelcontextprotocol/clientInfo": {"name": "test", "version": "1"},
            "io.modelcontextprotocol/clientCapabilities": {},
        }
        base_headers = {
            "Authorization": f"Bearer {TOKEN}", "Accept": "application/json", "Content-Type": "application/json",
            "MCP-Protocol-Version": "2026-07-28",
        }
        async with app.router.lifespan_context(app), httpx.AsyncClient(
            transport=httpx.ASGITransport(app), base_url="http://localhost:8731",
        ) as http:
            async def modern(method, arguments=None, *, headers=None, meta_override=None):
                payload = {"jsonrpc": "2.0", "id": "modern-id", "method": method}
                if arguments is not None or method in ("events/list", "events/subscribe", "events/unsubscribe"):
                    payload["params"] = {**(arguments or {}), "_meta": meta if meta_override is None else meta_override}
                return await http.post(
                    "/mcp", headers={**base_headers, "MCP-Method": method, **(headers or {})}, json=payload,
                )

            listed = await modern("events/list")
            self.assertEqual(listed.status_code, 200)
            self.assertEqual(listed.json(), {
                "jsonrpc": "2.0", "id": "modern-id", "result": {"events": [EVENT_DEFINITION]},
            })
            subscribed = await modern("events/subscribe", params())
            self.assertEqual(subscribed.status_code, 200)
            subscription_id = subscribed.json()["result"]["id"]
            repeated = await modern("events/subscribe", params())
            self.assertEqual(repeated.json(), subscribed.json())
            with closing(sqlite3.connect(self.store.database)) as db:
                active = db.execute(
                    "SELECT COUNT(*) FROM event_subscriptions WHERE expires_at > ?", (self.now,),
                ).fetchone()[0]
            self.assertEqual(active, 1)
            self.assertEqual((await modern("events/unsubscribe", params(None))).json(), {
                "jsonrpc": "2.0", "id": "modern-id", "result": {},
            })

            wrong_method = await modern("events/list", headers={"MCP-Method": "events/subscribe"})
            self.assertEqual(wrong_method.status_code, 400)
            self.assertEqual(wrong_method.json(), {
                "jsonrpc": "2.0", "id": "modern-id",
                "error": {"code": -32020, "message": "mcp-method header does not match the request body's method"},
            })
            missing_meta = await modern("events/list", meta_override={})
            self.assertEqual(missing_meta.status_code, 400)
            self.assertEqual(missing_meta.json()["error"]["code"], -32602)
            self.assertIn("params._meta is missing", missing_meta.json()["error"]["message"])
            version_mismatch = await modern(
                "events/list", meta_override={**meta, "io.modelcontextprotocol/protocolVersion": "2025-11-25"},
            )
            self.assertEqual(version_mismatch.status_code, 400)
            self.assertEqual(version_mismatch.json()["error"]["code"], -32020)
            unsupported = await modern(
                "events/list",
                headers={"MCP-Protocol-Version": "2099-01-01"},
                meta_override={**meta, "io.modelcontextprotocol/protocolVersion": "2099-01-01"},
            )
            self.assertEqual(unsupported.status_code, 400)
            self.assertEqual(unsupported.json()["error"]["code"], -32022)

            subscribe_payload = {
                "jsonrpc": "2.0", "id": "duplicate-id", "method": "events/subscribe",
                "params": {**params(), "_meta": meta},
            }
            duplicate_cases = (
                ("modern", (
                    ("MCP-Method", "events/subscribe"), ("MCP-Protocol-Version", "2025-11-25"),
                    ("MCP-Protocol-Version", "2026-07-28"),
                )),
                ("modern-reversed", (
                    ("MCP-Method", "events/subscribe"), ("MCP-Protocol-Version", "2026-07-28"),
                    ("MCP-Protocol-Version", "2025-11-25"),
                )),
                ("legacy-only", (
                    ("MCP-Protocol-Version", "2025-11-25"), ("MCP-Protocol-Version", "2025-11-25"),
                )),
            )
            for name, routing_headers in duplicate_cases:
                with self.subTest(name=name):
                    raw_headers = [
                        ("Authorization", f"Bearer {TOKEN}"), ("Accept", "application/json"),
                        ("Content-Type", "application/json"), *routing_headers,
                    ]
                    with patch.object(self.events, "subscribe") as subscribe:
                        duplicated = await http.post("/mcp", headers=raw_headers, json=subscribe_payload)
                        subscribe.assert_not_called()
                    self.assertEqual(duplicated.status_code, 400)
                    self.assertEqual(duplicated.json(), {
                        "jsonrpc": "2.0", "id": "duplicate-id",
                        "error": {
                            "code": -32020,
                            "message": "mcp-protocol-version header appears more than once",
                        },
                    })
            with closing(sqlite3.connect(self.store.database)) as db:
                active = db.execute(
                    "SELECT COUNT(*) FROM event_subscriptions WHERE expires_at > ?", (self.now,),
                ).fetchone()[0]
            self.assertEqual(active, 0)

    async def test_worker_event_adapter_startup_checks_authenticated_route(self):
        server = EventsMCPServer("missing-auth", events=self.events)
        with self.assertRaisesRegex(RuntimeError, "authenticated worker endpoint"):
            server.streamable_http_app()
        for routes in (
            [],
            [SimpleNamespace(path="/mcp", app=object()), SimpleNamespace(path="/mcp", app=object())],
            [SimpleNamespace(path="/other", app=object())],
        ):
            with self.subTest(routes=len(routes)), patch.object(
                MCPServer, "streamable_http_app", return_value=SimpleNamespace(routes=routes),
            ), self.assertRaisesRegex(RuntimeError, "authenticated worker endpoint"):
                server.streamable_http_app()

    async def test_worker_event_adapter(self):
        config = Config(database=self.store.database, workers={"dot": {"token_env": "EVENT_TEST_TOKEN"}})
        with patch.dict(os.environ, {"EVENT_TEST_TOKEN": TOKEN}):
            app = worker_server(Queue(self.store, 1800), config, 8731, events=self.events).streamable_http_app()
        async with app.router.lifespan_context(app), httpx.AsyncClient(
            transport=httpx.ASGITransport(app), base_url="http://localhost:8731",
        ) as http:
            async def request(method, arguments=(), *, token=TOKEN, accept="application/json"):
                headers = {"Accept": accept}
                if token:
                    headers["Authorization"] = f"Bearer {token}"
                payload = {"jsonrpc": "2.0", "id": "request-id", "method": method}
                if arguments != ():
                    payload["params"] = arguments
                return await http.post("/mcp", headers=headers, json=payload)

            self.assertEqual((await request("events/list", token=None)).status_code, 401)
            unacceptable = await request("events/list", accept="text/event-stream")
            self.assertEqual(unacceptable.status_code, 406)
            self.assertEqual(unacceptable.json(), {"error": "Client must accept application/json."})
            discovery = await request("initialize", {
                "protocolVersion": "2025-11-25", "capabilities": {},
                "clientInfo": {"name": "test", "version": "1"},
            })
            self.assertEqual(discovery.json()["result"]["capabilities"]["events"], {})
            self.assertEqual(int(discovery.headers["content-length"]), len(discovery.content))
            tools = (await request("tools/list")).json()
            self.assertEqual(tools["id"], "request-id")
            self.assertIn("bridge_claim_tasks", {tool["name"] for tool in tools["result"]["tools"]})
            for arguments in ((), None, {}):
                result = await request("events/list", arguments)
                self.assertEqual(result.status_code, 200)
                self.assertEqual(result.json(), {
                    "jsonrpc": "2.0", "id": "request-id", "result": {"events": [EVENT_DEFINITION]},
                })

            headers = {"Authorization": f"Bearer {TOKEN}", "Accept": "application/json",
                       "Content-Type": "application/json"}
            discover_headers = {
                **headers, "MCP-Protocol-Version": "2026-07-28", "MCP-Method": "server/discover",
            }
            discover = await http.post("/mcp", headers=discover_headers, json={
                "jsonrpc": "2.0", "id": "discover-id", "method": "server/discover",
                "params": {"_meta": {
                    "io.modelcontextprotocol/protocolVersion": "2026-07-28",
                    "io.modelcontextprotocol/clientInfo": {"name": "test", "version": "1"},
                    "io.modelcontextprotocol/clientCapabilities": {},
                }},
            })
            self.assertEqual(discover.status_code, 200)
            self.assertEqual(discover.json()["result"]["capabilities"]["events"], {})
            self.assertEqual(int(discover.headers["content-length"]), len(discover.content))
            wrong_host = await http.post("/mcp", headers={**headers, "Host": "evil.example"}, json={
                "jsonrpc": "2.0", "id": 1, "method": "events/list",
            })
            self.assertEqual(wrong_host.status_code, 421)
            wrong_origin = await http.post("/mcp", headers={**headers, "Origin": "https://evil.example"}, json={
                "jsonrpc": "2.0", "id": 1, "method": "events/list",
            })
            self.assertEqual(wrong_origin.status_code, 403)
            exact = json.dumps({"jsonrpc": "2.0", "id": "limit", "method": "events/list", "params": {}}).encode()
            exact += b" " * (1024 * 1024 - len(exact))
            self.assertEqual(len(exact), 1024 * 1024)
            at_limit = await http.post("/mcp", headers=headers, content=exact)
            self.assertEqual(at_limit.status_code, 200)
            self.assertEqual(at_limit.json()["result"]["events"], [EVENT_DEFINITION])
            oversized = await http.post("/mcp", headers=headers, content=exact + b" ")
            self.assertEqual(oversized.status_code, 413)

            async def oversized_chunks():
                chunk = b"{" + b" " * 65535
                for _ in range(17):
                    yield chunk

            chunked = await http.post("/mcp", headers=headers, content=oversized_chunks())
            self.assertEqual(chunked.status_code, 413)
            for raw, code in (
                (b"{", -32700),
                (b"[]", -32600),
                (b"null", -32600),
            ):
                with self.subTest(raw=raw):
                    forwarded = await http.post("/mcp", headers=headers, content=raw)
                    self.assertEqual(forwarded.status_code, 400)
                    body = forwarded.json()
                    self.assertEqual((body["jsonrpc"], body["id"], body["error"]["code"]),
                                     ("2.0", None, code))
                    message = body["error"]["message"]
                    self.assertIsInstance(message, str)
                    self.assertTrue(message.strip())
            unknown = await http.post("/mcp", headers=headers, json={
                "jsonrpc": "2.0", "id": "request-id", "method": "events/unknown",
            })
            self.assertEqual(unknown.status_code, 200)
            self.assertEqual(unknown.json(), {
                "jsonrpc": "2.0", "id": "request-id",
                "error": {"code": -32601, "message": "Method not found", "data": "events/unknown"},
            })

            for envelope in (
                {"jsonrpc": "1.0", "id": 1}, {"jsonrpc": "2.0"}, {"jsonrpc": "2.0", "id": None},
            ):
                malformed = await http.post("/mcp", headers=headers, json={"method": "events/list", **envelope})
                self.assertEqual(malformed.status_code, 200)
                self.assertEqual(malformed.json(), {
                    "jsonrpc": "2.0", "id": None, "error": {"code": -32602, "message": "Invalid request."},
                })
            for arguments in ([], [params()], "string", 1, True):
                malformed = await request("events/subscribe", arguments)
                self.assertEqual(malformed.status_code, 200)
                self.assertEqual(malformed.json(), {
                    "jsonrpc": "2.0", "id": None, "error": {"code": -32602, "message": "Invalid request."},
                })

            wrong_event = "Expected the worker's bridge.work_available event without filters."
            for arguments, message in (
                ((), wrong_event), (None, wrong_event), ({}, wrong_event),
                ({**params(), "name": "other"}, wrong_event),
                (params(arguments=None), wrong_event), (params(arguments={"x": 1}), wrong_event),
                ({"name": EVENT, "delivery": {"mode": "stream"}}, "Expected webhook delivery."),
                (params(None), "Expected a Standard Webhooks signing secret."),
                (params(ttlMs=True), "ttlMs must be a positive integer or null."),
            ):
                invalid = await request("events/subscribe", arguments)
                self.assertEqual(invalid.status_code, 200)
                self.assertEqual(invalid.json(), {
                    "jsonrpc": "2.0", "id": "request-id", "error": {"code": -32602, "message": message},
                })

            def timeout(*_):
                raise TimeoutError("sensitive")

            for verify, reason in ((timeout, "timeout"), (lambda *_: (200, b"{}"), "challenge_failed")):
                self.callback.verification = verify
                with self.assertLogs("babojubus.mcp_events", level="WARNING") as logs:
                    result = (await request("events/subscribe", params())).json()
                self.assertEqual(logs.output, [
                    f"WARNING:babojubus.mcp_events:MCP event webhook verification failed: {reason}",
                ])
                self.assertEqual(result, {
                    "jsonrpc": "2.0", "id": "request-id", "error": {
                        "code": -32015, "message": "Webhook verification failed.", "data": {"reason": reason},
                    },
                })
            self.callback.verification = None
            result = await request("events/subscribe", params(arguments={}, ttlMs=2999))
            self.assertEqual(result.status_code, 200)
            digest = hashlib.sha256(encoded(["dot", EVENT, URL]).encode()).hexdigest()
            self.assertEqual(result.json(), {
                "jsonrpc": "2.0", "id": "request-id", "result": {
                    "id": "sub_" + digest, "refreshBefore": event_time(self.now + 2),
                    "cursor": None, "truncated": False,
                },
            })
            self.assertEqual(await self.deliver(), Outcome("accepted", "MCP event acknowledged (HTTP 202)."))
            result = await request("events/unsubscribe", params(None, ttlMs=False))
            self.assertEqual(result.status_code, 200)
            self.assertEqual(result.json(), {"jsonrpc": "2.0", "id": "request-id", "result": {}})
            self.assertIsNone(await self.deliver())

            started = asyncio.Event()
            release = threading.Event()
            loop = asyncio.get_running_loop()

            def verify(url, sub, event, payload, keys, read_challenge):
                loop.call_soon_threadsafe(started.set)
                if not release.wait(3):
                    raise AssertionError("Verification was not released")
                return 200, json.dumps({"challenge": payload["challenge"]}).encode()

            self.callback.verification = verify
            pending = asyncio.create_task(request("events/subscribe", params()))
            try:
                await asyncio.wait_for(started.wait(), 2)
                removed = await during_reserved_write(
                    self.store.database, lambda: request("events/unsubscribe", params(None)), writes=True,
                )
                self.assertEqual(removed.json(), {"jsonrpc": "2.0", "id": "request-id", "result": {}})
            finally:
                release.set()
                superseded = await pending
            self.assertEqual(superseded.json(), {
                "jsonrpc": "2.0", "id": "request-id",
                "error": {"code": -32602, "message": "Subscription verification was superseded. Subscribe again."},
            })
            self.assertIsNone(await self.deliver())
