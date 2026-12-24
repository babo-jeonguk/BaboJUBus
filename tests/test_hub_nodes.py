import asyncio
import concurrent.futures
import datetime
import errno
import getpass
import io
import ipaddress
import json
import os
import socket
import sqlite3
import ssl
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from contextlib import asynccontextmanager, closing
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import warnings
from contextlib import closing
from pathlib import Path
from unittest.mock import patch

import httpx
import httpx2
from cryptography import x509
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import rsa
from cryptography.x509.oid import NameOID
from mcp import Client
from mcp.client.streamable_http import streamable_http_client
from starlette.applications import Starlette

from babojubus.hub import hub_instance
from babojubus import runtime
from babojubus.dispatch import remote
from babojubus.hub._hub_nodes import HubNodes, NodeAuthenticationError
from babojubus.core._node_protocol import PROTOCOL_VERSION
from babojubus.hub._hub_operator import require_hub_operator
from babojubus.hub.server import hub_node_routes
from babojubus.maintenance import hub_maintenance
from babojubus.storage._hub_storage import HubStorageError, generate_hub_key
from babojubus.storage._storage import HUB_STORAGE_VERSION, _Store, open_hub
from babojubus.core.config import Config
from babojubus.core.errors import BridgeError, BridgeRejection
from babojubus.queue.queue import HubQueue, Queue
from babojubus.core._task_outcome import Result
from babojubus.core.task_snapshot import Task


ROOT = Path(__file__).resolve().parents[1]
WORKER_TOKEN = "worker-token-marker-7f3a9c2e4b6d8f0a1c3e5b7d9f2a4c6e"
TASK_MARKER = "ACCEPTED-A-WORK-MARKER-5e2d"
RESULT_MARKER = "ACCEPTED-A-RESULT-MARKER-9b7c"
FAKE_ENROLL_CREDENTIAL = "cred_" + "E" * 43
FAKE_VALID_CREDENTIAL = "cred_" + "V" * 43


def _credential(marker: str) -> str:
    return "cred_" + marker * 43


def _task():
    return Task(
        task_version=2, project="Hub integration",
        instruction=f"Review the supplied file for {TASK_MARKER}.",
        model="gpt-6.3-astra", effort="high", allowed_paths=["main.py"],
        artifacts={"main.py": "value = 1\n"},
    )


def _result():
    return Result(
        outcome="completed", body=f"Findings: {RESULT_MARKER}.",
        model="gpt-6.3-astra", effort="high", run_reference="run-accepted-a",
    )


def _write_private(path: Path, text: str):
    path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    os.chmod(path.parent, 0o700)
    path.write_text(text, encoding="utf-8")
    os.chmod(path, 0o600)


def _write_config(path: Path, value):
    _write_private(path, json.dumps(value))


def _certificates(root: Path):
    now = datetime.datetime.now(datetime.UTC)
    ca_key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    ca_name = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, "Test Hub CA")])
    ca = (
        x509.CertificateBuilder().subject_name(ca_name).issuer_name(ca_name)
        .public_key(ca_key.public_key()).serial_number(x509.random_serial_number())
        .not_valid_before(now - datetime.timedelta(minutes=1))
        .not_valid_after(now + datetime.timedelta(days=1))
        .add_extension(x509.BasicConstraints(ca=True, path_length=None), critical=True)
        .add_extension(
            x509.KeyUsage(
                digital_signature=True, content_commitment=False, key_encipherment=False,
                data_encipherment=False, key_agreement=False, key_cert_sign=True,
                crl_sign=False, encipher_only=False, decipher_only=False,
            ),
            critical=True,
        )
        .sign(ca_key, hashes.SHA256())
    )
    server_key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    server_name = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, "localhost")])
    server = (
        x509.CertificateBuilder().subject_name(server_name).issuer_name(ca_name)
        .public_key(server_key.public_key()).serial_number(x509.random_serial_number())
        .not_valid_before(now - datetime.timedelta(minutes=1))
        .not_valid_after(now + datetime.timedelta(days=1))
        .add_extension(
            x509.SubjectAlternativeName([
                x509.DNSName("localhost"), x509.IPAddress(ipaddress.ip_address("127.0.0.1")),
            ]),
            critical=False,
        )
        .sign(ca_key, hashes.SHA256())
    )
    ca_cert = x509.load_pem_x509_certificate(ca.public_bytes(serialization.Encoding.PEM))
    true_ca_pem = ca.public_bytes(serialization.Encoding.PEM)
    server_cert_pem = server.public_bytes(serialization.Encoding.PEM)
    server_key_pem = server_key.private_bytes(
        serialization.Encoding.PEM, serialization.PrivateFormat.PKCS8,
        serialization.NoEncryption(),
    )
    (root / "ca.crt").write_bytes(true_ca_pem)
    os.chmod(root / "ca.crt", 0o600)
    _write_private(root / "tls.crt", server_cert_pem.decode("ascii"))
    _write_private(root / "tls.key", server_key_pem.decode("ascii"))
    # Independent CA used for invalid-certificate tests.
    other_key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    other_name = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, "Other CA")])
    other = (
        x509.CertificateBuilder().subject_name(other_name).issuer_name(other_name)
        .public_key(other_key.public_key()).serial_number(x509.random_serial_number())
        .not_valid_before(now - datetime.timedelta(minutes=1))
        .not_valid_after(now + datetime.timedelta(days=1))
        .add_extension(x509.BasicConstraints(ca=True, path_length=None), critical=True)
        .sign(other_key, hashes.SHA256())
    )
    (root / "other-ca.crt").write_bytes(other.public_bytes(serialization.Encoding.PEM))
    os.chmod(root / "other-ca.crt", 0o600)
    return ca_cert, server_cert_pem, server_key_pem


def _free_port() -> int:
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def _run_cli(config_path: Path, *args: str, stdin: str = "", env=None, timeout=30):
    return subprocess.run(
        [sys.executable, "-m", "babojubus", "--config", str(config_path), *args],
        cwd=ROOT, input=stdin, capture_output=True, text=True, timeout=timeout,
        env=env,
    )


class HubNodeLifecycleTests(unittest.TestCase):
    def setUp(self):
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        os.chmod(self.root, 0o700)
        self.key_path = self.root / "hub.key"
        generate_hub_key(self.key_path)
        self.database = str(self.root / "hub.sqlite3")
        self.now = 10_000
        self.clock = lambda: self.now
        self.store = open_hub(self.database, key_source=self.key_path, clock=self.clock)
        self.origin = "https://hub.example.test"
        self.nodes = HubNodes(self.store, origin=self.origin, clock=self.clock)

    def _node_request(self, method, path, *, token=None, body=None, content=None, headers=None):
        app = Starlette(routes=hub_node_routes(self.nodes))
        request_headers = dict(headers or {})
        if token is not None:
            request_headers["Authorization"] = f"Bearer {token}"

        async def call():
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app), base_url=self.origin,
                follow_redirects=False,
            ) as client:
                return await client.request(
                    method, path, content=content,
                    json=body if content is None else None, headers=request_headers,
                )

        return asyncio.run(call())

    def test_invite_exact_expiry_concurrent_redeem_rotation_revocation_and_markers(self):
        expiring = self.nodes.issue_invite(ttl=10)
        self.now += 10
        with self.assertRaisesRegex(BridgeRejection, "invalid or expired"):
            self.nodes.redeem(expiring.invitation)
        usable = self.nodes.issue_invite(ttl=10)
        self.now -= 1
        enrollment = self.nodes.redeem(usable.invitation)
        self.assertEqual(enrollment.node_id, self.nodes.authenticate(enrollment.credential).node_id)
        with self.assertRaisesRegex(BridgeRejection, "invalid or expired"):
            self.nodes.redeem(usable.invitation)
        with self.assertRaisesRegex(BridgeRejection, "authentication required"):
            self.nodes.authenticate(usable.invitation)
        with self.assertRaisesRegex(BridgeRejection, "invalid or expired"):
            self.nodes.redeem(enrollment.credential)

        concurrent_invite = self.nodes.issue_invite(ttl=60)
        barrier = threading.Barrier(2)

        def redeem_once():
            store = open_hub(self.database, key_source=self.key_path, clock=self.clock)
            nodes = HubNodes(store, origin=self.origin, clock=self.clock)
            barrier.wait(timeout=5)
            try:
                return nodes.redeem(concurrent_invite.invitation)
            except BridgeRejection:
                return None

        with concurrent.futures.ThreadPoolExecutor(2) as pool:
            outcomes = list(pool.map(lambda _: redeem_once(), range(2)))
        winner = next(item for item in outcomes if item is not None)
        self.assertEqual(sum(item is not None for item in outcomes), 1)
        self.assertEqual(len(self.nodes.list_nodes()), 2)

        # Rotation preserves node ID/owner across restart, invalidates old bearer and stales other invites.
        target = winner.node_id
        old_credential = winner.credential
        first_rotation = self.nodes.rotate(target, ttl=60)
        stale_rotation = self.nodes.rotate(target, ttl=60)
        rotated = self.nodes.redeem(first_rotation.invitation)
        self.assertEqual(rotated.node_id, target)
        self.assertNotEqual(rotated.credential, old_credential)
        with self.assertRaisesRegex(BridgeRejection, "authentication required"):
            self.nodes.authenticate(old_credential)
        self.assertEqual(self.nodes.authenticate(rotated.credential).node_id, target)
        with self.assertRaisesRegex(BridgeRejection, "invalid or expired"):
            self.nodes.redeem(stale_rotation.invitation)
        self.assertEqual(self.nodes.authenticate(enrollment.credential).node_id, enrollment.node_id)

        # Accepted work remains after revocation; recovery invites and auth fail across reopen.
        queue = HubQueue(self.store, 1800, target, clock=self.clock)
        queue.enqueue("accepted", "dot", [_task()], "none")
        pending_recovery = self.nodes.rotate(target, ttl=60)
        revoked = self.nodes.revoke(target)
        self.assertEqual(revoked["state"], "revoked")
        with self.assertRaisesRegex(BridgeRejection, "authentication required"):
            self.nodes.authenticate(rotated.credential)
        with self.assertRaisesRegex(BridgeRejection, "invalid or expired"):
            self.nodes.redeem(pending_recovery.invitation)
        reopened_store = open_hub(self.database, key_source=self.key_path, clock=self.clock)
        reopened = HubNodes(reopened_store, origin=self.origin, clock=self.clock)
        with self.assertRaisesRegex(BridgeRejection, "authentication required"):
            reopened.authenticate(rotated.credential)
        self.assertEqual(
            HubQueue(reopened_store, 1800, target, clock=self.clock).status("accepted")["tasks"][0]["state"],
            "queued",
        )
        states = {item["node_id"]: item["state"] for item in reopened.list_nodes()}
        self.assertEqual(states[target], "revoked")
        self.assertEqual(states[enrollment.node_id], "active")

        # Forged principals cannot reach the node-to-queue seam.
        from babojubus.hub._hub_nodes import NodePrincipal
        with self.assertRaises(TypeError):
            NodePrincipal("hub", self.origin, target, 1)
        self.assertEqual(reopened.queue_for(
            reopened.authenticate(enrollment.credential), 1800, clock=self.clock,
        ).owner, enrollment.node_id)

        # Raw secrets stay out of Hub storage files.
        markers = [
            expiring.invitation, usable.invitation, enrollment.credential, concurrent_invite.invitation,
            winner.credential, first_rotation.invitation, stale_rotation.invitation,
            rotated.credential, pending_recovery.invitation,
        ]
        for path in self.root.glob("hub.sqlite3*"):
            data = path.read_bytes()
            for marker in markers:
                self.assertNotIn(marker.encode(), data)
        for value in reopened.list_nodes():
            self.assertNotIn("credential", json.dumps(value))

    def test_lease_upgrade_rotates_once_and_preserves_owner(self):
        a = self.nodes.redeem(self.nodes.issue_invite(ttl=60).invitation)
        b = self.nodes.redeem(self.nodes.issue_invite(ttl=60).invitation)
        queue_a = HubQueue(self.store, 1800, a.node_id, clock=self.clock)
        queue_b = HubQueue(self.store, 1800, b.node_id, clock=self.clock)
        queue_a.enqueue("shared", "dot", [_task()], "none")
        queue_b.enqueue("shared", "dot", [_task()], "none")

        whoami = self._node_request("GET", "/hub/v1/nodes/whoami", token=a.credential)
        self.assertEqual(whoami.status_code, 200)
        self.assertEqual(set(whoami.json()), {"hub_id", "origin", "node_id", "protocol_version"})
        self.assertEqual(whoami.json()["node_id"], a.node_id)
        self.assertEqual(whoami.headers["BB-Renewal"], "1")
        self.assertEqual(whoami.headers["BB-Generation"], "1")
        self.assertEqual(whoami.headers["BB-Lease"], "legacy")
        self.assertEqual(whoami.headers["BB-Server-Time"], str(self.now))
        self.assertEqual(whoami.headers["Cache-Control"], "no-store")
        self.assertNotIn("BB-Expires-At", whoami.headers)
        self.assertEqual(self.nodes.authenticate(a.credential).generation, 1)

        destination = {
            "kind": "remote", "origin": self.origin, "hub_id": self.nodes.hub_id,
            "node_id": a.node_id, "protocol_version": PROTOCOL_VERSION,
        }
        candidate = _credential("N")
        renewed = self._node_request(
            "POST", "/hub/v1/nodes/renew", token=a.credential,
            body={"destination": destination, "generation": 1, "next_credential": candidate},
        )
        self.assertEqual(renewed.status_code, 200, renewed.text)
        self.assertEqual(set(renewed.json()), {"hub_id", "origin", "node_id", "protocol_version"})
        self.assertEqual(renewed.json()["node_id"], a.node_id)
        self.assertEqual(renewed.headers["BB-Generation"], "2")
        self.assertEqual(renewed.headers["BB-Lease"], "fresh")
        expires_at = self.now + 90 * 86400
        self.assertEqual(renewed.headers["BB-Expires-At"], str(expires_at))
        self.assertEqual(renewed.headers["BB-Server-Time"], str(self.now))
        self.assertNotIn(candidate, renewed.text)

        replay = self._node_request(
            "POST", "/hub/v1/nodes/renew", token=a.credential,
            body={"destination": destination, "generation": 1, "next_credential": candidate},
        )
        self.assertEqual(replay.status_code, 401)
        self.assertEqual(replay.json()["error"]["code"], "NODE_AUTH_REQUIRED")
        old_whoami = self._node_request("GET", "/hub/v1/nodes/whoami", token=a.credential)
        self.assertEqual(old_whoami.status_code, 401)
        self.assertFalse(any(name.startswith("BB-") for name in old_whoami.headers))
        with self.assertRaises(BridgeRejection):
            self.nodes.authenticate(a.credential)
        fresh = self._node_request(
            "POST", "/hub/v1/nodes/renew", token=candidate,
            body={"destination": destination, "generation": 2, "next_credential": _credential("M")},
        )
        self.assertEqual(fresh.status_code, 409)
        self.assertEqual(fresh.json()["error"]["code"], "RENEW_CONFLICT")
        new_whoami = self._node_request("GET", "/hub/v1/nodes/whoami", token=candidate)
        self.assertEqual(new_whoami.status_code, 200)
        self.assertEqual(new_whoami.headers["BB-Generation"], "2")
        self.assertEqual(new_whoami.headers["BB-Expires-At"], str(expires_at))

        principal_a = self.nodes.authenticate(candidate)
        self.assertEqual(principal_a.node_id, a.node_id)
        bound_a = self.nodes.queue_for(principal_a, 1800, clock=self.clock)
        self.assertEqual(bound_a.owner, a.node_id)
        status_a = bound_a.status("shared")
        status_b = queue_b.status("shared")
        self.assertEqual((status_a["batch_id"], status_b["batch_id"]), ("shared", "shared"))
        self.assertNotEqual(status_a["tasks"][0]["task_id"], status_b["tasks"][0]["task_id"])
        self.assertEqual(self.nodes.authenticate(b.credential).generation, 1)
        self.assertEqual(
            self.nodes.queue_for(
                self.nodes.authenticate(b.credential), 1800, clock=self.clock,
            ).status("shared")["batch_id"],
            "shared",
        )
        generations = {item["node_id"]: item["generation"] for item in self.nodes.list_nodes()}
        self.assertEqual(generations, {a.node_id: 2, b.node_id: 1})
        with closing(sqlite3.connect(self.database)) as db:
            self.assertEqual(
                db.execute(
                    "SELECT COUNT(*) FROM hub_node_credentials WHERE node_id = ?", (a.node_id,),
                ).fetchone()[0],
                1,
            )

    def test_due_expiry_revoke_and_inflight_linearization(self):
        b = self.nodes.redeem(self.nodes.issue_invite(ttl=60).invitation)
        a = self.nodes.redeem(self.nodes.issue_invite(ttl=60).invitation)
        destination = {
            "kind": "remote", "origin": self.origin, "hub_id": self.nodes.hub_id,
            "node_id": a.node_id, "protocol_version": PROTOCOL_VERSION,
        }
        base = self.now
        credential = _credential("1")
        upgraded = self.nodes.renew(a.credential, destination, 1, credential)
        self.assertEqual((upgraded.generation, upgraded.lease), (2, "fresh"))
        expires = base + 90 * 86400
        renew_at = expires - (expires - base) // 3

        self.now = renew_at - 1
        early = self.nodes.authenticate(credential)
        self.assertEqual((early.lease, early.generation), ("fresh", 2))
        with self.assertRaisesRegex(BridgeRejection, "conflicts"):
            self.nodes.renew(credential, destination, 2, _credential("2"))

        self.now = renew_at
        due = self._node_request("GET", "/hub/v1/nodes/whoami", token=credential)
        self.assertEqual(due.headers["BB-Lease"], "due")
        pending_invite = self.nodes.rotate(a.node_id, ttl=60)
        captured_rotation = self.nodes.authenticate(credential)
        candidate = _credential("3")
        valid_body = {"destination": destination, "generation": 2, "next_credential": candidate}
        raw_duplicate = (
            '{"destination":' + json.dumps(destination) + ',"generation":2,"generation":2,'
            '"next_credential":"' + candidate + '"}'
        )
        rejected_cases = (
            ("duplicate", {"content": raw_duplicate,
                          "headers": {"Content-Type": "application/json"}}, 400),
            ("extra", {"body": {**valid_body, "extra": True}}, 400),
            ("malformed", {"content": b"{", "headers": {"Content-Type": "application/json"}}, 400),
            ("content-type", {"content": json.dumps(valid_body),
                              "headers": {"Content-Type": "text/plain"}}, 415),
            ("oversized", {"content": b'{"x":"' + b"a" * 2200 + b'"}',
                           "headers": {"Content-Type": "application/json"}}, 413),
            ("host", {"body": valid_body, "headers": {"Host": "other.example.test"}}, 421),
            ("wrong-origin", {"body": {**valid_body, "destination": {
                **destination, "origin": "https://other.example.test"}}}, 409),
            ("wrong-node", {"body": {**valid_body, "destination": {
                **destination, "node_id": b.node_id}}}, 409),
            ("stale-generation", {"body": {**valid_body, "generation": 1}}, 409),
            ("bad-candidate", {"body": {**valid_body, "next_credential": "cred_short"}}, 400),
            ("same-candidate", {"body": {**valid_body, "next_credential": credential}}, 409),
            ("live-candidate", {"body": {**valid_body, "next_credential": b.credential}}, 409),
            ("wrong-query", {"path": "/hub/v1/nodes/renew?x=1", "body": valid_body}, 400),
        )
        for label, kwargs, status in rejected_cases:
            with self.subTest(label=label):
                response = self._node_request(
                    "POST", kwargs.pop("path", "/hub/v1/nodes/renew"), token=credential, **kwargs,
                )
                self.assertEqual(response.status_code, status, response.text)
                if status == 409:
                    expected = "DESTINATION_MISMATCH" if label.startswith("wrong") else "RENEW_CONFLICT"
                    self.assertEqual(response.json()["error"]["code"], expected)
                self.assertNotIn(candidate, response.text)
        anonymous = self._node_request(
            "POST", "/hub/v1/nodes/renew", token=_credential("U"), body=valid_body,
        )
        self.assertEqual(anonymous.status_code, 401)
        self.assertFalse(any(name.startswith("BB-") for name in anonymous.headers))
        self.assertEqual(self.nodes.authenticate(credential).generation, 2)

        barrier = threading.Barrier(2)

        def renew_once():
            store = open_hub(self.database, key_source=self.key_path, clock=self.clock)
            nodes = HubNodes(store, origin=self.origin, clock=self.clock)
            barrier.wait(timeout=5)
            try:
                return nodes.renew(credential, destination, 2, candidate)
            except BridgeRejection as error:
                return error

        with concurrent.futures.ThreadPoolExecutor(2) as pool:
            outcomes = list(pool.map(lambda _: renew_once(), range(2)))
        winners = [item for item in outcomes if not isinstance(item, BaseException)]
        denials = [item for item in outcomes if isinstance(item, BaseException)]
        self.assertEqual((len(winners), len(denials)), (1, 1))
        self.assertEqual((winners[0].generation, winners[0].lease), (3, "fresh"))
        with self.assertRaisesRegex(BridgeRejection, "invalid or expired"):
            self.nodes.redeem(pending_invite.invitation)
        with self.assertRaises(BridgeRejection):
            self.nodes.authenticate(credential)
        with self.assertRaises(NodeAuthenticationError):
            self.nodes.queue_for(captured_rotation, 1800, clock=self.clock).enqueue(
                "after-rotation", "dot", [_task()], "none",
            )
        with closing(sqlite3.connect(self.database)) as db:
            self.assertEqual(db.execute("SELECT COUNT(*) FROM batches").fetchone()[0], 0)

        credential = candidate
        live_principal = self.nodes.authenticate(credential)
        self.assertEqual(live_principal.generation, 3)
        live_queue = self.nodes.queue_for(live_principal, 1800, clock=self.clock)
        live_queue.enqueue("kept", "dot", [_task()], "none")
        expires_at = renew_at + 90 * 86400
        self.now = expires_at - 1
        due_expiry = self._node_request("GET", "/hub/v1/nodes/whoami", token=credential)
        self.assertEqual((due_expiry.status_code, due_expiry.headers["BB-Lease"]), (200, "due"))
        captured_expiry = self.nodes.authenticate(credential)
        self.now = expires_at
        expired = self._node_request("GET", "/hub/v1/nodes/whoami", token=credential)
        self.assertEqual(expired.status_code, 401)
        self.assertFalse(any(name.startswith("BB-") for name in expired.headers))
        with self.assertRaises(BridgeRejection):
            self.nodes.authenticate(credential)
        expired_renew = self._node_request(
            "POST", "/hub/v1/nodes/renew", token=credential,
            body={"destination": destination, "generation": 3, "next_credential": _credential("4")},
        )
        self.assertEqual(expired_renew.status_code, 401)
        with self.assertRaises(NodeAuthenticationError):
            self.nodes.queue_for(captured_expiry, 1800, clock=self.clock).enqueue(
                "after-expiry", "dot", [_task()], "none",
            )
        self.assertEqual(
            HubQueue(self.store, 1800, a.node_id, clock=self.clock)
            .status("kept")["tasks"][0]["state"],
            "queued",
        )
        with closing(sqlite3.connect(self.database)) as db:
            self.assertEqual(
                db.execute("SELECT local_id FROM dispatcher_batches").fetchall(), [("kept",)],
            )

        rotated = self.nodes.redeem(self.nodes.rotate(a.node_id, ttl=60).invitation)
        rotated_whoami = self._node_request("GET", "/hub/v1/nodes/whoami", token=rotated.credential)
        self.assertEqual(rotated_whoami.status_code, 200)
        self.assertEqual(rotated_whoami.headers["BB-Generation"], "4")
        self.assertEqual(rotated_whoami.headers["BB-Lease"], "fresh")
        self.assertEqual(rotated_whoami.headers["BB-Expires-At"], str(self.now + 90 * 86400))
        with self.assertRaises(BridgeRejection):
            self.nodes.authenticate(credential)

        captured_revoke = self.nodes.authenticate(rotated.credential)
        self.nodes.revoke(a.node_id)
        for token, generation in ((credential, 3), (rotated.credential, 4)):
            response = self._node_request("GET", "/hub/v1/nodes/whoami", token=token)
            self.assertEqual(response.status_code, 401)
            self.assertFalse(any(name.startswith("BB-") for name in response.headers))
            with self.assertRaises(BridgeRejection):
                self.nodes.authenticate(token)
            exchange = self._node_request(
                "POST", "/hub/v1/nodes/renew", token=token,
                body={"destination": destination, "generation": generation,
                      "next_credential": _credential("5")},
            )
            self.assertEqual(exchange.status_code, 401)
        with self.assertRaises(NodeAuthenticationError):
            self.nodes.queue_for(captured_revoke, 1800, clock=self.clock).enqueue(
                "after-revoke", "dot", [_task()], "none",
            )
        with self.assertRaises(NodeAuthenticationError):
            self.nodes.queue_for(captured_revoke, 1800, clock=self.clock).status("kept")
        with self.assertRaisesRegex(BridgeRejection, "revoked"):
            self.nodes.rotate(a.node_id, ttl=60)
        with closing(sqlite3.connect(self.database)) as db:
            self.assertEqual(
                db.execute("SELECT local_id FROM dispatcher_batches").fetchall(), [("kept",)],
            )
        b_whoami = self._node_request("GET", "/hub/v1/nodes/whoami", token=b.credential)
        self.assertEqual((b_whoami.status_code, b_whoami.headers["BB-Lease"]), (200, "legacy"))
        self.assertEqual(self.nodes.authenticate(b.credential).generation, 1)

    def test_image_lease_validation(self):
        a = self.nodes.redeem(self.nodes.issue_invite(ttl=60).invitation)
        b = self.nodes.redeem(self.nodes.issue_invite(ttl=60).invitation)
        destination = {
            "kind": "remote", "origin": self.origin, "hub_id": self.nodes.hub_id,
            "node_id": a.node_id, "protocol_version": PROTOCOL_VERSION,
        }
        managed_credential = _credential("G")
        self.nodes.renew(a.credential, destination, 1, managed_credential)
        HubQueue(self.store, 1800, a.node_id, clock=self.clock).enqueue(
            "work", "dot", [_task()], "none",
        )

        def config_for(name, database_name):
            path = self.root / f"{name}.json"
            _write_config(path, {
                "mode": "hub", "database": database_name, "workers": {"dot": {}},
                "hub": {
                    "origin": self.origin, "key_file": "hub.key",
                    "listen": {
                        "mode": "ingress", "trusted_upstream": True,
                        "host": "127.0.0.1", "port": 8743,
                    },
                },
            })
            return path

        def copy_db(name):
            target = self.root / name
            with closing(sqlite3.connect(self.database)) as source, \
                    closing(sqlite3.connect(target)) as duplicate:
                source.backup(duplicate)
            os.chmod(target, 0o600)
            return target

        def rewrite(name, change):
            target = copy_db(name)
            store = open_hub(str(target), key_source=str(self.key_path), clock=self.clock)
            with store.transaction() as db:
                row = db.execute(
                    "SELECT record FROM hub_node_credentials WHERE node_id = ?", (a.node_id,),
                ).fetchone()
                accessor = store.accessor(db)
                record = json.loads(accessor.open_node_credential(a.node_id, row["record"]))
                change(record)
                stored = accessor.seal_node_credential(
                    a.node_id,
                    json.dumps(record, ensure_ascii=False, sort_keys=True, separators=(",", ":")),
                )
                updated = db.execute(
                    "UPDATE hub_node_credentials SET record = ? WHERE node_id = ?",
                    (stored, a.node_id),
                )
                self.assertEqual(updated.rowcount, 1)
            return target

        for label, change in (
            ("legacy", lambda record: record.pop("expires_at")),
            ("30-days", lambda record: record.__setitem__(
                "expires_at", record["issued_at"] + 30 * 86400)),
            ("365-days", lambda record: record.__setitem__(
                "expires_at", record["issued_at"] + 365 * 86400)),
        ):
            with self.subTest(valid=label):
                target = rewrite(f"valid-{label}.sqlite3", change)
                valid_store = open_hub(str(target), key_source=str(self.key_path), clock=self.clock)
                principal = HubNodes(
                    valid_store, origin=self.origin, clock=self.clock,
                ).authenticate(managed_credential)
                self.assertEqual(principal.generation, 2)
                valid_config = config_for(f"valid-{label}", target.name)
                report = hub_maintenance.backup(
                    valid_config, self.root / f"valid-backup-{label}",
                    stopped=True, clock=self.clock,
                )
                self.assertEqual(report["status"], "backed_up")

        invalid_changes = (
            ("null", lambda record: record.__setitem__("expires_at", None)),
            ("bool", lambda record: record.__setitem__("expires_at", True)),
            ("string", lambda record: record.__setitem__("expires_at", str(record["expires_at"]))),
            ("not-later", lambda record: record.__setitem__("expires_at", record["issued_at"])),
            ("short", lambda record: record.__setitem__(
                "expires_at", record["issued_at"] + 29 * 86400)),
            ("long", lambda record: record.__setitem__(
                "expires_at", record["issued_at"] + 366 * 86400)),
            ("partial-day", lambda record: record.__setitem__(
                "expires_at", record["issued_at"] + 90 * 86400 + 1)),
            ("negative-issued", lambda record: record.update(
                issued_at=-1, expires_at=90 * 86400 - 1)),
            ("too-large", lambda record: record.update(
                issued_at=10**19 - 30 * 86400, expires_at=10**19)),
        )
        live_before = Path(self.database).read_bytes()
        for label, change in invalid_changes:
            with self.subTest(invalid=label):
                target = rewrite(f"invalid-{label}.sqlite3", change)
                image_before = target.read_bytes()
                with self.assertRaises(HubStorageError):
                    open_hub(str(target), key_source=str(self.key_path), clock=self.clock)
                self.assertEqual(target.read_bytes(), image_before)
                invalid_config = config_for(f"invalid-{label}", target.name)
                out = self.root / f"invalid-backup-{label}"
                with self.assertRaises(BridgeError) as caught:
                    hub_maintenance.backup(invalid_config, out, stopped=True, clock=self.clock)
                self.assertEqual(caught.exception.code, "MAINTENANCE_KEY_INVALID")
                self.assertFalse(out.exists())
                self.assertEqual(Path(self.database).read_bytes(), live_before)

        config_path = config_for("hub", "hub.sqlite3")
        backup_dir = self.root / "backup"
        report = hub_maintenance.backup(config_path, backup_dir, stopped=True, clock=self.clock)
        self.assertEqual(report["status"], "backed_up")
        backup_bytes = (backup_dir / "hub.sqlite3").read_bytes()
        checked = hub_maintenance.stage_restore(
            config_path, backup_dir, self.root / "checked", check_only=True,
            expected_hub_id=self.nodes.hub_id, expected_origin=self.origin, clock=self.clock,
        )
        self.assertEqual(checked["status"], "checked")
        self.assertFalse((self.root / "checked").exists())
        restored_dir = self.root / "restored"
        restored = hub_maintenance.stage_restore(
            config_path, backup_dir, restored_dir,
            expected_hub_id=self.nodes.hub_id, expected_origin=self.origin, clock=self.clock,
        )
        self.assertEqual(restored["status"], "staged")
        self.assertEqual((backup_dir / "hub.sqlite3").read_bytes(), backup_bytes)
        self.assertEqual(Path(self.database).read_bytes(), live_before)
        restored_store = open_hub(
            str(restored_dir / "hub.sqlite3"), key_source=str(self.key_path), clock=self.clock,
        )
        restored_nodes = HubNodes(restored_store, origin=self.origin, clock=self.clock)
        restored_a = restored_nodes.authenticate(managed_credential)
        restored_b = restored_nodes.authenticate(b.credential)
        self.assertEqual((restored_a.generation, restored_a.lease), (2, "fresh"))
        self.assertEqual(restored_a.expires_at, self.now + 90 * 86400)
        self.assertEqual(
            (restored_b.generation, restored_b.lease, restored_b.expires_at), (1, "legacy", None),
        )
        self.assertEqual(
            HubQueue(restored_store, 1800, a.node_id, clock=self.clock)
            .status("work")["tasks"][0]["state"],
            "queued",
        )
        for database in (self.database, backup_dir / "hub.sqlite3", restored_dir / "hub.sqlite3"):
            with closing(sqlite3.connect(str(database))) as db:
                self.assertEqual(db.execute("PRAGMA user_version").fetchone()[0], HUB_STORAGE_VERSION)
                counts = dict(db.execute(
                    "SELECT node_id, COUNT(*) FROM hub_node_credentials GROUP BY node_id",
                ).fetchall())
            self.assertEqual(counts, {a.node_id: 1, b.node_id: 1})

        source_db = self.root / "source.sqlite3"
        source_store = _Store(str(source_db), clock=self.clock)
        Queue(source_store, 1800, clock=self.clock).enqueue(
            "source-batch", "dot", [_task()], "none",
        )
        source_config = self.root / "source.json"
        _write_config(source_config, {
            "mode": "standalone", "database": "source.sqlite3", "workers": {"dot": {}},
        })
        owners = self.root / "owners.json"
        _write_config(owners, {"source-batch": a.node_id})
        migration_check = hub_maintenance.stage_migration(
            config_path, source_config, owners, self.root / "migration-check",
            check_only=True, stopped=True, clock=self.clock,
        )
        self.assertEqual(migration_check["status"], "checked")
        self.assertFalse((self.root / "migration-check").exists())
        migration = hub_maintenance.stage_migration(
            config_path, source_config, owners, self.root / "migration",
            stopped=True, clock=self.clock,
        )
        self.assertEqual(migration["status"], "staged")
        migrated_path = self.root / "migration" / "hub.sqlite3"
        migrated_store = open_hub(
            str(migrated_path), key_source=str(self.key_path), clock=self.clock,
        )
        migrated_nodes = HubNodes(migrated_store, origin=self.origin, clock=self.clock)
        self.assertEqual(migrated_nodes.authenticate(managed_credential).generation, 2)
        self.assertEqual(migrated_nodes.authenticate(b.credential).generation, 1)
        with closing(sqlite3.connect(str(migrated_path))) as db:
            self.assertEqual(db.execute("PRAGMA user_version").fetchone()[0], HUB_STORAGE_VERSION)
            counts = dict(db.execute(
                "SELECT node_id, COUNT(*) FROM hub_node_credentials GROUP BY node_id",
            ).fetchall())
        self.assertEqual(counts, {a.node_id: 1, b.node_id: 1})

        invalid_target = self.root / "invalid-bool.sqlite3"
        invalid_stage = self.root / "invalid-migration"
        source_before = source_db.read_bytes()
        invalid_target_before = invalid_target.read_bytes()
        live_after = Path(self.database).read_bytes()
        with self.assertRaises(BridgeError) as caught:
            hub_maintenance.stage_migration(
                self.root / "invalid-bool.json", source_config, owners, invalid_stage,
                stopped=True, clock=self.clock,
            )
        self.assertEqual(caught.exception.code, "MAINTENANCE_KEY_INVALID")
        self.assertFalse(invalid_stage.exists())
        self.assertEqual(source_db.read_bytes(), source_before)
        self.assertEqual(invalid_target.read_bytes(), invalid_target_before)
        self.assertEqual(Path(self.database).read_bytes(), live_after)

    def test_wrong_key_refused_without_writes(self):
        invite = self.nodes.issue_invite(ttl=60)
        before = Path(self.database).read_bytes()
        wrong = generate_hub_key()
        with self.assertRaises(HubStorageError):
            open_hub(self.database, key_source=wrong, clock=self.clock)
        self.assertEqual(Path(self.database).read_bytes(), before)
        self.assertEqual(self.nodes.redeem(invite.invitation).origin, self.origin)

    def test_publish_failure_rolls_back_issue_and_rotation_without_touching_credentials(self):
        def invite_count():
            with closing(sqlite3.connect(self.database)) as db:
                return db.execute("SELECT COUNT(*) FROM hub_node_invites").fetchone()[0]

        before = invite_count()

        def fail_publish(_invitation):
            raise BridgeError("INVITATION_OUTPUT_FAILED", "Protected invitation output failed.")

        with self.assertRaises(BridgeError):
            self.nodes.issue_invite(ttl=60, publish=fail_publish)
        self.assertEqual(invite_count(), before)

        seen = []
        issued = self.nodes.issue_invite(ttl=60, publish=lambda item: seen.append(item.invitation))
        self.assertEqual(seen, [issued.invitation])
        self.assertEqual(invite_count(), before + 1)
        enrollment = self.nodes.redeem(issued.invitation)
        before_rotation = invite_count()
        with self.assertRaises(BridgeError):
            self.nodes.rotate(enrollment.node_id, ttl=60, publish=fail_publish)
        self.assertEqual(invite_count(), before_rotation)
        node = next(item for item in self.nodes.list_nodes() if item["node_id"] == enrollment.node_id)
        self.assertEqual(node["generation"], 1)
        self.assertIsNone(node["pending_invitation_expires_at"])
        self.assertEqual(self.nodes.authenticate(enrollment.credential).node_id, enrollment.node_id)

    def test_mode_selection_and_config_relative_paths(self):
        for data in (
            {"mode": "hub", "workers": {"dot": {}}},
            {"mode": "remote"},
            {"mode": "standalone", "workers": {"dot": {}}, "remote": {
                "origin": "https://hub.example.test", "credential_file": "cred.json"}},
            {"workers": {"dot": {}}, "hub": {
                "origin": "https://hub.example.test", "key_file": "hub.key"}},
            {"mode": "remote", "remote": {
                "origin": "https://hub.example.test", "credential_file": "cred.json"},
             "database": "state.sqlite3"},
            {"mode": "remote", "remote": {
                "origin": "https://hub.example.test", "credential_file": "cred.json"},
             "workers": {"dot": {}}},
            {"mode": "hub", "hub": {
                "origin": "http://hub.example.test", "key_file": "hub.key"}, "workers": {"dot": {}}},
        ):
            with self.subTest(data=data), self.assertRaises(ValueError):
                Config.model_validate(data)

        config_path = self.root / "config.json"
        _write_config(config_path, {
            "mode": "hub", "database": "state/hub.sqlite3", "workers": {"dot": {}},
            "hub": {
                "origin": "HTTPS://Hub.Example.Test:443/", "key_file": "keys/hub.key",
                "listen": {
                    "mode": "ingress", "trusted_upstream": True, "host": "127.0.0.1",
                    "port": 8743, "unix_socket": "run/hub.sock",
                },
            },
        })
        hub_config = Config.load(config_path)
        self.assertEqual(hub_config.hub.origin, "https://hub.example.test")
        self.assertEqual(hub_config.hub.key_file, str(self.root / "keys/hub.key"))
        self.assertEqual(hub_config.hub.listen.unix_socket, str(self.root / "run/hub.sock"))
        self.assertEqual(hub_config.database, str(self.root / "state/hub.sqlite3"))

        remote_path = self.root / "remote.json"
        _write_config(remote_path, {
            "mode": "remote",
            "remote": {
                "origin": "https://hub.example.test/", "ca_file": "ca/ca.crt",
                "credential_file": "secrets/credential.json",
            },
        })
        remote_config = Config.load(remote_path)
        self.assertEqual(remote_config.remote.origin, "https://hub.example.test")
        self.assertEqual(remote_config.remote.ca_file, str(self.root / "ca/ca.crt"))
        self.assertEqual(remote_config.remote.credential_file, str(self.root / "secrets/credential.json"))
        self.assertEqual(remote_config.workers, {})

        with self.assertRaises(ValueError):
            Config.model_validate({
                "mode": "hub", "workers": {"dot": {}},
                "hub": {
                    "origin": "https://hub.example.test", "key_file": "hub.key",
                    "listen": {"mode": "ingress", "trusted_upstream": True, "host": "0.0.0.0"},
                },
            })


class _FakeHubHandler(BaseHTTPRequestHandler):
    def log_message(self, format, *args):
        return
    def _respond(self, status, document=None, headers=None):
        body = json.dumps(document).encode() if document is not None else b""
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        for key, value in (headers or {}).items():
            self.send_header(key, value)
        self.end_headers()
        self.wfile.write(body)

    def do_POST(self):
        self.rfile.read(int(self.headers.get("Content-Length", "0")))
        mode = self.server.mode
        if mode == "redirect":
            self._respond(302, headers={"Location": self.server.origin + "/hub/v1/nodes/whoami"})
            return
        if mode in ("valid_slow", "valid_delay"):
            with self.server.state_lock:
                self.server.active += 1
                self.server.max_active = max(self.server.max_active, self.server.active)
            try:
                if mode == "valid_slow":
                    self.server.enter_event.set()
                    self.server.release_event.wait(5)
                else:
                    time.sleep(0.15)
            finally:
                with self.server.state_lock:
                    self.server.active -= 1
            self._respond(200, {
                "node_id": "node_fakevalid", "credential": FAKE_VALID_CREDENTIAL,
                "hub_id": "hub_fakevalid", "origin": self.server.origin,
                "protocol_version": PROTOCOL_VERSION,
            })
            return
        self._respond(200, {
            "node_id": "node_fake", "credential": FAKE_ENROLL_CREDENTIAL,
            "hub_id": "hub_fake", "origin": self.server.origin,
            "protocol_version": PROTOCOL_VERSION,
        })

    def do_GET(self):
        if self.server.mode in ("valid_slow", "valid_delay"):
            self._respond(200, {
                "node_id": "node_fakevalid", "hub_id": "hub_fakevalid",
                "origin": self.server.origin, "protocol_version": PROTOCOL_VERSION,
            })
            return
        if self.server.mode == "mismatch":
            self._respond(200, {
                "node_id": "node_wrong", "hub_id": "hub_fake",
                "origin": self.server.origin, "protocol_version": PROTOCOL_VERSION,
            })
            return
        self._respond(404)


class RemoteSafetyTests(unittest.TestCase):
    def setUp(self):
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        os.chmod(self.root, 0o700)
        _certificates(self.root)

    def _remote_config(self, name: str, *, origin: str = "https://hub.example.test"):
        directory = self.root / name
        directory.mkdir(mode=0o700)
        config_path = directory / "config.json"
        _write_config(config_path, {"mode": "remote", "remote": {
            "origin": origin, "ca_file": "../ca.crt", "credential_file": "credential.json",
        }})
        config = Config.load(config_path)
        return config, config_path, Path(config.remote.credential_file)

    def _fake_server(self, mode: str):
        server = ThreadingHTTPServer(("127.0.0.1", 0), _FakeHubHandler)
        server.mode = mode
        server.origin = f"https://127.0.0.1:{server.server_address[1]}"
        server.state_lock = threading.Lock()
        server.active = 0
        server.max_active = 0
        server.enter_event = threading.Event()
        server.release_event = threading.Event()
        context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        context.minimum_version = ssl.TLSVersion.TLSv1_2
        context.load_cert_chain(str(self.root / "tls.crt"), str(self.root / "tls.key"))
        server.socket = context.wrap_socket(server.socket, server_side=True)
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()

        def stop():
            server.shutdown()
            server.server_close()
            thread.join(timeout=5)

        self.addCleanup(stop)
        return server

    def test_unconfirmed_response_node_id_is_never_emitted_or_interpolated(self):
        origin = "https://hub.example.test"
        marker = "untrusted-response-marker/unsafe"
        invalid_documents = [
            {"node_id": marker, "credential": FAKE_ENROLL_CREDENTIAL, "hub_id": "hub_ok",
             "origin": origin, "protocol_version": PROTOCOL_VERSION},
            {"node_id": f"node_ok\n{marker}", "credential": FAKE_ENROLL_CREDENTIAL, "hub_id": "hub_ok",
             "origin": origin, "protocol_version": PROTOCOL_VERSION},
            {"node_id": "node_ok", "credential": FAKE_ENROLL_CREDENTIAL, "hub_id": "hub_ok",
             "origin": "http://hub.example.test", "protocol_version": PROTOCOL_VERSION},
        ]
        for document in invalid_documents:
            with self.subTest(document=document):
                with self.assertRaises(remote._IncompleteEnrollment) as caught:
                    remote._parse_enrollment(document, origin)
                self.assertIsNone(caught.exception.node_id)
                message = remote._incomplete_message(caught.exception.node_id)
                self.assertNotIn(marker, message)
                self.assertIn("NODE_ID", message)
        self.assertNotIn(marker, remote._incomplete_message(marker))
        self.assertIn("node_valid", remote._incomplete_message("node_valid"))

    def test_getpass_fallback_rejected_before_reading_and_noninteractive_retained(self):
        class Terminal:
            def __init__(self):
                self.consumed = False
            def isatty(self):
                return True
            def readline(self):
                self.consumed = True
                return "inv_terminal_secret\n"

        terminal = Terminal()

        def fallback_getpass(prompt, stream=None):
            warnings.warn("Can not control echo on the terminal.", getpass.GetPassWarning)
            return terminal.readline()

        with patch.object(getpass, "getpass", side_effect=fallback_getpass):
            with self.assertRaises(BridgeError) as caught:
                remote.read_invitation(terminal)
        self.assertEqual(caught.exception.code, "REMOTE_SECURE_INPUT_UNAVAILABLE")
        self.assertFalse(terminal.consumed)

        class ProtectedPipe:
            def __init__(self):
                self.limit = None
            def isatty(self):
                return False
            def readline(self, limit=-1):
                self.limit = limit
                return "inv_protected_stdin\n"

        pipe = ProtectedPipe()
        self.assertEqual(remote.read_invitation(pipe), "inv_protected_stdin")
        self.assertEqual(pipe.limit, 1027)

    def test_redirected_invitation_read_is_bounded_with_exact_limit_and_whitespace(self):
        class RecordingStringIO(io.StringIO):
            def __init__(self, data):
                super().__init__(data)
                self.limit = None
            def readline(self, limit=-1):
                self.limit = limit
                return super().readline(limit)

        for data, expected, remaining in (
            ("A" * 1024 + "\n", "A" * 1024, ""),
            ("B" * 1024 + "\r\n", "B" * 1024, ""),
            ("C" * 1024, "C" * 1024, ""),
            ("  inv_trimmed  \r\nsecond line\n", "inv_trimmed", "second line\n"),
            ("A" * 1024 + "\r\nZ", "A" * 1024, "Z"),
        ):
            with self.subTest(data_length=len(data)):
                stream = RecordingStringIO(data)
                self.assertEqual(remote.read_invitation(stream), expected)
                self.assertEqual(stream.limit, 1027)
                self.assertEqual(stream.readline(), remaining)

        for data in (
            "A" * 1025 + "\n",
            "A" * 1025 + "\r\nZ",
            " " * 1025,
            " " * 1024 + "inv_ok",
            "inv_ok" + " " * 1022,
        ):
            with self.subTest(rejected_length=len(data)):
                stream = RecordingStringIO(data)
                with self.assertRaises(BridgeError) as caught:
                    remote.read_invitation(stream)
                self.assertIn("too long", str(caught.exception))
                self.assertEqual(stream.limit, 1027)

        class NonconformingStream:
            def __init__(self):
                self.limit = None
            def isatty(self):
                return False
            def readline(self, limit=-1):
                self.limit = limit
                return "A" * 1028

        over = NonconformingStream()
        with self.assertRaises(BridgeError) as caught:
            remote.read_invitation(over)
        self.assertIn("too long", str(caught.exception))
        self.assertEqual(over.limit, 1027)

    def test_credential_lock_uses_physical_parent_and_basename_for_aliases(self):
        actual = self.root / "actual"
        private = actual / "private"
        private.mkdir(parents=True, mode=0o700)
        os.chmod(actual, 0o700)
        os.chmod(private, 0o700)
        alias = self.root / "alias"
        try:
            alias.symlink_to(actual, target_is_directory=True)
        except (NotImplementedError, OSError) as error:
            self.skipTest(f"Symlinks are unavailable: {error}")
        first_target = private / "credential.json"
        second_target = alias / "private" / "credential.json"
        self.assertEqual(
            remote._credential_lock_path(first_target),
            remote._credential_lock_path(second_target),
        )
        other_basename = private / "other-credential.json"
        self.assertEqual(
            remote._credential_lock_path(first_target),
            remote._credential_lock_path(other_basename),
        )
        entered = threading.Event()
        release = threading.Event()
        order = []

        def holder():
            with remote._credential_lock(first_target):
                order.append("holder")
                entered.set()
                release.wait(5)

        def waiter():
            entered.wait(5)
            with remote._credential_lock(second_target):
                order.append("waiter")

        first = threading.Thread(target=holder)
        second = threading.Thread(target=waiter)
        first.start()
        self.assertTrue(entered.wait(5))
        second.start()
        time.sleep(0.1)
        self.assertEqual(order, ["holder"])
        release.set()
        first.join(10)
        second.join(10)
        self.assertEqual(order, ["holder", "waiter"])
        self.assertFalse(first.is_alive() or second.is_alive())

    def test_invalid_received_credentials_rejected_without_node_identity(self):
        origin = "https://hub.example.test"
        base = {
            "node_id": "node_ok", "hub_id": "hub_ok", "origin": origin,
            "protocol_version": PROTOCOL_VERSION,
        }
        self.assertEqual(
            remote._parse_enrollment({**base, "credential": FAKE_ENROLL_CREDENTIAL}, origin).node_id,
            "node_ok",
        )
        for credential in (
            "", "cred", "cred_short", "cred_" + "A" * 42, "cred_" + "A" * 44,
            "cred_" + "A" * 42 + "!", "cred_" + "A" * 42 + "é", "cred_" + "A" * 42 + "\n",
        ):
            with self.subTest(credential=credential):
                with self.assertRaises(remote._IncompleteEnrollment) as caught:
                    remote._parse_enrollment({**base, "credential": credential}, origin)
                self.assertIsNone(caught.exception.node_id)
                self.assertNotIn("node_ok", remote._incomplete_message(caught.exception.node_id))

    def test_malformed_invitation_header_failure_is_generic_and_redacted(self):
        server = self._fake_server("valid_delay")
        config, config_path, target = self._remote_config("header-failure", origin=server.origin)
        for invitation in ("inv_bad\nsecret-marker", "inv_é-secret-marker"):
            with self.subTest(invitation=invitation):
                with self.assertRaises(BridgeError) as caught:
                    remote.connect(config, config_path, invitation)
                self.assertEqual(caught.exception.code, "ENROLLMENT_INCOMPLETE")
                self.assertNotIn("secret-marker", str(caught.exception))
                self.assertNotIn("inv_é", str(caught.exception))
                self.assertIn("babojubus hub nodes", str(caught.exception))
                self.assertFalse(target.exists())

    def test_credential_lock_serializes_per_path_and_no_clobber_revalidates(self):
        config, config_path, target = self._remote_config("locked-unit")
        order = []
        entered = threading.Event()
        attempted = threading.Event()
        release = threading.Event()

        def holder():
            with remote._credential_lock(target):
                order.append("holder-start")
                entered.set()
                release.wait(5)
                order.append("holder-end")

        def waiter():
            entered.wait(5)
            attempted.set()
            with remote._credential_lock(target):
                order.append("waiter")

        first = threading.Thread(target=holder)
        second = threading.Thread(target=waiter)
        first.start()
        self.assertTrue(entered.wait(5))
        second.start()
        self.assertTrue(attempted.wait(5))
        time.sleep(0.1)
        self.assertEqual(order, ["holder-start"])
        release.set()
        first.join(10)
        second.join(10)
        self.assertEqual(order, ["holder-start", "holder-end", "waiter"])
        self.assertFalse(first.is_alive() or second.is_alive())

        remote._persist_credential(
            config, config_path, origin=config.remote.origin, hub_id="hub_one",
            node_id="node_one", credential=_credential("1"), replacing=False,
        )
        first_bytes = target.read_bytes()
        with self.assertRaises(remote._LocalCredentialError):
            remote._persist_credential(
                config, config_path, origin=config.remote.origin, hub_id="hub_one",
                node_id="node_one", credential=_credential("2"), replacing=False,
            )
        self.assertEqual(target.read_bytes(), first_bytes)
        remote._persist_credential(
            config, config_path, origin=config.remote.origin, hub_id="hub_one",
            node_id="node_two", credential=_credential("3"), replacing=True,
        )
        self.assertEqual(remote._read_credential(config, config_path).node_id, "node_two")

        _write_private(target, "unrelated-marker")
        with self.assertRaises(remote._LocalCredentialError):
            remote._persist_credential(
                config, config_path, origin=config.remote.origin, hub_id="hub_one",
                node_id="node_three", credential=_credential("4"), replacing=True,
            )
        self.assertEqual(target.read_text(encoding="utf-8"), "unrelated-marker")
        with self.assertRaises(BridgeError) as caught:
            remote.disconnect(config, config_path)
        self.assertEqual(caught.exception.code, "REMOTE_DISCONNECT_REFUSED")
        self.assertEqual(target.read_text(encoding="utf-8"), "unrelated-marker")

    def test_connect_and_disconnect_serialize_across_network(self):
        server = self._fake_server("valid_slow")
        config, config_path, target = self._remote_config("locked-network", origin=server.origin)
        connected = {}
        disconnected = {}

        def run_connect():
            connected["value"] = remote.connect(config, config_path, "inv_locked_one")

        def run_disconnect():
            disconnected["value"] = remote.disconnect(config, config_path)

        first = threading.Thread(target=run_connect)
        first.start()
        self.assertTrue(server.enter_event.wait(5))
        second = threading.Thread(target=run_disconnect)
        second.start()
        time.sleep(0.15)
        self.assertNotIn("value", disconnected)
        server.release_event.set()
        first.join(10)
        second.join(10)
        self.assertFalse(first.is_alive() or second.is_alive())
        self.assertTrue(connected["value"]["connected"])
        self.assertTrue(disconnected["value"]["credential_removed"])
        self.assertFalse(target.exists())

    def test_concurrent_connects_sharing_credential_path_are_serialized(self):
        server = self._fake_server("valid_delay")
        config, config_path, target = self._remote_config("locked-connect", origin=server.origin)
        results = []
        errors = []

        def run(index):
            try:
                results.append(remote.connect(config, config_path, f"inv_concurrent_{index}"))
            except Exception as error:  # pragma: no cover - assertion helper
                errors.append(error)

        threads = [threading.Thread(target=run, args=(index,)) for index in range(2)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(10)
        self.assertEqual(errors, [])
        self.assertEqual(len(results), 2)
        self.assertEqual(server.max_active, 1)
        self.assertTrue(all(result["connected"] for result in results))
        self.assertIsNotNone(remote._read_credential(config, config_path))


class HubLockAndProtectionTests(unittest.TestCase):
    def setUp(self):
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        os.chmod(self.root, 0o700)
        generate_hub_key(self.root / "hub.key")
        self.listener = socket.socket()
        self.listener.bind(("127.0.0.1", 0))
        self.listener.listen(16)
        self.addCleanup(self.listener.close)
        self.port = self.listener.getsockname()[1]
        self.origin = f"https://127.0.0.1:{self.port}"
        self.config_path = self.root / "hub.json"
        _write_config(self.config_path, {
            "mode": "hub", "database": "hub.sqlite3", "workers": {"dot": {}},
            "hub": {
                "origin": self.origin, "key_file": "hub.key",
                "listen": {
                    "mode": "ingress", "trusted_upstream": True,
                    "host": "127.0.0.1", "port": self.port,
                },
            },
        })
        self.config = Config.load(self.config_path)

    def _hub_config(self, name: str, *, listen: dict, origin: str | None = None) -> Config:
        path = self.root / f"{name}.json"
        _write_config(path, {
            "mode": "hub", "database": f"{name}.sqlite3", "workers": {"dot": {}},
            "hub": {
                "origin": origin or self.origin, "key_file": "hub.key", "listen": listen,
            },
        })
        return Config.load(path)

    def _write_marker(
        self, config: Config, instance_id: str, *, origin: str | None = None, ready: bool = True,
    ) -> None:
        _write_private(hub_instance.hub_state_path(config), json.dumps({
            "instance_id": instance_id, "origin": origin or config.hub.origin, "ready": ready,
        }))

    def test_status_uses_lock_marker_reachability_and_scoped_cleanup(self):
        state_path = hub_instance.hub_state_path(self.config)
        lock_path = hub_instance.hub_lock_path(self.config)
        with patch.object(hub_instance.os, "kill", side_effect=AssertionError("PID probe must not run")):
            with hub_instance.own(self.config) as lease:
                self.assertTrue(lock_path.exists())
                self.assertEqual(lock_path.stat().st_mode & 0o777, 0o600)
                self.assertEqual(state_path.stat().st_mode & 0o777, 0o600)
                status = hub_instance.status(self.config)
                self.assertEqual(
                    {key: status[key] for key in ("configured", "reachable", "ready")},
                    {"configured": True, "reachable": True, "ready": False},
                )
                self.assertNotIn("pid", status)
                lease.mark_listening()
                status = hub_instance.status(self.config)
                self.assertTrue(status["reachable"])
                self.assertTrue(status["ready"])
                marker_before = state_path.read_bytes()
                with self.assertRaises(BridgeError) as caught:
                    with hub_instance.own(self.config):
                        pass
                self.assertEqual(caught.exception.code, "HUB_ALREADY_RUNNING")
                self.assertEqual(state_path.read_bytes(), marker_before)

                other_instance = "b" * 32
                self._write_marker(self.config, other_instance, ready=True)
                other_marker = state_path.read_bytes()
                with patch.object(
                    hub_instance, "_probe_hub_listener", side_effect=AssertionError("probe ran"),
                ):
                    stale_active = hub_instance.status(self.config)
                self.assertFalse(stale_active["reachable"])
                self.assertFalse(stale_active["ready"])
            # Cleanup deletes only the matching instance marker and keeps the shared lock file.
            self.assertEqual(state_path.read_bytes(), other_marker)
            self.assertTrue(lock_path.exists())
            with patch.object(
                hub_instance, "_probe_hub_listener", side_effect=AssertionError("probe ran"),
            ):
                stale = hub_instance.status(self.config)
            self.assertFalse(stale["reachable"])
            self.assertFalse(stale["ready"])
            state_path.unlink()

            with hub_instance.own(self.config) as lease:
                lease.mark_listening()
                lock_instance = lock_path.read_text(encoding="ascii")
                self._write_marker(
                    self.config, lock_instance, origin="https://other.example.test", ready=True,
                )
                with patch.object(
                    hub_instance, "_probe_hub_listener", side_effect=AssertionError("probe ran"),
                ):
                    wrong_origin = hub_instance.status(self.config)
                self.assertFalse(wrong_origin["reachable"])
                self.assertFalse(wrong_origin["ready"])
            self.assertFalse(state_path.exists())
            self.assertTrue(lock_path.exists())

            with hub_instance.own(self.config) as lease:
                lease.mark_listening()
                self.assertTrue(state_path.exists())
            self.assertFalse(state_path.exists())
            self.assertTrue(lock_path.exists())

    def test_status_skips_lock_probe_without_marker_and_own_retries_transient_contention(self):
        with patch.object(hub_instance, "_lock_state", side_effect=AssertionError("lock probe ran")):
            status = hub_instance.status(self.config)
        self.assertEqual(
            {key: status[key] for key in ("configured", "reachable", "ready")},
            {"configured": True, "reachable": False, "ready": False},
        )
        real_flock = hub_instance.fcntl.flock
        attempts = {"count": 0}

        def flaky_flock(descriptor, operation):
            if (
                (operation & hub_instance.fcntl.LOCK_EX)
                and (operation & hub_instance.fcntl.LOCK_NB)
                and attempts["count"] == 0
            ):
                attempts["count"] += 1
                raise BlockingIOError(errno.EAGAIN, "busy")
            return real_flock(descriptor, operation)

        with patch.object(hub_instance.fcntl, "flock", side_effect=flaky_flock):
            with hub_instance.own(self.config) as lease:
                lease.mark_listening()
                self.assertTrue(hub_instance.status(self.config)["ready"])
        self.assertEqual(attempts["count"], 1)
        self.assertFalse(hub_instance.hub_state_path(self.config).exists())
        self.assertTrue(hub_instance.hub_lock_path(self.config).exists())

    def test_start_reports_busy_for_stalled_shared_reader(self):
        with hub_instance.own(self.config):
            pass
        lock_path = hub_instance.hub_lock_path(self.config)
        descriptor = os.open(lock_path, os.O_RDWR)
        try:
            hub_instance.fcntl.flock(descriptor, hub_instance.fcntl.LOCK_SH | hub_instance.fcntl.LOCK_NB)
            with patch.object(hub_instance, "_HUB_LOCK_RETRY_SECONDS", 0):
                with self.assertRaises(BridgeError) as caught:
                    with hub_instance.own(self.config):
                        pass
            self.assertEqual(caught.exception.code, "HUB_LOCK_BUSY")
        finally:
            try:
                hub_instance.fcntl.flock(descriptor, hub_instance.fcntl.LOCK_UN)
            except OSError:
                pass
            os.close(descriptor)
        self.assertTrue(lock_path.exists())

    def test_status_probes_tcp_and_unix_listeners_and_rejects_unreachable_listener(self):
        unreachable_port = _free_port()
        unreachable_origin = f"https://127.0.0.1:{unreachable_port}"
        unreachable = self._hub_config(
            "unreachable", origin=unreachable_origin,
            listen={
                "mode": "ingress", "trusted_upstream": True,
                "host": "127.0.0.1", "port": unreachable_port,
            },
        )
        with hub_instance.own(unreachable) as lease:
            lease.mark_listening()
            status = hub_instance.status(unreachable)
        self.assertEqual(
            (status["reachable"], status["ready"]), (False, False),
        )
        self.assertFalse(hub_instance.hub_state_path(unreachable).exists())

        unix_listener = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        unix_socket = self.root / "hub.sock"
        unix_listener.bind(str(unix_socket))
        unix_listener.listen(8)
        self.addCleanup(unix_listener.close)
        unix_config = self._hub_config(
            "unix",
            listen={
                "mode": "ingress", "trusted_upstream": True,
                "host": "127.0.0.1", "port": self.port, "unix_socket": "hub.sock",
            },
        )
        with hub_instance.own(unix_config) as lease:
            status = hub_instance.status(unix_config)
            self.assertEqual((status["reachable"], status["ready"]), (True, False))
            lease.mark_listening()
            status = hub_instance.status(unix_config)
            self.assertEqual((status["reachable"], status["ready"]), (True, True))
            unix_listener.close()
            status = hub_instance.status(unix_config)
            self.assertEqual((status["reachable"], status["ready"]), (False, False))
        self.assertFalse(unix_socket.exists())
        self.assertFalse(hub_instance.hub_state_path(unix_config).exists())
        self.assertTrue(hub_instance.hub_lock_path(unix_config).exists())

    def test_competing_starts_only_one_owner_runs(self):
        entered = threading.Event()
        release = threading.Event()
        outcomes: list[BaseException] = []

        class BlockingServer:
            def __init__(self, _config, *, on_listening):
                self.on_listening = on_listening

            def run(self):
                self.on_listening()
                entered.set()
                release.wait(5)

        def first_start():
            try:
                runtime.start_hub(self.config)
            except BaseException as error:  # pragma: no cover - assertion helper
                outcomes.append(error)

        with patch.object(runtime, "hub_parts", return_value=object()), \
                patch.object(runtime, "build_hub_app", return_value=object()), \
                patch.object(runtime, "_HubUvicornServer", BlockingServer), \
                patch.object(runtime.uvicorn, "Config", side_effect=lambda app, **kwargs: (app, kwargs)):
            thread = threading.Thread(target=first_start)
            thread.start()
            try:
                self.assertTrue(entered.wait(5))
                self.assertTrue(hub_instance.status(self.config)["ready"])
                with self.assertRaises(BridgeError) as caught:
                    runtime.start_hub(self.config)
                self.assertEqual(caught.exception.code, "HUB_ALREADY_RUNNING")
                self.assertTrue(hub_instance.owner_present(self.config))
                self.assertTrue(hub_instance.status(self.config)["ready"])
            finally:
                release.set()
                thread.join(10)
        self.assertFalse(thread.is_alive())
        self.assertEqual(outcomes, [])
        self.assertFalse(hub_instance.hub_state_path(self.config).exists())
        self.assertTrue(hub_instance.hub_lock_path(self.config).exists())
        self.assertFalse(hub_instance.owner_present(self.config))

    def test_start_hub_publishes_not_ready_then_ready_and_cleans_on_failure(self):
        order: list[str] = []
        observed: dict[str, dict] = {}

        def fake_parts(config, *, clock):
            order.append("parts")
            self.assertTrue(hub_instance.hub_state_path(self.config).exists())
            observed["parts"] = hub_instance.status(self.config)
            return object()

        def fake_build(config, *, parts=None, clock):
            order.append("app")
            return object()

        status_config = self.config

        class FailingServer:
            def __init__(self, _config, *, on_listening):
                self.on_listening = on_listening

            def run(self):
                order.append("run")
                observed["before_ready"] = hub_instance.status(status_config)
                self.on_listening()
                observed["after_ready"] = hub_instance.status(status_config)
                raise RuntimeError("simulated startup failure")

        old_mask = os.umask(0o077)
        os.umask(old_mask)
        try:
            with patch.object(runtime, "hub_parts", side_effect=fake_parts), \
                    patch.object(runtime, "build_hub_app", side_effect=fake_build), \
                    patch.object(runtime, "_HubUvicornServer", FailingServer), \
                    patch.object(runtime.uvicorn, "Config", side_effect=lambda app, **kwargs: (app, kwargs)):
                with self.assertRaises(RuntimeError):
                    runtime.start_hub(self.config)
            current_mask = os.umask(old_mask)
            self.assertEqual(current_mask, old_mask)
        finally:
            os.umask(old_mask)
        self.assertEqual(order, ["parts", "app", "run"])
        self.assertEqual(
            (observed["parts"]["reachable"], observed["parts"]["ready"]), (True, False),
        )
        self.assertEqual(
            (observed["before_ready"]["reachable"], observed["before_ready"]["ready"]), (True, False),
        )
        self.assertEqual(
            (observed["after_ready"]["reachable"], observed["after_ready"]["ready"]), (True, True),
        )
        self.assertFalse(hub_instance.hub_state_path(self.config).exists())
        self.assertTrue(hub_instance.hub_lock_path(self.config).exists())
        self.assertFalse(hub_instance.owner_present(self.config))
        with hub_instance.own(self.config):
            pass

    def test_start_hub_failure_cleans_only_socket_type_unix_paths(self):
        for kind in ("regular", "socket"):
            with self.subTest(kind=kind):
                name = f"unix-{kind}"
                config = self._hub_config(
                    name,
                    listen={
                        "mode": "ingress", "trusted_upstream": True,
                        "host": "127.0.0.1", "port": self.port,
                        "unix_socket": f"{name}.sock",
                    },
                )
                socket_path = Path(config.hub.listen.unix_socket)

                class CreatingServer:
                    def __init__(self, _config, *, on_listening):
                        pass

                    def run(self):
                        if kind == "regular":
                            socket_path.write_bytes(b"unrelated")
                        else:
                            created = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
                            try:
                                created.bind(str(socket_path))
                            finally:
                                created.close()
                        raise RuntimeError("simulated startup failure")

                with patch.object(runtime, "hub_parts", return_value=object()), \
                        patch.object(runtime, "build_hub_app", return_value=object()), \
                        patch.object(runtime, "_HubUvicornServer", CreatingServer), \
                        patch.object(
                            runtime.uvicorn, "Config", side_effect=lambda app, **kwargs: (app, kwargs),
                        ):
                    with self.assertRaises(RuntimeError):
                        runtime.start_hub(config)
                self.assertFalse(hub_instance.hub_state_path(config).exists())
                self.assertFalse(hub_instance.owner_present(config))
                if kind == "regular":
                    self.assertEqual(socket_path.read_bytes(), b"unrelated")
                    socket_path.unlink()
                else:
                    self.assertFalse(socket_path.exists())

    def test_require_hub_operator_fails_closed_when_key_protection_cannot_be_verified(self):
        with patch.object(os, "name", "nt"):
            with self.assertRaises(BridgeError) as caught:
                require_hub_operator(self.config)
        self.assertEqual(caught.exception.code, "HUB_KEY_PROTECTION_UNSUPPORTED")


class HubCliIntegrationTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        os.chmod(self.root, 0o700)
        generate_hub_key(self.root / "hub.key")
        self.ca_cert, self.cert_pem, self.key_pem = _certificates(self.root)
        self.port = _free_port()
        self.origin = f"https://127.0.0.1:{self.port}"
        self.hub_config_path = self.root / "hub.json"
        _write_config(self.hub_config_path, {
            "mode": "hub", "database": "hub.sqlite3",
            "workers": {"dot": {"token_env": "HUB_TEST_DOT_TOKEN"}},
            "hub": {
                "origin": self.origin, "key_file": "hub.key",
                "listen": {
                    "mode": "direct-tls", "host": "127.0.0.1", "port": self.port,
                    "tls": {"cert_file": "tls.crt", "key_file": "tls.key"},
                },
            },
        })
        self.env = os.environ.copy()
        self.env["HUB_TEST_DOT_TOKEN"] = WORKER_TOKEN
        self.process = None
        self.hub_output = ""

    def tearDown(self):
        self._stop_hub()

    def _start_hub(self):
        self.process = subprocess.Popen(
            [sys.executable, "-m", "babojubus", "--config", str(self.hub_config_path), "hub", "start"],
            cwd=ROOT, env=self.env, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
        )
        deadline = time.monotonic() + 15
        while time.monotonic() < deadline:
            if self.process.poll() is not None:
                out, err = self.process.communicate()
                self.fail(f"Hub exited early: {out}\n{err}")
            try:
                with socket.create_connection(("127.0.0.1", self.port), timeout=0.2):
                    break
            except OSError:
                time.sleep(0.05)
        else:
            self.fail("Hub did not start listening")
        deadline = time.monotonic() + 5
        while time.monotonic() < deadline:
            result = _run_cli(self.hub_config_path, "hub", "status")
            self.assertEqual(result.returncode, 0, result.stderr)
            if json.loads(result.stdout)["ready"]:
                return
            time.sleep(0.05)
        self.fail("Hub did not publish ready status")

    def _stop_hub(self):
        if self.process is None:
            return
        process = self.process
        self.process = None
        if process.poll() is None:
            process.terminate()
            try:
                out, err = process.communicate(timeout=8)
            except subprocess.TimeoutExpired:
                process.kill()
                out, err = process.communicate()
        else:
            out, err = process.communicate()
        self.hub_output += out + err

    def _remote_config(self, name: str):
        directory = self.root / name
        directory.mkdir(mode=0o700)
        config = directory / "config.json"
        _write_config(config, {"mode": "remote", "remote": {
            "origin": self.origin, "ca_file": "../ca.crt", "credential_file": "credential.json",
        }})
        return config, directory / "credential.json"

    def _invite(self, output: Path, ttl=120):
        result = _run_cli(self.hub_config_path, "hub", "invite", "--ttl", str(ttl), "--output", str(output))
        self.assertEqual(result.returncode, 0, result.stderr)
        metadata = json.loads(result.stdout)
        self.assertNotIn("invitation", metadata)
        self.assertNotIn("inv_", result.stdout)
        self.assertEqual((output.stat().st_mode & 0o777), 0o600)
        raw = output.read_text(encoding="utf-8")
        self.assertTrue(raw.endswith("\n"))
        self.assertEqual(len(raw.splitlines()), 1)
        invitation = raw.strip()
        self.assertTrue(invitation.startswith("inv_"))
        return invitation

    def _connect(self, config: Path, invitation: str):
        return _run_cli(config, "remote", "connect", stdin=invitation + "\n")

    async def test_two_nodes_https_restart_rotation_revocation_worker_and_markers(self):
        self._start_hub()
        status = _run_cli(self.hub_config_path, "hub", "status")
        self.assertEqual(status.returncode, 0, status.stderr)
        self.assertEqual(json.loads(status.stdout)["configured"], True)

        # Invitation commands require an explicit protected output file and never print the secret.
        missing_output = _run_cli(self.hub_config_path, "hub", "invite")
        self.assertEqual(missing_output.returncode, 2)
        self.assertNotIn("inv_", missing_output.stdout + missing_output.stderr)

        invite_a_path = self.root / "invite-a.txt"
        invite_b_path = self.root / "invite-b.txt"
        invite_a = self._invite(invite_a_path)
        invite_b = self._invite(invite_b_path)
        config_a, credential_a_path = self._remote_config("node-a")
        config_b, credential_b_path = self._remote_config("node-b")

        connect_a = self._connect(config_a, invite_a)
        self.assertEqual(connect_a.returncode, 0, connect_a.stderr)
        self.assertIn(self.origin, connect_a.stderr)
        self.assertIn("Trust boundary", connect_a.stderr)
        self.assertNotIn(invite_a, connect_a.stdout + connect_a.stderr)
        connected_a = json.loads(connect_a.stdout)
        connect_b = self._connect(config_b, invite_b)
        self.assertEqual(connect_b.returncode, 0, connect_b.stderr)
        connected_b = json.loads(connect_b.stdout)
        self.assertEqual(connected_a["hub_id"], connected_b["hub_id"])
        self.assertNotEqual(connected_a["node_id"], connected_b["node_id"])
        credential_a = json.loads(credential_a_path.read_text())["credential"]
        credential_b = json.loads(credential_b_path.read_text())["credential"]
        self.assertNotIn(credential_a, connect_a.stdout + connect_a.stderr)
        self.assertNotIn(credential_b, connect_b.stdout + connect_b.stderr)

        for config in (config_a, config_b):
            report = _run_cli(config, "remote", "status")
            self.assertEqual(report.returncode, 0, report.stderr)
            self.assertTrue(json.loads(report.stdout)["server_confirmed"])
        nodes_result = _run_cli(self.hub_config_path, "hub", "nodes")
        listed = json.loads(nodes_result.stdout)
        self.assertEqual({item["node_id"] for item in listed}, {
            connected_a["node_id"], connected_b["node_id"],
        })
        self.assertNotIn(credential_a, nodes_result.stdout)
        self.assertNotIn(credential_b, nodes_result.stdout)

        # Restart preserves both independently authenticated identities.
        self._stop_hub()
        self._start_hub()
        for config, expected in ((config_a, connected_a), (config_b, connected_b)):
            report = _run_cli(config, "remote", "status")
            self.assertEqual(report.returncode, 0, report.stderr)
            confirmed = json.loads(report.stdout)
            self.assertTrue(confirmed["server_confirmed"])
            self.assertEqual(confirmed["node_id"], expected["node_id"])
            self.assertEqual(confirmed["hub_id"], expected["hub_id"])

        # Reused invitation is rejected and leaves no credential.
        config_reuse, credential_reuse = self._remote_config("node-reuse")
        rejected = self._connect(config_reuse, invite_a)
        self.assertEqual(rejected.returncode, 2)
        self.assertFalse(credential_reuse.exists())

        # Completed rotation invalidates old bearer and preserves node ID; stale invite rejected.
        rotation_path = self.root / "rotate-a.txt"
        rotate = _run_cli(
            self.hub_config_path, "hub", "rotate", connected_a["node_id"], "--output", str(rotation_path),
        )
        self.assertEqual(rotate.returncode, 0, rotate.stderr)
        rotate_metadata = json.loads(rotate.stdout)
        self.assertEqual((rotate_metadata["status"], rotate_metadata["completed"]), ("rotation_pending", False))
        self.assertNotIn("inv_", rotate.stdout)
        rotation_invite = rotation_path.read_text(encoding="utf-8").strip()
        valid_path = self.root / "valid-other.txt"
        valid_other_invite = self._invite(valid_path)
        # Use a real pending rotation invite for the later revocation check.
        stale_rotation_path = self.root / "rotate-recovery.txt"
        stale_rotation = _run_cli(
            self.hub_config_path, "hub", "rotate", connected_a["node_id"], "--output", str(stale_rotation_path),
        )
        self.assertEqual(stale_rotation.returncode, 0, stale_rotation.stderr)
        stale_rotation_invite = stale_rotation_path.read_text(encoding="utf-8").strip()

        reconnect_a = self._connect(config_a, rotation_invite)
        self.assertEqual(reconnect_a.returncode, 0, reconnect_a.stderr)
        self.assertEqual(json.loads(reconnect_a.stdout)["node_id"], connected_a["node_id"])
        rotated_credential = json.loads(credential_a_path.read_text())["credential"]
        self.assertNotEqual(rotated_credential, credential_a)
        ssl_context = ssl.create_default_context(cafile=str(self.root / "ca.crt"))
        with httpx.Client(verify=ssl_context, trust_env=False, follow_redirects=False) as client:
            for old_token in (credential_a, WORKER_TOKEN, invite_a):
                old = client.get(
                    self.origin + "/hub/v1/nodes/whoami",
                    headers={"Authorization": f"Bearer {old_token}"},
                )
                self.assertEqual(old.status_code, 401)
            new = client.get(
                self.origin + "/hub/v1/nodes/whoami", headers={"Authorization": f"Bearer {rotated_credential}"},
            )
            self.assertEqual(new.status_code, 200)
            self.assertEqual(new.json()["node_id"], connected_a["node_id"])
            forwarded = client.get(
                self.origin + "/hub/v1/nodes/whoami",
                headers={"Authorization": f"Bearer {rotated_credential}", "X-Forwarded-Host": "evil.example"},
            )
            self.assertEqual(forwarded.json()["origin"], self.origin)
            wrong_host = client.get(
                self.origin + "/hub/v1/nodes/whoami",
                headers={"Authorization": f"Bearer {rotated_credential}", "Host": "evil.example"},
            )
            self.assertEqual(wrong_host.status_code, 421)
            worker_on_node = client.post(
                self.origin + "/hub/v1/nodes/enroll",
                headers={"Authorization": f"Bearer {rotated_credential}"}, content=b"",
            )
            self.assertEqual(worker_on_node.status_code, 401)
            node_on_worker = client.post(
                self.origin + "/mcp",
                headers={
                    "Authorization": f"Bearer {rotated_credential}",
                    "Content-Type": "application/json", "Accept": "application/json, text/event-stream",
                },
                json={"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {}},
            )
            self.assertEqual(node_on_worker.status_code, 401)
            self.assertEqual(client.get(self.origin + "/hub/v1/nodes").status_code, 404)

        # Accepted work under A is seeded before revocation and must survive it.
        worker_store = open_hub(str(self.root / "hub.sqlite3"), key_source=self.root / "hub.key")
        HubQueue(worker_store, 1800, connected_a["node_id"]).enqueue("accepted-a", "dot", [_task()], "none")

        revoke_stale = _run_cli(self.hub_config_path, "hub", "rotate", connected_a["node_id"],
                                "--output", str(stale_rotation_path.with_name("revoke-pending.json")))
        self.assertEqual(revoke_stale.returncode, 0, revoke_stale.stderr)
        revoke_pending = stale_rotation_path.with_name("revoke-pending.json").read_text(
            encoding="utf-8",
        ).strip()
        revoked = _run_cli(self.hub_config_path, "hub", "revoke", connected_a["node_id"])
        self.assertEqual(revoked.returncode, 0, revoked.stderr)
        self.assertEqual(json.loads(revoked.stdout)["state"], "revoked")
        config_pending, pending_cred = self._remote_config("node-pending")
        self.assertEqual(self._connect(config_pending, revoke_pending).returncode, 2)
        self.assertFalse(pending_cred.exists())
        revoked_status = _run_cli(config_a, "remote", "status")
        self.assertEqual(revoked_status.returncode, 1)
        revoked_report = json.loads(revoked_status.stdout)
        self.assertFalse(revoked_report["server_confirmed"])
        self.assertEqual(revoked_report["error"], "REMOTE_AUTH_REJECTED")
        self.assertEqual(_run_cli(config_b, "remote", "status").returncode, 0)

        # Revocation persists across restart while B and accepted A work remain usable.
        self._stop_hub()
        self._start_hub()
        self.assertEqual(_run_cli(config_a, "remote", "status").returncode, 1)
        self.assertEqual(_run_cli(config_b, "remote", "status").returncode, 0)

        @asynccontextmanager
        async def worker_transport():
            async with httpx2.AsyncClient(
                base_url=self.origin, verify=ssl_context, trust_env=False, follow_redirects=False,
                headers={"Authorization": f"Bearer {WORKER_TOKEN}"}, timeout=10,
            ) as http:
                async with streamable_http_client(self.origin + "/mcp", http_client=http) as streams:
                    yield streams

        async with Client(worker_transport(), mode="legacy") as worker:
            claimed = await worker.call_tool("bridge_claim_tasks", {"limit": 1})
            self.assertFalse(claimed.is_error)
            claim, = claimed.structured_content["tasks"]
            read = await worker.call_tool("bridge_get_task", {
                "task_id": claim["task_id"], "claim_token": claim["claim_token"],
            })
            self.assertFalse(read.is_error)
            self.assertIn(TASK_MARKER, read.structured_content["instruction"])
            submitted = await worker.call_tool("bridge_submit_result", {
                "task_id": claim["task_id"], "claim_token": claim["claim_token"],
                "revision": claim["revision"], "result": _result().model_dump(mode="json"),
            })
            self.assertFalse(submitted.is_error)
            self.assertEqual(submitted.structured_content["state"], "completed")
        persisted = HubQueue(
            open_hub(str(self.root / "hub.sqlite3"), key_source=self.root / "hub.key"),
            1800, connected_a["node_id"],
        ).status("accepted-a")
        self.assertEqual(persisted["tasks"][0]["state"], "completed")
        self.assertIn(RESULT_MARKER, persisted["tasks"][0]["result"]["body"])

        # Wrong CA fails before consuming the invitation.
        config_wrong_ca, wrong_cred = self._remote_config("node-wrong-ca")
        _write_config(config_wrong_ca, {"mode": "remote", "remote": {
            "origin": self.origin, "ca_file": "../other-ca.crt", "credential_file": "credential.json",
        }})
        wrong_tls = self._connect(config_wrong_ca, valid_other_invite)
        self.assertEqual(wrong_tls.returncode, 2)
        self.assertFalse(wrong_cred.exists())
        config_tls_ok, _ = self._remote_config("node-tls-ok")
        self.assertEqual(self._connect(config_tls_ok, valid_other_invite).returncode, 0)

        # Expired invitation at wall-clock boundary is rejected.
        expired_invite_path = self.root / "expired-invite.txt"
        expired_invite = self._invite(expired_invite_path, ttl=1)
        time.sleep(1.1)
        config_expired, expired_cred = self._remote_config("node-expired")
        expired = self._connect(config_expired, expired_invite)
        self.assertEqual(expired.returncode, 2)
        self.assertFalse(expired_cred.exists())

        # Unrelated files, the config itself and another node's credential are never overwritten.
        before_config = config_b.read_bytes()
        unsafe_config = self.root / "unsafe-conflict.json"
        _write_config(unsafe_config, {"mode": "remote", "remote": {
            "origin": self.origin, "ca_file": "ca.crt", "credential_file": "unsafe-conflict.json",
        }})
        collision_invite = self._invite(self.root / "collision.txt")
        self.assertEqual(self._connect(unsafe_config, collision_invite).returncode, 2)
        self.assertEqual(json.loads(unsafe_config.read_text())["mode"], "remote")
        unrelated = self.root / "unrelated.txt"
        _write_private(unrelated, "unrelated-marker")
        unrelated_config, _ = self._remote_config("node-unrelated")
        _write_config(unrelated_config, {"mode": "remote", "remote": {
            "origin": self.origin, "ca_file": "../ca.crt", "credential_file": "../unrelated.txt",
        }})
        self.assertEqual(self._connect(unrelated_config, collision_invite).returncode, 2)
        self.assertEqual(unrelated.read_text(), "unrelated-marker")
        other_config_path, _ = self._remote_config("node-other-cred")
        _write_config(other_config_path, {"mode": "remote", "remote": {
            "origin": self.origin, "ca_file": "../ca.crt", "credential_file": "../node-b/credential.json",
        }})
        before_b_credential = credential_b_path.read_bytes()
        self.assertEqual(self._connect(other_config_path, collision_invite).returncode, 2)
        self.assertEqual(credential_b_path.read_bytes(), before_b_credential)
        self.assertEqual(_run_cli(other_config_path, "remote", "disconnect").returncode, 2)
        self.assertEqual(credential_b_path.read_bytes(), before_b_credential)
        self.assertEqual(_run_cli(config_b, "remote", "status").returncode, 0)
        # Failed preflight did not consume the invitation.
        config_after_conflicts, _ = self._remote_config("node-after-conflicts")
        self.assertEqual(self._connect(config_after_conflicts, collision_invite).returncode, 0)
        self.assertEqual(config_b.read_bytes(), before_config)

        # Disconnect removes only local credential; remote mode remains and B still works on Hub.
        disconnected = _run_cli(config_b, "remote", "disconnect")
        self.assertEqual(disconnected.returncode, 0, disconnected.stderr)
        self.assertTrue(json.loads(disconnected.stdout)["credential_removed"])
        self.assertFalse(credential_b_path.exists())
        self.assertEqual(_run_cli(config_b, "remote", "status").returncode, 1)
        self.assertEqual(json.loads(config_b.read_text())["mode"], "remote")
        self.assertEqual(_run_cli(config_after_conflicts, "remote", "status").returncode, 0)

        # Disconnected remote CLI/stdio work fails explicitly without standalone storage.
        marker_config_dir = config_b.parent
        dispatch = _run_cli(config_b, "dispatch", "batch-remote", "--worker", "dot", stdin=_task().model_dump_json())
        self.assertEqual(dispatch.returncode, 2)
        self.assertIn("Remote Hub Dispatcher work operations are unavailable", dispatch.stderr)
        self.assertFalse((marker_config_dir / "state.sqlite3").exists())
        status_remote = _run_cli(config_b, "status", "batch-remote")
        self.assertEqual(status_remote.returncode, 2)
        stdio = _run_cli(config_b, "dispatcher", timeout=10)
        self.assertEqual(stdio.returncode, 2)
        self.assertIn("Remote Hub Dispatcher work operations are unavailable", stdio.stderr)
        self.assertFalse((marker_config_dir / "state.sqlite3").exists())

        # Invalid TLS/redirect/mismatch flows leave no credential and do not disclose secrets.
        fake_invite = "inv_fake_input_marker_do_not_leak"
        for mode, code in (("redirect", "REMOTE_REDIRECTED"), ("mismatch", "ENROLLMENT_INCOMPLETE")):
            server = ThreadingHTTPServer(("127.0.0.1", 0), _FakeHubHandler)
            server.mode = mode
            server.origin = f"https://127.0.0.1:{server.server_address[1]}"
            context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
            context.minimum_version = ssl.TLSVersion.TLSv1_2
            context.load_cert_chain(str(self.root / "tls.crt"), str(self.root / "tls.key"))
            server.socket = context.wrap_socket(server.socket, server_side=True)
            thread = threading.Thread(target=server.serve_forever, daemon=True)
            thread.start()
            try:
                fake_dir = self.root / f"fake-{mode}"
                fake_dir.mkdir(mode=0o700)
                fake_config = fake_dir / "config.json"
                _write_config(fake_config, {"mode": "remote", "remote": {
                    "origin": server.origin, "ca_file": "../ca.crt", "credential_file": "credential.json",
                }})
                result = self._connect(fake_config, fake_invite)
                self.assertEqual(result.returncode, 2)
                self.assertFalse((fake_dir / "credential.json").exists())
                self.assertNotIn(fake_invite, result.stdout + result.stderr)
                self.assertNotIn(FAKE_ENROLL_CREDENTIAL, result.stdout + result.stderr)
                if code == "ENROLLMENT_INCOMPLETE":
                    self.assertIn("Enrollment is incomplete", result.stderr)
                    self.assertIn("babojubus hub nodes", result.stderr)
                    self.assertNotIn("node_fake", result.stderr)
                    self.assertNotIn("node_wrong", result.stderr)
            finally:
                server.shutdown()
                server.server_close()
                thread.join(timeout=5)

        # Protected output file refuses to overwrite an unrelated file.
        protected_collision = self.root / "protected-existing.txt"
        _write_private(protected_collision, "existing")
        refused_output = _run_cli(
            self.hub_config_path, "hub", "invite", "--output", str(protected_collision),
        )
        self.assertEqual(refused_output.returncode, 2)
        self.assertEqual(protected_collision.read_text(), "existing")

        self._stop_hub()
        markers = [
            invite_a, invite_b, credential_a, rotated_credential, credential_b,
            rotation_invite, stale_rotation_invite, collision_invite, expired_invite,
            fake_invite, FAKE_ENROLL_CREDENTIAL, FAKE_VALID_CREDENTIAL,
        ]
        hub_files = list(self.root.glob("hub.sqlite3*"))
        self.assertTrue(hub_files)
        for path in hub_files:
            data = path.read_bytes()
            for marker in markers:
                self.assertNotIn(marker.encode(), data, f"secret leaked into {path.name}")
        for marker in markers:
            self.assertNotIn(marker, self.hub_output)


if __name__ == "__main__":
    unittest.main()
