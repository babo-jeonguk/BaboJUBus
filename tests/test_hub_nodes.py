import asyncio
import concurrent.futures
import datetime
import errno
import functools
import getpass
import hashlib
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
from contextlib import asynccontextmanager, closing, redirect_stderr, redirect_stdout
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import warnings
from contextlib import closing
from pathlib import Path
from unittest.mock import MagicMock, patch

import httpx
import httpx2
from cryptography import x509
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import rsa
from cryptography.x509.oid import NameOID
from mcp import Client, StdioServerParameters
from mcp.client.streamable_http import streamable_http_client
from starlette.applications import Starlette

from babojubus.__main__ import main as cli_main
from babojubus.hub import _hub_nodes, hub_instance
from babojubus import runtime
from babojubus.dispatch import _node_credential, _node_https, _remote_identity, _renewal_state, remote
from babojubus.core import _expiry
from babojubus.dispatch._destination import Remote
from babojubus.hub._hub_nodes import HubNodes, NodeAuthenticationError
from babojubus.core._node_protocol import PROTOCOL_VERSION, RENEW_PATH, WHOAMI_PATH
from babojubus.hub._hub_operator import require_hub_operator
from babojubus.hub.server import hub_node_routes
from babojubus.maintenance import hub_maintenance
from babojubus.storage._hub_storage import HubStorageError, generate_hub_key
from babojubus.storage._storage import HUB_STORAGE_VERSION, _Store, open_hub
from babojubus.configuration.settings import Config
from babojubus.core.errors import BridgeError, BridgeRejection, PublicBridgeError
from babojubus.queue.queue import HubQueue, Queue
from babojubus.core._task_outcome import Result
from babojubus.core.task_snapshot import Task


ROOT = Path(__file__).resolve().parents[1]
WORKER_TOKEN = "worker-token-marker-7f3a9c2e4b6d8f0a1c3e5b7d9f2a4c6e"
TASK_MARKER = "ACCEPTED-A-WORK-MARKER-5e2d"
RESULT_MARKER = "ACCEPTED-A-RESULT-MARKER-9b7c"
FAKE_ENROLL_CREDENTIAL = "cred_" + "E" * 43
FAKE_VALID_CREDENTIAL = "cred_" + "V" * 43
SENTINEL_CREDENTIAL = "cred_" + ("S3CRED" * 8)[:43]
SENTINEL_HEADER = "HEADER-SENTINEL-7c9a"
SENTINEL_PATH = "PATH-SENTINEL-91c2"
SENTINEL_SUBJECT = "CERT-SUBJECT-SENTINEL-7d1e"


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


def _expiry_certificates(
    root: Path, *, leaf_seconds: int, ca_seconds: int = 3650 * 86400,
    leaf_cn: str = "Expiry leaf sentinel", now: datetime.datetime | None = None,
):
    root.mkdir(mode=0o700, parents=True, exist_ok=True)
    now = now or datetime.datetime.now(datetime.UTC)
    ca_key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    ca_name = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, "Long-lived Test CA")])
    ca = (
        x509.CertificateBuilder().subject_name(ca_name).issuer_name(ca_name)
        .public_key(ca_key.public_key()).serial_number(x509.random_serial_number())
        .not_valid_before(now - datetime.timedelta(minutes=1))
        .not_valid_after(now + datetime.timedelta(seconds=ca_seconds))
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
    leaf_key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    leaf_name = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, leaf_cn)])
    leaf_not_after = now + datetime.timedelta(seconds=leaf_seconds)
    leaf_not_before = (
        leaf_not_after - datetime.timedelta(days=1)
        if leaf_seconds <= 0 else now - datetime.timedelta(minutes=1)
    )
    leaf = (
        x509.CertificateBuilder().subject_name(leaf_name).issuer_name(ca_name)
        .public_key(leaf_key.public_key()).serial_number(x509.random_serial_number())
        .not_valid_before(leaf_not_before).not_valid_after(leaf_not_after)
        .add_extension(
            x509.SubjectAlternativeName([
                x509.DNSName("localhost"), x509.IPAddress(ipaddress.ip_address("127.0.0.1")),
            ]),
            critical=False,
        )
        .sign(ca_key, hashes.SHA256())
    )
    other_key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    other_name = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, "Other long-lived CA")])
    other = (
        x509.CertificateBuilder().subject_name(other_name).issuer_name(other_name)
        .public_key(other_key.public_key()).serial_number(x509.random_serial_number())
        .not_valid_before(now - datetime.timedelta(minutes=1))
        .not_valid_after(now + datetime.timedelta(days=3650))
        .add_extension(x509.BasicConstraints(ca=True, path_length=None), critical=True)
        .sign(other_key, hashes.SHA256())
    )
    (root / "ca.crt").write_bytes(ca.public_bytes(serialization.Encoding.PEM))
    os.chmod(root / "ca.crt", 0o600)
    _write_private(root / "other-ca.crt", other.public_bytes(serialization.Encoding.PEM).decode("ascii"))
    _write_private(root / "tls.crt", leaf.public_bytes(serialization.Encoding.PEM).decode("ascii"))
    _write_private(
        root / "tls.key",
        leaf_key.private_bytes(
            serialization.Encoding.PEM, serialization.PrivateFormat.PKCS8,
            serialization.NoEncryption(),
        ).decode("ascii"),
    )
    return int(leaf_not_after.timestamp()), int((now + datetime.timedelta(seconds=ca_seconds)).timestamp())


def _run_cli(config_path: Path, *args: str, stdin: str = "", env=None, timeout=120):
    return subprocess.run(
        [sys.executable, "-m", "babojubus", "--config", str(config_path), *args],
        cwd=ROOT, input=stdin, capture_output=True, text=True, timeout=timeout,
        env=env,
    )


def _invoke_cli(config_path: Path, *args: str) -> tuple[int, str, str]:
    out, err = io.StringIO(), io.StringIO()
    code = 0
    with patch.object(sys, "argv", ["babojubus", "--config", str(config_path), *args]), \
            patch.object(sys, "stdin", io.StringIO("")), \
            redirect_stdout(out), redirect_stderr(err):
        try:
            cli_main()
        except SystemExit as error:
            code = error.code if isinstance(error.code, int) else (1 if error.code else 0)
    return code, out.getvalue(), err.getvalue()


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
        queue = HubQueue(self.store, target, clock=self.clock)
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
            HubQueue(reopened_store, target, clock=self.clock).status("accepted")["tasks"][0]["state"],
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
            reopened.authenticate(enrollment.credential), clock=self.clock,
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
        queue_a = HubQueue(self.store, a.node_id, clock=self.clock)
        queue_b = HubQueue(self.store, b.node_id, clock=self.clock)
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
        bound_a = self.nodes.queue_for(principal_a, clock=self.clock)
        self.assertEqual(bound_a.owner, a.node_id)
        status_a = bound_a.status("shared")
        status_b = queue_b.status("shared")
        self.assertEqual((status_a["batch_id"], status_b["batch_id"]), ("shared", "shared"))
        self.assertNotEqual(status_a["tasks"][0]["task_id"], status_b["tasks"][0]["task_id"])
        self.assertEqual(self.nodes.authenticate(b.credential).generation, 1)
        self.assertEqual(
            self.nodes.queue_for(
                self.nodes.authenticate(b.credential), clock=self.clock,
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
            self.nodes.queue_for(captured_rotation, clock=self.clock).enqueue(
                "after-rotation", "dot", [_task()], "none",
            )
        with closing(sqlite3.connect(self.database)) as db:
            self.assertEqual(db.execute("SELECT COUNT(*) FROM batches").fetchone()[0], 0)

        credential = candidate
        live_principal = self.nodes.authenticate(credential)
        self.assertEqual(live_principal.generation, 3)
        live_queue = self.nodes.queue_for(live_principal, clock=self.clock)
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
            self.nodes.queue_for(captured_expiry, clock=self.clock).enqueue(
                "after-expiry", "dot", [_task()], "none",
            )
        self.assertEqual(
            HubQueue(self.store, a.node_id, clock=self.clock)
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
            self.nodes.queue_for(captured_revoke, clock=self.clock).enqueue(
                "after-revoke", "dot", [_task()], "none",
            )
        with self.assertRaises(NodeAuthenticationError):
            self.nodes.queue_for(captured_revoke, clock=self.clock).status("kept")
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
        HubQueue(self.store, a.node_id, clock=self.clock).enqueue(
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
            HubQueue(restored_store, a.node_id, clock=self.clock)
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
                with self.assertRaises(_node_https.IncompleteEnrollment) as caught:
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
            _renewal_state._credential_lock_path(first_target),
            _renewal_state._credential_lock_path(second_target),
        )
        other_basename = private / "other-credential.json"
        self.assertEqual(
            _renewal_state._credential_lock_path(first_target),
            _renewal_state._credential_lock_path(other_basename),
        )
        entered = threading.Event()
        release = threading.Event()
        order = []

        def holder():
            with _renewal_state._credential_lock(first_target):
                order.append("holder")
                entered.set()
                release.wait(5)

        def waiter():
            entered.wait(5)
            with _renewal_state._credential_lock(second_target):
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
                with self.assertRaises(_node_https.IncompleteEnrollment) as caught:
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
            with _renewal_state._credential_lock(target):
                order.append("holder-start")
                entered.set()
                release.wait(5)
                order.append("holder-end")

        def waiter():
            entered.wait(5)
            attempted.set()
            with _renewal_state._credential_lock(target):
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

        _node_credential.persist_credential(
            config, config_path, origin=config.remote.origin, hub_id="hub_one",
            node_id="node_one", credential=_credential("1"), replacing=False,
        )
        first_bytes = target.read_bytes()
        with self.assertRaises(_renewal_state._LocalCredentialError):
            _node_credential.persist_credential(
                config, config_path, origin=config.remote.origin, hub_id="hub_one",
                node_id="node_one", credential=_credential("2"), replacing=False,
            )
        self.assertEqual(target.read_bytes(), first_bytes)
        _node_credential.persist_credential(
            config, config_path, origin=config.remote.origin, hub_id="hub_one",
            node_id="node_two", credential=_credential("3"), replacing=True,
        )
        self.assertEqual(_node_credential.read_credential(config, config_path).node_id, "node_two")

        _write_private(target, "unrelated-marker")
        with self.assertRaises(_renewal_state._LocalCredentialError):
            _node_credential.persist_credential(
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
        self.assertIsNotNone(_node_credential.read_credential(config, config_path))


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

    def test_symlinked_database_shares_one_instance(self):
        listen = {"mode": "ingress", "trusted_upstream": True, "host": "127.0.0.1", "port": self.port}
        alias = self._hub_config("alias", listen=listen)
        Path(alias.database).symlink_to(self.config.database)
        with hub_instance.own(self.config) as lease:
            lease.mark_listening()
            self.assertTrue(hub_instance.status(alias)["ready"])
            with self.assertRaises(BridgeError) as caught:
                with hub_instance.own(alias):
                    pass
        self.assertEqual(caught.exception.code, "HUB_ALREADY_RUNNING")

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
                code, _, err = _invoke_cli(self.config_path, "--json-errors", "hub", "start")
            self.assertEqual(caught.exception.code, "HUB_LOCK_BUSY")
            self.assertEqual((code, json.loads(err)), (2, {"error": {"code": "HUB_LOCK_BUSY", "retryable": True}}))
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

        with patch.object(runtime, "hub_parts", return_value=MagicMock()), \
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
            return MagicMock()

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

                with patch.object(runtime, "hub_parts", return_value=MagicMock()), \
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
        deadline = time.monotonic() + 60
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
        deadline = time.monotonic() + 60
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

    def _invite(self, output: Path, ttl=3600):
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
        HubQueue(worker_store, connected_a["node_id"]).enqueue("accepted-a", "dot", [_task()], "none")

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
            connected_a["node_id"],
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
        stdio = _run_cli(config_b, "dispatcher")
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


_SCRIPTED_CODE = """
import json, sys
from pathlib import Path
from babojubus.configuration.settings import Config
from babojubus.core.errors import BridgeError
from babojubus.dispatch import _node_credential, _remote_identity
path = Path(sys.argv[1])
try:
    config = Config.load_verified(path)
    destination = _node_credential.bound_destination(config, path)
    result = _remote_identity.ensure_remote_identity(path, destination, maintain=True)
    print(json.dumps({
        "ok": True, "generation": result.generation,
        "lease": result.lease, "renewed": result.renewed,
    }))
except BridgeError as error:
    print(json.dumps({"ok": False, "code": error.code, "message": str(error)}))
    sys.exit(3)
"""


class _LocalTlsHub:
    """Real local HTTPS Hub served in-process with a controllable node clock."""

    def __init__(
        self, root: Path, *, now: int = 1_000_000, leaf_seconds: int | None = None,
        leaf_cn: str = "Expiry leaf sentinel", record_requests: bool = False,
    ):
        self.root = root
        root.mkdir(mode=0o700)
        os.chmod(root, 0o700)
        if leaf_seconds is None:
            _certificates(root)
        else:
            _expiry_certificates(root, leaf_seconds=leaf_seconds, leaf_cn=leaf_cn)
        self.ca_cert = root / "ca.crt"
        generate_hub_key(root / "hub.key")
        self.key_path = root / "hub.key"
        self.database = root / "hub.sqlite3"
        self.now = now
        self.clock = lambda: self.now
        self.port = _free_port()
        self.origin = f"https://127.0.0.1:{self.port}"
        self.config_path = root / "hub.json"
        self.record_requests = record_requests
        self.requests: list[tuple[str | None, str | None]] = []
        _write_config(self.config_path, {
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
        self.config = Config.load(self.config_path)
        self.server = None
        self.thread = None

    def start(self):
        import logging
        import uvicorn
        logging.getLogger("mcp").setLevel(logging.WARNING)
        logging.getLogger("httpx").setLevel(logging.WARNING)
        with patch.dict(os.environ, {"HUB_TEST_DOT_TOKEN": WORKER_TOKEN}):
            base_app = runtime.build_hub_app(Config.load(self.config_path), clock=self.clock)
        if self.record_requests:
            requests = self.requests

            async def app(scope, receive, send):
                if scope.get("type") == "http":
                    requests.append((scope.get("method"), scope.get("path")))
                await base_app(scope, receive, send)
        else:
            app = base_app
        self.server = uvicorn.Server(uvicorn.Config(
            app, host="127.0.0.1", port=self.port,
            ssl_certfile=str(self.root / "tls.crt"), ssl_keyfile=str(self.root / "tls.key"),
            log_level="warning", access_log=False,
        ))
        self.thread = threading.Thread(target=self.server.run, daemon=True)
        self.thread.start()
        deadline = time.monotonic() + 60
        while time.monotonic() < deadline:
            if self.server.started:
                return self
            if not self.thread.is_alive():
                raise RuntimeError("Hub server exited during startup")
            time.sleep(0.02)
        raise RuntimeError("Hub server did not start")

    def stop(self):
        if self.server is None:
            return
        self.server.should_exit = True
        self.thread.join(timeout=10)
        self.server = None
        self.thread = None

    def nodes(self):
        return runtime.open_hub_nodes(Config.load(self.config_path), clock=self.clock)

    def queue(self, node_id: str) -> HubQueue:
        store = open_hub(str(self.database), key_source=self.key_path, clock=self.clock)
        return HubQueue(store, node_id, clock=self.clock)

    def invite(self, ttl: int = 120) -> str:
        return self.nodes().issue_invite(ttl=ttl).invitation

    def invitation_count(self) -> int:
        with closing(sqlite3.connect(self.database)) as db:
            return db.execute("SELECT COUNT(*) FROM hub_node_invites").fetchone()[0]


class _ScriptedLeaseHandler(BaseHTTPRequestHandler):
    def log_message(self, format, *args):
        return

    def _handle(self, method: str):
        length = int(self.headers.get("Content-Length", "0"))
        body = self.rfile.read(length) if length else b""
        self.server.requests.append((method, self.path, dict(self.headers), body))
        status, document, headers = self.server.respond(method, self.path, self.headers, body)
        payload = (
            document if isinstance(document, bytes)
            else (json.dumps(document).encode() if document is not None else b"")
        )
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(payload)))
        for name, value in headers:
            self.send_header(name, value)
        self.end_headers()
        try:
            self.wfile.write(payload)
        except OSError:
            pass

    def do_GET(self):
        self._handle("GET")

    def do_POST(self):
        self._handle("POST")


class DispatcherRenewalTests(unittest.TestCase):
    def setUp(self):
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory())).resolve()
        os.chmod(self.root, 0o700)
        self.hub = _LocalTlsHub(self.root / "hub").start()
        self.addCleanup(self.hub.stop)

    def _node_config(
        self, hub: _LocalTlsHub, root: Path, name: str = "node",
        *, credential_name: str = "credential.json",
    ):
        directory = root / name
        directory.mkdir(mode=0o700, parents=True, exist_ok=True)
        os.chmod(directory, 0o700)
        config_path = directory / "config.json"
        _write_config(config_path, {"mode": "remote", "remote": {
            "origin": hub.origin, "ca_file": str(hub.ca_cert),
            "credential_file": credential_name,
        }})
        return config_path, directory / credential_name

    def _connect_legacy(self, hub: _LocalTlsHub, root: Path, name: str = "node"):
        config_path, credential_path = self._node_config(hub, root, name)
        result = remote.connect(Config.load(config_path), config_path, hub.invite())
        self.assertTrue(result["server_confirmed"])
        destination = _node_credential.bound_destination(Config.load(config_path), config_path)
        return config_path, credential_path, destination, result

    def _connect_managed(self, hub: _LocalTlsHub, root: Path, name: str = "node"):
        config_path, credential_path, destination, result = self._connect_legacy(hub, root, name)
        upgraded = _remote_identity.ensure_remote_identity(config_path, destination, maintain=True)
        self.assertEqual((upgraded.generation, upgraded.lease, upgraded.renewed), (2, "fresh", True))
        return config_path, credential_path, destination, result

    def _read_secret(self, config_path: Path) -> str:
        return _node_credential.read_credential(Config.load(config_path), config_path).credential

    def _state(self, config_path: Path):
        config = Config.load(config_path)
        target = Path(config.remote.credential_file)
        return _renewal_state.read_renewal_state(
            target, config=_node_credential.bound_config_path(config_path), origin=config.remote.origin,
        )

    def _seed_batch(self, hub: _LocalTlsHub, node_id: str):
        queue = hub.queue(node_id)
        queue.enqueue("shared", "dot", [_task()], "none")
        status = queue.status("shared")
        return {
            "task_ids": [task["task_id"] for task in status["tasks"]],
            "notice_ids": [item["id"] for item in status["notifications"]],
        }

    def _batch_identity(self, hub: _LocalTlsHub, node_id: str):
        status = hub.queue(node_id).status("shared")
        return {
            "task_ids": [task["task_id"] for task in status["tasks"]],
            "notice_ids": [item["id"] for item in status["notifications"]],
        }

    def _whoami_status(self, hub: _LocalTlsHub, secret: str) -> int:
        context = ssl.create_default_context(cafile=str(hub.ca_cert))
        with httpx.Client(verify=context, trust_env=False, follow_redirects=False, timeout=10) as client:
            return client.get(
                hub.origin + "/hub/v1/nodes/whoami",
                headers={"Authorization": f"Bearer {secret}"},
            ).status_code

    def _child_ensure(self, config_path: Path):
        result = subprocess.run(
            [sys.executable, "-c", _SCRIPTED_CODE, str(config_path)],
            cwd=ROOT, capture_output=True, text=True, timeout=60,
        )
        lines = [line for line in result.stdout.splitlines() if line.strip()]
        self.assertTrue(lines, result.stdout + result.stderr)
        return result.returncode, json.loads(lines[-1]), result.stdout + result.stderr

    def _prepare_due(self, hub: _LocalTlsHub, root: Path, name: str = "node"):
        config_path, credential_path, destination, result = self._connect_managed(hub, root, name)
        old_secret = self._read_secret(config_path)
        before_batch = self._seed_batch(hub, result["node_id"])
        invites_before = hub.invitation_count()
        hub.now += 61 * 86400
        return {
            "config": config_path, "credential": credential_path,
            "destination": destination, "node_id": result["node_id"],
            "hub_id": result["hub_id"], "old_secret": old_secret,
            "before_batch": before_batch, "invites_before": invites_before,
        }

    def _assert_refused_old_and_preserved(self, hub, state, *, expected_generation):
        self.assertEqual(self._whoami_status(hub, state["old_secret"]), 401)
        self.assertEqual(hub.invitation_count(), state["invites_before"])
        self.assertEqual(self._batch_identity(hub, state["node_id"]), state["before_batch"])
        generation = {item["node_id"]: item["generation"] for item in hub.nodes().list_nodes()}
        self.assertEqual(generation[state["node_id"]], expected_generation)
        self.assertNotIn(state["old_secret"], json.dumps(
            {item["node_id"]: item["generation"] for item in hub.nodes().list_nodes()},
        ))

    def _assert_recovered(self, hub, state, child_report, final_secret, *, renewed=True):
        self.assertTrue(child_report["ok"])
        self.assertEqual(child_report["generation"], 3)
        self.assertEqual(child_report["lease"], "fresh")
        self.assertEqual(child_report["renewed"], renewed)
        self.assertEqual(final_secret, self._read_secret(state["config"]))
        self._assert_refused_old_and_preserved(hub, state, expected_generation=3)
        config = Config.load(state["config"])
        status = remote.work_call(
            config, state["config"], state["destination"], "status", {"batch_id": "shared"},
        )
        self.assertEqual(
            [task["task_id"] for task in status["tasks"]], state["before_batch"]["task_ids"],
        )
        self.assertEqual(
            [item["id"] for item in status["notifications"]], state["before_batch"]["notice_ids"],
        )
        state_after = self._state(state["config"])
        self.assertEqual((state_after.generation, state_after.expires_at), (
            child_report["generation"], state_after.expires_at,
        ))

    def _cut_after_intent(self, state):
        with patch.object(
            _remote_identity, "_resolve_intent_locked", side_effect=RuntimeError("cut after intent"),
        ):
            with self.assertRaises(RuntimeError):
                _remote_identity.ensure_remote_identity(state["config"], state["destination"], maintain=True)
        intent = self._state(state["config"])
        self.assertIsInstance(intent, _renewal_state.RenewalIntent)
        return intent

    def _cut_after_commit(self, state, *, lose_response):
        real_http = _node_https.exchange
        real_probe = _remote_identity._probe_bearer
        calls = {"probe": 0}

        def maybe_lost(*args, **kwargs):
            result = real_http(*args, **kwargs)
            if (
                lose_response and len(args) > 3
                and args[3] == RENEW_PATH
            ):
                raise BridgeError("REMOTE_UNREACHABLE", "simulated lost response")
            return result

        def crash_probe(*args, **kwargs):
            calls["probe"] += 1
            if calls["probe"] >= 3:
                raise RuntimeError("cut after commit")
            return real_probe(*args, **kwargs)

        with patch.object(_remote_identity, "_probe_bearer", side_effect=crash_probe):
            if lose_response:
                with patch.object(_node_https, "exchange", side_effect=maybe_lost):
                    with self.assertRaises(RuntimeError):
                        _remote_identity.ensure_remote_identity(
                            state["config"], state["destination"], maintain=True,
                        )
            else:
                with self.assertRaises(RuntimeError):
                    _remote_identity.ensure_remote_identity(
                        state["config"], state["destination"], maintain=True,
                    )
        self.assertEqual(self._read_secret(state["config"]), state["old_secret"])
        intent = self._state(state["config"])
        self.assertIsInstance(intent, _renewal_state.RenewalIntent)
        return intent

    def _prepare_untrusted(self, hub, state, mode):
        if mode == "expired":
            intent = self._cut_after_commit(state, lose_response=True)
            hub.now += 91 * 86400
            return intent, "REMOTE_RENEWAL_PENDING", 3
        intent = self._cut_after_intent(state)
        if mode == "revoked":
            hub.nodes().revoke(state["node_id"])
            return intent, "REMOTE_RENEWAL_PENDING", 2
        config = Config.load(state["config"])
        _node_credential.persist_credential(
            config, state["config"], origin=hub.origin,
            hub_id=state["hub_id"], node_id=state["node_id"],
            credential=_credential("Z"), replacing=True,
        )
        return intent, "REMOTE_RENEWAL_CONFLICT", 2

    def test_lost_renewal_recovers_from_primary_or_intent(self):
        def row_before_intent(state):
            real_write = _renewal_state.write_renewal_state

            def cut(target, renewal_state):
                if isinstance(renewal_state, _renewal_state.RenewalIntent):
                    raise RuntimeError("cut before durable intent")
                return real_write(target, renewal_state)

            with patch.object(_renewal_state, "write_renewal_state", side_effect=cut):
                with self.assertRaises(RuntimeError):
                    _remote_identity.ensure_remote_identity(state["config"], state["destination"], maintain=True)
            current = self._state(state["config"])
            self.assertIsInstance(current, _renewal_state.RenewalReady)
            self.assertEqual(current.generation, 2)
            return None, True

        def row_intent_not_sent(state):
            intent = self._cut_after_intent(state)
            return intent.candidate, True

        def row_request_failed_before_commit(state):
            real_http = _node_https.exchange

            def failed_renew(*args, **kwargs):
                if len(args) > 3 and args[3] == RENEW_PATH:
                    raise BridgeError("REMOTE_UNREACHABLE", "simulated pre-commit failure")
                return real_http(*args, **kwargs)

            with patch.object(_node_https, "exchange", side_effect=failed_renew):
                with self.assertRaises(PublicBridgeError) as caught:
                    _remote_identity.ensure_remote_identity(state["config"], state["destination"], maintain=True)
            self.assertEqual(caught.exception.code, "REMOTE_RENEWAL_PENDING")
            self.assertIn("no work was sent", str(caught.exception))
            intent = self._state(state["config"])
            self.assertIsInstance(intent, _renewal_state.RenewalIntent)
            self.assertEqual(self._read_secret(state["config"]), state["old_secret"])
            return intent.candidate, True

        def row_commit_response_lost(state):
            intent = self._cut_after_commit(state, lose_response=True)
            return intent.candidate, True

        def row_commit_response_received(state):
            intent = self._cut_after_commit(state, lose_response=False)
            return intent.candidate, True

        def row_primary_replaced_ready_missing(state):
            real_write = _renewal_state.write_renewal_state

            def cut(target, renewal_state):
                if isinstance(renewal_state, _renewal_state.RenewalReady):
                    raise RuntimeError("cut before ready durable")
                return real_write(target, renewal_state)

            with patch.object(_renewal_state, "write_renewal_state", side_effect=cut):
                with self.assertRaises(RuntimeError):
                    _remote_identity.ensure_remote_identity(state["config"], state["destination"], maintain=True)
            intent = self._state(state["config"])
            self.assertIsInstance(intent, _renewal_state.RenewalIntent)
            self.assertEqual(self._read_secret(state["config"]), intent.candidate)
            return intent.candidate, True

        def row_ready_replaced_released(state):
            with patch.object(
                _remote_identity, "_check_release_binding", side_effect=RuntimeError("cut before lock release"),
            ):
                with self.assertRaises(RuntimeError):
                    _remote_identity.ensure_remote_identity(state["config"], state["destination"], maintain=True)
            ready = self._state(state["config"])
            self.assertIsInstance(ready, _renewal_state.RenewalReady)
            self.assertEqual(ready.generation, 3)
            return self._read_secret(state["config"]), False

        rows = (
            ("before_durable_intent", row_before_intent),
            ("intent_durable_http_not_sent", row_intent_not_sent),
            ("intent_request_failed_before_commit", row_request_failed_before_commit),
            ("commit_response_lost", row_commit_response_lost),
            ("commit_response_received", row_commit_response_received),
            ("primary_replaced_ready_missing", row_primary_replaced_ready_missing),
            ("ready_replaced_lock_released", row_ready_replaced_released),
        )
        for name, cut in rows:
            with self.subTest(row=name):
                row_root = self.root / f"row-{name}"
                row_root.mkdir(mode=0o700)
                hub = _LocalTlsHub(row_root / "hub").start()
                self.addCleanup(hub.stop)
                state = self._prepare_due(hub, row_root)
                original_hub = self.hub
                self.hub = hub
                try:
                    expected_secret, expects_renewed = cut(state)
                    code, report, output = self._child_ensure(state["config"])
                    self.assertEqual(code, 0, output)
                    self._assert_recovered(
                        hub, state, report, expected_secret or self._read_secret(state["config"]),
                        renewed=expects_renewed,
                    )
                    self.assertNotIn(state["old_secret"], output)
                    self.assertNotIn(self._read_secret(state["config"]), output)
                finally:
                    self.hub = original_hub
                    hub.stop()

        # Untrusted outcomes keep primary and intent protected without promotion.
        untrusted_rows = (
            ("expired_candidate_and_primary", "expired"),
            ("revoked_node", "revoked"),
            ("stale_intent_next_to_replaced_primary", "stale_primary"),
        )
        for name, mode in untrusted_rows:
            with self.subTest(row=name):
                row_root = self.root / f"row-{name}"
                row_root.mkdir(mode=0o700)
                hub = _LocalTlsHub(row_root / "hub").start()
                self.addCleanup(hub.stop)
                state = self._prepare_due(hub, row_root)
                original_hub = self.hub
                self.hub = hub
                try:
                    intent, expected_code, expected_generation = self._prepare_untrusted(
                        hub, state, mode,
                    )
                    before_primary = self._read_secret(state["config"])
                    code, report, output = self._child_ensure(state["config"])
                    self.assertNotEqual(code, 0, output)
                    self.assertFalse(report["ok"])
                    self.assertEqual(report["code"], expected_code)
                    self.assertIn("no work was sent", report["message"].lower())
                    self.assertEqual(self._read_secret(state["config"]), before_primary)
                    after_intent = self._state(state["config"])
                    self.assertIsInstance(after_intent, _renewal_state.RenewalIntent)
                    self.assertEqual(after_intent.candidate, intent.candidate)
                    if mode != "stale_primary":
                        self.assertEqual(self._whoami_status(hub, state["old_secret"]), 401)
                    else:
                        self.assertEqual(self._whoami_status(hub, state["old_secret"]), 200)
                    self.assertEqual(hub.invitation_count(), state["invites_before"])
                    self.assertEqual(self._batch_identity(hub, state["node_id"]), state["before_batch"])
                    generation = {
                        item["node_id"]: item["generation"] for item in hub.nodes().list_nodes()
                    }[state["node_id"]]
                    self.assertEqual(generation, expected_generation)
                    self.assertNotIn(state["old_secret"], output)
                    self.assertNotIn(intent.candidate, output)
                    self.assertNotIn(_credential("Z"), output)
                finally:
                    self.hub = original_hub
                    hub.stop()

    def test_dot_named_credential_connects_renews_and_disconnects(self):
        row_root = self.root / "dot-credential"
        row_root.mkdir(mode=0o700)
        hub = _LocalTlsHub(row_root / "hub").start()
        self.addCleanup(hub.stop)
        config_path, credential_path = self._node_config(
            hub, row_root, "state", credential_name=".node-credential",
        )
        self.assertEqual(credential_path.name, ".node-credential")
        connected = remote.connect(Config.load(config_path), config_path, hub.invite())
        self.assertTrue(connected["server_confirmed"])
        destination = _node_credential.bound_destination(Config.load(config_path), config_path)
        old_secret = self._read_secret(config_path)
        upgraded = _remote_identity.ensure_remote_identity(config_path, destination, maintain=True)
        self.assertEqual((upgraded.generation, upgraded.renewed), (2, True))
        hub.now += 61 * 86400
        renewed = _remote_identity.ensure_remote_identity(config_path, destination, maintain=True)
        self.assertEqual((renewed.generation, renewed.lease, renewed.renewed),
                         (3, "fresh", True))
        new_secret = self._read_secret(config_path)
        self.assertNotEqual(new_secret, old_secret)
        self.assertEqual(self._whoami_status(hub, old_secret), 401)
        self.assertEqual(
            credential_path.with_name(f".{credential_path.name}.renewal").name,
            "..node-credential.renewal",
        )
        self.assertIsInstance(self._state(config_path), _renewal_state.RenewalReady)
        disconnected = remote.disconnect(Config.load(config_path), config_path)
        self.assertEqual(
            (disconnected["disconnected"], disconnected["credential_removed"]), (True, True),
        )
        self.assertFalse(credential_path.exists())
        self.assertFalse(
            credential_path.with_name(f".{credential_path.name}.renewal").exists(),
        )
        self.assertTrue((credential_path.parent / ".babojubus-credential.lock").exists())
        for reserved_name in (".node.renewal", ".node.123.abcdef.tmp"):
            with self.subTest(reserved=reserved_name):
                config, _ = self._node_config(
                    hub, row_root, f"reserved-{reserved_name.replace('.', '_')}",
                    credential_name=reserved_name,
                )
                with self.assertRaises(PublicBridgeError) as caught:
                    remote.connect(Config.load(config), config, "inv_reserved")
                self.assertEqual(caught.exception.code, "REMOTE_CREDENTIAL_CONFLICT")

    def test_connect_intent_legacy_replacement_and_refusal(self):
        # An intent plus a legacy lease saves the operator replacement and removes intent.
        row_root = self.root / "intent-legacy"
        row_root.mkdir(mode=0o700)
        hub = _LocalTlsHub(row_root / "hub").start()
        self.addCleanup(hub.stop)
        config_path, credential_path, destination, connected = self._connect_legacy(
            hub, row_root,
        )
        old_secret = self._read_secret(config_path)
        _renewal_state.write_renewal_state(
            credential_path,
            _renewal_state.RenewalIntent(
                config=_node_credential.bound_config_path(config_path), origin=hub.origin,
                hub_id=connected["hub_id"], node_id=connected["node_id"],
                from_generation=1,
                old_tag=hashlib.sha256(old_secret.encode()).hexdigest(),
                candidate=_credential("Q"),
            ),
        )
        invitation = hub.nodes().rotate(connected["node_id"], ttl=60).invitation
        replaced = remote.connect(Config.load(config_path), config_path, invitation)
        self.assertTrue(replaced["connected"])
        self.assertEqual(replaced["node_id"], connected["node_id"])
        replacement_secret = self._read_secret(config_path)
        self.assertNotEqual(replacement_secret, old_secret)
        self.assertIsNone(self._state(config_path))
        self.assertEqual(self._whoami_status(hub, old_secret), 401)
        exchanged = _remote_identity.ensure_remote_identity(config_path, destination, maintain=True)
        self.assertEqual((exchanged.generation, exchanged.lease, exchanged.renewed),
                         (3, "fresh", True))
        ready = self._state(config_path)
        self.assertIsInstance(ready, _renewal_state.RenewalReady)
        self.assertEqual(ready.generation, 3)
        self.assertEqual(self._whoami_status(hub, replacement_secret), 401)

        # A ready sidecar still refuses a legacy replacement after redemption with recovery text.
        ready_root = self.root / "ready-legacy-refusal"
        ready_root.mkdir(mode=0o700)
        ready_hub = _LocalTlsHub(ready_root / "hub").start()
        self.addCleanup(ready_hub.stop)
        ready_config, ready_path, _, ready_connected = self._connect_legacy(
            ready_hub, ready_root,
        )
        ready_old = self._read_secret(ready_config)
        _renewal_state.write_renewal_state(
            ready_path,
            _renewal_state.RenewalReady(
                config=_node_credential.bound_config_path(ready_config), origin=ready_hub.origin,
                hub_id=ready_connected["hub_id"], node_id=ready_connected["node_id"],
                generation=2, expires_at=9_000_000,
            ),
        )
        ready_invitation = ready_hub.nodes().rotate(
            ready_connected["node_id"], ttl=60,
        ).invitation
        with self.assertRaises(PublicBridgeError) as caught:
            remote.connect(Config.load(ready_config), ready_config, ready_invitation)
        self.assertEqual(caught.exception.code, "REMOTE_RENEWAL_CONFLICT")
        message = str(caught.exception)
        self.assertIn("invitation was used", message)
        self.assertIn(f"hub rotate {ready_connected['node_id']} --output FILE", message)
        self.assertEqual(self._read_secret(ready_config), ready_old)
        self.assertIsInstance(self._state(ready_config), _renewal_state.RenewalReady)
        self.assertEqual(self._generation(ready_hub, ready_connected["node_id"]), 2)
        with self.assertRaises(PublicBridgeError) as caught:
            remote.connect(Config.load(ready_config), ready_config, ready_invitation)
        self.assertEqual(caught.exception.code, "REMOTE_INVITE_REJECTED")

    def test_connect_refuses_headerless_replacement_after_redemption(self):
        server = self._scripted_server(lambda method, path, headers, body: (404, None, []))
        origin = server.origin
        node_dir = self.root / "headerless-replacement"
        node_dir.mkdir(mode=0o700)
        config_path = node_dir / "config.json"
        _write_config(config_path, {"mode": "remote", "remote": {
            "origin": origin, "ca_file": str(self.hub.ca_cert),
            "credential_file": "credential.json",
        }})
        old_secret = _credential("H")
        _node_credential.persist_credential(
            Config.load(config_path), config_path, origin=origin,
            hub_id="hub_x", node_id="node_x", credential=old_secret, replacing=False,
        )
        target = Path(Config.load(config_path).remote.credential_file)
        _renewal_state.write_renewal_state(
            target,
            _renewal_state.RenewalIntent(
                config=_node_credential.bound_config_path(config_path), origin=origin,
                hub_id="hub_x", node_id="node_x", from_generation=1,
                old_tag=hashlib.sha256(old_secret.encode()).hexdigest(),
                candidate=_credential("C"),
            ),
        )
        replacement_secret = _credential("N")
        identity = {
            "hub_id": "hub_x", "origin": origin, "node_id": "node_x",
            "protocol_version": PROTOCOL_VERSION,
        }

        def respond(method, path, headers, body):
            if method == "POST" and path == "/hub/v1/nodes/enroll":
                return 200, {
                    "node_id": "node_x", "credential": replacement_secret,
                    "hub_id": "hub_x", "origin": origin, "protocol_version": PROTOCOL_VERSION,
                }, []
            if method == "GET" and path == "/hub/v1/nodes/whoami":
                return 200, identity, []
            return 404, None, []

        server.respond = respond
        for restore in (False, True):
            with self.subTest(restore=restore):
                kwargs = {"expect_hub_id": "hub_x"} if restore else {}
                with self.assertRaises(PublicBridgeError) as caught:
                    remote.connect(
                        Config.load(config_path), config_path, "inv_headerless",
                        restore_node="node_x" if restore else None, **kwargs,
                    )
                self.assertIn(
                    caught.exception.code,
                    ("REMOTE_RENEWAL_CONFLICT", "REMOTE_RENEWAL_PENDING"),
                )
                message = str(caught.exception)
                self.assertIn("invitation was used", message)
                self.assertIn("hub rotate node_x --output FILE", message)
                self.assertEqual(self._read_secret(config_path), old_secret)
                self.assertIsInstance(self._state(config_path), _renewal_state.RenewalIntent)

    def test_ordinary_connect_requires_newer_recorded_generation(self):
        row_root = self.root / "connect-generation-floor"
        row_root.mkdir(mode=0o700)
        cases = (
            ("ready_lower", "ready", 5, False),
            ("ready_equal", "ready", 3, False),
            ("ready_higher", "ready", 2, True),
            ("intent_lower", "intent", 5, False),
            ("intent_equal", "intent", 3, False),
            ("intent_higher", "intent", 1, True),
        )
        for name, kind, floor, accepted in cases:
            with self.subTest(case=name):
                config_path, credential_path, _, connected = self._connect_managed(
                    self.hub, row_root, name,
                )
                old_secret = self._read_secret(config_path)
                if kind == "ready":
                    _renewal_state.write_renewal_state(
                        credential_path,
                        _renewal_state.RenewalReady(
                            config=_node_credential.bound_config_path(config_path),
                            origin=self.hub.origin, hub_id=connected["hub_id"],
                            node_id=connected["node_id"], generation=floor,
                            expires_at=9_000_000,
                        ),
                    )
                else:
                    _renewal_state.write_renewal_state(
                        credential_path,
                        _renewal_state.RenewalIntent(
                            config=_node_credential.bound_config_path(config_path),
                            origin=self.hub.origin, hub_id=connected["hub_id"],
                            node_id=connected["node_id"], from_generation=floor,
                            old_tag=hashlib.sha256(old_secret.encode()).hexdigest(),
                            candidate=_credential("Q"),
                        ),
                    )
                before = {
                    path.name: path.read_bytes()
                    for path in sorted(credential_path.parent.iterdir())
                    if path.is_file()
                }
                invitation = self.hub.nodes().rotate(
                    connected["node_id"], ttl=60,
                ).invitation
                if accepted:
                    result = remote.connect(
                        Config.load(config_path), config_path, invitation,
                    )
                    self.assertTrue(result["connected"])
                    state = self._state(config_path)
                    self.assertIsInstance(state, _renewal_state.RenewalReady)
                    self.assertEqual(state.generation, 3)
                else:
                    with self.assertRaises(PublicBridgeError) as caught:
                        remote.connect(Config.load(config_path), config_path, invitation)
                    self.assertEqual(caught.exception.code, "REMOTE_RENEWAL_CONFLICT")
                    self.assertIn(
                        f"hub rotate {connected['node_id']} --output FILE",
                        str(caught.exception),
                    )
                    after = {
                        path.name: path.read_bytes()
                        for path in sorted(credential_path.parent.iterdir())
                        if path.is_file()
                    }
                    self.assertEqual(after, before)

    def test_ca_replacement_never_releases_work(self):
        from contextlib import contextmanager

        for mode in ("while_lock_held", "between_fingerprint_and_context"):
            with self.subTest(case=mode):
                row_root = self.root / f"ca-{mode}"
                row_root.mkdir(mode=0o700)
                hub = _LocalTlsHub(row_root / "hub", record_requests=True).start()
                self.addCleanup(hub.stop)
                config_path, credential_path, destination, connected = (
                    self._connect_managed(hub, row_root)
                )
                other_ca = (hub.root / "other-ca.crt").read_bytes()
                hub.requests.clear()
                if mode == "while_lock_held":
                    holder_ready = threading.Event()
                    release_lock = threading.Event()
                    real_lock = _renewal_state._credential_lock

                    def hold_lock():
                        with real_lock(credential_path):
                            holder_ready.set()
                            release_lock.wait(5)

                    holder = threading.Thread(target=hold_lock)
                    holder.start()
                    self.assertTrue(holder_ready.wait(5))
                    waiting = threading.Event()

                    @contextmanager
                    def observed_lock(target):
                        waiting.set()
                        with real_lock(target):
                            yield

                    result = {}

                    def run_worker():
                        try:
                            result["value"] = _remote_identity.ensure_remote_identity(
                                config_path, destination, maintain=True,
                            )
                        except BaseException as error:
                            result["error"] = error

                    with patch.object(_renewal_state, "_credential_lock", observed_lock):
                        worker = threading.Thread(target=run_worker)
                        worker.start()
                        self.assertTrue(waiting.wait(5))
                        hub.ca_cert.write_bytes(other_ca)
                        os.chmod(hub.ca_cert, 0o600)
                        release_lock.set()
                        worker.join(10)
                    holder.join(10)
                    self.assertFalse(worker.is_alive())
                    self.assertFalse(holder.is_alive())
                    self.assertIn("error", result)
                    self.assertIsInstance(result["error"], PublicBridgeError)
                    self.assertEqual(
                        result["error"].code, "REMOTE_TLS_UNVERIFIED",
                    )
                    self.assertEqual(hub.requests, [])
                else:
                    before_primary = credential_path.read_bytes()
                    state_path = credential_path.with_name(
                        f".{credential_path.name}.renewal",
                    )
                    before_state = state_path.read_bytes()
                    real_tls = _node_https.tls_context
                    swapped = {"done": False}

                    def swap_then_context(ca_file):
                        if not swapped["done"]:
                            hub.ca_cert.write_bytes(other_ca)
                            os.chmod(hub.ca_cert, 0o600)
                            swapped["done"] = True
                        return real_tls(ca_file)

                    with patch.object(_node_https, "tls_context", side_effect=swap_then_context):
                        with self.assertRaises(PublicBridgeError) as caught:
                            _remote_identity.ensure_remote_identity(
                                config_path, destination, maintain=True,
                            )
                    self.assertEqual(caught.exception.code, "REMOTE_TLS_CONFIG")
                    self.assertTrue(swapped["done"])
                    self.assertEqual(hub.requests, [])
                    self.assertEqual(credential_path.read_bytes(), before_primary)
                    self.assertEqual(state_path.read_bytes(), before_state)

    def test_first_intent_publication_recovers_after_process_cuts(self):
        import signal

        script = (
            "import os, signal, sys\n"
            "from pathlib import Path\n"
            "from babojubus.configuration.settings import Config\n"
            "from babojubus.dispatch import _node_credential, _remote_identity, _renewal_state\n"
            "path = Path(sys.argv[1])\n"
            "mode = sys.argv[2]\n"
            "def die():\n"
            "    os.kill(os.getpid(), signal.SIGKILL)\n"
            "if mode == 'before_publish':\n"
            "    real_fsync = os.fsync\n"
            "    calls = {'count': 0}\n"
            "    def cut_fsync(fd):\n"
            "        result = real_fsync(fd)\n"
            "        calls['count'] += 1\n"
            "        if calls['count'] == 1:\n"
            "            die()\n"
            "        return result\n"
            "    os.fsync = cut_fsync\n"
            "elif mode == 'after_publish':\n"
            "    real_link = os.link\n"
            "    real_replace = os.replace\n"
            "    def cut_link(src, dst, *args, **kwargs):\n"
            "        result = real_link(src, dst, *args, **kwargs)\n"
            "        if str(dst).endswith('.renewal'):\n"
            "            die()\n"
            "        return result\n"
            "    def cut_replace(src, dst, *args, **kwargs):\n"
            "        result = real_replace(src, dst, *args, **kwargs)\n"
            "        if str(dst).endswith('.renewal'):\n"
            "            die()\n"
            "        return result\n"
            "    os.link = cut_link\n"
            "    os.replace = cut_replace\n"
            "elif mode == 'after_dir_sync':\n"
            "    real_sync = _renewal_state._sync_directory\n"
            "    def cut_sync(parent):\n"
            "        real_sync(parent)\n"
            "        die()\n"
            "    _renewal_state._sync_directory = cut_sync\n"
            "config = Config.load_verified(path)\n"
            "destination = _node_credential.bound_destination(config, path)\n"
            "_remote_identity.ensure_remote_identity(path, destination, maintain=True)\n"
        )
        for mode in ("before_publish", "after_publish", "after_dir_sync"):
            with self.subTest(case=mode):
                row_root = self.root / f"journal-{mode}"
                row_root.mkdir(mode=0o700)
                hub = _LocalTlsHub(row_root / "hub").start()
                self.addCleanup(hub.stop)
                config_path, credential_path, destination, connected = (
                    self._connect_legacy(hub, row_root)
                )
                old_secret = self._read_secret(config_path)
                sidecar = credential_path.with_name(
                    f".{credential_path.name}.renewal",
                )
                result = subprocess.run(
                    [sys.executable, "-c", script, str(config_path), mode],
                    cwd=ROOT, capture_output=True, text=True, timeout=60,
                )
                self.assertEqual(result.returncode, -signal.SIGKILL, result.stderr)
                if mode in ("after_publish", "after_dir_sync"):
                    self.assertTrue(sidecar.exists())
                    self.assertEqual(sidecar.lstat().st_nlink, 1)
                recovered = _remote_identity.ensure_remote_identity(
                    config_path, destination, maintain=True,
                )
                self.assertEqual(
                    (recovered.generation, recovered.lease, recovered.renewed),
                    (2, "fresh", True),
                )
                self.assertEqual(self._whoami_status(hub, old_secret), 401)
                ready = self._state(config_path)
                self.assertIsInstance(ready, _renewal_state.RenewalReady)
                self.assertEqual(ready.generation, 2)

    def test_restore_connect_refuses_unreadable_renewal_state(self):
        row_root = self.root / "restore-unreadable-state"
        row_root.mkdir(mode=0o700)
        hub = _LocalTlsHub(row_root / "hub", record_requests=True).start()
        self.addCleanup(hub.stop)

        def snapshot(directory):
            result = {}
            for path in sorted(directory.iterdir()):
                if path.is_symlink():
                    result[path.name] = ("link", os.readlink(path))
                else:
                    result[path.name] = (
                        "file", path.read_bytes(), path.stat().st_mode & 0o777,
                    )
            return result

        for name in ("wrong_mode", "symlink", "malformed", "foreign"):
            with self.subTest(case=name):
                config_path, credential_path, _, connected = self._connect_managed(
                    hub, row_root, f"bad-{name}",
                )
                sidecar = credential_path.with_name(
                    f".{credential_path.name}.renewal",
                )
                if name == "wrong_mode":
                    os.chmod(sidecar, 0o644)
                elif name == "symlink":
                    sidecar.unlink()
                    sidecar.symlink_to(credential_path)
                elif name == "malformed":
                    _write_private(sidecar, "{not-json")
                else:
                    _write_private(sidecar, json.dumps({
                        "v": 1, "state": "ready",
                        "config": str(config_path) + ".foreign",
                        "origin": hub.origin, "hub_id": connected["hub_id"],
                        "node_id": connected["node_id"], "generation": 2,
                        "expires_at": 9_000_000,
                    }))
                before = snapshot(credential_path.parent)
                hub.requests.clear()
                with self.assertRaises(PublicBridgeError) as caught:
                    remote.connect(
                        Config.load(config_path), config_path,
                        "inv_restore_unreadable",
                        restore_node=connected["node_id"],
                        expect_hub_id=connected["hub_id"],
                    )
                self.assertEqual(caught.exception.code, "REMOTE_CREDENTIAL_CONFLICT")
                self.assertEqual(hub.requests, [])
                self.assertEqual(snapshot(credential_path.parent), before)

        for name, remove_sidecar in (("missing", True), ("valid", False)):
            with self.subTest(case=f"success_{name}"):
                config_path, credential_path, _, connected = self._connect_managed(
                    hub, row_root, f"good-{name}",
                )
                sidecar = credential_path.with_name(
                    f".{credential_path.name}.renewal",
                )
                if remove_sidecar:
                    sidecar.unlink()
                invitation = hub.nodes().rotate(
                    connected["node_id"], ttl=60,
                ).invitation
                hub.requests.clear()
                restored = remote.connect(
                    Config.load(config_path), config_path, invitation,
                    restore_node=connected["node_id"],
                    expect_hub_id=connected["hub_id"],
                )
                self.assertTrue(restored["connected"])
                state = self._state(config_path)
                self.assertIsInstance(state, _renewal_state.RenewalReady)
                self.assertEqual(state.generation, 3)

    def test_fifo_credential_and_state_fail_closed_without_blocking(self):
        primary_dir = self.root / "fifo-primary"
        primary_dir.mkdir(mode=0o700)
        primary_config = primary_dir / "config.json"
        _write_config(primary_config, {"mode": "remote", "remote": {
            "origin": self.hub.origin, "ca_file": str(self.hub.ca_cert),
            "credential_file": "credential.json",
        }})
        os.mkfifo(primary_dir / "credential.json", 0o600)
        os.chmod(primary_dir / "credential.json", 0o600)
        status_script = (
            "import json, sys\n"
            "from pathlib import Path\n"
            "from babojubus.configuration.settings import Config\n"
            "from babojubus.dispatch import remote\n"
            "path = Path(sys.argv[1])\n"
            "print(json.dumps(remote.status(Config.load(path), path)))\n"
        )
        primary_result = subprocess.run(
            [sys.executable, "-c", status_script, str(primary_config)],
            cwd=ROOT, capture_output=True, text=True, timeout=120,
        )
        self.assertEqual(primary_result.returncode, 0, primary_result.stderr)
        report = json.loads(primary_result.stdout)
        self.assertEqual(report["local_credential"], "invalid")

        state_dir = self.root / "fifo-state"
        state_dir.mkdir(mode=0o700)
        state_config = state_dir / "config.json"
        _write_config(state_config, {"mode": "remote", "remote": {
            "origin": self.hub.origin, "ca_file": str(self.hub.ca_cert),
            "credential_file": "credential.json",
        }})
        config = Config.load(state_config)
        _node_credential.persist_credential(
            config, state_config, origin=self.hub.origin,
            hub_id="hub_fifo", node_id="node_fifo",
            credential=_credential("F"), replacing=False,
        )
        state_fifo = state_dir / ".credential.json.renewal"
        os.mkfifo(state_fifo, 0o600)
        os.chmod(state_fifo, 0o600)
        ensure_script = (
            "import sys\n"
            "from pathlib import Path\n"
            "from babojubus.configuration.settings import Config\n"
            "from babojubus.core.errors import BridgeError\n"
            "from babojubus.dispatch import _node_credential, _remote_identity\n"
            "path = Path(sys.argv[1])\n"
            "try:\n"
            "    config = Config.load_verified(path)\n"
            "    destination = _node_credential.bound_destination(config, path)\n"
            "    _remote_identity.ensure_remote_identity(path, destination, maintain=False)\n"
            "except BridgeError as error:\n"
            "    print(error.code)\n"
            "    sys.exit(3)\n"
        )
        state_result = subprocess.run(
            [sys.executable, "-c", ensure_script, str(state_config)],
            cwd=ROOT, capture_output=True, text=True, timeout=120,
        )
        self.assertEqual(state_result.returncode, 3, state_result.stderr)
        self.assertIn("REMOTE_CREDENTIAL_PROTECTION", state_result.stdout)

    def test_summary_early_failures_redact_config_path(self):
        missing = self.root / "missing-summary-config-7f3a.json"
        invalid = self.root / "invalid-summary-config-7f3a.json"
        _write_private(invalid, "{not-json")
        standalone = self.root / "standalone-summary-config-7f3a.json"
        _write_config(standalone, {"mode": "standalone", "workers": {"dot": {}}})
        for config_path, label, expected_codes in (
            (missing, "missing", {
                ("hub", "credential-health"): "CONFIG_INVALID",
                ("remote", "maintain"): "CONFIG_INVALID",
                ("remote", "credential-health"): "CONFIG_INVALID",
            }),
            (invalid, "invalid", {
                ("hub", "credential-health"): "CONFIG_INVALID",
                ("remote", "maintain"): "CONFIG_INVALID",
                ("remote", "credential-health"): "CONFIG_INVALID",
            }),
            (standalone, "wrong_mode", {
                ("hub", "credential-health"): "HUB_MODE_REQUIRED",
                ("remote", "maintain"): "REMOTE_MODE_REQUIRED",
                ("remote", "credential-health"): "REMOTE_MODE_REQUIRED",
            }),
        ):
            for command, expected_code in expected_codes.items():
                with self.subTest(config=label, command=command):
                    code, out, err = _invoke_cli(
                        config_path, *command, "--summary",
                    )
                    self.assertEqual(code, 2, err)
                    self.assertEqual(
                        json.loads(err),
                        {"error": {"code": expected_code, "retryable": False}},
                    )
                    combined = out + err
                    self.assertNotIn(str(config_path), combined)
                    self.assertNotIn(config_path.name, combined)

    def _scripted_server(self, respond, *, tls_root: Path | None = None):
        server = ThreadingHTTPServer(("127.0.0.1", 0), _ScriptedLeaseHandler)
        server.respond = respond
        server.requests = []
        server.origin = f"https://127.0.0.1:{server.server_address[1]}"
        context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        context.minimum_version = ssl.TLSVersion.TLSv1_2
        material = self.root / "hub" if tls_root is None else tls_root
        context.load_cert_chain(str(material / "tls.crt"), str(material / "tls.key"))
        server.socket = context.wrap_socket(server.socket, server_side=True)
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()

        def stop():
            server.shutdown()
            server.server_close()
            thread.join(timeout=5)

        self.addCleanup(stop)
        return server

    def test_legacy_peer_is_not_a_downgrade(self):
        server = self._scripted_server(lambda method, path, headers, body: (404, None, []))
        origin = server.origin
        node_dir = self.root / "legacy-node"
        node_dir.mkdir(mode=0o700)
        config_path = node_dir / "config.json"
        _write_config(config_path, {"mode": "remote", "remote": {
            "origin": origin, "ca_file": str(self.hub.ca_cert),
            "credential_file": "credential.json",
        }})
        secret = _credential("A")
        _node_credential.persist_credential(
            Config.load(config_path), config_path, origin=origin,
            hub_id="hub_script", node_id="node_script", credential=secret, replacing=False,
        )
        destination = _node_credential.bound_destination(Config.load(config_path), config_path)
        target = Path(Config.load(config_path).remote.credential_file)
        state = _renewal_state.RenewalReady(
            config=_node_credential.bound_config_path(config_path), origin=origin,
            hub_id="hub_script", node_id="node_script",
            generation=5, expires_at=2_000_000,
        )
        identity = {
            "hub_id": "hub_script", "origin": origin, "node_id": "node_script",
            "protocol_version": PROTOCOL_VERSION,
        }
        base_headers = [
            ("BB-Renewal", "1"), ("BB-Generation", "5"), ("BB-Lease", "fresh"),
            ("BB-Server-Time", "1500000"), ("BB-Expires-At", "2000000"),
        ]
        mode = {"name": "managed_missing", "headers": [], "identity": identity}

        def respond(method, path, headers, body):
            if method == "POST":
                return 200, {"version": 2, "profiles": {}}, []
            if mode["name"] == "not_found":
                return 404, None, []
            if mode["name"] == "forbidden":
                return 403, {"error": {"code": "FORBIDDEN"}}, []
            if mode["name"] == "redirect":
                return 302, None, [("Location", origin + "/hub/v1/nodes/whoami")]
            return 200, mode["identity"], mode["headers"]

        server.respond = respond
        # First use against an old Hub with no BB headers stays v1 and writes no sidecar.
        mode["name"] = "legacy_absent"
        first = _remote_identity.ensure_remote_identity(config_path, destination, maintain=True)
        self.assertEqual((first.lease, first.generation, first.renewed), ("legacy", None, False))
        result = remote.work_call(
            Config.load(config_path), config_path, destination, "profiles", {},
        )
        self.assertEqual(result, {"version": 2, "profiles": {}})
        self.assertFalse(target.with_name(f".{target.name}.renewal").exists())
        # Managed local state rejects missing, partial, duplicate and malformed metadata.
        _renewal_state.write_renewal_state(target, state)
        server.requests.clear()
        cases = (
            ("managed_missing", [], "REMOTE_RENEWAL_CONFLICT"),
            ("partial", base_headers[:2], "REMOTE_HUB_ERROR"),
            ("duplicate", base_headers + [("BB-Generation", "5")], "REMOTE_HUB_ERROR"),
            ("bad_lease", base_headers[:2] + [("BB-Lease", "stale")] + base_headers[3:],
             "REMOTE_HUB_ERROR"),
            ("bad_generation", [base_headers[0], ("BB-Generation", "05")] + base_headers[2:],
             "REMOTE_HUB_ERROR"),
            ("missing_expiry", base_headers[:4], "REMOTE_HUB_ERROR"),
            ("impossible_expiry",
             base_headers[:4] + [("BB-Expires-At", "1500000")], "REMOTE_HUB_ERROR"),
            ("legacy_with_expiry",
             [base_headers[0], base_headers[1], ("BB-Lease", "legacy")] + base_headers[3:],
             "REMOTE_HUB_ERROR"),
            ("rollback", [base_headers[0], ("BB-Generation", "4")] + base_headers[2:],
             "REMOTE_RENEWAL_CONFLICT"),
            ("higher_unchanged", [base_headers[0], ("BB-Generation", "6")] + base_headers[2:],
             "REMOTE_RENEWAL_CONFLICT"),
            ("not_found", [], "REMOTE_HUB_ERROR"),
            ("forbidden", [], "REMOTE_AUTH_REJECTED"),
            ("redirect", [], "REMOTE_REDIRECTED"),
        )
        for name, headers, expected_code in cases:
            with self.subTest(case=name):
                mode["name"] = name
                mode["headers"] = headers
                server.requests.clear()
                with self.assertRaises(PublicBridgeError) as caught:
                    remote.work_call(
                        Config.load(config_path), config_path, destination, "profiles", {},
                    )
                self.assertEqual(caught.exception.code, expected_code)
                self.assertIn("no work was sent", str(caught.exception).lower())
                self.assertEqual(
                    [item for item in server.requests if item[0] == "POST"], [],
                )
        # Unknown future BB-* headers are ignored when the five known headers are valid.
        mode["name"] = "managed"
        mode["headers"] = base_headers + [("BB-Other", "1")]
        server.requests.clear()
        ignored = remote.work_call(
            Config.load(config_path), config_path, destination, "profiles", {},
        )
        self.assertEqual(ignored, {"version": 2, "profiles": {}})
        self.assertEqual(
            [item[0] for item in server.requests], ["GET", "POST"],
        )
        mode["name"] = "identity_mismatch"
        mode["headers"] = base_headers
        mode["identity"] = {**identity, "node_id": "node_other"}
        server.requests.clear()
        with self.assertRaises(PublicBridgeError) as caught:
            remote.work_call(
                Config.load(config_path), config_path, destination, "profiles", {},
            )
        self.assertEqual(caught.exception.code, "REMOTE_IDENTITY_MISMATCH")
        self.assertEqual([item for item in server.requests if item[0] == "POST"], [])

        # Expired and revoked real Hub credentials allow no work.
        for label in ("expired", "revoked"):
            with self.subTest(case=label):
                row_root = self.root / f"mixed-{label}"
                row_root.mkdir(mode=0o700)
                hub = _LocalTlsHub(row_root / "hub").start()
                self.addCleanup(hub.stop)
                config_path, _, destination, result = self._connect_managed(hub, row_root)
                if label == "expired":
                    hub.now += 91 * 86400
                else:
                    hub.nodes().revoke(result["node_id"])
                with self.assertRaises(PublicBridgeError) as caught:
                    remote.work_call(
                        Config.load(config_path), config_path, destination, "profiles", {},
                    )
                self.assertEqual(caught.exception.code, "REMOTE_AUTH_REJECTED")
                self.assertIn("no work was sent", str(caught.exception).lower())
                generations = {
                    item["node_id"]: item["generation"] for item in hub.nodes().list_nodes()
                }
                self.assertEqual(generations[result["node_id"]], 2)

    def _scripted_node(self, server, name: str, secret: str):
        """Enroll a node with its own CA file at a scripted Hub."""
        directory = self.root / name
        directory.mkdir(mode=0o700)
        config_path = directory / "config.json"
        (directory / "ca.crt").write_bytes(self.hub.ca_cert.read_bytes())
        _write_config(config_path, {"mode": "remote", "remote": {
            "origin": server.origin, "ca_file": "ca.crt", "credential_file": "credential.json",
        }})
        config = Config.load(config_path)
        _node_credential.persist_credential(
            config, config_path, origin=server.origin,
            hub_id="hub_script", node_id="node_script", credential=secret, replacing=False,
        )
        return config_path, _node_credential.bound_destination(config, config_path)

    def test_forbidden_candidate_keeps_the_intent_and_stops(self):
        old_secret, candidate = _credential("A"), _credential("C")

        def respond(method, path, headers, body):
            if headers["Authorization"] == f"Bearer {candidate}":
                return 403, None, []
            # The old bearer could still renew, so only the 403 stops the recovery.
            return 200, {
                "hub_id": "hub_script", "origin": server.origin, "node_id": "node_script",
                "protocol_version": PROTOCOL_VERSION,
            }, [("BB-Renewal", "1"), ("BB-Generation", "1"), ("BB-Lease", "legacy"), ("BB-Server-Time", "1500000")]

        server = self._scripted_server(respond)
        config_path, destination = self._scripted_node(server, "forbidden-candidate", old_secret)
        target = Path(Config.load(config_path).remote.credential_file)
        intent = _renewal_state.RenewalIntent(
            config=_node_credential.bound_config_path(config_path), origin=server.origin,
            hub_id="hub_script", node_id="node_script", from_generation=1,
            old_tag=hashlib.sha256(old_secret.encode()).hexdigest(), candidate=candidate,
        )
        _renewal_state.write_renewal_state(target, intent)
        with self.assertRaises(PublicBridgeError) as caught:
            remote.work_call(Config.load(config_path), config_path, destination, "profiles", {})
        self.assertEqual(caught.exception.code, "REMOTE_RENEWAL_PENDING")
        self.assertEqual(
            [(method, path, headers["Authorization"]) for method, path, headers, _ in server.requests],
            [("GET", WHOAMI_PATH, f"Bearer {candidate}")],
        )
        self.assertEqual(self._state(config_path), intent)
        self.assertEqual(self._read_secret(config_path), old_secret)

    def test_config_or_ca_swap_during_whoami_sends_no_work(self):
        for swapped, code in (("config", "REMOTE_RENEWAL_CONFLICT"), ("ca", "REMOTE_TLS_CONFIG")):
            with self.subTest(swapped=swapped):
                def respond(method, path, headers, body):
                    if swapped == "ca":
                        replacement = config_path.with_name("replacement-ca.crt")
                        replacement.write_bytes((self.hub.root / "other-ca.crt").read_bytes())
                        replacement.replace(config_path.with_name("ca.crt"))
                    else:
                        document = json.loads(config_path.read_text(encoding="utf-8"))
                        document["remote"]["default_worker"] = "other"
                        _write_config(config_path, document)
                    return 200, {
                        "hub_id": "hub_script", "origin": server.origin, "node_id": "node_script",
                        "protocol_version": PROTOCOL_VERSION,
                    }, []

                server = self._scripted_server(respond)
                config_path, destination = self._scripted_node(server, f"swap-{swapped}", _credential("A"))
                with self.assertRaises(PublicBridgeError) as caught:
                    remote.work_call(Config.load(config_path), config_path, destination, "profiles", {})
                self.assertEqual(caught.exception.code, code)
                self.assertEqual([request[:2] for request in server.requests], [("GET", WHOAMI_PATH)])

    def test_wrong_destination_sends_no_bearer_or_work(self):
        row_root = self.root / "wrong-dest"
        row_root.mkdir(mode=0o700)
        hub = _LocalTlsHub(row_root / "hub").start()
        self.addCleanup(hub.stop)
        state = self._prepare_due(hub, row_root)
        with patch.object(_remote_identity, "_resolve_intent_locked", side_effect=RuntimeError("cut")):
            with self.assertRaises(RuntimeError):
                _remote_identity.ensure_remote_identity(state["config"], state["destination"], maintain=True)
        intent = self._state(state["config"])
        self.assertIsInstance(intent, _renewal_state.RenewalIntent)
        primary_before = state["credential"].read_bytes()
        sidecar = state["credential"].with_name(f".{state['credential'].name}.renewal")
        sidecar_before = sidecar.read_bytes()
        alternate = self._scripted_server(lambda method, path, headers, body: (200, None, []))
        config = Config.load(state["config"])
        _write_config(state["config"], {"mode": "remote", "remote": {
            "origin": alternate.origin, "ca_file": str(hub.ca_cert),
            "credential_file": "credential.json",
        }})
        with self.assertRaises(PublicBridgeError) as caught:
            _remote_identity.ensure_remote_identity(state["config"], state["destination"], maintain=True)
        self.assertIn(caught.exception.code, ("REMOTE_DISPATCH_UNAVAILABLE", "REMOTE_DESTINATION_MISMATCH"))
        self.assertEqual(alternate.requests, [])
        self.assertEqual(state["credential"].read_bytes(), primary_before)
        self.assertEqual(sidecar.read_bytes(), sidecar_before)
        self.assertNotIn(intent.candidate, str(caught.exception))
        self.assertNotIn(state["old_secret"], str(caught.exception))

        # A different approved node/Hub ID fails before any bearer leaves the machine.
        _write_config(state["config"], {"mode": "remote", "remote": {
            "origin": hub.origin, "ca_file": str(hub.ca_cert),
            "credential_file": "credential.json",
        }})
        with patch.object(_node_https, "exchange", side_effect=AssertionError("sent bearer")):
            with self.assertRaises(PublicBridgeError) as caught:
                _remote_identity.ensure_remote_identity(
                    state["config"],
                    Remote(hub.origin, "hub_other", state["node_id"], PROTOCOL_VERSION),
                    maintain=True,
                )
        self.assertEqual(caught.exception.code, "REMOTE_DESTINATION_MISMATCH")
        self.assertIn("no work was sent", str(caught.exception).lower())

        # Wrong trust blocks even the already durable candidate.
        _write_config(state["config"], {"mode": "remote", "remote": {
            "origin": hub.origin, "ca_file": str(hub.root / "other-ca.crt"),
            "credential_file": "credential.json",
        }})
        with self.assertRaises(PublicBridgeError) as caught:
            _remote_identity.ensure_remote_identity(state["config"], state["destination"], maintain=True)
        self.assertEqual(caught.exception.code, "REMOTE_RENEWAL_PENDING")
        self.assertIn("no work was sent", str(caught.exception).lower())
        self.assertEqual(self._read_secret(state["config"]), state["old_secret"])
        self.assertEqual(self._state(state["config"]).candidate, intent.candidate)
        generations = {
            item["node_id"]: item["generation"] for item in hub.nodes().list_nodes()
        }
        self.assertEqual(generations[state["node_id"]], 2)
        # No standalone fallback storage is created for a damaged remote setup.
        _write_config(state["config"], {"mode": "standalone", "workers": {"dot": {}}})
        with self.assertRaises(BridgeError) as caught:
            remote.work_call(
                Config.load(state["config"]), state["config"], state["destination"],
                "profiles", {},
            )
        self.assertEqual(caught.exception.code, "REMOTE_MODE_REQUIRED")
        self.assertFalse((Path(state["config"]).parent / "state.sqlite3").exists())

    def test_two_process_race_serializes_renewal_and_disconnect(self):
        for label in ("two_renewals", "renewal_and_disconnect"):
            with self.subTest(race=label):
                row_root = self.root / f"race-{label}"
                row_root.mkdir(mode=0o700)
                actual = row_root / "actual"
                actual.mkdir(mode=0o700)
                private = actual / "private"
                private.mkdir(mode=0o700)
                alias = row_root / "alias"
                try:
                    alias.symlink_to(actual, target_is_directory=True)
                except (NotImplementedError, OSError) as error:
                    self.skipTest(f"Symlinks are unavailable: {error}")
                hub = _LocalTlsHub(row_root / "hub").start()
                self.addCleanup(hub.stop)
                config_path, credential_path, destination, result = self._connect_managed(
                    hub, alias, "private",
                )
                old_secret = self._read_secret(config_path)
                before_batch = self._seed_batch(hub, result["node_id"])
                invites_before = hub.invitation_count()
                hub.now += 61 * 86400
                if label == "two_renewals":
                    processes = [
                        subprocess.Popen(
                            [sys.executable, "-c", _SCRIPTED_CODE, str(config_path)],
                            cwd=ROOT, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
                        )
                        for _ in range(2)
                    ]
                    outputs = [process.communicate(timeout=60) for process in processes]
                    for process, (out, err) in zip(processes, outputs):
                        self.assertEqual(process.returncode, 0, out + err)
                    reports = [
                        json.loads([line for line in out.splitlines() if line.strip()][-1])
                        for out, _ in outputs
                    ]
                    self.assertEqual(sorted(report["renewed"] for report in reports), [False, True])
                    self.assertTrue(all(report["generation"] == 3 for report in reports))
                    self.assertEqual(hub.invitation_count(), invites_before)
                    self.assertEqual(self._whoami_status(hub, old_secret), 401)
                    self.assertEqual(self._batch_identity(hub, result["node_id"]), before_batch)
                    self.assertTrue(credential_path.exists())
                    self.assertEqual(
                        self._state(config_path).generation, 3,
                    )
                    self.assertTrue((private / ".babojubus-credential.lock").exists())
                    self.assertFalse(any(
                        name.endswith(".tmp") for name in os.listdir(private)
                    ))
                else:
                    disconnect_code = (
                        "import json, sys\n"
                        "from pathlib import Path\n"
                        "from babojubus.configuration.settings import Config\n"
                        "from babojubus.core.errors import BridgeError\n"
                        "from babojubus.dispatch import remote\n"
                        "path = Path(sys.argv[1])\n"
                        "try:\n"
                        "    result = remote.disconnect(Config.load_verified(path), path)\n"
                        "    print(json.dumps({'ok': True, 'removed': result['credential_removed']}))\n"
                        "except BridgeError as error:\n"
                        "    print(json.dumps({'ok': False, 'code': error.code}))\n"
                        "    sys.exit(3)\n"
                    )
                    renew_process = subprocess.Popen(
                        [sys.executable, "-c", _SCRIPTED_CODE, str(config_path)],
                        cwd=ROOT, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
                    )
                    disconnect_process = subprocess.Popen(
                        [sys.executable, "-c", disconnect_code, str(config_path)],
                        cwd=ROOT, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
                    )
                    renew_out, renew_err = renew_process.communicate(timeout=60)
                    disconnect_out, disconnect_err = disconnect_process.communicate(timeout=60)
                    self.assertEqual(disconnect_process.returncode, 0, disconnect_out + disconnect_err)
                    disconnect_report = json.loads(disconnect_out.strip().splitlines()[-1])
                    self.assertTrue(disconnect_report["ok"])
                    self.assertTrue(disconnect_report["removed"])
                    if renew_process.returncode == 0:
                        json.loads(renew_out.strip().splitlines()[-1])
                    else:
                        self.assertEqual(renew_process.returncode, 3, renew_out + renew_err)
                        report = json.loads(renew_out.strip().splitlines()[-1])
                        self.assertIn(
                            report["code"],
                            ("REMOTE_DISPATCH_UNAVAILABLE", "REMOTE_RENEWAL_PENDING"),
                        )
                    self.assertFalse(credential_path.exists())
                    self.assertEqual(_renewal_state.read_renewal_state(
                        credential_path, config=_node_credential.bound_config_path(config_path),
                        origin=hub.origin,
                    ) if credential_path.parent.exists() else None, None)
                    self.assertTrue((private / ".babojubus-credential.lock").exists())
                    self.assertEqual(hub.invitation_count(), invites_before)
                    self.assertEqual(self._batch_identity(hub, result["node_id"]), before_batch)
                    generations = {
                        item["node_id"]: item["generation"] for item in hub.nodes().list_nodes()
                    }
                    self.assertIn(generations[result["node_id"]], (2, 3))
                    self.assertNotIn(old_secret, renew_out + renew_err)
                    self.assertNotIn(old_secret, disconnect_out + disconnect_err)

    def test_disconnect_removes_primary_before_state(self):
        directory = self.root / "disconnect-node"
        config_path, credential_path = self._node_config(self.hub, directory.parent, directory.name)
        secret = _credential("D")
        _node_credential.persist_credential(
            Config.load(config_path), config_path, origin=self.hub.origin,
            hub_id=self.hub.nodes().hub_id, node_id="node_disconnect",
            credential=secret, replacing=False,
        )
        target = credential_path
        _renewal_state.write_renewal_state(
            target,
            _renewal_state.RenewalIntent(
                config=_node_credential.bound_config_path(config_path), origin=self.hub.origin,
                hub_id=self.hub.nodes().hub_id, node_id="node_disconnect",
                from_generation=2,
                old_tag=hashlib.sha256(secret.encode()).hexdigest(),
                candidate=_credential("E"),
            ),
        )
        state_path = target.with_name(f".{target.name}.renewal")
        lock_path = target.parent / ".babojubus-credential.lock"
        with patch.object(_renewal_state, "remove_renewal_state", side_effect=RuntimeError("cut")):
            with self.assertRaises(RuntimeError):
                remote.disconnect(Config.load(config_path), config_path)
        self.assertFalse(target.exists())
        self.assertTrue(state_path.exists())
        self.assertTrue(lock_path.exists())
        result = remote.disconnect(Config.load(config_path), config_path)
        self.assertEqual(
            (result["disconnected"], result["credential_removed"]), (True, False),
        )
        self.assertFalse(target.exists())
        self.assertFalse(state_path.exists())
        self.assertTrue(lock_path.exists())

    def test_read_only_calls_write_nothing(self):
        hub = self.hub
        nodes = hub.nodes()
        enrollment = nodes.redeem(hub.invite())
        candidate = _credential("R")
        destination_doc = {
            "kind": "remote", "origin": hub.origin, "hub_id": nodes.hub_id,
            "node_id": enrollment.node_id, "protocol_version": PROTOCOL_VERSION,
        }
        principal = nodes.renew(enrollment.credential, destination_doc, 1, candidate)
        node_dir = self.root / "readonly-node"
        node_dir.mkdir(mode=0o700)
        config_path = node_dir / "config.json"
        _write_config(config_path, {"mode": "remote", "remote": {
            "origin": hub.origin, "ca_file": str(hub.ca_cert),
            "credential_file": "credential.json",
        }})
        config = Config.load(config_path)
        target = Path(config.remote.credential_file)
        _node_credential.persist_credential(
            config, config_path, origin=hub.origin, hub_id=nodes.hub_id,
            node_id=enrollment.node_id, credential=candidate, replacing=False,
        )
        _renewal_state.write_renewal_state(
            target,
            _renewal_state.RenewalReady(
                config=_node_credential.bound_config_path(config_path), origin=hub.origin,
                hub_id=nodes.hub_id, node_id=enrollment.node_id,
                generation=principal.generation, expires_at=principal.expires_at,
            ),
        )
        lock_path = target.parent / ".babojubus-credential.lock"
        self.assertFalse(lock_path.exists())
        hub.now += 61 * 86400
        before = {
            path.name: path.read_bytes()
            for path in sorted(node_dir.iterdir()) if path.is_file()
        }
        destination = Remote(hub.origin, nodes.hub_id, enrollment.node_id, PROTOCOL_VERSION)
        report = remote.status(config, config_path)
        self.assertTrue(report["server_confirmed"])
        self.assertEqual(_node_credential.bound_destination(config, config_path), destination)
        read_only = _remote_identity.ensure_remote_identity(
            config_path, destination, maintain=False,
        )
        self.assertEqual(
            (read_only.generation, read_only.lease, read_only.renewed),
            (principal.generation, "due", False),
        )
        read_only_again = _remote_identity.ensure_remote_identity(
            config_path, destination, maintain=False,
        )
        self.assertEqual(read_only_again.generation, principal.generation)
        after = {
            path.name: path.read_bytes()
            for path in sorted(node_dir.iterdir()) if path.is_file()
        }
        self.assertEqual(after, before)
        self.assertFalse(lock_path.exists())
        self.assertFalse(any(name.endswith(".tmp") for name in os.listdir(node_dir)))
        generations = {
            item["node_id"]: item["generation"] for item in nodes.list_nodes()
        }
        self.assertEqual(generations[enrollment.node_id], principal.generation)

        missing = self.root / "readonly-missing"
        missing.mkdir(mode=0o700)
        missing_config = missing / "config.json"
        _write_config(missing_config, {"mode": "remote", "remote": {
            "origin": hub.origin, "ca_file": str(hub.ca_cert),
            "credential_file": "absent/credential.json",
        }})
        self.assertEqual(
            remote.status(Config.load(missing_config), missing_config)["local_credential"],
            "missing",
        )
        with self.assertRaises(PublicBridgeError):
            _node_credential.bound_destination(Config.load(missing_config), missing_config)
        self.assertFalse((missing / "absent").exists())
        self.assertEqual(list(missing.iterdir()), [missing_config])

    def test_restore_node_reanchors_confirmed_binding(self):
        for mode in ("remembered_higher", "intent_contender", "legacy_exchange",
                     "crash_then_repeat"):
            with self.subTest(case=mode):
                row_root = self.root / f"restore-{mode}"
                row_root.mkdir(mode=0o700)
                hub = _LocalTlsHub(row_root / "hub").start()
                self.addCleanup(hub.stop)
                if mode == "legacy_exchange":
                    config_path, credential_path, destination, connected = self._connect_legacy(
                        hub, row_root,
                    )
                    old_generation = 1
                else:
                    config_path, credential_path, destination, connected = self._connect_managed(
                        hub, row_root,
                    )
                    old_generation = 2
                old_secret = self._read_secret(config_path)
                config = Config.load(config_path)
                target = credential_path
                state_path = target.with_name(f".{target.name}.renewal")
                if mode == "remembered_higher":
                    _renewal_state.write_renewal_state(
                        target,
                        _renewal_state.RenewalReady(
                            config=_node_credential.bound_config_path(config_path), origin=hub.origin,
                            hub_id=connected["hub_id"], node_id=connected["node_id"],
                            generation=5, expires_at=9_000_000,
                        ),
                    )
                    with self.assertRaises(PublicBridgeError) as caught:
                        _remote_identity.ensure_remote_identity(config_path, destination, maintain=True)
                    self.assertEqual(caught.exception.code, "REMOTE_RENEWAL_CONFLICT")
                elif mode == "intent_contender":
                    _renewal_state.write_renewal_state(
                        target,
                        _renewal_state.RenewalIntent(
                            config=_node_credential.bound_config_path(config_path), origin=hub.origin,
                            hub_id=connected["hub_id"], node_id=connected["node_id"],
                            from_generation=2,
                            old_tag=hashlib.sha256(old_secret.encode()).hexdigest(),
                            candidate=_credential("Q"),
                        ),
                    )
                elif mode == "legacy_exchange":
                    self.assertFalse(state_path.exists())
                # Wrong independent identity is refused before redemption.
                rotate_nodes = hub.nodes()
                invitation = rotate_nodes.rotate(connected["node_id"], ttl=60).invitation
                with self.assertRaises(PublicBridgeError) as caught:
                    remote.connect(
                        config, config_path, invitation,
                        restore_node=connected["node_id"], expect_hub_id="hub_wrong",
                    )
                self.assertEqual(caught.exception.code, "REMOTE_CREDENTIAL_CONFLICT")
                self.assertEqual(
                    self._generation(hub, connected["node_id"]), old_generation,
                )
                self.assertEqual(self._read_secret(config_path), old_secret)
                original_rotation = rotate_nodes.rotate(
                    connected["node_id"], ttl=60,
                ).invitation
                if mode == "crash_then_repeat":
                    real_write = _renewal_state.write_renewal_state

                    def cut(target_path, renewal_state):
                        if isinstance(renewal_state, _renewal_state.RenewalReady):
                            raise RuntimeError("cut before ready")
                        return real_write(target_path, renewal_state)

                    with patch.object(_renewal_state, "write_renewal_state", side_effect=cut):
                        with self.assertRaises(RuntimeError):
                            remote.connect(
                                config, config_path, original_rotation,
                                restore_node=connected["node_id"],
                                expect_hub_id=connected["hub_id"],
                            )
                    crashed_secret = self._read_secret(config_path)
                    self.assertNotEqual(crashed_secret, old_secret)
                    self.assertGreater(crashed_secret, "")
                    next_invitation = hub.nodes().rotate(
                        connected["node_id"], ttl=60,
                    ).invitation
                    cli = _run_cli(
                        config_path, "remote", "connect",
                        "--restore-node", connected["node_id"],
                        "--expect-hub-id", connected["hub_id"],
                        stdin=next_invitation + "\n",
                    )
                    self.assertEqual(cli.returncode, 0, cli.stderr + cli.stdout)
                    restored = json.loads(cli.stdout)
                    self.assertNotIn(crashed_secret, cli.stdout + cli.stderr)
                    self.assertNotIn(next_invitation, cli.stdout + cli.stderr)
                else:
                    restored = remote.connect(
                        config, config_path, original_rotation,
                        restore_node=connected["node_id"],
                        expect_hub_id=connected["hub_id"],
                    )
                self.assertTrue(restored["connected"])
                self.assertEqual(restored["node_id"], connected["node_id"])
                new_secret = self._read_secret(config_path)
                self.assertNotEqual(new_secret, old_secret)
                ready = self._state(config_path)
                self.assertIsInstance(ready, _renewal_state.RenewalReady)
                expected_generation = 4 if mode == "crash_then_repeat" else 3
                self.assertEqual(ready.generation, expected_generation)
                self.assertEqual(self._whoami_status(hub, old_secret), 401)
                self.assertEqual(
                    self._generation(hub, connected["node_id"]), expected_generation,
                )
                # The fresh credential is accepted for work after re-anchoring.
                self.assertEqual(self._whoami_status(hub, new_secret), 200)
                if mode == "legacy_exchange":
                    self.assertTrue(ready.expires_at > hub.now)

    def test_remote_maintain_cli_reports_fixed_json(self):
        row_root = self.root / "cli-maintain"
        row_root.mkdir(mode=0o700)
        hub = _LocalTlsHub(row_root / "hub", leaf_seconds=60 * 86400).start()
        self.addCleanup(hub.stop)
        config_path, credential_path, destination, connected = self._connect_managed(
            hub, row_root,
        )
        old_secret = self._read_secret(config_path)
        hub.now += 61 * 86400
        result = _run_cli(config_path, "remote", "maintain")
        self.assertEqual(result.returncode, 0, result.stderr)
        report = json.loads(result.stdout)
        self.assertEqual(set(report), {
            "version", "role", "outcome", "checks", "last_unused_invite_expires_at",
        })
        self.assertEqual((report["version"], report["role"], report["outcome"]), (1, "dispatcher", "ok"))
        self.assertIsNone(report["last_unused_invite_expires_at"])
        node, peer = report["checks"]
        self.assertEqual(
            (node["subject"], node["code"], node["severity"], node["days_left"],
             node["node_id"], node["generation"]),
            ("node", "OK", "ok", 90, connected["node_id"], 3),
        )
        self.assertEqual((peer["subject"], peer["code"], peer["severity"]), ("peer_tls", "OK", "ok"))
        self.assertGreaterEqual(peer["days_left"], 30)
        self.assertIn("RENEWED generation=3", result.stderr)
        self.assertNotIn("Ok", result.stderr)
        new_secret = self._read_secret(config_path)
        self.assertNotEqual(new_secret, old_secret)
        self.assertNotIn(old_secret, result.stdout + result.stderr)
        self.assertNotIn(new_secret, result.stdout + result.stderr)
        self.assertEqual(self._whoami_status(hub, old_secret), 401)
        self.assertEqual(self._whoami_status(hub, new_secret), 200)

    def test_expiry_report_at_thresholds_and_peer_is_not_ca(self):
        day = 86400
        for label, expires_at, now, expected in (
            ("above_30", 1000 + 30 * day + 1, 1000, ("OK", "ok", 31)),
            ("at_30", 1000 + 30 * day, 1000, ("TLS_EXPIRING", "warning", 30)),
            ("above_7", 1000 + 7 * day + 1, 1000, ("TLS_EXPIRING", "warning", 8)),
            ("at_7", 1000 + 7 * day, 1000, ("TLS_EXPIRING", "failed", 7)),
            ("last_second", 1001, 1000, ("TLS_EXPIRING", "failed", 1)),
            ("expired", 1000, 1000, ("TLS_EXPIRING", "failed", 0)),
            ("overdue", 900, 1000, ("TLS_EXPIRING", "failed", 0)),
        ):
            with self.subTest(tls_threshold=label):
                check = _expiry.tls_check("peer_tls", expires_at, now)
                self.assertEqual((check["code"], check["severity"], check["days_left"]), expected)
        missing = _expiry.tls_check("public_tls", None, 1000)
        self.assertEqual(
            (missing["code"], missing["severity"], missing["days_left"]),
            ("CERT_NOT_CHECKED", "unverified", None),
        )
        for label, lease, remaining, expected in (
            ("fresh_far", "fresh", 30 * day + 1, ("OK", "ok", 31)),
            ("fresh_30", "fresh", 30 * day, ("NODE_DUE", "warning", 30)),
            ("due_long", "due", 60 * day, ("NODE_DUE", "warning", 60)),
            ("due_above_7", "due", 7 * day + 1, ("NODE_DUE", "warning", 8)),
            ("due_7", "due", 7 * day, ("NODE_DUE", "failed", 7)),
            ("expired", "fresh", 0, ("NODE_EXPIRED", "failed", 0)),
            ("lease_expired", "expired", -1, ("NODE_EXPIRED", "failed", 0)),
            ("legacy", "legacy", None, ("NODE_LEGACY", "warning", None)),
            ("revoked", "revoked", None, ("NODE_REVOKED", "ok", None)),
        ):
            with self.subTest(node_threshold=label):
                check = _expiry.node_check(lease, remaining)
                self.assertEqual((check["code"], check["severity"], check["days_left"]), expected)

        row_root = self.root / "expiry-thresholds"
        row_root.mkdir(mode=0o700)
        hub = _LocalTlsHub(
            row_root / "hub", leaf_seconds=20 * day, leaf_cn=SENTINEL_SUBJECT,
            record_requests=True,
        ).start()
        self.addCleanup(hub.stop)
        node_root = row_root / SENTINEL_PATH
        config_path, credential_path, destination, connected = self._connect_managed(
            hub, node_root,
        )
        leaf_expiry = int(x509.load_pem_x509_certificate(
            (hub.root / "tls.crt").read_bytes(),
        ).not_valid_after_utc.timestamp())
        ca_expiry = int(x509.load_pem_x509_certificate(
            hub.ca_cert.read_bytes(),
        ).not_valid_after_utc.timestamp())
        self.assertGreater(ca_expiry - leaf_expiry, 3000 * day)
        before = {
            path.name: path.read_bytes()
            for path in sorted(credential_path.parent.iterdir()) if path.is_file()
        }
        hub.requests.clear()
        injected = leaf_expiry - 20 * day
        report = remote.credential_health(
            Config.load(config_path), config_path, clock=lambda: injected,
        )
        self.assertEqual(set(report), {
            "version", "role", "outcome", "checks", "last_unused_invite_expires_at",
        })
        self.assertEqual((report["version"], report["role"], report["outcome"]), (1, "dispatcher", "warning"))
        node, peer = report["checks"]
        self.assertEqual(
            (node["subject"], node["code"], node["severity"], node["days_left"],
             node["node_id"], node["generation"]),
            ("node", "OK", "ok", 90, connected["node_id"], 2),
        )
        self.assertEqual(
            (peer["subject"], peer["code"], peer["severity"], peer["days_left"]),
            ("peer_tls", "TLS_EXPIRING", "warning", 20),
        )
        self.assertEqual(hub.requests, [("GET", WHOAMI_PATH)])
        self.assertLess(peer["days_left"], (ca_expiry - injected + day - 1) // day)
        after = {
            path.name: path.read_bytes()
            for path in sorted(credential_path.parent.iterdir()) if path.is_file()
        }
        self.assertEqual(after, before)
        self.assertEqual(
            self._generation(hub, connected["node_id"]), 2,
        )
        redacted = json.dumps(report)
        for sentinel in (SENTINEL_SUBJECT, SENTINEL_PATH, hub.origin, self._read_secret(config_path)):
            self.assertNotIn(sentinel, redacted)

        code, out, err = _invoke_cli(config_path, "remote", "credential-health")
        self.assertEqual(code, 3, err)
        cli_report = json.loads(out)
        self.assertEqual(cli_report["outcome"], "warning")
        self.assertEqual(cli_report["checks"][1]["code"], "TLS_EXPIRING")
        self.assertIn("The checked certificate expires in 20 days.", err)
        self.assertEqual(_invoke_cli(config_path, "remote", "credential-health", "--summary")[0], 3)
        summary_code, summary_out, summary_err = _invoke_cli(
            config_path, "remote", "credential-health", "--summary",
        )
        self.assertEqual(summary_code, 3)
        summary = json.loads(summary_out)
        self.assertEqual(set(summary), {"version", "role", "outcome", "checks"})
        self.assertEqual(summary["role"], "dispatcher")
        self.assertEqual(summary["outcome"], "warning")
        self.assertEqual(summary["checks"], [
            {"code": "OK", "severity": "ok", "days_left": 90, "count": 1},
            {"code": "TLS_EXPIRING", "severity": "warning", "days_left": 20, "count": 1},
        ])
        self.assertEqual(summary_err, "")
        secret = self._read_secret(config_path)
        for output in (out, err, summary_out, summary_err):
            for sentinel in (SENTINEL_SUBJECT, SENTINEL_PATH, hub.origin, secret):
                self.assertNotIn(sentinel, output)

        real_now = int(time.time())
        expired_root = self.root / "expiry-expired"
        expired_root.mkdir(mode=0o700)
        expired_hub = _LocalTlsHub(
            expired_root / "hub", leaf_seconds=60 * day, now=real_now - 100 * day,
        ).start()
        self.addCleanup(expired_hub.stop)
        expired_config, _, _, expired_connected = self._connect_managed(expired_hub, expired_root)
        expired_hub.now = real_now
        code, expired_report, _ = self._cli_report(expired_config, "remote", "credential-health")
        self.assertEqual(
            (expired_report["checks"][0]["code"], expired_report["checks"][0]["severity"],
             expired_report["checks"][0]["days_left"], code),
            ("NODE_EXPIRED", "failed", 0, 1),
        )

        revoked_root = self.root / "expiry-revoked"
        revoked_root.mkdir(mode=0o700)
        revoked_hub = _LocalTlsHub(
            revoked_root / "hub", leaf_seconds=60 * day, now=real_now,
        ).start()
        self.addCleanup(revoked_hub.stop)
        revoked_config, _, _, revoked_connected = self._connect_managed(revoked_hub, revoked_root)
        revoked_hub.nodes().revoke(revoked_connected["node_id"])
        code, revoked_report, _ = self._cli_report(revoked_config, "remote", "credential-health")
        self.assertEqual(
            (revoked_report["checks"][0]["code"], revoked_report["checks"][0]["severity"],
             revoked_report["checks"][0]["days_left"], code),
            ("NODE_AUTH_REQUIRED", "failed", None, 1),
        )

        pending_root = self.root / "expiry-pending"
        pending_root.mkdir(mode=0o700)
        pending_hub = _LocalTlsHub(
            pending_root / "hub", leaf_seconds=60 * day, now=real_now,
        ).start()
        self.addCleanup(pending_hub.stop)
        with patch.object(_remote_identity, "_new_candidate", return_value=SENTINEL_CREDENTIAL):
            pending_state = self._prepare_due(pending_hub, pending_root)
        self._cut_after_intent(pending_state)
        code, pending_report, pending_output = self._cli_report(
            pending_state["config"], "remote", "credential-health",
        )
        self.assertEqual(
            (pending_report["checks"][0]["code"], pending_report["checks"][0]["severity"], code),
            ("RENEWAL_PENDING", "unverified", 4),
        )
        self.assertNotIn(SENTINEL_CREDENTIAL, pending_output)

        state_root = self.root / "expiry-unverified-state"
        state_root.mkdir(mode=0o700)
        state_hub = _LocalTlsHub(
            state_root / "hub", leaf_seconds=60 * day, now=real_now,
        ).start()
        self.addCleanup(state_hub.stop)
        state_config, state_credential, _, _ = self._connect_managed(state_hub, state_root)
        state_file = state_credential.with_name(f".{state_credential.name}.renewal")
        state_file.write_text("{malformed", encoding="utf-8")
        os.chmod(state_file, 0o600)
        code, state_report, state_output = self._cli_report(state_config, "remote", "credential-health")
        self.assertEqual(
            (state_report["checks"][0]["code"], state_report["checks"][0]["severity"],
             state_report["outcome"], code),
            ("NODE_STATE_UNVERIFIED", "unverified", "unverified", 4),
        )
        self.assertIn(
            "Local credential files or their lock could not be verified. "
            "Keep them; check owner, mode and directory, then repeat.",
            state_output,
        )
        self.assertNotIn("Renewal was interrupted", state_output)

        wrong_mode_root = self.root / "expiry-wrong-mode"
        wrong_mode_root.mkdir(mode=0o700)
        wrong_mode_hub = _LocalTlsHub(
            wrong_mode_root / "hub", leaf_seconds=60 * day, now=real_now,
        ).start()
        self.addCleanup(wrong_mode_hub.stop)
        wrong_mode_config, wrong_mode_credential, _, _ = self._connect_managed(
            wrong_mode_hub, wrong_mode_root,
        )
        os.chmod(wrong_mode_credential, 0o644)
        code, wrong_mode_report, _ = self._cli_report(wrong_mode_config, "remote", "credential-health")
        self.assertEqual(
            (wrong_mode_report["checks"][0]["code"], wrong_mode_report["checks"][0]["severity"], code),
            ("NODE_STATE_UNVERIFIED", "unverified", 4),
        )

        unreachable_root = self.root / "expiry-unreachable"
        unreachable_root.mkdir(mode=0o700)
        unreachable_hub = _LocalTlsHub(
            unreachable_root / "hub", leaf_seconds=60 * day, now=real_now,
        ).start()
        self.addCleanup(unreachable_hub.stop)
        unreachable_origin = f"https://127.0.0.1:{_free_port()}"
        unreachable_config = unreachable_root / "config.json"
        _write_config(unreachable_config, {"mode": "remote", "remote": {
            "origin": unreachable_origin, "ca_file": str(unreachable_hub.ca_cert),
            "credential_file": "credential.json",
        }})
        unreachable_object = Config.load(unreachable_config)
        _node_credential.persist_credential(
            unreachable_object, unreachable_config, origin=unreachable_origin,
            hub_id="hub_unreachable", node_id="node_unreachable",
            credential=SENTINEL_CREDENTIAL, replacing=False,
        )
        code, unreachable_report, _ = self._cli_report(unreachable_config, "remote", "credential-health")
        self.assertEqual(
            (unreachable_report["checks"][0]["code"], unreachable_report["checks"][0]["severity"],
             unreachable_report["checks"][1]["code"], code),
            ("HUB_UNREACHABLE", "unverified", "CERT_NOT_CHECKED", 5),
        )

        bad_root = self.root / "expiry-bad-cert"
        bad_root.mkdir(mode=0o700)
        bad_hub = _LocalTlsHub(
            bad_root / "hub", leaf_seconds=60 * day, record_requests=True,
        ).start()
        self.addCleanup(bad_hub.stop)
        bad_config = bad_root / "config.json"
        _write_config(bad_config, {"mode": "remote", "remote": {
            "origin": bad_hub.origin, "ca_file": str(bad_hub.root / "other-ca.crt"),
            "credential_file": "credential.json",
        }})
        bad_object = Config.load(bad_config)
        _node_credential.persist_credential(
            bad_object, bad_config, origin=bad_hub.origin,
            hub_id="hub_bad", node_id="node_bad",
            credential=SENTINEL_CREDENTIAL, replacing=False,
        )
        code, bad_report, bad_output = self._cli_report(bad_config, "remote", "credential-health")
        self.assertEqual(
            (bad_report["checks"][0]["code"], bad_report["checks"][0]["severity"],
             bad_report["checks"][1]["code"], code),
            ("TLS_UNVERIFIED", "unverified", "TLS_UNVERIFIED", 4),
        )
        self.assertEqual(bad_hub.requests, [])
        self.assertNotIn(SENTINEL_CREDENTIAL, bad_output)
        self.assertNotIn(bad_hub.origin, bad_output)

        missing_root = self.root / "expiry-missing-date"
        missing_root.mkdir(mode=0o700)
        missing_hub = _LocalTlsHub(
            missing_root / "hub", leaf_seconds=60 * day, now=real_now,
        ).start()
        self.addCleanup(missing_hub.stop)
        missing_config, _, _, _ = self._connect_managed(missing_hub, missing_root)
        parsed = x509.load_pem_x509_certificate((missing_hub.root / "tls.crt").read_bytes())
        real_client = httpx.Client
        for label, certificate, expected in (
            ("absent", None, ("OK", "CERT_NOT_CHECKED", "unverified", 4)),
            ("at the size limit", b"x" * (256 * 1024), ("OK", "OK", "ok", 0)),
            ("over the size limit", b"x" * (256 * 1024 + 1), ("OK", "CERT_NOT_CHECKED", "unverified", 4)),
        ):
            stream = MagicMock()
            stream.get_extra_info.return_value.getpeercert.return_value = certificate
            hooks = {"response": [lambda response: response.extensions.update(network_stream=stream)]}
            # The decoder accepts any bytes here, so only the size limit can withhold the date.
            with self.subTest(peer_certificate=label), \
                    patch.object(httpx, "Client", functools.partial(real_client, event_hooks=hooks)), \
                    patch.object(x509, "load_der_x509_certificate", return_value=parsed):
                code, missing_report, _ = self._cli_report(missing_config, "remote", "credential-health")
                node, peer = missing_report["checks"]
                self.assertEqual((node["code"], peer["code"], peer["severity"], code), expected)

        malformed_root = self.root / "expiry-malformed"
        malformed_root.mkdir(mode=0o700)
        origin_holder: dict[str, str] = {}
        mode_holder: dict[str, object] = {}

        def respond(method, path, headers, body):
            if path == WHOAMI_PATH and method == "GET":
                return 200, {
                    "hub_id": "hub_malformed", "origin": origin_holder["origin"],
                    "node_id": "node_malformed", "protocol_version": PROTOCOL_VERSION,
                }, mode_holder["headers"]
            return 404, None, []

        malformed_server = self._scripted_server(respond, tls_root=hub.root)
        origin_holder["origin"] = malformed_server.origin
        malformed_config = malformed_root / "config.json"
        _write_config(malformed_config, {"mode": "remote", "remote": {
            "origin": malformed_server.origin, "ca_file": str(hub.ca_cert),
            "credential_file": "credential.json",
        }})
        malformed_object = Config.load(malformed_config)
        _node_credential.persist_credential(
            malformed_object, malformed_config, origin=malformed_server.origin,
            hub_id="hub_malformed", node_id="node_malformed",
            credential=SENTINEL_CREDENTIAL, replacing=False,
        )
        malformed_cases = (
            ("bad_time", [
                ("BB-Renewal", "1"), ("BB-Generation", "1"), ("BB-Lease", "fresh"),
                ("BB-Server-Time", SENTINEL_HEADER), ("BB-Expires-At", "2000000"),
            ]),
            ("impossible_expiry", [
                ("BB-Renewal", "1"), ("BB-Generation", "1"), ("BB-Lease", "fresh"),
                ("BB-Server-Time", "1500000"), ("BB-Expires-At", SENTINEL_HEADER),
            ]),
        )
        for label, headers in malformed_cases:
            with self.subTest(malformed=label):
                mode_holder["headers"] = headers
                malformed_server.requests.clear()
                code, malformed_report, malformed_output = self._cli_report(
                    malformed_config, "remote", "credential-health",
                )
                self.assertEqual(
                    (malformed_report["checks"][0]["code"],
                     malformed_report["checks"][0]["severity"],
                     malformed_report["outcome"], code),
                    ("HUB_RESPONSE_INVALID", "unverified", "unverified", 4),
                )
                self.assertEqual(
                    [item[0] for item in malformed_server.requests], ["GET"],
                )
                for sentinel in (SENTINEL_HEADER, SENTINEL_CREDENTIAL, malformed_server.origin):
                    self.assertNotIn(sentinel, malformed_output)

        hub_root = self.root / "expiry-hub-report"
        hub_root.mkdir(mode=0o700)
        hub_material = hub_root / "hub"
        issued = datetime.datetime.now(datetime.UTC)
        hub_leaf_expiry, _ = _expiry_certificates(
            hub_material, leaf_seconds=20 * day, leaf_cn=SENTINEL_SUBJECT, now=issued,
        )
        public_expiry = hub_root / "public.crt"
        public_dir = hub_root / "public"
        public_dir.mkdir(mode=0o700)
        _expiry_certificates(public_dir, leaf_seconds=6 * day, leaf_cn=SENTINEL_SUBJECT, now=issued)
        public_expiry.write_bytes((public_dir / "tls.crt").read_bytes() + (public_dir / "ca.crt").read_bytes())
        os.chmod(public_expiry, 0o600)
        generate_hub_key(hub_material / "hub.key")
        os.chmod(hub_material / "hub.key", 0o600)
        hub_database = hub_material / "hub.sqlite3"
        inventory_now = int(time.time())
        inventory_store = open_hub(
            str(hub_database), key_source=hub_material / "hub.key",
            clock=lambda: inventory_now,
        )
        inventory_nodes = HubNodes(
            inventory_store, origin="https://hub.example.test",
            clock=lambda: inventory_now,
        )
        used_invite = inventory_nodes.issue_invite(None, 10000)
        used_node = inventory_nodes.redeem(used_invite.invitation)
        unused_invite = inventory_nodes.issue_invite(None, 7200)
        rotate_node = inventory_nodes.redeem(inventory_nodes.issue_invite(None, 500).invitation)
        rotate_invite = inventory_nodes.rotate(rotate_node.node_id, 8000)
        revoked_node = inventory_nodes.redeem(inventory_nodes.issue_invite(None, 500).invitation)
        inventory_nodes.revoke(revoked_node.node_id)
        key_path = hub_material / "hub.key"
        tls_key_file = hub_material / "never-open.key"
        _write_private(tls_key_file, "PRIVATE KEY " + SENTINEL_HEADER)
        os.chmod(tls_key_file, 0)
        hub_config_path = hub_material / "config.json"
        _write_config(hub_config_path, {
            "mode": "hub", "database": "hub.sqlite3",
            "workers": {"dot": {}},
            "hub": {
                "origin": "https://hub.example.test", "key_file": "hub.key",
                "listen": {
                    "mode": "direct-tls", "host": "127.0.0.1", "port": 8743,
                    "tls": {"cert_file": "tls.crt", "key_file": "never-open.key"},
                },
            },
        })
        os.chmod(hub_config_path, 0o600)
        hub_config = Config.load(hub_config_path)
        database_before = hub_database.read_bytes()
        hub_health = functools.partial(
            _hub_nodes.hub_credential_health, clock=lambda: hub_leaf_expiry - 20 * day,
        )
        hub_report = hub_health(hub_config, public_cert=public_expiry)
        self.assertEqual((hub_report["role"], hub_report["version"]), ("hub", 1))
        self.assertEqual(
            hub_report["last_unused_invite_expires_at"],
            max(unused_invite.expires_at, rotate_invite.expires_at),
        )
        self.assertEqual(hub_report["outcome"], "failed")
        by_subject: dict[str, list[dict]] = {}
        for check in hub_report["checks"]:
            by_subject.setdefault(check["subject"], []).append(check)
        self.assertEqual(
            (by_subject["hub_tls"][0]["code"], by_subject["hub_tls"][0]["days_left"]),
            ("TLS_EXPIRING", 20),
        )
        self.assertEqual(
            (by_subject["public_tls"][0]["code"], by_subject["public_tls"][0]["days_left"]),
            ("TLS_EXPIRING", 6),
        )
        hub_output = json.dumps(hub_report)
        for sentinel in (
            SENTINEL_SUBJECT, SENTINEL_CREDENTIAL, SENTINEL_HEADER, "hub.example.test",
            used_invite.invitation, unused_invite.invitation, rotate_invite.invitation,
        ):
            self.assertNotIn(sentinel, hub_output)
        self.assertEqual(
            [(check["node_id"], check["code"], check["severity"]) for check in by_subject["node"]],
            sorted([
                (used_node.node_id, "NODE_LEGACY", "warning"), (rotate_node.node_id, "NODE_LEGACY", "warning"),
                (revoked_node.node_id, "NODE_REVOKED", "ok"),
            ]),
        )

        public_file = hub_root / "candidate.pem"
        for label, content, expected in (
            ("missing", None, "CERT_NOT_CHECKED"),
            ("blank at the limit", b"\n" * (256 * 1024), "CERT_NOT_CHECKED"),
            ("blank over the limit", b"\n" * (256 * 1024 + 1), "TLS_UNVERIFIED"),
            ("malformed", b"not a certificate", "TLS_UNVERIFIED"),
            ("private key", public_expiry.read_bytes() + (public_dir / "tls.key").read_bytes(), "TLS_UNVERIFIED"),
        ):
            with self.subTest(public_cert=label):
                if content is not None:
                    public_file.write_bytes(content)
                check = _hub_nodes.hub_credential_health(hub_config, public_cert=public_file)["checks"][-1]
                self.assertEqual(
                    (check["subject"], check["code"], check["severity"]), ("public_tls", expected, "unverified"),
                )
        if hasattr(os, "symlink"):
            link = hub_root / "public-link.pem"
            link.symlink_to(public_expiry)
            self.assertEqual(hub_health(hub_config, public_cert=link), hub_report)

        ingress_dir = hub_root / "ingress"
        ingress_dir.mkdir(mode=0o700)
        ingress_config_path = ingress_dir / "config.json"
        _write_config(ingress_config_path, {
            "mode": "hub", "database": str(hub_database),
            "workers": {"dot": {}},
            "hub": {
                "origin": "https://hub.example.test", "key_file": str(key_path),
                "listen": {"mode": "ingress", "trusted_upstream": True, "host": "127.0.0.1", "port": 8743},
            },
        })
        os.chmod(ingress_config_path, 0o600)
        code, ingress_report, _ = self._cli_report(ingress_config_path, "hub", "credential-health")
        ingress_public = [c for c in ingress_report["checks"] if c["subject"] == "public_tls"]
        self.assertEqual(
            (ingress_public[0]["code"], ingress_public[0]["severity"],
             ingress_report["outcome"], code),
            ("CERT_NOT_CHECKED", "unverified", "unverified", 4),
        )
        self.assertFalse(any(c["subject"] == "hub_tls" for c in ingress_report["checks"]))
        if hasattr(os, "mkfifo"):
            fifo = hub_root / "public-fifo.pem"
            os.mkfifo(fifo)
            # A child process, so that waiting for a writer fails the test instead of hanging it.
            fifo_result = _run_cli(hub_config_path, "hub", "credential-health", "--public-cert", str(fifo))
            self.assertEqual(fifo_result.returncode, 4, fifo_result.stderr)
            self.assertEqual(json.loads(fifo_result.stdout)["checks"][-1], {
                "subject": "public_tls", "code": "TLS_UNVERIFIED", "severity": "unverified", "days_left": None,
            })

        missing_db_dir = hub_root / "missing-db"
        missing_db_dir.mkdir(mode=0o700)
        missing_db_config = missing_db_dir / "config.json"
        _write_config(missing_db_config, {
            "mode": "hub", "database": "absent.sqlite3",
            "workers": {"dot": {}},
            "hub": {
                "origin": "https://hub.example.test", "key_file": str(key_path),
                "listen": {
                    "mode": "ingress", "trusted_upstream": True,
                    "host": "127.0.0.1", "port": 8743,
                },
            },
        })
        os.chmod(missing_db_config, 0o600)
        code, missing_db_report, missing_db_output = self._cli_report(missing_db_config, "hub", "credential-health")
        self.assertEqual(
            (missing_db_report["checks"][0]["code"], missing_db_report["outcome"], code),
            ("HUB_STORAGE_UNVERIFIED", "unverified", 4),
        )
        self.assertIn("Check the database, key and WAL state without changing them.", missing_db_output)
        self.assertFalse((missing_db_dir / "absent.sqlite3").exists())
        self.assertEqual(list(missing_db_dir.iterdir()), [missing_db_config])

        with patch.object(_hub_nodes, "hub_credential_health", hub_health):
            cli_code, cli_out, cli_err = _invoke_cli(
                hub_config_path, "hub", "credential-health", "--public-cert", str(public_expiry),
            )
            cli_summary_code, cli_summary_out, cli_summary_err = _invoke_cli(
                hub_config_path, "hub", "credential-health", "--public-cert", str(public_expiry), "--summary",
            )
        # The same checks with the failed certificate ahead of the warning one.
        reordered = {**hub_report, "checks": hub_report["checks"][::-1]}
        with patch.object(_hub_nodes, "hub_credential_health", return_value=reordered):
            reordered_summary = _invoke_cli(hub_config_path, "hub", "credential-health", "--summary")
        self.assertEqual(cli_code, 1, cli_err)
        self.assertEqual(json.loads(cli_out), hub_report)
        self.assertEqual(len(cli_err.splitlines()), 4, cli_err)  # Both legacy nodes share one line.
        for line in (
            "Automatic expiry is not verified.", "The node is revoked.",
            "The checked certificate expires in 20 days.", "The checked certificate expires in 6 days.",
        ):
            self.assertIn(line, cli_err)
        for code, out, err in ((cli_summary_code, cli_summary_out, cli_summary_err), reordered_summary):
            self.assertEqual((code, err), (1, ""))
            self.assertEqual(json.loads(out), {
                "version": 1, "role": "hub", "outcome": "failed",
                "checks": [
                    {"code": "NODE_LEGACY", "severity": "warning", "days_left": None, "count": 2},
                    {"code": "NODE_REVOKED", "severity": "ok", "days_left": None, "count": 1},
                    {"code": "TLS_EXPIRING", "severity": "failed", "days_left": 6, "count": 2},
                ],
            })
        for output in (cli_out, cli_err, cli_summary_out, cli_summary_err):
            for sentinel in (
                SENTINEL_SUBJECT, SENTINEL_CREDENTIAL, SENTINEL_HEADER,
                "hub.example.test", str(hub_root),
            ):
                self.assertNotIn(sentinel, output)
        self.assertEqual(hub_database.read_bytes(), database_before)
        self.assertFalse(Path(str(hub_database) + "-wal").exists())
        self.assertFalse(Path(str(hub_database) + "-shm").exists())

        assets = ROOT / "skills" / "setup-babojubus-hub" / "assets" / "hardened-host"
        service_template = (assets / "expiry@.service").read_text(encoding="utf-8")
        timer_template = (assets / "expiry@.timer").read_text(encoding="utf-8")
        guard = (assets / "expiry-hub-guard.service").read_text(encoding="utf-8")
        for line in (
            "Type=oneshot", "UMask=0077", "TimeoutStartSec=60s",
            "NoNewPrivileges=yes", "CapabilityBoundingSet=", "AmbientCapabilities=",
            "ProtectSystem=strict", "PrivateTmp=yes", "PrivateDevices=yes",
            "RestrictAddressFamilies=AF_UNIX AF_INET AF_INET6", "LimitCORE=0",
            "StandardOutput=journal", "StandardError=null",
            "UnsetEnvironment=SSH_AUTH_SOCK GIT_ASKPASS",
        ):
            self.assertIn(line, service_template)
        self.assertNotIn("/bin/sh", service_template)
        self.assertNotIn("%i", service_template.split("ExecStart=", 1)[1].splitlines()[0])
        for line in (
            "OnCalendar=daily", "Persistent=true", "RandomizedDelaySec=30min",
            "Unit=bb-expiry@%i.service", "WantedBy=timers.target",
        ):
            self.assertIn(line, timer_template)
        for line in (
            "User=root", "Group=root", "Type=oneshot", "UMask=0077",
            "Wants=network-online.target", "After=network-online.target",
            "ExecStart=/usr/bin/flock -n -E 5 /run/lock/bb-ops.lock",
            'trap "/usr/bin/systemctl stop bb-expiry@hub.service; exit 143" TERM',
            "child=$$!",
            'wait "$$child"',
            "TimeoutStartSec=90s", "NoNewPrivileges=yes", "ProtectSystem=strict",
            "ReadWritePaths=/run/lock/bb-ops.lock", "ProtectHome=yes",
            "PrivateNetwork=yes", "RestrictAddressFamilies=AF_UNIX",
            "StandardOutput=journal", "StandardError=journal",
        ):
            self.assertIn(line, guard)
        self.assertNotIn("ExecStopPost=", guard)
        self.assertNotIn("[Install]", guard)

    def test_remote_diagnostics_are_read_only(self):
        real_now = int(time.time())
        row_root = self.root / "diagnostics-readonly"
        row_root.mkdir(mode=0o700)
        hub = _LocalTlsHub(
            row_root / "hub", leaf_seconds=60 * 86400, now=real_now,
            record_requests=True,
        ).start()
        self.addCleanup(hub.stop)
        config_path, credential_path, destination, connected = self._connect_managed(hub, row_root)
        old_secret = self._read_secret(config_path)

        hub.now += 61 * 86400
        state_path = credential_path.with_name(f".{credential_path.name}.renewal")
        lock_path = credential_path.parent / ".babojubus-credential.lock"
        before = {
            path.name: path.read_bytes()
            for path in sorted(credential_path.parent.iterdir()) if path.is_file()
        }
        before_state = state_path.read_bytes()
        hub.requests.clear()
        report = remote.credential_health(
            Config.load(config_path), config_path, clock=lambda: real_now,
        )
        self.assertEqual(
            (report["checks"][0]["code"], report["checks"][0]["severity"],
             report["checks"][0]["days_left"]),
            ("NODE_DUE", "warning", 29),
        )
        self.assertEqual(hub.requests, [("GET", WHOAMI_PATH)])
        after = {
            path.name: path.read_bytes()
            for path in sorted(credential_path.parent.iterdir()) if path.is_file()
        }
        self.assertEqual(after, before)
        self.assertEqual(state_path.read_bytes(), before_state)
        self.assertEqual(self._generation(hub, connected["node_id"]), 2)
        self.assertEqual(self._read_secret(config_path), old_secret)

        code, out, err = _invoke_cli(config_path, "remote", "credential-health")
        self.assertEqual(code, 3, err)
        cli_report = json.loads(out)
        self.assertEqual(cli_report["checks"][0]["code"], "NODE_DUE")
        self.assertIn("Node credential is nearing expiry.", err)
        self.assertIn("remote maintain", err)
        self.assertFalse(any(sentinel in out + err for sentinel in (
            old_secret, str(config_path), str(credential_path), hub.origin,
        )))
        hub.requests.clear()
        summary_code, summary_out, summary_err = _invoke_cli(
            config_path, "remote", "credential-health", "--summary",
        )
        self.assertEqual(summary_code, 3)
        self.assertEqual(json.loads(summary_out), {
            "version": 1,
            "role": "dispatcher",
            "outcome": "warning",
            "checks": [
                {"code": "NODE_DUE", "severity": "warning", "days_left": 29, "count": 1},
                {"code": "OK", "severity": "ok", "days_left": 60, "count": 1},
            ],
        })
        self.assertEqual(summary_err, "")
        self.assertNotIn(connected["node_id"], summary_out + summary_err)
        self.assertEqual(hub.requests, [("GET", WHOAMI_PATH)])
        self.assertEqual(self._generation(hub, connected["node_id"]), 2)
        self.assertEqual(self._read_secret(config_path), old_secret)
        after_summary = {
            path.name: path.read_bytes()
            for path in sorted(credential_path.parent.iterdir()) if path.is_file()
        }
        self.assertEqual(after_summary, before)

        # A node with no pre-existing lock creates no lock, directory or state on read-only health.
        hub.nodes()
        manual_dir = row_root / "manual-node"
        manual_dir.mkdir(mode=0o700)
        manual_config = manual_dir / "config.json"
        _write_config(manual_config, {"mode": "remote", "remote": {
            "origin": hub.origin, "ca_file": str(hub.ca_cert),
            "credential_file": "credential.json",
        }})
        manual_object = Config.load(manual_config)
        manual_target = Path(manual_object.remote.credential_file)
        _node_credential.persist_credential(
            manual_object, manual_config, origin=hub.origin, hub_id=connected["hub_id"],
            node_id=connected["node_id"], credential=old_secret, replacing=False,
        )
        _renewal_state.write_renewal_state(
            manual_target,
            _renewal_state.RenewalReady(
                config=_node_credential.bound_config_path(manual_config), origin=hub.origin,
                hub_id=connected["hub_id"], node_id=connected["node_id"],
                generation=2, expires_at=int(json.loads(before_state)["expires_at"]),
            ),
        )
        manual_before = {
            path.name: path.read_bytes()
            for path in sorted(manual_dir.iterdir()) if path.is_file()
        }
        self.assertFalse((manual_dir / ".babojubus-credential.lock").exists())
        remote.credential_health(manual_object, manual_config, clock=lambda: real_now)
        manual_after = {
            path.name: path.read_bytes()
            for path in sorted(manual_dir.iterdir()) if path.is_file()
        }
        self.assertEqual(manual_after, manual_before)
        self.assertFalse((manual_dir / ".babojubus-credential.lock").exists())
        hub.requests.clear()
        missing_dir = row_root / "missing-parent"
        missing_dir.mkdir(mode=0o700)
        missing_config = missing_dir / "config.json"
        _write_config(missing_config, {"mode": "remote", "remote": {
            "origin": hub.origin, "ca_file": str(hub.ca_cert),
            "credential_file": "absent/credential.json",
        }})
        missing_code, missing_out, _ = _invoke_cli(missing_config, "remote", "credential-health")
        self.assertEqual(missing_code, 1)
        self.assertEqual(json.loads(missing_out)["checks"][0]["code"], "NODE_CREDENTIAL_MISSING")
        self.assertFalse((missing_dir / "absent").exists())
        self.assertEqual(list(missing_dir.iterdir()), [missing_config])
        self.assertEqual(hub.requests, [])

        locks_started = threading.Event()
        release_lock = threading.Event()

        def hold_credential_lock():
            with _renewal_state._credential_lock(credential_path):
                locks_started.set()
                release_lock.wait(5)

        lock_thread = threading.Thread(target=hold_credential_lock)
        lock_thread.start()
        self.assertTrue(locks_started.wait(5))
        try:
            with patch("babojubus.dispatch._renewal_state._LOCK_TIMEOUT_SECONDS", 0):
                with self.assertRaises(PublicBridgeError) as caught:
                    _remote_identity.ensure_remote_identity(config_path, destination, maintain=True)
                self.assertEqual(caught.exception.code, "REMOTE_CREDENTIAL_PROTECTION")
                self.assertEqual(
                    str(caught.exception), "Local credential lock is busy. No work was sent.",
                )
                code, busy_report, busy_output = self._cli_report(config_path, "remote", "maintain")
        finally:
            release_lock.set()
            lock_thread.join(10)
        self.assertFalse(lock_thread.is_alive())
        self.assertNotIn("RENEWED", busy_output)
        self.assertEqual(
            (busy_report["checks"][0]["code"], busy_report["checks"][0]["severity"],
             busy_report["outcome"], code),
            ("HUB_BUSY", "unverified", "unverified", 5),
        )
        self.assertEqual(hub.requests, [])

        hub.requests.clear()
        maintain_code, maintain_out, maintain_err = _invoke_cli(
            config_path, "remote", "maintain", "--summary",
        )
        self.assertEqual(maintain_code, 0, maintain_err)
        maintain_summary = json.loads(maintain_out)
        self.assertEqual(set(maintain_summary), {"version", "role", "outcome", "checks"})
        self.assertEqual(maintain_summary["outcome"], "ok")
        self.assertEqual(maintain_summary["checks"][0]["code"], "OK")
        self.assertIn("RENEWED generation=3", maintain_err)
        self.assertEqual(self._generation(hub, connected["node_id"]), 3)
        new_secret = self._read_secret(config_path)
        self.assertNotEqual(new_secret, old_secret)
        for output in (maintain_out, maintain_err):
            for sentinel in (old_secret, new_secret, str(config_path), hub.origin, connected["node_id"]):
                self.assertNotIn(sentinel, output)

        # Remote stdio Dispatcher exposes the injected tool; standalone does not.
        from babojubus.hub.dispatcher_mcp import dispatcher_server
        from unittest.mock import Mock

        async def standalone_tools():
            async with Client(dispatcher_server(Mock()), mode="legacy") as client:
                return {tool.name for tool in (await client.list_tools()).tools}

        self.assertNotIn("bridge_connection_health", asyncio.run(standalone_tools()))

        controls_before = {
            path.name: path.read_bytes()
            for path in sorted(config_path.parent.iterdir()) if path.is_file()
        }
        params = StdioServerParameters(
            command=sys.executable,
            args=["-m", "babojubus", "--config", str(config_path), "dispatcher"],
            cwd=os.getcwd(), env=os.environ.copy(),
        )

        async def remote_tool():
            async with Client(params, mode="legacy") as client:
                tools = {tool.name: tool for tool in (await client.list_tools()).tools}
                self.assertIn("bridge_connection_health", tools)
                schema = tools["bridge_connection_health"].input_schema
                self.assertEqual(schema.get("properties", {}), {})
                result = await client.call_tool("bridge_connection_health", {})
                self.assertFalse(result.is_error)
                return tools, result.structured_content

        hub.requests.clear()
        started = time.time()
        tools, tool_report = asyncio.run(remote_tool())
        finished = time.time()
        leaf_expiry = int(x509.load_pem_x509_certificate(
            (hub.root / "tls.crt").read_bytes(),
        ).not_valid_after_utc.timestamp())
        # The server process reads its own clock, so accept the day count of any moment during the call.
        peer_days = tool_report["checks"][1]["days_left"]
        self.assertLessEqual(leaf_expiry - finished, peer_days * 86400)
        self.assertGreater(leaf_expiry - started, (peer_days - 1) * 86400)
        self.assertTrue(tools["bridge_connection_health"].annotations.read_only_hint)
        self.assertEqual(tool_report, {
            "version": 1, "role": "dispatcher", "outcome": "ok",
            "checks": [
                {"subject": "node", "code": "OK", "severity": "ok", "days_left": 90,
                 "node_id": connected["node_id"], "generation": 3},
                {"subject": "peer_tls", "code": "OK", "severity": "ok", "days_left": peer_days},
            ],
            "last_unused_invite_expires_at": None,
        })
        self.assertEqual(hub.requests, [("GET", WHOAMI_PATH)])
        same_day = functools.partial(remote.credential_health, clock=lambda: leaf_expiry - peer_days * 86400)
        with patch.object(remote, "credential_health", same_day):
            self.assertEqual(self._cli_report(config_path, "remote", "credential-health")[:2], (0, tool_report))
        tool_text = json.dumps(tool_report)
        for sentinel in (old_secret, new_secret, str(config_path), hub.origin):
            self.assertNotIn(sentinel, tool_text)
        controls_after = {
            path.name: path.read_bytes()
            for path in sorted(config_path.parent.iterdir()) if path.is_file()
        }
        self.assertEqual(controls_after, controls_before)
        self.assertEqual(self._generation(hub, connected["node_id"]), 3)

        # Local doctor and dry-run never contact the network or create state.
        node_files_before = {
            path.name: path.read_bytes()
            for path in sorted(config_path.parent.iterdir()) if path.is_file()
        }
        with patch("babojubus.dispatch.remote.httpx.Client", side_effect=AssertionError("network")):
            doctor_code, doctor_out, doctor_err = _invoke_cli(config_path, "doctor", "--json")
            self.assertEqual(doctor_code, 0, doctor_out + doctor_err)
            work = row_root / "offline-work"
            work.mkdir(mode=0o700)
            os.chmod(work, 0o700)
            task_file = work / "task.json"
            task_file.write_text(json.dumps({
                "task_version": 2, "project": "Offline", "instruction": "Check offline.",
                "model": "gpt-6.3-astra", "effort": "high",
                "allowed_paths": ["main.py"], "artifacts": {"main.py": "value = 1\n"},
            }), encoding="utf-8")
            from babojubus.prepare.manifest import create_manifest

            created = create_manifest(
                work, cli=sys.executable, config=str(config_path), batch_id="offline-batch",
                worker="dot", channel="none", tasks=[task_file],
            )
            dry_code, dry_out, dry_err = _invoke_cli(
                config_path, "submit", "offline-batch", "--worker", "dot",
                "--channel", "none", "--cli", sys.executable, "--work", str(work),
                "--approved-sha256", created["sha256"], "--dry-run",
            )
            self.assertEqual(dry_code, 0, dry_out + dry_err)
            self.assertEqual(json.loads(dry_out)["send_args"]["batch_id"], "offline-batch")
        node_files_after = {
            path.name: path.read_bytes()
            for path in sorted(config_path.parent.iterdir()) if path.is_file()
        }
        self.assertEqual(node_files_after, node_files_before)

    def _cli_report(self, config_path: Path, *args: str) -> tuple[int, dict, str]:
        code, out, err = _invoke_cli(config_path, *args)
        return code, json.loads(out), out + err

    def _generation(self, hub: _LocalTlsHub, node_id: str) -> int:
        generations = {
            item["node_id"]: item["generation"] for item in hub.nodes().list_nodes()
        }
        return generations[node_id]


if __name__ == "__main__":
    unittest.main()
