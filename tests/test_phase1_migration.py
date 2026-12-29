"""Unprivileged checks for staged migration, failed gates and the copied kit."""

from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager, closing, contextmanager, redirect_stdout
import grp
import hashlib
import importlib.util
import io
import json
import os
from pathlib import Path
import pwd
import re
import shutil
import signal
import socket
import sqlite3
import ssl
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from unittest.mock import patch

import httpx2
import jwt
from cryptography.hazmat.primitives.asymmetric import rsa
from mcp import Client, StdioServerParameters
from mcp.client.streamable_http import streamable_http_client

from babojubus import runtime
from babojubus.configuration.settings import Config
from babojubus.core.task_snapshot import Task
from babojubus.dispatch import remote
from babojubus.prepare.manifest import MANIFEST_NAME
from babojubus.queue.queue import HubQueue
from babojubus.storage._storage import open_hub

from tests.test_hub_nodes import ROOT, _credential, _write_config, _write_private
from tests.test_phase1_archive import (
    AGE,
    AGE_KEYGEN,
    SFTP,
    SSHD,
    SSH_KEYGEN,
    LocalSshd,
    _decrypt_archive,
    _initialize_store,
    _make_age_identity,
    _run_pull,
    _write_cli_launcher,
    _write_policy,
    archive,
)
from tests.test_phase1_deployment import _invoke_cli
from tests.test_phase1_ingress import (
    _IngressFixture,
    _free_port,
    _make_ca,
    _make_leaf,
)
from tests.test_skill_bundle import _copy_skill, _init_tiny_repo, _isolated_git_env


ASSETS = ROOT / "skills" / "setup-babojubus-hub" / "assets" / "hardened-host"


def _port(used: set[int]) -> int:
    for _ in range(200):
        port = _free_port()
        if port != 8743 and port not in used:
            used.add(port)
            return port
    raise AssertionError("Could not select a free high test port.")


def _run_cli_raw(
    config: Path, *args: str, stdin: str = "", env: dict[str, str] | None = None,
    json_errors: bool = False,
):
    argv = []
    if json_errors:
        argv.append("--json-errors")
    argv.extend(["--config", str(config), *args])
    if env is None:
        return _invoke_cli(argv, stdin=stdin)
    with patch.dict(os.environ, env, clear=True):
        return _invoke_cli(argv, stdin=stdin)


def _run_cli_json(
    config: Path, *args: str, stdin: str = "", env: dict[str, str] | None = None,
):
    result = _run_cli_raw(config, *args, stdin=stdin, env=env)
    if result.returncode != 0:
        raise AssertionError(f"CLI failed: {args}\n{result.stdout}\n{result.stderr}")
    return json.loads(result.stdout)


def _wait_port(process: subprocess.Popen | None, port: int, *, timeout: float = 15.0):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if process is not None and process.poll() is not None:
            return False
        try:
            with socket.create_connection(("127.0.0.1", port), timeout=0.2):
                return True
        except OSError:
            time.sleep(0.02)
    return False


_HUB_TEST_ENTRY = """
import sys
import time
from pathlib import Path

from babojubus import runtime
from babojubus.configuration.settings import Config


config_path = Path(sys.argv[1])
offset_path = Path(sys.argv[2])


def clock():
    try:
        offset = float(offset_path.read_text(encoding="utf-8"))
    except FileNotFoundError:
        offset = 0.0
    return time.time() + offset


runtime.start_hub(Config.load(config_path), clock=clock)
"""


class _CutResponseClient:
    def __init__(self, inner, origin: str, path: str, state: dict):
        self._inner = inner
        self._origin = origin
        self._path = path
        self._state = state

    def __enter__(self):
        self._inner.__enter__()
        return self

    def __exit__(self, *exc_info):
        return self._inner.__exit__(*exc_info)

    def __getattr__(self, name):
        return getattr(self._inner, name)

    @contextmanager
    def stream(self, method, url, **kwargs):
        if (
            self._state["cut"] and method == "POST"
            and url == self._origin + self._path
        ):
            with self._inner.stream(method, url, **kwargs) as response:
                status = response.status_code
            if status != 200:
                raise AssertionError(f"Lost-reply cut expected HTTP 200, got {status}.")
            self._state["status"] = status
            self._state["cut"] = False
            raise remote.httpx.ReadError("simulated lost reply after Hub commit")
        with self._inner.stream(method, url, **kwargs) as response:
            yield response


@contextmanager
def _patched_cut_client(origin: str, path: str, state: dict):
    real_client = remote.httpx.Client

    def factory(*args, **kwargs):
        return _CutResponseClient(real_client(*args, **kwargs), origin, path, state)

    with patch.object(remote.httpx, "Client", factory):
        yield state


@contextmanager
def _lost_submit_reply(origin: str, path: str):
    state = {"cut": True, "status": None}
    with _patched_cut_client(origin, path, state) as cut_state:
        yield cut_state


def _write_cut_stdio_entry(root: Path, origin: str, path: str) -> Path:
    script = root / "cut-stdio-entry.py"
    script.write_text(
        f"""
import sys

from babojubus.__main__ import main
from tests.test_phase1_migration import _patched_cut_client

ORIGIN = {origin!r}
PATH = {path!r}
state = {{"cut": True, "status": None}}

with _patched_cut_client(ORIGIN, PATH, state):
    sys.argv[0] = "babojubus"
    main()
""",
        encoding="utf-8",
    )
    os.chmod(script, 0o600)
    return script


class _HubServer:
    """Run the real Hub runtime process against one private config and Hub clock."""

    def __init__(
        self, root: Path, config: Path, port: int, *, env: dict[str, str] | None = None,
    ):
        self.root = root
        self.config = config
        self.port = port
        self.env = os.environ.copy() if env is None else env
        self.process: subprocess.Popen | None = None
        self.log = root / "hub-process.log"
        self.clock_file = root / "hub-clock-offset"

    def start(self):
        with self.log.open("ab") as output:
            self.process = subprocess.Popen(
                [
                    sys.executable, "-c", _HUB_TEST_ENTRY,
                    str(self.config), str(self.clock_file),
                ],
                cwd=ROOT, env=self.env, stdin=subprocess.DEVNULL,
                stdout=output, stderr=subprocess.STDOUT, start_new_session=True,
            )
        config = Config.load(self.config)
        deadline = time.monotonic() + 20.0
        while time.monotonic() < deadline:
            if self.process.poll() is not None:
                detail = self.log.read_text(encoding="utf-8", errors="replace")[-2000:]
                raise AssertionError(f"Hub exited early: {detail}")
            try:
                with socket.create_connection(("127.0.0.1", self.port), timeout=0.2):
                    pass
            except OSError:
                time.sleep(0.03)
                continue
            try:
                if runtime.hub_status(config).get("ready"):
                    return
            except Exception:
                pass
            time.sleep(0.03)
        self.stop()
        detail = self.log.read_text(encoding="utf-8", errors="replace")[-2000:]
        raise AssertionError(f"Hub did not become ready: {detail}")

    def stop(self):
        process, self.process = self.process, None
        if process is None:
            return
        if process.poll() is None:
            try:
                os.killpg(process.pid, signal.SIGTERM)
            except ProcessLookupError:
                pass
            try:
                process.wait(timeout=10)
            except subprocess.TimeoutExpired:
                try:
                    os.killpg(process.pid, signal.SIGKILL)
                except ProcessLookupError:
                    pass
                process.wait(timeout=5)
        else:
            process.wait()

    def restart(self):
        self.stop()
        self.start()

    def advance_clock(self, seconds: int):
        temporary = self.clock_file.with_name(self.clock_file.name + ".tmp")
        temporary.write_text(str(seconds), encoding="utf-8")
        os.replace(temporary, self.clock_file)


class _JwksServer:
    def __init__(self, cert: Path, key: Path, payload: bytes):
        class Handler(BaseHTTPRequestHandler):
            def do_GET(self):
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(payload)))
                self.end_headers()
                self.wfile.write(payload)

            def log_message(self, *_args):
                pass

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.server.daemon_threads = True
        self.port = self.server.server_address[1]
        context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        context.minimum_version = ssl.TLSVersion.TLSv1_2
        context.load_cert_chain(certfile=str(cert), keyfile=str(key))
        self.server.socket = context.wrap_socket(self.server.socket, server_side=True)
        self.thread = threading.Thread(
            target=self.server.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True,
        )
        self.thread.start()

    def close(self):
        self.server.shutdown()
        self.server.server_close()
        self.thread.join(timeout=5)


class _Proxy(_IngressFixture):
    """Reuse the ingress fixture's shipped-nginx renderer with migration authorities."""

    def __init__(self, testcase, *, root: Path, nginx_port: int, backend_port: int,
                 w_host: str, w_authority: str, front_cert: Path, front_key: Path,
                 ca_cert: Path):
        self.testcase = testcase
        self.root = root
        self.nginx_port = nginx_port
        self.backend_port = backend_port
        self.w_host = w_host
        self.w_authority = w_authority
        self.certs = {"front_cert": front_cert, "front_key": front_key}
        self.ca_cert = ca_cert
        self._objects = []
        self.nginx = None
        self._nginx_count = 0

    def __enter__(self):
        return self

    def __exit__(self, *_exc_info):
        self.stop_nginx()
        for obj in reversed(self._objects):
            try:
                obj.close()
            except Exception:
                pass
        return False


def _stdio_params(config: Path, *, entry: Path | None = None) -> StdioServerParameters:
    env = os.environ.copy()
    env["PYTHONPATH"] = str(ROOT) + os.pathsep + env.get("PYTHONPATH", "")
    if entry is None:
        command, args = (
            sys.executable, ["-m", "babojubus", "--config", str(config), "dispatcher"],
        )
    else:
        command, args = (
            sys.executable, [str(entry), "--config", str(config), "dispatcher"],
        )
    return StdioServerParameters(
        command=command, args=args, cwd=str(ROOT), env=env,
    )


def _write_remote_config(path: Path, *, origin: str, ca_file: Path) -> None:
    _write_config(path, {
        "mode": "remote",
        "remote": {
            "origin": origin,
            "ca_file": str(ca_file),
            "credential_file": "credential.json",
        },
    })


class _StagedCutoverCase:
    def __init__(self, testcase: unittest.TestCase, layout: str):
        self.testcase = testcase
        self.layout = layout
        self.temp = tempfile.TemporaryDirectory()
        self.root = Path(self.temp.name).resolve()
        os.chmod(self.root, 0o700)
        self.used_ports: set[int] = set()
        self.cleanups = []
        self.hub = None
        self.proxy = None
        self.jwks = None

    def __enter__(self):
        return self

    def __exit__(self, *_exc_info):
        for cleanup in reversed(self.cleanups):
            try:
                cleanup()
            except Exception:
                pass
        self.temp.cleanup()
        return False

    def setup(self):
        root = self.root
        certdir = root / "certs"
        certdir.mkdir(mode=0o700)
        os.chmod(certdir, 0o700)
        ca_cert, ca_key = _make_ca(certdir, "ca", "Phase 1 migration CA")
        self.ca_cert = ca_cert
        backend_port = _port(self.used_ports)
        front_port = _port(self.used_ports)
        if self.layout == "shared":
            self.w_host = "localhost"
            self.w_authority = f"localhost:{front_port}"
            self.n_origin = f"https://localhost:{backend_port}"
            front_sans = ["DNS:localhost"]
            backend_sans = ["DNS:localhost"]
        else:
            self.w_host = "worker.example.invalid"
            self.w_authority = f"{self.w_host}:{front_port}"
            self.n_origin = f"https://127.0.0.1:{backend_port}"
            front_sans = [f"DNS:{self.w_host}"]
            backend_sans = [f"DNS:{self.w_host}", "IP:127.0.0.1"]
        self.backend_port = backend_port
        self.front_port = front_port
        self.w_resource = f"https://{self.w_authority}/mcp"
        front_cert, front_key = _make_leaf(certdir, "front", ca_cert, ca_key, front_sans)
        backend_cert, backend_key = _make_leaf(certdir, "backend", ca_cert, ca_key, backend_sans)
        issuer_cert, issuer_key = _make_leaf(
            certdir, "issuer", ca_cert, ca_key, ["IP:127.0.0.1"],
        )
        key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
        jwk = json.loads(jwt.algorithms.RSAAlgorithm.to_jwk(key.public_key()))
        jwk.update({"kid": "phase1-key", "alg": "RS256", "use": "sig"})
        self.signing_key = key
        self.jwks = _JwksServer(
            issuer_cert, issuer_key, json.dumps({"keys": [jwk]}).encode("utf-8"),
        )
        self.cleanups.append(self.jwks.close)
        self.jwks_port = self.jwks.port

        hub_dir = root / "hub"
        hub_dir.mkdir(mode=0o700)
        os.chmod(hub_dir, 0o700)
        self.hub_database = hub_dir / "hub.sqlite3"
        self.hub_config = hub_dir / "config.json"
        _write_config(self.hub_config, {
            "mode": "hub",
            "database": "hub.sqlite3",
            "completed_retention": 120 * 86400,
            "workers": {
                "dot": {"oauth_subject": "subject-dot"},
                "other": {"oauth_subject": "subject-other"},
            },
            "oauth": {
                "issuer": "https://issuer.example.invalid",
                "jwks_url": f"https://127.0.0.1:{self.jwks.port}/jwks",
                "resource_url": self.w_resource,
                "scope": "bridge:worker",
            },
            "hub": {
                "origin": self.n_origin,
                "key_file": "hub.key",
                "listen": {
                    "mode": "direct-tls", "host": "127.0.0.1", "port": backend_port,
                    "tls": {"cert_file": str(backend_cert), "key_file": str(backend_key)},
                },
            },
        })
        created = _run_cli_json(self.hub_config, "hub", "init-key")
        self.testcase.assertEqual(created, {"status": "created"})
        self.hub_env = {**os.environ, "SSL_CERT_FILE": str(ca_cert)}
        self.hub = _HubServer(root, self.hub_config, backend_port, env=self.hub_env)
        self.hub.start()
        self.cleanups.append(self.hub.stop)
        self.proxy = _Proxy(
            self.testcase, root=root, nginx_port=front_port, backend_port=backend_port,
            w_host=self.w_host, w_authority=self.w_authority,
            front_cert=front_cert, front_key=front_key, ca_cert=ca_cert,
        )
        self.proxy.start_nginx(backend_port=backend_port, backend_dns_san=self.w_host)
        self.cleanups.append(self.proxy.stop_nginx)
        return self

    def provision_node(self, name: str):
        invite_path = self.root / f"invite-{name}.txt"
        invite = _run_cli_json(
            self.hub_config, "hub", "invite", "--ttl", "120", "--output", str(invite_path),
            env=self.hub_env,
        )
        self.testcase.assertNotIn("invitation", invite)
        invitation = invite_path.read_text(encoding="utf-8").strip()
        node_dir = self.root / f"node-{name}"
        node_dir.mkdir(mode=0o700)
        os.chmod(node_dir, 0o700)
        config = node_dir / "config.json"
        _write_remote_config(config, origin=self.n_origin, ca_file=self.ca_cert)
        connected = _run_cli_json(config, "remote", "connect", stdin=invitation + "\n")
        self.testcase.assertTrue(connected["server_confirmed"])
        self.testcase.assertEqual(connected["origin"], self.n_origin)
        return config, connected

    def node_generations(self):
        nodes = runtime.open_hub_nodes(Config.load(self.hub_config))
        return {item["node_id"]: item["generation"] for item in nodes.list_nodes()}

    def invitation_count(self):
        uri = f"file:{self.hub_database}?mode=ro"
        with closing(sqlite3.connect(uri, uri=True)) as db:
            return db.execute("SELECT COUNT(*) FROM hub_node_invites").fetchone()[0]

    def prepare_task(self, node_config: Path, marker: str):
        repo = self.repo
        instruction = self.root / f"instruction-{marker}.md"
        _write_private(instruction, f"Review app.py for marker {marker}.\n")
        env = _isolated_git_env({"TMPDIR": str(self.root / "tmp")})
        prepared = _run_cli_json(
            node_config, "prepare", "--repo", str(repo), "--project", "Phase1 migration",
            "--model", "gpt-6.3-astra", "--effort", "high",
            "--instruction-file", str(instruction), "--at", "HEAD",
            "--include=app.py", "--output-workspace", env=env,
        )
        work = Path(prepared["work"])
        task_path = Path(prepared["task"])
        manifest = _run_cli_json(
            node_config, "manifest", "--work", str(work), "--cli", sys.executable,
            "--batch-id", "shared", "--worker", "dot", "--channel", "none",
            "--task", str(task_path),
        )
        return work, task_path, manifest["sha256"]

    def submit_args(self, node_config: Path, work: Path, digest: str, *, worker: str = "dot"):
        return (
            node_config, "submit", "shared", "--worker", worker, "--channel", "none",
            "--cli", sys.executable, "--work", str(work), "--approved-sha256", digest,
        )

    def worker_token(self):
        return jwt.encode(
            {
                "iss": "https://issuer.example.invalid",
                "aud": self.w_resource,
                "sub": "subject-dot",
                "exp": 4102444800,
                "scope": "bridge:worker",
            },
            self.signing_key, algorithm="RS256", headers={"kid": "phase1-key"},
        )

    @contextmanager
    def resolved_worker_name(self):
        real = socket.getaddrinfo

        def mapped(host, port, *args, **kwargs):
            if host in (self.w_host, self.w_host.encode("ascii")):
                host = "127.0.0.1"
            return real(host, port, *args, **kwargs)

        with patch("socket.getaddrinfo", side_effect=mapped):
            yield


class StagedCutoverTests(unittest.TestCase):
    def setUp(self):
        if os.name != "posix":
            self.skipTest("staged cutover tests require a POSIX host")
        missing = [
            name for name in ("nginx", "openssl") if shutil.which(name) is None
        ]
        if missing:
            self.skipTest("staged cutover tests require nginx and openssl on PATH (missing: "
                          + ", ".join(missing) + ")")

    def test_staged_cutover_cli_and_stdio(self):
        for layout in ("shared", "split"):
            with self.subTest(layout=layout):
                self._exercise(layout)

    def _exercise(self, layout: str):
        with _StagedCutoverCase(self, layout) as case:
            case.setup()
            repo_root = case.root
            case.repo = _init_tiny_repo(repo_root, filenames=("app.py",))
            tmp = case.root / "tmp"
            tmp.mkdir(mode=0o700)
            os.chmod(tmp, 0o700)
            node_a, connected_a = case.provision_node("a")
            node_b, connected_b = case.provision_node("b")
            self.assertNotEqual(connected_a["node_id"], connected_b["node_id"])
            self.assertEqual(connected_a["hub_id"], connected_b["hub_id"])

            work_a, task_file_a, digest_a = case.prepare_task(node_a, "A")
            work_b, task_file_b, digest_b = case.prepare_task(node_b, "B")
            manifest_a_bytes = (work_a / MANIFEST_NAME).read_bytes()
            manifest_b_bytes = (work_b / MANIFEST_NAME).read_bytes()

            if layout == "shared":
                with _lost_submit_reply(
                    case.n_origin, remote.WORK_PATHS["submit"],
                ) as cut_state:
                    unknown_a = _run_cli_raw(*case.submit_args(node_a, work_a, digest_a))
                self.assertFalse(cut_state["cut"])
                self.assertEqual(cut_state["status"], 200)
                self.assertEqual(unknown_a.returncode, 2, unknown_a.stderr)
                self.assertIn("Outcome is unknown for batch shared", unknown_a.stderr)
                self.assertIn("to Worker dot", unknown_a.stderr)
                self.assertIn("repeat the identical submission with the same batch ID", unknown_a.stderr)
                lost_a = _run_cli_json(node_a, "status", "shared")
                self.assertEqual(len(lost_a["tasks"]), 1)
                self.assertEqual(len(lost_a["notifications"]), 1)
                lost_notice_a = lost_a["notifications"][0]
                submitted_a = _run_cli_json(*case.submit_args(node_a, work_a, digest_a))
                self.assertEqual(submitted_a["batch_id"], "shared")
                self.assertEqual(submitted_a["notification"]["id"], lost_notice_a["id"])
            else:
                submitted_a = _run_cli_json(*case.submit_args(node_a, work_a, digest_a))
                self.assertEqual(submitted_a["batch_id"], "shared")
            notice_a = submitted_a["notification"]
            self.assertIn("id", notice_a)
            self.assertIn("state", notice_a)

            dry = _run_cli_json(*case.submit_args(node_b, work_b, digest_b), "--dry-run")
            send_args = dry["send_args"]
            self.assertEqual(send_args["batch_id"], "shared")
            self.assertEqual(send_args["worker"], "dot")
            self.assertEqual(send_args["destination"]["origin"], case.n_origin)

            if layout == "split":
                entry = _write_cut_stdio_entry(
                    case.root, case.n_origin, remote.WORK_PATHS["submit"],
                )

                async def send_stdio_cut(args):
                    async with Client(_stdio_params(node_b, entry=entry), mode="legacy") as client:
                        result = await client.call_tool("bridge_batch_send", args)
                        if not result.is_error:
                            raise AssertionError(result.structured_content)
                        message = "".join(block.text for block in result.content)
                        self.assertIn("Outcome is unknown", message)
                        self.assertIn("shared", message)
                        lost = await client.call_tool(
                            "bridge_batch_status", {"batch_id": "shared"},
                        )
                        if lost.is_error:
                            raise AssertionError(lost.content)
                        document = lost.structured_content
                        self.assertEqual(len(document["tasks"]), 1)
                        self.assertEqual(len(document["notifications"]), 1)
                        lost_notice_b = document["notifications"][0]
                        replay = await client.call_tool("bridge_batch_send", args)
                        if replay.is_error:
                            raise AssertionError(replay.content)
                        self.assertEqual(
                            replay.structured_content["notification"]["id"],
                            lost_notice_b["id"],
                        )
                        return replay.structured_content

                sent_b = asyncio.run(send_stdio_cut(send_args))
            else:
                async def send_stdio(args):
                    async with Client(_stdio_params(node_b), mode="legacy") as client:
                        result = await client.call_tool("bridge_batch_send", args)
                        if result.is_error:
                            raise AssertionError(result.content)
                        return result.structured_content

                sent_b = asyncio.run(send_stdio(send_args))
            self.assertEqual(sent_b["batch_id"], "shared")
            notice_b = sent_b["notification"]
            self.assertIn("state", notice_b)
            self.assertNotEqual(notice_b["id"], notice_a["id"])

            status_a = _run_cli_json(node_a, "status", "shared")
            status_b = _run_cli_json(node_b, "status", "shared")
            task_a = status_a["tasks"][0]
            task_b = status_b["tasks"][0]
            self.assertEqual((task_a["worker"], task_b["worker"]), ("dot", "dot"))
            self.assertEqual((task_a["revision"], task_b["revision"]), (1, 1))
            self.assertEqual((task_a["state"], task_b["state"]), ("queued", "queued"))
            self.assertNotEqual(task_a["task_id"], task_b["task_id"])
            self.assertEqual(len(status_a["notifications"]), 1)
            self.assertEqual(len(status_b["notifications"]), 1)
            self.assertEqual(status_a["notifications"][0]["id"], notice_a["id"])
            self.assertEqual(status_b["notifications"][0]["id"], notice_b["id"])
            self.assertEqual(case.node_generations(), {
                connected_a["node_id"]: 2,
                connected_b["node_id"]: 2,
            })
            invites_before = case.invitation_count()

            # Close the clients, leave the nodes unused, and restart the real Hub.
            case.hub.restart()

            token = case.worker_token()

            async def worker_round_trip():
                ssl_context = ssl.create_default_context(cafile=str(case.ca_cert))
                ssl_context.minimum_version = ssl.TLSVersion.TLSv1_2

                @asynccontextmanager
                async def transport():
                    async with httpx2.AsyncClient(
                        base_url=f"https://{case.w_authority}", verify=ssl_context,
                        trust_env=False, follow_redirects=False,
                        headers={"Authorization": f"Bearer {token}"}, timeout=15,
                    ) as http:
                        async with streamable_http_client(case.w_resource, http_client=http) as streams:
                            yield streams

                async with Client(transport(), mode="legacy") as worker:
                    claimed = await worker.call_tool("bridge_claim_tasks", {"limit": 2})
                    if claimed.is_error:
                        raise AssertionError(claimed.content)
                    claims = claimed.structured_content["tasks"]
                    self.assertEqual(len(claims), 2)
                    by_id = {claim["task_id"]: claim for claim in claims}
                    self.assertEqual(set(by_id), {task_a["task_id"], task_b["task_id"]})
                    markers = {
                        task_a["task_id"]: "A",
                        task_b["task_id"]: "B",
                    }
                    for task_id, marker in markers.items():
                        claim = by_id[task_id]
                        fetched = await worker.call_tool("bridge_get_task", {
                            "task_id": task_id, "claim_token": claim["claim_token"],
                        })
                        if fetched.is_error:
                            raise AssertionError(fetched.content)
                        task = fetched.structured_content
                        progress = await worker.call_tool("bridge_report_progress", {
                            "task_id": task_id, "claim_token": claim["claim_token"],
                            "progress": f"working {marker}",
                        })
                        if progress.is_error:
                            raise AssertionError(progress.content)
                        submitted = await worker.call_tool("bridge_submit_result", {
                            "task_id": task_id, "claim_token": claim["claim_token"],
                            "revision": claim["revision"],
                            "result": {
                                "outcome": "completed",
                                "body": f"Findings: {marker}.",
                                "model": task["model"],
                                "effort": task["effort"],
                                "run_reference": f"run-{marker}",
                            },
                        })
                        if submitted.is_error:
                            raise AssertionError(submitted.content)
                        self.assertEqual(submitted.structured_content["state"], "completed")

            with case.resolved_worker_name():
                asyncio.run(worker_round_trip())

            case.hub.advance_clock(61 * 86400)

            returned_a = _run_cli_json(node_a, "status", "shared")
            self.assertEqual(returned_a["batch_id"], "shared")
            self.assertEqual(len(returned_a["tasks"]), 1)
            self.assertEqual(returned_a["tasks"][0]["task_id"], task_a["task_id"])
            self.assertEqual(returned_a["tasks"][0]["state"], "completed")
            self.assertEqual(returned_a["tasks"][0]["result"]["body"], "Findings: A.")
            self.assertEqual(returned_a["tasks"][0]["worker"], "dot")
            self.assertEqual(len(returned_a["notifications"]), 1)
            self.assertEqual(returned_a["notifications"][0]["id"], notice_a["id"])
            self.assertEqual(case.node_generations(), {
                connected_a["node_id"]: 3,
                connected_b["node_id"]: 2,
            })

            maintained_b = _run_cli_raw(node_b, "remote", "maintain")
            # The synthetic fixture leaf lives for two days, below the seven-day
            # critical TLS threshold, so peer_tls is failed and the exit is 1
            # even though the node renewal itself is OK.
            self.assertEqual(maintained_b.returncode, 1, maintained_b.stderr)
            maintain_report = json.loads(maintained_b.stdout)
            self.assertEqual(maintain_report["version"], 1)
            self.assertEqual(maintain_report["role"], "dispatcher")
            self.assertEqual(maintain_report["outcome"], "failed")
            node_checks = [
                check for check in maintain_report["checks"]
                if check["subject"] == "node"
            ]
            self.assertEqual(len(node_checks), 1)
            node_check = node_checks[0]
            self.assertEqual(node_check["code"], "OK")
            self.assertEqual(node_check["node_id"], connected_b["node_id"])
            self.assertEqual(node_check["generation"], 3)
            peer_checks = [
                check for check in maintain_report["checks"]
                if check["subject"] == "peer_tls"
            ]
            self.assertEqual(len(peer_checks), 1)
            self.assertEqual(peer_checks[0]["code"], "TLS_EXPIRING")
            self.assertEqual(peer_checks[0]["severity"], "failed")
            self.assertEqual(peer_checks[0]["days_left"], 2)
            self.assertIn("RENEWED generation=3", maintained_b.stderr)
            self.assertIn("expires in 2 days", maintained_b.stderr)
            self.assertEqual(case.node_generations(), {
                connected_a["node_id"]: 3,
                connected_b["node_id"]: 3,
            })
            self.assertEqual(case.invitation_count(), invites_before)
            self.assertEqual((work_a / MANIFEST_NAME).read_bytes(), manifest_a_bytes)
            self.assertEqual((work_b / MANIFEST_NAME).read_bytes(), manifest_b_bytes)

            surface_a = _run_cli_json(node_a, "status", "shared")
            self.assertEqual(len(surface_a["tasks"]), 1)
            self.assertEqual(len(surface_a["notifications"]), 1)
            surface_task_a = surface_a["tasks"][0]
            self.assertEqual(surface_task_a["task_id"], task_a["task_id"])
            self.assertEqual(surface_task_a["state"], "completed")
            self.assertEqual(surface_task_a["result"]["body"], "Findings: A.")
            self.assertEqual(surface_task_a["worker"], "dot")
            self.assertEqual(surface_a["notifications"][0]["id"], notice_a["id"])
            self.assertEqual(surface_a["batch_id"], "shared")
            remote_a = _run_cli_json(node_a, "remote", "status")
            self.assertTrue(remote_a["server_confirmed"])
            self.assertEqual(remote_a["node_id"], connected_a["node_id"])
            self.assertEqual(remote_a["hub_id"], connected_a["hub_id"])
            self.assertEqual(remote_a["origin"], case.n_origin)

            async def read_b_surface():
                async with Client(_stdio_params(node_b), mode="legacy") as client:
                    status = await client.call_tool(
                        "bridge_batch_status", {"batch_id": "shared"},
                    )
                    if status.is_error:
                        raise AssertionError(status.content)
                    document = status.structured_content
                    self.assertEqual(document["batch_id"], "shared")
                    self.assertEqual(len(document["tasks"]), 1)
                    self.assertEqual(len(document["notifications"]), 1)
                    surface_task_b = document["tasks"][0]
                    self.assertEqual(surface_task_b["task_id"], task_b["task_id"])
                    self.assertNotEqual(surface_task_b["task_id"], task_a["task_id"])
                    self.assertEqual(surface_task_b["state"], "completed")
                    self.assertEqual(surface_task_b["result"]["body"], "Findings: B.")
                    self.assertEqual(surface_task_b["worker"], "dot")
                    self.assertEqual(document["notifications"][0]["id"], notice_b["id"])

                    replay = await client.call_tool("bridge_batch_send", send_args)
                    if replay.is_error:
                        raise AssertionError(replay.content)
                    self.assertEqual(
                        replay.structured_content["notification"]["id"], notice_b["id"],
                    )

                    bad_destination = json.loads(json.dumps(send_args))
                    bad_destination["destination"]["node_id"] = "node-not-enrolled"
                    rejected = await client.call_tool("bridge_batch_send", bad_destination)
                    self.assertTrue(rejected.is_error)

                    after = await client.call_tool(
                        "bridge_batch_status", {"batch_id": "shared"},
                    )
                    if after.is_error:
                        raise AssertionError(after.content)
                    self.assertEqual(len(after.structured_content["tasks"]), 1)
                    self.assertEqual(len(after.structured_content["notifications"]), 1)

            asyncio.run(read_b_surface())

            replay_a = _run_cli_json(*case.submit_args(node_a, work_a, digest_a))
            self.assertEqual(replay_a["notification"]["id"], notice_a["id"])
            self.assertEqual(case.node_generations(), {
                connected_a["node_id"]: 3,
                connected_b["node_id"]: 3,
            })
            self.assertEqual(case.invitation_count(), invites_before)

            rejected_worker = _run_cli_raw(*case.submit_args(
                node_a, work_a, digest_a, worker="other",
            ), json_errors=True)
            self.assertEqual(rejected_worker.returncode, 2, rejected_worker.stderr)
            self.assertEqual(json.loads(rejected_worker.stderr)["error"]["code"], "INVALID_SUBMISSION")

            original_bytes = task_file_a.read_bytes()
            try:
                task_file_a.write_bytes(original_bytes + b" ")
                rejected_bytes = _run_cli_raw(*case.submit_args(
                    node_a, work_a, digest_a,
                ), json_errors=True)
                self.assertEqual(rejected_bytes.returncode, 2, rejected_bytes.stderr)
                self.assertEqual(
                    json.loads(rejected_bytes.stderr)["error"]["code"], "INVALID_SUBMISSION",
                )
            finally:
                task_file_a.write_bytes(original_bytes)

            for node, expected in ((node_a, task_a), (node_b, task_b)):
                final = _run_cli_json(node, "status", "shared")
                self.assertEqual(len(final["tasks"]), 1)
                self.assertEqual(len(final["notifications"]), 1)
                self.assertEqual(final["tasks"][0]["task_id"], expected["task_id"])
                self.assertEqual(final["tasks"][0]["result"]["body"],
                                 "Findings: A." if node == node_a else "Findings: B.")
            self.assertEqual(case.node_generations(), {
                connected_a["node_id"]: 3,
                connected_b["node_id"]: 3,
            })


class FailedGateTests(unittest.TestCase):
    def setUp(self):
        if os.name != "posix":
            self.skipTest("failed gate tests require a POSIX host")
        missing = [
            name for name, value in (
                ("openssl", shutil.which("openssl")),
                ("age", AGE),
                ("age-keygen", AGE_KEYGEN),
                ("sshd", SSHD),
                ("sftp", SFTP),
                ("ssh-keygen", SSH_KEYGEN),
            ) if value is None
        ]
        if missing:
            self.skipTest(
                "failed gate tests require openssl, age, age-keygen, sshd, sftp and "
                "ssh-keygen on PATH (missing: " + ", ".join(missing) + ")"
            )

    def test_failed_gate_keeps_legacy_restore_and_stops_retirement(self):
        root = Path(self.enterContext(tempfile.TemporaryDirectory())).resolve()
        os.chmod(root, 0o700)
        used: set[int] = set()
        certdir = root / "certs"
        certdir.mkdir(mode=0o700)
        ca_cert, ca_key = _make_ca(certdir, "ca", "Phase 1 gate CA")
        hub_cert, hub_key = _make_leaf(
            certdir, "hub", ca_cert, ca_key, ["IP:127.0.0.1", "DNS:localhost"],
        )
        port = _port(used)
        origin = f"https://127.0.0.1:{port}"
        hub_dir = root / "hub"
        hub_dir.mkdir(mode=0o700)
        os.chmod(hub_dir, 0o700)
        config = hub_dir / "config.json"
        _write_config(config, {
            "mode": "hub",
            "database": "hub.sqlite3",
            "workers": {"dot": {"token_env": "HUB_TEST_DOT_TOKEN"}},
            "hub": {
                "origin": origin,
                "key_file": "hub.key",
                "listen": {
                    "mode": "direct-tls", "host": "127.0.0.1", "port": port,
                    "tls": {"cert_file": str(hub_cert), "key_file": str(hub_key)},
                },
            },
        })
        created = _run_cli_json(config, "hub", "init-key")
        self.assertEqual(created, {"status": "created"})
        env = {**os.environ, "HUB_TEST_DOT_TOKEN": "token-" + "a" * 40}
        hub = _HubServer(root, config, port, env=env)
        hub.start()
        try:
            node_configs = {}
            nodes = {}
            for name in ("a", "b"):
                invite_path = root / f"invite-{name}.txt"
                _run_cli_json(
                    config, "hub", "invite", "--ttl", "120", "--output", str(invite_path),
                    env=env,
                )
                node_dir = root / f"node-{name}"
                node_dir.mkdir(mode=0o700)
                os.chmod(node_dir, 0o700)
                node_config = node_dir / "config.json"
                _write_remote_config(node_config, origin=origin, ca_file=ca_cert)
                connected = _run_cli_json(
                    node_config, "remote", "connect",
                    stdin=invite_path.read_text(encoding="utf-8"),
                )
                node_configs[name] = node_config
                nodes[name] = connected

            task = Task(
                task_version=2, project="Phase 1 gate",
                instruction="Keep the original accepted task.",
                model="gpt-6.3-astra", effort="high", allowed_paths=["main.py"],
                artifacts={"main.py": "value = 1\n"},
            )
            task_file = root / "task.json"
            _write_private(task_file, task.model_dump_json())
            dispatched = _run_cli_json(
                node_configs["b"], "dispatch", "original", "--worker", "dot",
                "--channel", "none", "--task", str(task_file),
            )
            self.assertEqual(dispatched["batch_id"], "original")
            original_status = _run_cli_json(node_configs["b"], "status", "original")
            original_task_id = original_status["tasks"][0]["task_id"]
            self.assertEqual(original_status["tasks"][0]["state"], "queued")
            hub_id = nodes["a"]["hub_id"]
            self.assertEqual(nodes["b"]["hub_id"], hub_id)

            hub.stop()
            cli_launcher = _write_cli_launcher(root)
            hub_identity, hub_recipient = _make_age_identity(root, "hub")
            _dispatcher_identity, dispatcher_recipient = _make_age_identity(
                root, "dispatcher",
            )
            hub_policy = root / "hub-policy.json"
            _write_private(hub_policy, json.dumps({
                "role": "hub",
                "hub_recipient": hub_recipient,
                "dispatcher_recipient": dispatcher_recipient,
                "config_file": str(config),
                "expected_hub_id": hub_id,
                "expected_origin": origin,
                "max_bytes": 64 * 1024 * 1024,
            }))
            export_base = root / "export"
            export_base.mkdir(mode=0o700)
            os.chmod(export_base, 0o700)
            export_root = export_base / "hub"
            export_root.mkdir(mode=0o755)
            os.chmod(export_root, 0o755)
            stage_parent = root / "stage"
            stage_parent.mkdir(mode=0o700)
            os.chmod(stage_parent, 0o700)
            stage_root = stage_parent / "hub"
            stage_root.mkdir(mode=0o700)
            os.chmod(stage_root, 0o700)
            runtime_parent = root / "run"
            runtime_parent.mkdir(mode=0o700)
            os.chmod(runtime_parent, 0o700)
            runtime_dir = runtime_parent / "bb-capture-hub"
            runtime_dir.mkdir(mode=0o700)
            os.chmod(runtime_dir, 0o700)

            capture_output = io.StringIO()
            with redirect_stdout(capture_output):
                capture_code = archive.run_capture(
                    "hub", policy_path=hub_policy, cli=str(cli_launcher),
                    age_bin=AGE, export_root=export_root, stage_root=stage_root,
                    runtime_dir=runtime_dir,
                )
            self.assertEqual(capture_code, archive.EXIT_OK, capture_output.getvalue())
            self.assertEqual(capture_output.getvalue(), "role=hub step=capture result=ok\n")
            export_head = (export_root / "published" / "current").read_bytes()
            export_descriptor = archive.parse_descriptor(export_head, role="hub")
            export_object = (
                export_root / "published" / "objects" / f"{export_descriptor.digest}.age"
            )
            self.assertTrue(export_object.is_file())

            mirror_policy = root / "mirror-policy.json"
            _write_policy(mirror_policy, max_bytes=64 * 1024 * 1024)
            mirror_state = root / "mirror-state"
            _initialize_store(mirror_state / "hub")
            ssh_config = root / "ssh_config"
            with patch(
                "tests.test_phase1_archive._free_port", side_effect=lambda: _port(used),
            ):
                with LocalSshd(root) as sshd:
                    sshd.write_ssh_config(ssh_config)
                    pull_code, pull_output = _run_pull(
                        "hub", state_root=mirror_state, policy=mirror_policy,
                        ssh_config=ssh_config,
                        remote_published=export_root / "published", timeout=10,
                    )
            self.assertEqual(pull_code, archive.EXIT_OK, pull_output)
            self.assertEqual(pull_output, "role=hub step=pull result=ok\n")
            mirror_head = (mirror_state / "hub" / "current").read_bytes()
            mirror_descriptor = archive.parse_descriptor(mirror_head, role="hub")
            self.assertEqual(mirror_descriptor.digest, export_descriptor.digest)
            self.assertEqual(mirror_descriptor.size, export_descriptor.size)
            mirror_object = (
                mirror_state / "hub" / "objects" / f"{mirror_descriptor.digest}.age"
            )
            self.assertTrue(mirror_object.is_file())

            recovered_root = root / "recovered"
            recovered_root.mkdir(mode=0o700)
            os.chmod(recovered_root, 0o700)
            recovered_hub = recovered_root / "hub"
            unpack_output = io.StringIO()
            with redirect_stdout(unpack_output):
                unpack_code = archive.run_unpack(
                    [
                        "unpack", "hub", "--archive", str(mirror_object),
                        "--identity", str(hub_identity), "--out", str(recovered_hub),
                    ],
                    age_bin=AGE,
                )
            self.assertEqual(unpack_code, archive.EXIT_OK, unpack_output.getvalue())
            self.assertEqual(unpack_output.getvalue(), "role=hub step=unpack result=ok\n")
            snapshot = recovered_hub / "snapshot"
            self.assertTrue((snapshot / "hub.sqlite3").is_file())
            self.assertTrue((snapshot / "manifest.json").is_file())
            snapshot_manifest = (snapshot / "manifest.json").read_bytes()
            snapshot_image = (snapshot / "hub.sqlite3").read_bytes()
            snapshot_manifest_digest = hashlib.sha256(snapshot_manifest).hexdigest()
            snapshot_image_digest = hashlib.sha256(snapshot_image).hexdigest()
            original_key = hub_dir / "hub.key"
            original_key_digest = hashlib.sha256(original_key.read_bytes()).hexdigest()

            hub.start()
            revoked = _run_cli_json(config, "hub", "revoke", nodes["a"]["node_id"], env=env)
            self.assertEqual(revoked["state"], "revoked")
            a_status = _run_cli_raw(node_configs["a"], "remote", "status")
            self.assertEqual(a_status.returncode, 1)
            self.assertEqual(json.loads(a_status.stdout)["error"], "REMOTE_AUTH_REJECTED")
            b_status = _run_cli_json(node_configs["b"], "remote", "status")
            self.assertTrue(b_status["server_confirmed"])
            self.assertEqual(b_status["node_id"], nodes["b"]["node_id"])

            # 1. A failed Hub restore (tampered snapshot image) publishes nothing.
            bad_snapshot = root / "bad-snapshot"
            shutil.copytree(snapshot, bad_snapshot)
            bad_image = bad_snapshot / "hub.sqlite3"
            bytes_image = bad_image.read_bytes()
            bad_image.write_bytes(bytes_image[:-1] + bytes([bytes_image[-1] ^ 0xFF]))
            os.chmod(bad_image, 0o600)
            bad_stage = root / "stage-bad"
            failed_restore = _run_cli_raw(
                config, "hub", "restore", "--from", str(bad_snapshot),
                "--stage", str(bad_stage), "--expected-hub-id", hub_id,
                "--expected-origin", origin, "--check-only",
                json_errors=True, env=env,
            )
            self.assertNotEqual(failed_restore.returncode, 0)
            self.assertTrue(failed_restore.stderr.strip())
            self.assertFalse(bad_stage.exists())

            # 2. A missing store key cannot open or authenticate a restore.
            missing_dir = root / "missing-key"
            missing_dir.mkdir(mode=0o700)
            os.chmod(missing_dir, 0o700)
            document = json.loads(config.read_text(encoding="utf-8"))
            document["database"] = str(missing_dir / "hub.sqlite3")
            document["hub"]["key_file"] = str(missing_dir / "missing.key")
            missing_config = missing_dir / "config.json"
            _write_private(missing_config, json.dumps(document))
            missing_stage = root / "stage-missing-key"
            missing_restore = _run_cli_raw(
                missing_config, "hub", "restore", "--from", str(snapshot),
                "--stage", str(missing_stage), "--expected-hub-id", hub_id,
                "--expected-origin", origin, "--check-only",
                json_errors=True, env=env,
            )
            self.assertNotEqual(missing_restore.returncode, 0)
            self.assertEqual(
                json.loads(missing_restore.stderr)["error"]["code"], "HUB_KEY_MISSING",
            )
            self.assertFalse(missing_stage.exists())

            # 3. Restoring the pre-revocation snapshot without the ledger exposes stale A.
            stale_stage = root / "stage-stale"
            stale = _run_cli_json(
                config, "hub", "restore", "--from", str(snapshot),
                "--stage", str(stale_stage), "--expected-hub-id", hub_id,
                "--expected-origin", origin, "--check-only", env=env,
            )
            self.assertEqual(stale["status"], "checked")
            self.assertFalse(stale_stage.exists())
            stale_nodes = {row["node_id"]: row["state"] for row in stale["nodes"]}
            self.assertEqual(stale_nodes[nodes["a"]["node_id"]], "active")
            self.assertEqual(stale_nodes[nodes["b"]["node_id"]], "active")

            # Retained-generation restore with the recorded revocation succeeds separately.
            check_revoked = root / "stage-check-revoked"
            checked = _run_cli_json(
                config, "hub", "restore", "--from", str(snapshot),
                "--stage", str(check_revoked), "--expected-hub-id", hub_id,
                "--expected-origin", origin, "--revoke-node", nodes["a"]["node_id"],
                "--check-only", env=env,
            )
            self.assertEqual(checked["status"], "checked")
            self.assertFalse(check_revoked.exists())

            restored_stage = root / "stage-restored"
            restored = _run_cli_json(
                config, "hub", "restore", "--from", str(snapshot),
                "--stage", str(restored_stage), "--expected-hub-id", hub_id,
                "--expected-origin", origin, "--revoke-node", nodes["a"]["node_id"],
                env=env,
            )
            self.assertEqual(restored["status"], "staged")
            restored_nodes = {row["node_id"]: row["state"] for row in restored["nodes"]}
            self.assertEqual(restored_nodes[nodes["a"]["node_id"]], "revoked")
            self.assertEqual(restored_nodes[nodes["b"]["node_id"]], "active")
            self.assertTrue((restored_stage / "hub.sqlite3").is_file())
            self.assertTrue((restored_stage / "maintenance.json").is_file())
            staged_doc = json.loads(config.read_text(encoding="utf-8"))
            staged_doc["database"] = str(restored_stage / "hub.sqlite3")
            staged_doc["hub"]["key_file"] = str(hub_dir / "hub.key")
            staged_config = root / "staged-config.json"
            _write_private(staged_config, json.dumps(staged_doc))
            staged_nodes = {
                row["node_id"]: row["state"]
                for row in _run_cli_json(staged_config, "hub", "nodes", env=env)
            }
            self.assertEqual(staged_nodes[nodes["a"]["node_id"]], "revoked")
            self.assertEqual(staged_nodes[nodes["b"]["node_id"]], "active")
            staged_store = open_hub(
                str(restored_stage / "hub.sqlite3"), key_source=str(original_key),
            )
            staged_status = HubQueue(
                staged_store, nodes["b"]["node_id"],
            ).status("original")
            self.assertEqual(
                [task["task_id"] for task in staged_status["tasks"]], [original_task_id],
            )
            self.assertEqual(staged_status["tasks"][0]["state"], "queued")
            self.assertEqual(staged_status["tasks"][0]["worker"], "dot")

            self.assertTrue((snapshot / "hub.sqlite3").is_file())
            self.assertTrue((snapshot / "manifest.json").is_file())
            self.assertEqual(
                hashlib.sha256((snapshot / "manifest.json").read_bytes()).hexdigest(),
                snapshot_manifest_digest,
            )
            self.assertEqual(
                hashlib.sha256((snapshot / "hub.sqlite3").read_bytes()).hexdigest(),
                snapshot_image_digest,
            )
            self.assertEqual(
                hashlib.sha256(original_key.read_bytes()).hexdigest(), original_key_digest,
            )

            # No retirement occurred: the original Hub, its retained credential and accepted
            # task are still available; the revoked node remains denied.
            current_a = _run_cli_raw(node_configs["a"], "remote", "status")
            self.assertEqual(current_a.returncode, 1)
            self.assertEqual(json.loads(current_a.stdout)["error"], "REMOTE_AUTH_REJECTED")
            current_b = _run_cli_json(node_configs["b"], "remote", "status")
            self.assertTrue(current_b["server_confirmed"])
            self.assertEqual(current_b["node_id"], nodes["b"]["node_id"])
            self.assertEqual(current_b["hub_id"], hub_id)
            # Node A is revoked; inspect the original queue without resurrecting its access.
            original_nodes = {
                row["node_id"]: row["state"]
                for row in _run_cli_json(config, "hub", "nodes", env=env)
            }
            self.assertEqual(original_nodes[nodes["a"]["node_id"]], "revoked")
            self.assertEqual(original_nodes[nodes["b"]["node_id"]], "active")
            retained = _run_cli_json(node_configs["b"], "status", "original")
            self.assertEqual(retained["tasks"][0]["task_id"], original_task_id)
            self.assertEqual(retained["tasks"][0]["state"], "queued")
        finally:
            hub.stop()


class CopiedKitTests(unittest.TestCase):
    def setUp(self):
        if os.name != "posix":
            self.skipTest("copied kit template checks require a POSIX host")
        missing = [
            name for name in ("nginx", "sshd", "ssh", "ssh-keygen")
            if shutil.which(name) is None
        ]
        if missing:
            self.skipTest("copied kit template checks require nginx, sshd, ssh and ssh-keygen on PATH "
                          "(missing: " + ", ".join(missing) + ")")

    def test_copied_kit_renders_and_runs(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp).resolve()
            os.chmod(root, 0o700)
            bundle = _copy_skill(root, "setup-babojubus-hub")
            assets = bundle / "assets" / "hardened-host"
            self.assertTrue(assets.is_dir())

            named_assets: set[str] = set()
            for guide in (bundle / "SKILL.md", *sorted((bundle / "references").glob("*.md"))):
                text = guide.read_text(encoding="utf-8")
                named_assets.update(re.findall(r"assets/hardened-host/([A-Za-z0-9@._-]+)", text))
            self.assertTrue(named_assets)
            for name in sorted(named_assets):
                with self.subTest(asset=name):
                    self.assertTrue((assets / name).is_file(), f"Missing copied asset {name}")

            used: set[int] = set()
            certdir = root / "certs"
            certdir.mkdir(mode=0o700)
            ca_cert, ca_key = _make_ca(certdir, "ca", "Copied kit CA")
            front_cert, front_key = _make_leaf(
                certdir, "front", ca_cert, ca_key, ["DNS:hub.example.invalid"],
            )
            backend_port = _port(used)
            front_port = _port(used)

            # nginx -t on the rendered public ingress template.
            nginx_conf = assets / "public.nginx.conf"
            rendered = nginx_conf.read_text(encoding="utf-8")
            rendered = rendered.replace(
                "listen <W-port>", f"listen 127.0.0.1:{front_port}",
            )
            rendered = rendered.replace("<W-host>", "hub.example.invalid")
            rendered = rendered.replace("<W-authority>", "hub.example.invalid")
            rendered = rendered.replace("<public-chain>", str(front_cert))
            rendered = rendered.replace("<public-key>", str(front_key))
            rendered = rendered.replace("<verified-backend-DNS-SAN>", "hub.example.invalid")
            rendered = rendered.replace("<backend-ca>", str(ca_cert))
            rendered = rendered.replace(
                "proxy_pass https://127.0.0.1:8743;",
                f"proxy_pass https://127.0.0.1:{backend_port};",
            )
            nginx_dir = root / "nginx-check"
            nginx_dir.mkdir(mode=0o700)
            for name in ("client_body", "proxy", "fastcgi", "uwsgi", "scgi"):
                (nginx_dir / name).mkdir(mode=0o700)
            wrapper = (
                "daemon off;\n"
                f"pid {nginx_dir / 'nginx.pid'};\n"
                f"error_log {nginx_dir / 'error.log'} emerg;\n"
                "events {}\n"
                "http {\n"
                f"    client_body_temp_path {nginx_dir / 'client_body'};\n"
                f"    proxy_temp_path {nginx_dir / 'proxy'};\n"
                f"    fastcgi_temp_path {nginx_dir / 'fastcgi'};\n"
                f"    uwsgi_temp_path {nginx_dir / 'uwsgi'};\n"
                f"    scgi_temp_path {nginx_dir / 'scgi'};\n"
                "    access_log off;\n"
                f"{rendered}\n"
                "}\n"
            )
            nginx_config = nginx_dir / "nginx.conf"
            nginx_config.write_text(wrapper, encoding="utf-8")
            nginx_test = subprocess.run(
                [shutil.which("nginx"), "-t", "-p", str(nginx_dir), "-c", str(nginx_config)],
                capture_output=True, text=True, timeout=30,
            )
            self.assertEqual(nginx_test.returncode, 0, nginx_test.stderr)

            # sshd -t and ssh -G on the rendered SSH fragments.
            host_key = root / "host-key"
            keygen = subprocess.run(
                [shutil.which("ssh-keygen"), "-q", "-t", "ed25519", "-N", "", "-f", str(host_key)],
                capture_output=True, text=True, timeout=30,
            )
            self.assertEqual(keygen.returncode, 0, keygen.stderr)
            authorized_dir = root / "authorized"
            authorized_dir.mkdir(mode=0o700)
            ssh_port = _port(used)
            permit_port = _port(used)

            def sshd_check(name: str, fragment: str, *, match_user: bool) -> None:
                directory = root / f"sshd-{name}"
                directory.mkdir(mode=0o700)
                config_path = directory / "sshd_config"
                prefix = [
                    f"Port {ssh_port}",
                    "ListenAddress 127.0.0.1",
                    f"HostKey {host_key}",
                    f"PidFile {directory / 'sshd.pid'}",
                    "UsePAM no",
                    "StrictModes no",
                    "LogLevel ERROR",
                    "Subsystem sftp internal-sftp",
                ]
                text = fragment.replace(
                    "/etc/ssh/bb-authorized/%u", str(authorized_dir / "%u"),
                ).replace("127.0.0.1:8743", f"127.0.0.1:{permit_port}")
                if match_user:
                    user = pwd.getpwuid(os.getuid()).pw_name
                    text = text.replace("bb-fetch-hub", user)
                config_path.write_text("\n".join([*prefix, text]) + "\n", encoding="utf-8")
                result = subprocess.run(
                    [shutil.which("sshd"), "-t", "-f", str(config_path)],
                    capture_output=True, text=True, timeout=30,
                )
                self.assertEqual(result.returncode, 0, result.stderr)

            tunnel_fragment = (assets / "tunnel.sshd.conf").read_text(encoding="utf-8")
            sshd_check("tunnel", tunnel_fragment, match_user=False)
            export_fragment = (assets / "export.sshd.conf").read_text(encoding="utf-8")
            sshd_check("export", export_fragment, match_user=True)

            tunnel_config = (assets / "tunnel.ssh_config").read_text(encoding="utf-8")
            tunnel_config = tunnel_config.replace(
                "127.0.0.1:8743", f"127.0.0.1:{permit_port}",
            )
            tunnel_config_path = root / "tunnel.ssh_config"
            tunnel_config_path.write_text(tunnel_config, encoding="utf-8")
            os.chmod(tunnel_config_path, 0o600)
            tunnel_ssh = subprocess.run(
                [shutil.which("ssh"), "-G", "-F", str(tunnel_config_path), "bb-node-path"],
                capture_output=True, text=True, timeout=30,
            )
            self.assertEqual(tunnel_ssh.returncode, 0, tunnel_ssh.stderr)
            self.assertIn(
                f"localforward [127.0.0.2]:443 [127.0.0.1]:{permit_port}", tunnel_ssh.stdout,
            )

            mirror_config = (assets / "mirror.ssh_config").read_text(encoding="utf-8")
            mirror_config = (
                mirror_config.replace("<hub-source-ssh-host>", "127.0.0.1")
                .replace("<dispatcher-source-ssh-host>", "127.0.0.1")
            )
            mirror_config_path = root / "mirror.ssh_config"
            mirror_config_path.write_text(mirror_config, encoding="utf-8")
            os.chmod(mirror_config_path, 0o600)
            for alias in ("bb-export-hub", "bb-export-dispatcher"):
                result = subprocess.run(
                    [shutil.which("ssh"), "-G", "-F", str(mirror_config_path), alias],
                    capture_output=True, text=True, timeout=30,
                )
                self.assertEqual(result.returncode, 0, result.stderr)
                self.assertIn("clearallforwardings yes", result.stdout)

            # systemd-analyze verify works unprivileged when the tool is present.
            systemd_analyze = shutil.which("systemd-analyze")
            if systemd_analyze is not None:
                unit_dir = root / "units"
                unit_dir.mkdir(mode=0o700)
                stub = unit_dir / "babojubus"
                stub.write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
                stub.chmod(0o755)
                window_stub = unit_dir / "window"
                shutil.copyfile(assets / "window", window_stub)
                window_stub.chmod(0o755)
                units = {}
                probe = unit_dir / "probe.service"
                probe.write_text(
                    "[Unit]\nDescription=Probe\n[Service]\nType=oneshot\nExecStart=/bin/true\n",
                    encoding="utf-8",
                )
                probe_result = subprocess.run(
                    [systemd_analyze, "verify", "--man=no", str(probe)],
                    capture_output=True, text=True, timeout=60,
                )
                if probe_result.returncode == 0:
                    for name in (
                        "hub.service", "hub-window.service", "hub-window.timer",
                        "capture@.service", "dispatcher-capture.timer",
                        "mirror@.service", "mirror@.timer", "tunnel.service",
                    ):
                        text = (assets / name).read_text(encoding="utf-8")
                        text = text.replace("/opt/bb/bin/babojubus", str(stub))
                        text = text.replace("/usr/local/libexec/bb/window", str(window_stub))
                        path = unit_dir / name
                        path.write_text(text, encoding="utf-8")
                        units[name] = path
                    for name, path in units.items():
                        with self.subTest(unit=name):
                            result = subprocess.run(
                                [systemd_analyze, "verify", "--man=no", str(path)],
                                capture_output=True, text=True, timeout=60,
                            )
                            self.assertEqual(result.returncode, 0, result.stderr)
                    for name in ("capture@hub-preflight.conf", "capture@dispatcher.conf"):
                        text = (assets / "capture@.service").read_text(encoding="utf-8")
                        dropin = (assets / name).read_text(encoding="utf-8")
                        if name == "capture@dispatcher.conf":
                            user = pwd.getpwuid(os.getuid()).pw_name
                            group = grp.getgrgid(os.getgid()).gr_name
                            dispatcher_dir = root / "dispatcher"
                            dispatcher_dir.mkdir(mode=0o700)
                            os.chmod(dispatcher_dir, 0o700)
                            known_hosts = root / "known-hosts"
                            known_hosts.write_text("host ssh-ed25519 AAAA\n", encoding="utf-8")
                            dispatcher_config = dispatcher_dir / "config.json"
                            dispatcher_config.write_text(
                                '{"workers": {"dot": {}}}\n', encoding="utf-8",
                            )
                            profiles_file = root / "profiles.json"
                            profiles_file.write_text(
                                '{"version": 2, "profiles": {}}\n', encoding="utf-8",
                            )
                            dropin = (
                                dropin.replace("<dispatcher-user>", user)
                                .replace("<dispatcher-group>", group)
                                .replace("<config-dir>", str(dispatcher_dir))
                                .replace("<dispatcher-uid>", str(os.getuid()))
                                .replace("<dispatcher-gid>", str(os.getgid()))
                                .replace("<absolute-config>", str(dispatcher_config))
                                .replace("<absolute-known-hosts>", str(known_hosts))
                                .replace("<absolute-profiles>", str(profiles_file))
                                .replace("<absolute-ca>", str(ca_cert))
                            )
                        for line in dropin.splitlines():
                            if line.strip() and not line.lstrip().startswith("#"):
                                self.assertNotRegex(
                                    line, r"<[^>]+>",
                                    f"Unrendered placeholder in {name}: {line}",
                                )
                        merged = unit_dir / f"bb-{name.replace('.conf', '.service')}"
                        merged.write_text(text + "\n" + dropin, encoding="utf-8")
                        with self.subTest(dropin=name):
                            result = subprocess.run(
                                [systemd_analyze, "verify", "--man=no", str(merged)],
                                capture_output=True, text=True, timeout=60,
                            )
                            self.assertEqual(result.returncode, 0, result.stderr)

            # The copied helper scripts run standalone with documented invalid-argument exits.
            archive_script = assets / "archive.py"
            archive_run = subprocess.run(
                [sys.executable, "-I", str(archive_script)],
                capture_output=True, text=True, timeout=30,
            )
            self.assertEqual(archive_run.returncode, 2)
            self.assertEqual(archive_run.stdout, "role=hub step=args result=invalid\n")
            window_script = assets / "window"
            window_run = subprocess.run(
                [sys.executable, "-I", str(window_script)],
                capture_output=True, text=True, timeout=30,
            )
            self.assertEqual(window_run.returncode, 2)
            self.assertEqual(window_run.stdout, "role=hub step=args result=invalid\n")


class DispatcherCaptureRenewalTests(unittest.TestCase):
    def setUp(self):
        if os.name != "posix":
            self.skipTest("dispatcher capture checks require a POSIX host")
        missing = [
            name for name, value in (
                ("age", AGE), ("age-keygen", AGE_KEYGEN), ("openssl", shutil.which("openssl")),
            ) if value is None
        ]
        if missing:
            self.skipTest(
                "dispatcher capture checks require age, age-keygen and openssl on PATH (missing: "
                + ", ".join(missing) + ")"
            )
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory())).resolve()
        os.chmod(self.root, 0o700)
        bundle = _copy_skill(self.root, "setup-babojubus-hub")
        assets = bundle / "assets" / "hardened-host"
        spec = importlib.util.spec_from_file_location(
            "copied_phase1_archive_renewal", assets / "archive.py",
        )
        self.archive = importlib.util.module_from_spec(spec)
        sys.modules[spec.name] = self.archive
        spec.loader.exec_module(self.archive)
        self.cli = _write_cli_launcher(self.root)
        self.hub_identity, self.hub_recipient = _make_age_identity(self.root, "hub")
        self.dispatcher_identity, self.dispatcher_recipient = _make_age_identity(
            self.root, "dispatcher",
        )
        certdir = self.root / "certs"
        certdir.mkdir(mode=0o700)
        ca_cert, _ = _make_ca(certdir, "ca", "Dispatcher Capture CA")
        directory = self.root / "dispatcher"
        directory.mkdir(mode=0o700)
        os.chmod(directory, 0o700)
        ca_path = directory / "node-ca.pem"
        _write_private(ca_path, ca_cert.read_text(encoding="ascii"))
        profiles_path = directory / "profiles.json"
        self.profiles_bytes = json.dumps({
            "version": 2,
            "profiles": {"dispatcher-review": {"model": "custom-model-v2", "effort": "medium"}},
        }).encode("utf-8")
        _write_private(profiles_path, self.profiles_bytes.decode("utf-8"))
        known_path = directory / "ssh-known-hosts"
        self.known_bytes = (
            "hub.example.invalid ssh-ed25519 "
            + __import__("base64").b64encode(b"synthetic-public-host-key").decode("ascii")
            + "\n"
        ).encode("ascii")
        _write_private(known_path, self.known_bytes.decode("ascii"))
        self.credential_sentinel = _credential("A")
        self.candidate_sentinel = _credential("B")
        self.lock_marker = b"RENEWAL-LOCK-MARKER-SENTINEL"
        self.config_path = directory / "config.json"
        self.config_document = {
            "mode": "remote",
            "remote": {
                "origin": "https://hub.example.test",
                "ca_file": "node-ca.pem",
                "credential_file": ".node-credential",
            },
        }
        _write_config(self.config_path, self.config_document)
        self.credential_path = directory / ".node-credential"
        _write_private(self.credential_path, json.dumps({
            "version": 1, "config": str(self.config_path), "origin": "https://hub.example.test",
            "hub_id": "hub_example", "node_id": "node_example",
            "credential": self.credential_sentinel,
        }))
        self.state_path = directory / "..node-credential.renewal"
        _write_private(self.state_path, json.dumps({
            "v": 1, "state": "intent", "config": str(self.config_path),
            "origin": "https://hub.example.test", "hub_id": "hub_example",
            "node_id": "node_example", "from_generation": 1,
            "old_tag": hashlib.sha256(self.credential_sentinel.encode()).hexdigest(),
            "candidate": self.candidate_sentinel,
        }))
        self.lock_path = directory / ".babojubus-credential.lock"
        _write_private(self.lock_path, self.lock_marker.decode("ascii"))
        self.ca_path = ca_path
        self.known_path = known_path
        self.profiles_path = profiles_path
        self.policy_path = self.write_policy("dispatcher", {
            "role": "dispatcher",
            "hub_recipient": self.hub_recipient,
            "dispatcher_recipient": self.dispatcher_recipient,
            "config_file": str(self.config_path),
            "known_hosts_file": str(self.known_path),
            "profiles_file": str(self.profiles_path),
            "ca_file": str(self.ca_path),
        })

    def write_policy(self, name: str, payload: dict) -> Path:
        path = self.root / f"{name}-policy.json"
        _write_private(path, json.dumps(payload))
        return path

    def run_capture(self, policy: Path, name: str):
        export_parent = self.root / f"export-{name}"
        export_parent.mkdir(mode=0o700)
        os.chmod(export_parent, 0o700)
        export = export_parent / "dispatcher"
        export.mkdir(mode=0o755)
        stage_parent = self.root / f"stage-{name}"
        stage_parent.mkdir(mode=0o700)
        os.chmod(stage_parent, 0o700)
        stage = stage_parent / "dispatcher"
        stage.mkdir(mode=0o700)
        runtime_parent = self.root / f"run-{name}"
        runtime_parent.mkdir(mode=0o700)
        os.chmod(runtime_parent, 0o700)
        runtime = runtime_parent / "bb-capture-dispatcher"
        runtime.mkdir(mode=0o700)
        output = io.StringIO()
        with redirect_stdout(output):
            code = self.archive.run_capture(
                "dispatcher", policy_path=policy, cli=str(self.cli), age_bin=AGE,
                export_root=export, stage_root=stage, runtime_dir=runtime,
                window_enabled=self.root / "window-enabled",
            )
        return code, output.getvalue(), export

    def test_capture_never_archives_renewal_state(self):
        import fcntl

        descriptor = os.open(self.lock_path, os.O_RDWR)
        try:
            fcntl.flock(descriptor, fcntl.LOCK_EX | fcntl.LOCK_NB)
            code, output, export = self.run_capture(self.policy_path, "valid")
            self.assertEqual(code, self.archive.EXIT_OK, output)
            self.assertEqual(output, "role=dispatcher step=capture result=ok\n")
            descriptor_bytes = (export / "published" / "current").read_bytes()
            parsed = self.archive.parse_descriptor(descriptor_bytes, role="dispatcher")
            archive_path = export / "published" / "objects" / f"{parsed.digest}.age"
            members, contents = _decrypt_archive(archive_path, self.dispatcher_identity)
            self.assertEqual(
                sorted(info.name for info in members),
                ["node-ca.pem", "node-config.json", "profiles.json", "ssh-known-hosts"],
            )
            self.assertTrue(all(info.isfile() for info in members))
            combined = b"".join(contents.values())
            for marker in (
                self.credential_sentinel.encode(), self.candidate_sentinel.encode(),
                self.lock_marker, b"RENEWAL-LOCK-MARKER-SENTINEL",
                b"old_tag", b"intent",
            ):
                self.assertNotIn(marker, combined)
            self.assertTrue(self.credential_path.exists())
            self.assertTrue(self.state_path.exists())
            self.assertEqual(self.lock_path.read_bytes(), self.lock_marker)
        finally:
            fcntl.flock(descriptor, fcntl.LOCK_UN)
            os.close(descriptor)

        # Primary, lock, renewal state and their aliases are refused as inputs.
        alias_root = self.root / "aliases"
        alias_root.mkdir(mode=0o700)
        hard_profiles = alias_root / "hard-profiles.json"
        os.link(self.state_path, hard_profiles)
        symlink_profiles = alias_root / "sym-profiles.json"
        symlink_profiles.symlink_to(self.credential_path)
        hard_known = alias_root / "hard-known"
        os.link(self.lock_path, hard_known)
        symlink_ca = alias_root / "sym-ca.pem"
        symlink_ca.symlink_to(self.lock_path)
        cases = (
            ("direct_primary_profiles", {"profiles_file": str(self.credential_path)}),
            ("direct_state_profiles", {"profiles_file": str(self.state_path)}),
            ("hardlink_state_profiles", {"profiles_file": str(hard_profiles)}),
            ("symlink_primary_profiles", {"profiles_file": str(symlink_profiles)}),
            ("hardlink_lock_known", {"known_hosts_file": str(hard_known)}),
            ("direct_lock_known", {"known_hosts_file": str(self.lock_path)}),
        )
        for name, override in cases:
            with self.subTest(case=name):
                payload = {
                    "role": "dispatcher",
                    "hub_recipient": self.hub_recipient,
                    "dispatcher_recipient": self.dispatcher_recipient,
                    "config_file": str(self.config_path),
                    "known_hosts_file": str(self.known_path),
                    "profiles_file": str(self.profiles_path),
                    "ca_file": str(self.ca_path),
                }
                payload.update(override)
                policy = self.write_policy(name, payload)
                code, output, export = self.run_capture(policy, name)
                self.assertEqual(code, self.archive.EXIT_INVALID, output)
                self.assertFalse((export / "published").exists())

        # A CA input that is a symlink to the credential lock is refused too.
        ca_config_dir = self.root / "alias-ca-config"
        ca_config_dir.mkdir(mode=0o700)
        ca_config = ca_config_dir / "config.json"
        _write_config(ca_config, {"mode": "remote", "remote": {
            "origin": "https://hub.example.test", "ca_file": "alias-ca.pem",
            "credential_file": str(self.credential_path),
        }})
        ca_policy = self.write_policy("symlink-ca", {
            "role": "dispatcher",
            "hub_recipient": self.hub_recipient,
            "dispatcher_recipient": self.dispatcher_recipient,
            "config_file": str(ca_config),
            "known_hosts_file": str(self.known_path),
            "profiles_file": str(self.profiles_path),
            "ca_file": str(symlink_ca),
        })
        code, output, export = self.run_capture(ca_policy, "symlink-ca")
        self.assertEqual(code, self.archive.EXIT_INVALID, output)
        self.assertFalse((export / "published").exists())

        # Missing private state paths are neither created nor probed as members.
        hidden_dir = self.root / "hidden-case"
        hidden_dir.mkdir(mode=0o700)
        private_dir = hidden_dir / "private"
        private_dir.mkdir(mode=0o700)
        os.chmod(private_dir, 0o700)
        hidden_config = hidden_dir / "config.json"
        _write_config(hidden_config, {"mode": "remote", "remote": {
            "origin": "https://hub.example.test", "ca_file": "node-ca.pem",
            "credential_file": "private/credential.json",
        }})
        _write_private(hidden_dir / "node-ca.pem", self.ca_path.read_text(encoding="ascii"))
        hidden_policy = self.write_policy("hidden", {
            "role": "dispatcher",
            "hub_recipient": self.hub_recipient,
            "dispatcher_recipient": self.dispatcher_recipient,
            "config_file": str(hidden_config),
            "known_hosts_file": str(self.known_path),
            "profiles_file": str(self.profiles_path),
            "ca_file": str(hidden_dir / "node-ca.pem"),
        })
        code, output, _ = self.run_capture(hidden_policy, "hidden")
        self.assertEqual(code, self.archive.EXIT_OK, output)
        self.assertEqual(list(private_dir.iterdir()), [])


if __name__ == "__main__":
    unittest.main()
