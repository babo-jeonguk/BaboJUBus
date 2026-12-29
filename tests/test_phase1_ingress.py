"""Exercise the hardened Hub ingress with real nginx, temporary TLS and a local backend."""

import json
import os
from pathlib import Path
import shutil
import signal
import socket
import ssl
import subprocess
import tempfile
import threading
import time
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from unittest.mock import patch

import jwt
import uvicorn
from cryptography.hazmat.primitives.asymmetric import rsa

from babojubus import runtime
from babojubus.configuration.settings import Config
from babojubus.core._node_protocol import ENROLL_PATH, WHOAMI_PATH
from babojubus.dispatch.remote import WORK_PATHS
from babojubus.storage._hub_storage import generate_hub_key


ROOT = Path(__file__).resolve().parents[1]
PUBLIC_NGINX_CONF = ROOT / "skills" / "setup-babojubus-hub" / "assets" / "hardened-host" / "public.nginx.conf"
DISCOVERY_PATH = "/.well-known/oauth-protected-resource/mcp"
NODE_AND_WORK_ROUTES = (
    ("POST", ENROLL_PATH),
    ("GET", WHOAMI_PATH),
    ("GET", "/hub/v1/nodes"),
    *tuple(("POST", path) for path in WORK_PATHS.values()),
)

_CASES = (("shared", False), ("shared", True), ("split", False), ("split", True))


def _credential(marker: str) -> str:
    return "cred_" + marker * 43


def _free_port() -> int:
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def _write_private(path: Path, text: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    os.chmod(path.parent, 0o700)
    path.write_text(text, encoding="utf-8")
    os.chmod(path, 0o600)


def _openssl(root: Path, *args: str) -> None:
    result = subprocess.run(
        ["openssl", *args], cwd=str(root), capture_output=True, text=True, timeout=30,
    )
    if result.returncode != 0:
        raise AssertionError(f"openssl failed: {result.stderr.strip()}")


def _make_ca(root: Path, name: str, subject: str) -> tuple[Path, Path]:
    key = root / f"{name}.key"
    cert = root / f"{name}.crt"
    _openssl(
        root, "req", "-x509", "-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:prime256v1",
        "-nodes", "-sha256", "-days", "2", "-keyout", key.name, "-out", cert.name,
        "-subj", f"/CN={subject}",
        "-addext", "basicConstraints=critical,CA:TRUE",
        "-addext", "keyUsage=critical,keyCertSign,cRLSign",
    )
    os.chmod(key, 0o600)
    return cert, key


def _make_leaf(root: Path, name: str, ca_cert: Path, ca_key: Path, sans: list[str]) -> tuple[Path, Path]:
    key = root / f"{name}.key"
    csr = root / f"{name}.csr"
    cert = root / f"{name}.crt"
    ext = root / f"{name}.ext"
    _openssl(
        root, "req", "-new", "-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:prime256v1",
        "-nodes", "-keyout", key.name, "-out", csr.name, "-subj", f"/CN={name}",
    )
    ext.write_text(
        "basicConstraints=critical,CA:FALSE\n"
        "keyUsage=critical,digitalSignature,keyEncipherment\n"
        "extendedKeyUsage=serverAuth\n"
        f"subjectAltName={','.join(sans)}\n",
        encoding="utf-8",
    )
    _openssl(
        root, "x509", "-req", "-in", csr.name, "-CA", str(ca_cert), "-CAkey", str(ca_key),
        "-CAcreateserial", "-CAserial", f"{name}.srl", "-out", cert.name, "-days", "2",
        "-sha256", "-extfile", ext.name,
    )
    os.chmod(key, 0o600)
    return cert, key


class _Response:
    def __init__(self, status: int, headers: dict[str, str], body: bytes):
        self.status = status
        self.headers = headers
        self.body = body

    def json(self):
        return json.loads(self.body.decode("utf-8"))


def _decode_chunked(body: bytes) -> bytes:
    output = bytearray()
    remaining = body
    while remaining:
        line, separator, rest = remaining.partition(b"\r\n")
        if not separator:
            break
        size = int(line.split(b";", 1)[0], 16)
        if not size:
            break
        output.extend(rest[:size])
        remaining = rest[size + 2:]
    return bytes(output)


def _parse_http(raw: bytes) -> _Response:
    head, _, body = raw.partition(b"\r\n\r\n")
    lines = head.decode("latin-1").split("\r\n")
    if not lines or not lines[0].startswith("HTTP/"):
        raise AssertionError("Expected an HTTP response over TLS.")
    status = int(lines[0].split(None, 2)[1])
    headers: dict[str, str] = {}
    for line in lines[1:]:
        name, separator, value = line.partition(":")
        if not separator:
            continue
        name = name.strip().lower()
        value = value.strip()
        headers[name] = f"{headers[name]}, {value}" if name in headers else value
    if "chunked" in headers.get("transfer-encoding", "").lower():
        body = _decode_chunked(body)
    return _Response(status, headers, body)


def _request_bytes(method: str, target: str, host: str, headers: dict[str, str] | None,
                   body: bytes) -> bytes:
    all_headers = {"Host": host}
    if headers:
        all_headers.update(headers)
    if (body or method.upper() in {"POST", "PUT", "PATCH"}) and not any(
        name.lower() == "content-length" for name in all_headers
    ):
        all_headers["Content-Length"] = str(len(body))
    all_headers.setdefault("Connection", "close")
    head = [f"{method} {target} HTTP/1.1", *(f"{name}: {value}" for name, value in all_headers.items())]
    return ("\r\n".join(head) + "\r\n\r\n").encode("latin-1") + body


def _tls_exchange(port: int, server_hostname: str | None, cafile: Path,
                  request: bytes) -> _Response:
    context = ssl.create_default_context(cafile=str(cafile))
    context.minimum_version = ssl.TLSVersion.TLSv1_2
    with socket.create_connection(("127.0.0.1", port), timeout=5) as sock:
        with context.wrap_socket(sock, server_hostname=server_hostname) as tls:
            tls.sendall(request)
            chunks = []
            while True:
                chunk = tls.recv(65536)
                if not chunk:
                    break
                chunks.append(chunk)
    return _parse_http(b"".join(chunks))


def _assert_tls_rejected(testcase: unittest.TestCase, action) -> None:
    with testcase.assertRaises((ssl.SSLError, OSError)):
        action()


class _RecordingBackend:
    """Minimal local TLS HTTP backend that records every delivered request."""

    def __init__(self, cert: Path, key: Path):
        outer = self
        self.requests: list[dict] = []

        class Handler(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def do_GET(self):
                self._handle()

            def do_POST(self):
                self._handle()

            def do_PUT(self):
                self._handle()

            def _handle(self):
                length = int(self.headers.get("Content-Length", "0") or 0)
                body = self.rfile.read(length) if length else b""
                headers = {name.lower(): value for name, value in self.headers.items()}
                outer.requests.append({
                    "method": self.command, "target": self.path, "headers": headers, "body": body,
                })
                payload = json.dumps({"target": self.path}).encode("utf-8")
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(payload)))
                self.send_header("WWW-Authenticate", 'Bearer realm="ingress-test"')
                self.send_header("Mcp-Session-Id", "session-marker")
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


class _HubBackend:
    """Real Hub ASGI app behind its direct-TLS listener for ingress checks."""

    def __init__(self, root: Path, *, n_origin: str, w_resource_url: str, port: int,
                 cert: Path, key: Path):
        hub_dir = root / "hub"
        hub_dir.mkdir(mode=0o700)
        os.chmod(hub_dir, 0o700)
        generate_hub_key(hub_dir / "hub.key")
        config_path = hub_dir / "hub.json"
        _write_private(config_path, json.dumps({
            "mode": "hub",
            "database": "hub.sqlite3",
            "workers": {"dot": {"oauth_subject": "subject-dot"}},
            "oauth": {
                "issuer": "https://issuer.example.invalid",
                "jwks_url": "https://issuer.example.invalid/jwks",
                "resource_url": w_resource_url,
                "scope": "bridge:worker",
            },
            "hub": {
                "origin": n_origin,
                "key_file": "hub.key",
                "listen": {
                    "mode": "direct-tls",
                    "host": "127.0.0.1",
                    "port": port,
                    "tls": {"cert_file": str(cert), "key_file": str(key)},
                },
            },
        }))
        self.config = Config.load(config_path)
        self.parts = runtime.hub_parts(self.config)
        self.enrollment = self.parts.nodes.redeem(
            self.parts.nodes.issue_invite(ttl=120).invitation,
        )
        self.app = runtime.build_hub_app(self.config, parts=self.parts)
        self.port = port
        server = uvicorn.Server(uvicorn.Config(
            self.app, host="127.0.0.1", port=port, ssl_certfile=str(cert),
            ssl_keyfile=str(key), access_log=False, log_level="error",
            timeout_graceful_shutdown=1,
        ))
        self.server = server
        self.thread = threading.Thread(target=server.run, daemon=True)
        self.thread.start()
        deadline = time.monotonic() + 10
        while time.monotonic() < deadline:
            if server.started:
                return
            if not self.thread.is_alive():
                raise AssertionError("Hub backend exited before readiness.")
            time.sleep(0.02)
        raise AssertionError("Hub backend did not become ready.")

    def close(self):
        self.server.should_exit = True
        self.thread.join(timeout=10)
        if self.thread.is_alive():
            self.server.force_exit = True
            self.thread.join(timeout=5)
        if self.thread.is_alive():
            raise AssertionError("Hub backend did not stop.")


class _IngressFixture:
    def __init__(self, testcase: unittest.TestCase, *, layout: str, nondefault: bool):
        self.testcase = testcase
        self.layout = layout
        self.nondefault = nondefault
        self.temp = tempfile.TemporaryDirectory()
        self.root = Path(self.temp.name).resolve()
        os.chmod(self.root, 0o700)
        self.nginx_port = _free_port()
        self.backend_port = _free_port()
        while self.backend_port == self.nginx_port:
            self.backend_port = _free_port()
        certdir = self.root / "certs"
        certdir.mkdir(mode=0o700)
        os.chmod(certdir, 0o700)
        if layout == "shared":
            self.w_host = "hub.example.invalid"
            self.w_authority = f"{self.w_host}:{self.nginx_port}" if nondefault else self.w_host
            self.n_origin = f"https://{self.w_authority}"
            self.n_host = self.w_host
            self.n_authority = self.w_authority
            backend_sans = [f"DNS:{self.w_host}"]
        else:
            self.w_host = "worker.example.invalid"
            self.w_authority = f"{self.w_host}:{self.nginx_port}" if nondefault else self.w_host
            self.n_origin = f"https://127.0.0.1:{self.backend_port}"
            self.n_host = "127.0.0.1"
            self.n_authority = f"127.0.0.1:{self.backend_port}"
            backend_sans = [f"DNS:{self.w_host}", "IP:127.0.0.1"]
        self.w_resource_url = f"https://{self.w_authority}/mcp"
        self.ca_cert, ca_key = _make_ca(certdir, "ca", "BaboJUBus ingress test CA")
        self.other_ca_cert, _ = _make_ca(certdir, "other-ca", "BaboJUBus other ingress CA")
        front_cert, front_key = _make_leaf(
            certdir, "front", self.ca_cert, ca_key, [f"DNS:{self.w_host}"],
        )
        backend_cert, backend_key = _make_leaf(
            certdir, "backend", self.ca_cert, ca_key, backend_sans,
        )
        wrong_san_cert, wrong_san_key = _make_leaf(
            certdir, "wrong-san", self.ca_cert, ca_key, ["DNS:wrong-backend.example.invalid"],
        )
        missing_ip_cert, missing_ip_key = _make_leaf(
            certdir, "missing-ip", self.ca_cert, ca_key, [f"DNS:{self.w_host}"],
        )
        self.certs = {
            "front_cert": front_cert,
            "front_key": front_key,
            "backend_cert": backend_cert,
            "backend_key": backend_key,
            "wrong_san_cert": wrong_san_cert,
            "wrong_san_key": wrong_san_key,
            "missing_ip_cert": missing_ip_cert,
            "missing_ip_key": missing_ip_key,
        }
        self._objects = []
        self.nginx = None
        self._nginx_count = 0
        self.hub_backend = None

    def __enter__(self):
        return self

    def __exit__(self, *_exc_info):
        try:
            self.stop_nginx()
            for obj in reversed(self._objects):
                try:
                    obj.close()
                except Exception:
                    pass
        finally:
            self.temp.cleanup()
        return False

    def start_recording_backend(self, *, cert: Path | None = None, key: Path | None = None):
        backend = _RecordingBackend(
            cert or self.certs["backend_cert"], key or self.certs["backend_key"],
        )
        self._objects.append(backend)
        return backend

    def start_hub_backend(self):
        backend = _HubBackend(
            self.root, n_origin=self.n_origin, w_resource_url=self.w_resource_url,
            port=self.backend_port, cert=self.certs["backend_cert"],
            key=self.certs["backend_key"],
        )
        self.hub_backend = backend
        self._objects.append(backend)
        return backend

    def start_nginx(self, *, backend_port: int | None = None,
                    backend_dns_san: str | None = None, backend_ca: Path | None = None):
        if self.nginx is not None:
            raise AssertionError("An nginx instance is already running.")
        self._nginx_count += 1
        workdir = self.root / f"nginx-{self._nginx_count}"
        workdir.mkdir(mode=0o700)
        os.chmod(workdir, 0o700)
        for name in ("client_body", "proxy", "fastcgi", "uwsgi", "scgi"):
            (workdir / name).mkdir(mode=0o700)
        rendered = PUBLIC_NGINX_CONF.read_text(encoding="utf-8")
        rendered = rendered.replace("listen <W-port>", f"listen 127.0.0.1:{self.nginx_port}")
        rendered = rendered.replace("<W-host>", self.w_host)
        rendered = rendered.replace("<W-authority>", self.w_authority)
        rendered = rendered.replace("<public-chain>", str(self.certs["front_cert"]))
        rendered = rendered.replace("<public-key>", str(self.certs["front_key"]))
        rendered = rendered.replace(
            "<verified-backend-DNS-SAN>", backend_dns_san or self.w_host,
        )
        rendered = rendered.replace("<backend-ca>", str(backend_ca or self.ca_cert))
        rendered = rendered.replace(
            "proxy_pass https://127.0.0.1:8743;",
            f"proxy_pass https://127.0.0.1:{backend_port or self.backend_port};",
        )
        wrapper = (
            "daemon off;\n"
            f"pid {workdir / 'nginx.pid'};\n"
            f"error_log {workdir / 'nginx-error.log'} emerg;\n"
            "events {}\n"
            "http {\n"
            f"    client_body_temp_path {workdir / 'client_body'};\n"
            f"    proxy_temp_path {workdir / 'proxy'};\n"
            f"    fastcgi_temp_path {workdir / 'fastcgi'};\n"
            f"    uwsgi_temp_path {workdir / 'uwsgi'};\n"
            f"    scgi_temp_path {workdir / 'scgi'};\n"
            "    access_log off;\n"
            f"{rendered}\n"
            "}\n"
        )
        config_path = workdir / "nginx.conf"
        config_path.write_text(wrapper, encoding="utf-8")
        stderr_path = workdir / "stderr.txt"
        with stderr_path.open("wb") as stderr_file:
            process = subprocess.Popen(
                ["nginx", "-p", str(workdir), "-c", str(config_path)],
                stdout=subprocess.DEVNULL, stderr=stderr_file,
                start_new_session=True,
            )
        deadline = time.monotonic() + 10
        while time.monotonic() < deadline:
            if process.poll() is not None:
                detail = stderr_path.read_text(encoding="utf-8", errors="replace").strip()
                raise AssertionError(f"nginx exited with {process.returncode}: {detail}")
            try:
                with socket.create_connection(("127.0.0.1", self.nginx_port), timeout=0.2):
                    self.nginx = process
                    return
            except OSError:
                time.sleep(0.02)
        self._stop_process(process)
        raise AssertionError("nginx did not listen on its test port.")

    @staticmethod
    def _stop_process(process: subprocess.Popen):
        if process.poll() is None:
            try:
                os.killpg(process.pid, signal.SIGTERM)
            except ProcessLookupError:
                pass
            try:
                process.wait(timeout=5)
            except subprocess.TimeoutExpired:
                try:
                    os.killpg(process.pid, signal.SIGKILL)
                except ProcessLookupError:
                    pass
                process.wait(timeout=5)

    def stop_nginx(self):
        process, self.nginx = self.nginx, None
        if process is not None:
            self._stop_process(process)

    def nginx_request(self, method: str, target: str, *, host: str | None = None,
                      headers: dict[str, str] | None = None, body: bytes = b"",
                      sni: str | None = None) -> _Response:
        request = _request_bytes(
            method, target, host or self.w_authority, headers, body,
        )
        return _tls_exchange(self.nginx_port, self.w_host if sni is None else sni, self.ca_cert, request)

    def backend_request(self, port: int, method: str, target: str, *, host: str,
                        server_hostname: str, headers: dict[str, str] | None = None,
                        body: bytes = b"", cafile: Path | None = None) -> _Response:
        request = _request_bytes(method, target, host, headers, body)
        return _tls_exchange(
            port, server_hostname, cafile or self.ca_cert, request,
        )


class Phase1IngressTests(unittest.TestCase):
    def setUp(self):
        if os.name != "posix":
            self.skipTest("unprivileged nginx ingress tests require POSIX")
        missing = [name for name in ("nginx", "openssl") if shutil.which(name) is None]
        if missing:
            self.skipTest("missing prerequisite on PATH: " + ", ".join(missing))

    def test_public_worker_and_discovery_only(self):
        for layout, nondefault in _CASES:
            with self.subTest(layout=layout, nondefault=nondefault):
                self._check_public_worker_and_discovery(layout, nondefault)

    def _check_public_worker_and_discovery(self, layout: str, nondefault: bool):
        with _IngressFixture(self, layout=layout, nondefault=nondefault) as case:
            backend = case.start_recording_backend()
            case.start_nginx(backend_port=backend.port)
            authorization = "Bearer worker-token-marker-7f3a9c2e4b6d8f0a1c3e5b7d9f2a4c6e"
            headers = {
                "Authorization": authorization,
                "Content-Type": "application/json",
                "Accept": "application/json, text/event-stream",
                "Mcp-Session-Id": "session-request-marker",
                "Origin": "https://browser.example.invalid",
                "X-Forwarded-Host": "spoofed.example.invalid",
                "Forwarded": "for=spoofed",
                "X-Forwarded-For": "203.0.113.9",
            }
            response = case.nginx_request("POST", "/mcp", headers=headers, body=b"{}")
            self.assertEqual(response.status, 200)
            self.assertEqual(response.headers.get("www-authenticate"), 'Bearer realm="ingress-test"')
            self.assertEqual(response.headers.get("mcp-session-id"), "session-marker")
            self.assertEqual(response.headers.get("content-type"), "application/json")
            recorded = backend.requests[-1]
            self.assertEqual((recorded["method"], recorded["target"]), ("POST", "/mcp"))
            self.assertEqual(recorded["body"], b"{}")
            self.assertEqual(recorded["headers"]["host"], case.w_authority)
            self.assertEqual(recorded["headers"]["authorization"], authorization)
            self.assertEqual(recorded["headers"]["content-type"], "application/json")
            self.assertEqual(recorded["headers"]["accept"], "application/json, text/event-stream")
            self.assertEqual(recorded["headers"]["mcp-session-id"], "session-request-marker")
            self.assertEqual(recorded["headers"]["origin"], "https://browser.example.invalid")
            self.assertEqual(recorded["headers"]["x-forwarded-proto"], "https")
            for removed in ("x-forwarded-host", "forwarded", "x-forwarded-for"):
                self.assertNotIn(removed, recorded["headers"])

            before = len(backend.requests)
            response = case.nginx_request(
                "GET", DISCOVERY_PATH, headers={"Authorization": authorization},
            )
            self.assertEqual(response.status, 200)
            self.assertEqual(backend.requests[-1]["target"], DISCOVERY_PATH)
            self.assertEqual(backend.requests[-1]["headers"]["authorization"], authorization)
            self.assertEqual(len(backend.requests), before + 1)

            hits = len(backend.requests)
            node_credential = _credential("N")
            for method, path in NODE_AND_WORK_ROUTES:
                with self.subTest(layout=layout, nondefault=nondefault, route=path):
                    response = case.nginx_request(
                        method, path,
                        headers={
                            "Authorization": f"Bearer {node_credential}",
                            "Content-Type": "application/json",
                        },
                        body=b"{}" if method == "POST" else b"",
                    )
                    self.assertEqual(response.status, 404)
                    self.assertEqual(len(backend.requests), hits)

            for label, host, sni in (
                ("wrong-host", "evil.example.invalid", case.w_host),
                ("alternate-address", "127.0.0.1", case.w_host),
                (
                    "missing-port" if nondefault else "extra-port",
                    case.w_host if nondefault else f"{case.w_host}:8443",
                    case.w_host,
                ),
            ):
                with self.subTest(layout=layout, nondefault=nondefault, host_case=label):
                    response = case.nginx_request(
                        "POST", "/mcp", host=host, sni=sni,
                        headers={"Content-Type": "application/json", "Authorization": authorization},
                        body=b"{}",
                    )
                    self.assertEqual(response.status, 421)
                    self.assertEqual(len(backend.requests), hits)

            for label, sni in (
                ("wrong-sni", "wrong.example.invalid"),
                ("alternate-sni", "127.0.0.1"),
                ("no-sni", None),
            ):
                with self.subTest(layout=layout, nondefault=nondefault, sni_case=label):
                    context = ssl.create_default_context(cafile=str(case.ca_cert))
                    context.minimum_version = ssl.TLSVersion.TLSv1_2
                    context.check_hostname = False

                    def handshake(sni=sni, context=context):
                        with socket.create_connection(("127.0.0.1", case.nginx_port), timeout=5) as sock:
                            with context.wrap_socket(sock, server_hostname=sni):
                                pass

                    _assert_tls_rejected(self, handshake)
                    self.assertEqual(len(backend.requests), hits)

            noncanonical = (
                ("path-case", "POST", "/MCP", b"{}"),
                ("discovery-case", "GET", "/.Well-Known/oauth-protected-resource/mcp", b""),
                ("trailing-slash", "POST", "/mcp/", b"{}"),
                ("discovery-trailing-slash", "GET", DISCOVERY_PATH + "/", b""),
                ("encoded-letter", "POST", "/%6dcp", b"{}"),
                ("encoded-letter-inner", "POST", "/m%63p", b"{}"),
                ("encoded-slash", "POST", "/mcp%2f", b"{}"),
                ("double-encoded", "POST", "/mcp%252f", b"{}"),
                ("encoded-discovery", "GET", "/.well-known/oauth-protected-resource/m%63p", b""),
                ("encoded-dot", "POST", "/%2e/mcp", b"{}"),
                ("repeated-slash", "POST", "//mcp", b"{}"),
                ("dot-segment", "POST", "/./mcp", b"{}"),
                ("dot-dot-segment", "POST", "/foo/../mcp", b"{}"),
                ("backslash", "POST", "/mcp\\", b"{}"),
                ("encoded-backslash", "POST", "/mcp%5c", b"{}"),
                ("semicolon", "POST", "/mcp;", b"{}"),
                ("query", "POST", "/mcp?x=1", b"{}"),
                ("discovery-query", "GET", DISCOVERY_PATH + "?x=1", b""),
                ("absolute-form", "POST", f"https://{case.w_authority}/mcp", b"{}"),
                ("lowercase-method", "post", "/mcp", b"{}"),
            )
            for label, method, target, body in noncanonical:
                with self.subTest(layout=layout, nondefault=nondefault, target=label):
                    response = case.nginx_request(
                        method, target,
                        headers={
                            "Content-Type": "application/json",
                            "Authorization": authorization,
                        },
                        body=body,
                    )
                    self.assertIn(response.status, (400, 404))
                    self.assertEqual(len(backend.requests), hits)

    def test_backend_tls_and_origin_not_relaxed(self):
        for layout, nondefault in _CASES:
            with self.subTest(layout=layout, nondefault=nondefault):
                self._check_backend_tls_and_origin(layout, nondefault)

    def _check_backend_tls_and_origin(self, layout: str, nondefault: bool):
        with _IngressFixture(self, layout=layout, nondefault=nondefault) as case:
            hub = case.start_hub_backend()
            case.start_nginx()
            credential = hub.enrollment.credential
            node_headers = {"Authorization": f"Bearer {credential}"}

            response = case.backend_request(
                case.backend_port, "GET", WHOAMI_PATH,
                host=case.n_authority, server_hostname=case.n_host, headers=node_headers,
            )
            self.assertEqual(response.status, 200, response.body)
            identity = response.json()
            self.assertEqual(identity["node_id"], hub.enrollment.node_id)
            self.assertEqual(identity["hub_id"], hub.enrollment.hub_id)
            self.assertEqual(identity["origin"], case.n_origin)

            wrong_host = case.w_authority if case.w_authority != case.n_authority else "evil.example.invalid"
            response = case.backend_request(
                case.backend_port, "GET", WHOAMI_PATH,
                host=wrong_host, server_hostname=case.n_host, headers=node_headers,
            )
            self.assertEqual(response.status, 421)

            public_node = case.nginx_request(
                "GET", WHOAMI_PATH, headers=node_headers,
            )
            self.assertEqual(public_node.status, 404)
            public_work = case.nginx_request(
                "POST", WORK_PATHS["status"],
                headers={**node_headers, "Content-Type": "application/json"}, body=b"{}",
            )
            self.assertEqual(public_work.status, 404)

            discovery = case.nginx_request("GET", DISCOVERY_PATH)
            self.assertEqual(discovery.status, 200, discovery.body)
            self.assertEqual(discovery.json()["resource"], case.w_resource_url)
            self.assertEqual(
                [server.rstrip("/") for server in discovery.json()["authorization_servers"]],
                ["https://issuer.example.invalid"],
            )

            challenge = case.nginx_request(
                "POST", "/mcp",
                headers={
                    "Content-Type": "application/json",
                    "Accept": "application/json, text/event-stream",
                },
                body=b"{}",
            )
            self.assertEqual(challenge.status, 401)
            self.assertIn("www-authenticate", challenge.headers)
            self.assertIn("Bearer", challenge.headers["www-authenticate"])
            metadata_url = f"https://{case.w_authority}{DISCOVERY_PATH}"
            self.assertIn(metadata_url, challenge.headers["www-authenticate"])

            key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
            public = jwt.PyJWK.from_json(jwt.algorithms.RSAAlgorithm.to_jwk(key.public_key()))
            claims = {
                "iss": "https://issuer.example.invalid",
                "aud": case.w_resource_url,
                "sub": "subject-dot",
                "exp": 4102444800,
                "scope": "bridge:worker",
            }
            token = jwt.encode(claims, key, algorithm="RS256")
            with patch.object(jwt.PyJWKClient, "get_signing_key_from_jwt", return_value=public):
                invalid_origin = case.nginx_request(
                    "POST", "/mcp",
                    headers={
                        "Authorization": f"Bearer {token}",
                        "Content-Type": "application/json",
                        "Accept": "application/json, text/event-stream",
                        "Origin": "https://browser.example.invalid",
                    },
                    body=b"{}",
                )
            self.assertEqual(invalid_origin.status, 403)
            self.assertIn(b"Invalid Origin", invalid_origin.body)

            wrong_audience = jwt.encode(
                {**claims, "aud": "https://wrong-audience.example.invalid/mcp"},
                key, algorithm="RS256",
            )
            with patch.object(jwt.PyJWKClient, "get_signing_key_from_jwt", return_value=public):
                denied = case.nginx_request(
                    "POST", "/mcp",
                    headers={
                        "Authorization": f"Bearer {wrong_audience}",
                        "Content-Type": "application/json",
                        "Accept": "application/json, text/event-stream",
                    },
                    body=b"{}",
                )
            self.assertEqual(denied.status, 401)
            self.assertIn(metadata_url, denied.headers["www-authenticate"])

            wrong_san_backend = case.start_recording_backend(
                cert=case.certs["wrong_san_cert"], key=case.certs["wrong_san_key"],
            )
            with self.assertRaises(ssl.SSLError):
                case.backend_request(
                    wrong_san_backend.port, "GET", DISCOVERY_PATH,
                    host=case.w_authority, server_hostname=case.n_host,
                )
            if layout == "split":
                missing_ip_backend = case.start_recording_backend(
                    cert=case.certs["missing_ip_cert"], key=case.certs["missing_ip_key"],
                )
                with self.assertRaises(ssl.SSLError):
                    case.backend_request(
                        missing_ip_backend.port, "GET", WHOAMI_PATH,
                        host=case.n_authority, server_hostname="127.0.0.1",
                        headers=node_headers,
                    )
            with self.assertRaises(ssl.SSLError):
                case.backend_request(
                    case.backend_port, "GET", WHOAMI_PATH,
                    host=case.n_authority, server_hostname=case.n_host,
                    headers=node_headers, cafile=case.other_ca_cert,
                )
            self.assertEqual(wrong_san_backend.requests, [])

            case.stop_nginx()
            recording = case.start_recording_backend()
            case.start_nginx(
                backend_port=recording.port,
                backend_dns_san="wrong-backend.example.invalid",
            )
            response = case.nginx_request(
                "POST", "/mcp", headers={"Content-Type": "application/json"}, body=b"{}",
            )
            self.assertEqual(response.status, 502)
            self.assertEqual(recording.requests, [])

            case.stop_nginx()
            case.start_nginx(
                backend_port=recording.port,
                backend_ca=case.other_ca_cert,
            )
            response = case.nginx_request(
                "POST", "/mcp", headers={"Content-Type": "application/json"}, body=b"{}",
            )
            self.assertEqual(response.status, 502)
            self.assertEqual(recording.requests, [])


if __name__ == "__main__":
    unittest.main()
