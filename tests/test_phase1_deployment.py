"""Unprivileged phase 1 tunnel checks against real sshd, ssh and a TLS Hub."""

from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager, closing, redirect_stderr, redirect_stdout
import ctypes
import datetime
import fcntl
import grp
import hashlib
import http.server
import io
import ipaddress
import json
import os
from pathlib import Path
import pwd
import re
import select
import shlex
import shutil
import signal
import socket
import sqlite3
import ssl
import stat
import subprocess
import sys
import tarfile
import tempfile
import threading
import time
import unittest
from unittest.mock import patch

import httpx2
import jwt
from cryptography import x509
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import rsa
from cryptography.x509.oid import ExtendedKeyUsageOID, NameOID
from mcp import Client
from mcp.client.streamable_http import streamable_http_client

from babojubus.__main__ import main as cli_main
from babojubus.core._node_protocol import WHOAMI_PATH
from babojubus.core.config import Config
from babojubus.core.task_snapshot import Task
from babojubus.dispatch import remote
from babojubus.hub._hub_nodes import HubNodes
from babojubus.queue.queue import HubQueue, Queue
from babojubus.storage._hub_storage import generate_hub_key
from babojubus.storage._storage import open_hub
from tests.test_hub_nodes import (
    ROOT, WORKER_TOKEN, _certificates, _free_port, _write_config, _write_private,
)


class _CLIResult:
    def __init__(self, returncode: int, stdout: str, stderr: str):
        self.returncode = returncode
        self.stdout = stdout
        self.stderr = stderr


def _invoke_cli(argv: list[str], *, stdin: str = "") -> _CLIResult:
    out, err = io.StringIO(), io.StringIO()
    code = 0
    with (
        patch.object(sys, "argv", ["babojubus", *argv]),
        patch.object(sys, "stdin", io.StringIO(stdin)),
        redirect_stdout(out), redirect_stderr(err),
    ):
        try:
            cli_main()
        except SystemExit as exit_info:
            code = exit_info.code if isinstance(exit_info.code, int) else (1 if exit_info.code else 0)
    return _CLIResult(code, out.getvalue(), err.getvalue())


def _run_cli(config: Path, *args: str, stdin: str = "", timeout=None) -> _CLIResult:
    return _invoke_cli(["--config", str(config), *args], stdin=stdin)


def _write_private_text(path: Path, text: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    os.chmod(path.parent, 0o700)
    path.write_text(text, encoding="utf-8")
    os.chmod(path, 0o600)


def _generate_ssh_key(path: Path) -> tuple[Path, Path, str]:
    path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    os.chmod(path.parent, 0o700)
    result = subprocess.run(
        [SSH_KEYGEN, "-q", "-t", "ed25519", "-N", "", "-f", str(path)],
        capture_output=True, text=True, timeout=10,
    )
    if result.returncode != 0:
        raise AssertionError(f"ssh-keygen failed: {result.stderr}")
    os.chmod(path, 0o600)
    public_path = Path(str(path) + ".pub")
    os.chmod(public_path, 0o600)
    parts = public_path.read_text(encoding="ascii").split()
    return path, public_path, parts[1]


def _next_port(ports: set[int]) -> int:
    for _ in range(100):
        port = _free_port()
        if port != 8743 and port not in ports:
            ports.add(port)
            return port
    raise AssertionError("Could not select a free test port")


_HOME_BASE = Path("/") / "home"
_DISPATCHER_HOME = _HOME_BASE / "bb-dispatcher"
_BASE_FIXTURE_PATHS = (
    Path("/etc/bb"),
    Path("/etc/bb-test-fixture"),
    Path("/var/lib/bb-hub"),
    Path("/var/lib/bb-mirror"),
    Path("/opt/bb"),
    Path("/usr/local/libexec/bb"),
    Path("/srv/bb-export"),
    Path("/srv/bb-stage"),
    _DISPATCHER_HOME,
    Path("/etc/ssh/bb-authorized"),
    Path("/etc/ssh/bb-node-a.conf"),
    Path("/etc/ssh/bb-node-b.conf"),
    Path("/etc/ssh/bb-node-host-key"),
    Path("/etc/ssh/bb-node-host-key.pub"),
    Path("/etc/ssh/bb-export-sshd.conf"),
    Path("/etc/ssh/bb-export-host-key"),
    Path("/etc/ssh/bb-export-host-key.pub"),
    Path("/run/bb-window"),
    Path("/run/lock/bb-ops.lock"),
    Path("/run/bb-capture-hub"),
    Path("/run/bb-capture-dispatcher"),
    Path("/run/bb-capture-hub-preflight"),
    Path("/run/bb-sshd-node-a.pid"),
    Path("/run/bb-sshd-node-b.pid"),
    Path("/run/bb-export-sshd.pid"),
    Path("/etc/systemd/system/bb-hub.service"),
    Path("/etc/systemd/system/bb-hub.service.d"),
    Path("/etc/systemd/system/bb-hub-window.service"),
    Path("/etc/systemd/system/bb-hub-window.timer"),
    Path("/etc/systemd/system/bb-hub-window.timer.d"),
    Path("/etc/systemd/system/bb-capture@.service"),
    Path("/etc/systemd/system/bb-capture@dispatcher.timer"),
    Path("/etc/systemd/system/bb-capture@hub-preflight.service.d"),
    Path("/etc/systemd/system/bb-capture@dispatcher.service.d"),
    Path("/etc/systemd/system/bb-capture@hub.service.d"),
    Path("/etc/systemd/system/bb-mirror@.service"),
    Path("/etc/systemd/system/bb-mirror@.timer"),
    Path("/etc/systemd/system/bb-mirror@.timer.d"),
    Path("/etc/systemd/system/bb-sshd-node-a.service"),
    Path("/etc/systemd/system/bb-sshd-node-b.service"),
    Path("/etc/systemd/system/bb-tunnel.service"),
    Path("/etc/systemd/system/bb-tunnel-b.service"),
    Path("/etc/systemd/system/bb-export-sshd.service"),
)
_HOST_ALIASES = {
    "oauth.example.invalid": "127.0.0.1",
    "hub.example.invalid": "127.0.0.2",
}

DISPOSABLE_ENV = "BB_PHASE1_DISPOSABLE"
DISPOSABLE_MARKER = Path("/etc/babojubus-disposable")
DISPOSABLE_SKIP_MESSAGE = (
    "Phase 1 disposable lane was not verified: set BB_PHASE1_DISPOSABLE=required "
    "only on a clean disposable host."
)


class DisposableHostRefusal(AssertionError):
    """The host is not marked or clean enough for the disposable lane."""


class DisposablePrerequisiteFailure(AssertionError):
    """A required tool or platform capability is missing in required mode."""


class DisposableProbeFailure(AssertionError):
    """A fixture identity probe did not return the expected denial status."""


def disposable_lane_guard(
    *, environment=None, bb_accounts=(), bb_units=(), etc_bb_exists=False,
    fixture_paths=(), hosts_aliases=(), host_state_errors=(),
    github_actions=False, marker_exists=False, prerequisites=None,
) -> None:
    """Decide whether the destructive disposable lane may start."""
    env = os.environ if environment is None else environment
    if env.get(DISPOSABLE_ENV) != "required":
        raise unittest.SkipTest(DISPOSABLE_SKIP_MESSAGE)
    if host_state_errors:
        raise DisposableHostRefusal(
            "Refusing the disposable lane: host state could not be fully inspected."
        )
    if bb_accounts or bb_units or etc_bb_exists or fixture_paths or hosts_aliases:
        raise DisposableHostRefusal(
            "Refusing the disposable lane: existing bb-* accounts, bb-* units, "
            "fixture paths or hosts aliases were found."
        )
    if "GITHUB_ACTIONS" in env or "RUNNER_ENVIRONMENT" in env:
        github_actions = _github_hosted_environment(env)
    if not (github_actions or marker_exists):
        raise DisposableHostRefusal(
            "Refusing the disposable lane: require the hosted Actions environment "
            "or the disposable host marker."
        )
    if prerequisites is None:
        prerequisites = _disposable_prerequisite_problems()
    if prerequisites:
        raise DisposablePrerequisiteFailure(
            "Disposable lane prerequisite failed: " + "; ".join(prerequisites)
        )


def _github_hosted_environment(environment=None) -> bool:
    env = os.environ if environment is None else environment
    return (
        env.get("GITHUB_ACTIONS") == "true"
        and env.get("RUNNER_ENVIRONMENT") == "github-hosted"
    )


def _hosts_aliases_from_text(text: str) -> tuple[str, ...]:
    found = []
    for name in _HOST_ALIASES:
        pattern = re.compile(rf"(^|\s){re.escape(name)}(\s|$)")
        if any(
            pattern.search(line.split("#", 1)[0])
            for line in text.splitlines()
        ):
            found.append(name)
    return tuple(found)


def _remove_hosts_additions(current: bytes, additions: tuple[bytes, ...]) -> bytes:
    for addition in additions:
        index = current.find(addition)
        if index != -1:
            current = current[:index] + current[index + len(addition):]
    return current


def _disposable_host_state() -> tuple[
    list[str], list[str], bool, tuple[str, ...], tuple[str, ...], bool, bool, tuple[str, ...],
]:
    accounts = sorted({
        entry.pw_name for entry in pwd.getpwall() if entry.pw_name.startswith("bb-")
    } | {
        entry.gr_name for entry in grp.getgrall() if entry.gr_name.startswith("bb-")
    })
    units: set[str] = set()
    errors: list[str] = []
    for directory in (
        Path("/etc/systemd/system"), Path("/run/systemd/system"),
        Path("/usr/local/lib/systemd/system"), Path("/lib/systemd/system"),
        Path("/usr/lib/systemd/system"),
    ):
        try:
            entries = list(directory.iterdir())
        except FileNotFoundError:
            continue
        except OSError:
            errors.append("a systemd unit directory could not be listed")
            continue
        units.update(entry.name for entry in entries if entry.name.startswith("bb-"))
    marker = False
    try:
        marker_status = os.lstat(DISPOSABLE_MARKER)
    except OSError:
        pass
    else:
        marker = (
            stat.S_ISREG(marker_status.st_mode)
            and not stat.S_ISLNK(marker_status.st_mode)
            and marker_status.st_uid == 0
            and not (stat.S_IMODE(marker_status.st_mode) & 0o022)
        )
    hosts_aliases: tuple[str, ...] = ()
    try:
        hosts_text = Path("/etc/hosts").read_text(encoding="utf-8", errors="replace")
    except OSError:
        errors.append("the hosts file could not be read")
    else:
        hosts_aliases = _hosts_aliases_from_text(hosts_text)
    github_hosted = _github_hosted_environment()
    return (
        accounts,
        sorted(units),
        os.path.lexists("/etc/bb"),
        tuple(str(path) for path in _BASE_FIXTURE_PATHS if os.path.lexists(path)),
        hosts_aliases,
        github_hosted,
        marker,
        tuple(dict.fromkeys(errors)),
    )


def _python_sqlite_supported(executable: str) -> bool:
    probe = (
        "import os, sqlite3, sys, tempfile\n"
        "if sys.version_info < (3, 12): raise SystemExit(1)\n"
        "option = getattr(sqlite3, 'SQLITE_DBCONFIG_NO_CKPT_ON_CLOSE', None)\n"
        "if option is None or not callable(getattr(sqlite3.Connection, 'setconfig', None)):\n"
        "    raise SystemExit(1)\n"
        "with tempfile.TemporaryDirectory() as directory:\n"
        "    path = os.path.join(directory, 'wal.sqlite3')\n"
        "    connection = sqlite3.connect(path)\n"
        "    try:\n"
        "        if connection.execute('PRAGMA journal_mode=WAL').fetchone()[0] != 'wal':\n"
        "            raise SystemExit(1)\n"
        "        connection.execute('CREATE TABLE probe (value INTEGER)')\n"
        "        connection.execute('INSERT INTO probe VALUES (1)')\n"
        "        connection.commit()\n"
        "        connection.setconfig(option, True)\n"
        "    finally:\n"
        "        connection.close()\n"
        "    reopened = sqlite3.connect(path)\n"
        "    try:\n"
        "        if reopened.execute('SELECT value FROM probe').fetchone() != (1,):\n"
        "            raise SystemExit(1)\n"
        "    finally:\n"
        "        reopened.close()\n"
    )
    try:
        result = subprocess.run(
            [executable, "-B", "-c", probe],
            stdin=subprocess.DEVNULL, capture_output=True, timeout=20,
        )
    except (OSError, subprocess.TimeoutExpired):
        return False
    return result.returncode == 0


def _local_fs_publication_supported() -> bool:
    try:
        libc = ctypes.CDLL(None, use_errno=True)
        renameat2 = getattr(libc, "renameat2", None)
        if renameat2 is None:
            return False
        renameat2.argtypes = [
            ctypes.c_int, ctypes.c_char_p, ctypes.c_int, ctypes.c_char_p, ctypes.c_uint,
        ]
        renameat2.restype = ctypes.c_int
        with tempfile.TemporaryDirectory(prefix="bb-phase1-fs-", dir="/tmp") as directory:
            source = Path(directory) / "source"
            target = Path(directory) / "target"
            source.write_bytes(b"probe")
            if renameat2(-100, os.fsencode(source), -100, os.fsencode(target), 1) != 0:
                return False
            if target.read_bytes() != b"probe" or source.exists():
                return False
            directory_fd = os.open(directory, os.O_RDONLY | getattr(os, "O_DIRECTORY", 0))
            try:
                os.fsync(directory_fd)
            finally:
                os.close(directory_fd)
        return True
    except (OSError, ValueError):
        return False


def _disposable_prerequisite_problems() -> list[str]:
    problems: list[str] = []
    if os.name != "posix" or sys.platform != "linux":
        problems.append("a Linux POSIX host is required")
    if os.geteuid() != 0:
        problems.append("root privileges are required")
    try:
        pid1_comm = Path("/proc/1/comm").read_text(encoding="ascii").strip()
    except OSError:
        pid1_comm = ""
    systemctl = shutil.which("systemctl")
    if pid1_comm != "systemd":
        problems.append("systemd must be PID 1")
    if systemctl is None:
        problems.append("systemctl is not available")
    elif pid1_comm == "systemd":
        try:
            result = subprocess.run(
                [systemctl, "is-system-running", "--wait"],
                capture_output=True, text=True, timeout=120,
            )
        except subprocess.TimeoutExpired:
            problems.append("systemctl is-system-running timed out after 120 seconds")
        except OSError:
            problems.append("systemctl is-system-running could not be executed")
        else:
            lines = (result.stdout or result.stderr).strip().splitlines()
            state = lines[-1] if lines else ""
            if result.returncode not in (0, 1) or state not in ("running", "degraded"):
                documented = (
                    "initializing", "starting", "maintenance",
                    "stopping", "offline", "unknown",
                )
                label = state if state in documented else "other"
                problems.append(
                    f"systemd is-system-running reports unaccepted state {label}"
                )
    sshd_bin = _tool("sshd", ("/usr/sbin/sshd", "/sbin/sshd"))
    if sshd_bin is None:
        problems.append("sshd is not available")
    if shutil.which("ssh") is None:
        problems.append("ssh is not available")
    if shutil.which("ssh-keygen") is None:
        problems.append("ssh-keygen is not available")
    if shutil.which("sftp") is None:
        problems.append("sftp is not available")
    if sshd_bin is not None:
        try:
            version = subprocess.run(
                [sshd_bin, "-V"], capture_output=True, text=True, timeout=10,
            )
        except subprocess.TimeoutExpired:
            problems.append("sshd -V timed out")
        except OSError:
            problems.append("sshd -V could not be executed")
        else:
            if version.returncode != 0:
                problems.append("sshd -V failed")
    nginx_bin = shutil.which("nginx")
    if nginx_bin is None:
        problems.append("nginx is not available")
    else:
        try:
            version = subprocess.run(
                [nginx_bin, "-v"], capture_output=True, text=True, timeout=10,
            )
        except subprocess.TimeoutExpired:
            problems.append("nginx -v timed out")
        except OSError:
            problems.append("nginx -v could not be executed")
        else:
            if version.returncode != 0:
                problems.append("nginx -v failed")
        try:
            configtest = subprocess.run(
                [nginx_bin, "-t"], capture_output=True, text=True, timeout=10,
            )
        except subprocess.TimeoutExpired:
            problems.append("nginx -t timed out")
        except OSError:
            problems.append("nginx -t could not be executed")
        else:
            if configtest.returncode != 0:
                problems.append("nginx -t failed")
    age_bin = shutil.which("age")
    age_keygen_bin = shutil.which("age-keygen")
    if age_bin is None:
        problems.append("age is not available")
    if age_keygen_bin is None:
        problems.append("age-keygen is not available")
    if age_bin is not None and age_keygen_bin is not None:
        try:
            version = subprocess.run(
                [age_bin, "--version"], capture_output=True, text=True, timeout=10,
            )
        except subprocess.TimeoutExpired:
            problems.append("age --version timed out")
        except OSError:
            problems.append("age --version could not be executed")
        else:
            if version.returncode != 0:
                problems.append("age --version failed")
    if not _python_sqlite_supported(sys.executable):
        problems.append("Python 3.12+ with SQLite WAL preservation support is required")
    capture_python = "/usr/bin/python3"
    if not os.path.isfile(capture_python):
        problems.append("the capture Python interpreter is not available")
    elif not _python_sqlite_supported(capture_python):
        problems.append(
            "the capture Python interpreter with SQLite WAL preservation support is required"
        )
    if shutil.which("runuser") is None:
        problems.append("runuser is not available")
    if shutil.which("iptables") is None:
        problems.append("iptables is not available")
    if shutil.which("ip6tables") is None:
        problems.append("ip6tables is not available")
    if not _local_fs_publication_supported():
        problems.append("Linux local filesystem no-replace publication with renameat2 is required")
    loopback_ok = True
    for address in ("127.0.0.1", "127.0.0.2", "127.0.0.3"):
        try:
            with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
                sock.bind((address, 0))
        except OSError:
            loopback_ok = False
            break
    if not loopback_ok:
        problems.append("isolated loopback addresses 127.0.0.1-127.0.0.3 are required")
    return problems


def _write_root_file(
    path: Path, data: str | bytes, *, mode: int = 0o644, uid: int = 0, gid: int = 0,
) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    raw = data.encode("utf-8") if isinstance(data, str) else data
    path.write_bytes(raw)
    os.chown(path, uid, gid)
    os.chmod(path, mode)


def _make_root_dir(path: Path, *, mode: int = 0o755, uid: int = 0, gid: int = 0) -> None:
    path.mkdir(parents=True, exist_ok=True)
    os.chown(path, uid, gid)
    os.chmod(path, mode)


def _remove_path_quiet(path: Path) -> None:
    try:
        if path.is_symlink() or path.is_file():
            path.unlink()
        elif path.is_dir():
            shutil.rmtree(path)
    except OSError:
        pass


def _test_certificates() -> tuple[bytes, bytes, bytes, bytes, bytes]:
    now = datetime.datetime.now(datetime.UTC)
    ca_key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    ca_name = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, "Phase 1 Disposable Test CA")])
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

    def leaf(common_name: str, dns_names: list[str], ip_names: list[str]) -> tuple[bytes, bytes]:
        key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
        name = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, common_name)])
        sans: list[x509.GeneralName] = [x509.DNSName(value) for value in dns_names]
        sans.extend(x509.IPAddress(ipaddress.ip_address(value)) for value in ip_names)
        certificate = (
            x509.CertificateBuilder().subject_name(name).issuer_name(ca_name)
            .public_key(key.public_key()).serial_number(x509.random_serial_number())
            .not_valid_before(now - datetime.timedelta(minutes=1))
            .not_valid_after(now + datetime.timedelta(days=1))
            .add_extension(x509.SubjectAlternativeName(sans), critical=False)
            .add_extension(x509.BasicConstraints(ca=False, path_length=None), critical=True)
            .add_extension(
                x509.ExtendedKeyUsage([ExtendedKeyUsageOID.SERVER_AUTH]), critical=False,
            )
            .sign(ca_key, hashes.SHA256())
        )
        cert_pem = certificate.public_bytes(serialization.Encoding.PEM)
        key_pem = key.private_bytes(
            serialization.Encoding.PEM, serialization.PrivateFormat.PKCS8,
            serialization.NoEncryption(),
        )
        return cert_pem, key_pem

    hub_cert, hub_key = leaf("hub.example.invalid", ["hub.example.invalid"], ["127.0.0.1"])
    oauth_cert, oauth_key = leaf("oauth.example.invalid", ["oauth.example.invalid"], [])
    ca_pem = ca.public_bytes(serialization.Encoding.PEM)
    return ca_pem, hub_cert, hub_key, oauth_cert, oauth_key


class _QuietHTTPServer(http.server.ThreadingHTTPServer):
    def handle_error(self, request, client_address):
        return


class _DisposableOAuthIssuer:
    def __init__(self, cert_path: Path, key_path: Path, jwks: dict):
        self.cert_path = cert_path
        self.key_path = key_path
        self.payload = json.dumps(jwks, separators=(",", ":")).encode("utf-8")
        self.httpd: _QuietHTTPServer | None = None
        self.thread: threading.Thread | None = None
        self.port: int | None = None

    def start(self) -> int:
        payload = self.payload

        class Handler(http.server.BaseHTTPRequestHandler):
            def log_message(self, format, *args):
                return

            def do_GET(self):
                if self.path != "/jwks":
                    self.send_error(404)
                    return
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(payload)))
                self.end_headers()
                self.wfile.write(payload)

        self.httpd = _QuietHTTPServer(("127.0.0.1", 0), Handler)
        self.port = int(self.httpd.server_address[1])
        context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        context.minimum_version = ssl.TLSVersion.TLSv1_2
        context.load_cert_chain(certfile=str(self.cert_path), keyfile=str(self.key_path))
        self.httpd.socket = context.wrap_socket(self.httpd.socket, server_side=True)
        self.thread = threading.Thread(
            target=self.httpd.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True,
        )
        self.thread.start()
        return self.port

    def stop(self) -> None:
        if self.httpd is not None:
            try:
                self.httpd.shutdown()
            except OSError:
                pass
            try:
                self.httpd.server_close()
            except OSError:
                pass
            self.httpd = None
        if self.thread is not None:
            self.thread.join(timeout=3.0)
            self.thread = None


def _root_command(
    argv: list[str], *, timeout: float = 60.0, input_text: str | None = None,
) -> subprocess.CompletedProcess:
    process = subprocess.Popen(
        argv,
        stdin=subprocess.DEVNULL if input_text is None else subprocess.PIPE,
        stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, start_new_session=True,
        cwd="/",
    )
    try:
        try:
            stdout, stderr = process.communicate(input=input_text, timeout=timeout)
        except subprocess.TimeoutExpired:
            try:
                os.killpg(process.pid, signal.SIGKILL)
            except ProcessLookupError:
                try:
                    process.kill()
                except OSError:
                    pass
            process.communicate()
            raise
    finally:
        if process.poll() is None:
            try:
                os.killpg(process.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
            process.wait()
    return subprocess.CompletedProcess(argv, process.returncode, stdout, stderr)


def _run_as_user(
    user: str, argv: list[str], *, home: str = "/nonexistent", timeout: float = 60.0,
    input_text: str | None = None,
) -> subprocess.CompletedProcess:
    command = [
        "runuser", "-u", user, "--", "env", "-i",
        "PATH=/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin",
        f"HOME={home}", "LC_ALL=C", *argv,
    ]
    return _root_command(command, timeout=timeout, input_text=input_text)


def _systemctl_command(*args: str, timeout: float = 90.0) -> subprocess.CompletedProcess:
    return _root_command(["systemctl", *args], timeout=timeout)


def _systemctl_quiet(*args: str, timeout: float = 90.0) -> int:
    try:
        return _systemctl_command(*args, timeout=timeout).returncode
    except (OSError, subprocess.TimeoutExpired):
        return 1


def _systemctl_show(unit: str, prop: str) -> str:
    result = _systemctl_command("show", "-p", prop, "--value", unit, timeout=30)
    return result.stdout.strip() if result.returncode == 0 else ""


def _wait_until(predicate, *, timeout: float, message: str) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return
        time.sleep(0.05)
    raise AssertionError(message)


def _wait_unit_state(unit: str, states: set[str], *, timeout: float, message: str) -> str:
    last = ""

    def ready() -> bool:
        nonlocal last
        last = _systemctl_show(unit, "ActiveState")
        return last in states

    _wait_until(ready, timeout=timeout, message=message)
    return last


def _read_proc_status(pid: int) -> dict[str, str]:
    fields: dict[str, str] = {}
    try:
        text = Path(f"/proc/{pid}/status").read_text(encoding="ascii", errors="replace")
    except OSError:
        return fields
    for line in text.splitlines():
        if ":" in line:
            key, value = line.split(":", 1)
            fields[key.strip()] = value.strip()
    return fields


def _decode_proc_ipv4(value: str) -> str:
    raw = bytes.fromhex(value)
    return str(ipaddress.ip_address(raw[::-1]))


def _decode_proc_ipv6(value: str) -> str:
    raw = bytes.fromhex(value)
    reordered = b"".join(raw[index:index + 4][::-1] for index in range(0, 16, 4))
    return str(ipaddress.ip_address(reordered))


def _pid_listening_addresses(pid: int) -> list[tuple[str, int]]:
    inodes: set[str] = set()
    try:
        entries = list(Path(f"/proc/{pid}/fd").iterdir())
    except OSError:
        return []
    for entry in entries:
        try:
            target = os.readlink(entry)
        except OSError:
            continue
        if target.startswith("socket:[") and target.endswith("]"):
            inodes.add(target[len("socket:["):-1])
    found: set[tuple[str, int]] = set()
    for table, decoder in (("/proc/net/tcp", _decode_proc_ipv4), ("/proc/net/tcp6", _decode_proc_ipv6)):
        try:
            lines = Path(table).read_text(encoding="ascii", errors="replace").splitlines()[1:]
        except OSError:
            continue
        for line in lines:
            parts = line.split()
            if len(parts) < 10 or parts[3] != "0A" or parts[9] not in inodes:
                continue
            address_hex, _, port_hex = parts[1].partition(":")
            try:
                found.add((decoder(address_hex), int(port_hex, 16)))
            except ValueError:
                continue
    return sorted(found)


def _threaded_worker_transport(url: str, ca_file: Path, token: str):
    @asynccontextmanager
    async def transport():
        context = ssl.create_default_context(cafile=str(ca_file))
        context.minimum_version = ssl.TLSVersion.TLSv1_2
        base_url = url.rsplit("/mcp", 1)[0]
        async with httpx2.AsyncClient(
            base_url=base_url, verify=context, trust_env=False, follow_redirects=False,
            headers={"Authorization": f"Bearer {token}"},
            timeout=httpx2.Timeout(30, read=300),
        ) as http:
            async with streamable_http_client(url, http_client=http) as streams:
                yield streams

    return transport()


ASSETS = ROOT / "skills" / "setup-babojubus-hub" / "assets" / "phase1"
SSHD_FRAGMENT = ASSETS / "tunnel.sshd.conf"
CLIENT_FRAGMENT = ASSETS / "tunnel.ssh_config"
SERVICE_FRAGMENT = ASSETS / "tunnel.service"


def _tool(name: str, fallbacks: tuple[str, ...] = ()) -> str | None:
    found = shutil.which(name)
    if found:
        return found
    for candidate in fallbacks:
        if os.path.isfile(candidate) and os.access(candidate, os.X_OK):
            return candidate
    return None


SSH = _tool("ssh")
SSHD = _tool("sshd", ("/usr/sbin/sshd", "/sbin/sshd"))
SSH_KEYGEN = _tool("ssh-keygen")
SFTP = _tool("sftp")


def _skip_reason() -> str | None:
    if os.name != "posix":
        return "Phase 1 tunnel tests require a POSIX host with sshd and ssh"
    missing = [
        label for label, path in (("sshd", SSHD), ("ssh", SSH), ("ssh-keygen", SSH_KEYGEN))
        if path is None
    ]
    if missing:
        return "Phase 1 tunnel tests require sshd and ssh (missing: " + ", ".join(missing) + ")"
    return None


def _make_task(marker: str) -> Task:
    return Task(
        task_version=2, project="Phase 1 tunnel",
        instruction=f"Review the supplied file for {marker}.",
        model="gpt-6.3-astra", effort="high", allowed_paths=["main.py"],
        artifacts={"main.py": f"value = {marker!r}\n"},
    )


def _port_open(host: str, port: int, timeout: float = 0.2) -> bool:
    try:
        with socket.create_connection((host, port), timeout=timeout):
            return True
    except OSError:
        return False


def _wait_port(host: str, port: int, *, open_: bool, timeout: float = 10.0) -> bool:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if _port_open(host, port) is open_:
            return True
        time.sleep(0.02)
    return False


def _pids() -> dict[int, int]:
    parents: dict[int, int] = {}
    for name in os.listdir("/proc"):
        if not name.isdigit():
            continue
        try:
            with open(f"/proc/{name}/status", encoding="ascii", errors="replace") as handle:
                for line in handle:
                    if line.startswith("PPid:"):
                        parents[int(name)] = int(line.split()[1])
                        break
        except OSError:
            continue
    return parents


def _descendants(pid: int) -> list[int]:
    children: dict[int, list[int]] = {}
    for child, parent in _pids().items():
        children.setdefault(parent, []).append(child)
    found: list[int] = []
    pending = [pid]
    seen = {pid}
    while pending:
        parent = pending.pop()
        for child in children.get(parent, ()):
            if child not in seen:
                seen.add(child)
                found.append(child)
                pending.append(child)
    return found


def _alive(pid: int) -> bool:
    try:
        with open(f"/proc/{pid}/stat", encoding="ascii", errors="replace") as handle:
            stat = handle.read()
    except OSError:
        return False
    after = stat.rsplit(")", 1)[1].split()
    return bool(after) and after[0] != "Z"


def _terminate_instance(pid: int, members: list[int]) -> None:
    # Unprivileged tests cannot use a systemd cgroup. Collect this sshd
    # instance's process tree before stopping its listener, which models the
    # per-node instance's KillMode=control-group cleanup.
    pids = [member for member in members if _alive(member)]
    if _alive(pid) and pid not in pids:
        pids.append(pid)
    for target in pids:
        try:
            os.kill(target, signal.SIGTERM)
        except ProcessLookupError:
            pass
    deadline = time.monotonic() + 4.0
    while time.monotonic() < deadline and any(_alive(target) for target in pids):
        time.sleep(0.02)
    for target in pids:
        if _alive(target):
            try:
                os.kill(target, signal.SIGKILL)
            except ProcessLookupError:
                pass
    deadline = time.monotonic() + 2.0
    while time.monotonic() < deadline and any(_alive(target) for target in pids):
        time.sleep(0.02)


def _nonloopback_ipv4s() -> list[str]:
    import fcntl
    import struct

    addresses: list[str] = []
    for _, name in socket.if_nameindex():
        sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        try:
            request = struct.pack("256s", name[:15].encode("ascii"))
            response = fcntl.ioctl(sock.fileno(), 0x8915, request)
            address = socket.inet_ntoa(response[20:24])
        except OSError:
            continue
        finally:
            sock.close()
        if not address.startswith("127.") and address != "0.0.0.0":
            addresses.append(address)
    return addresses


class _SentinelTCP:
    def __init__(self):
        self.sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self.sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self.sock.bind(("127.0.0.1", 0))
        self.sock.listen(5)
        self.sock.settimeout(0.05)
        self.port = self.sock.getsockname()[1]
        self.connections: list[tuple] = []
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._serve, daemon=True)
        self._thread.start()

    def _serve(self) -> None:
        while not self._stop.is_set():
            try:
                connection, peer = self.sock.accept()
            except socket.timeout:
                continue
            except OSError:
                break
            self.connections.append(peer)
            try:
                connection.close()
            except OSError:
                pass

    def stop(self) -> None:
        self._stop.set()
        try:
            self.sock.close()
        except OSError:
            pass
        self._thread.join(timeout=2.0)


class _SentinelUnix:
    def __init__(self, path: Path):
        self.path = path
        self.sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        self.sock.bind(str(path))
        self.sock.listen(5)
        self.sock.settimeout(0.05)
        self.connections: list[bytes] = []
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._serve, daemon=True)
        self._thread.start()

    def _serve(self) -> None:
        while not self._stop.is_set():
            try:
                connection, _ = self.sock.accept()
            except socket.timeout:
                continue
            except OSError:
                break
            self.connections.append(b"accepted")
            try:
                connection.close()
            except OSError:
                pass

    def stop(self) -> None:
        self._stop.set()
        try:
            self.sock.close()
        except OSError:
            pass
        self._thread.join(timeout=2.0)
        try:
            self.path.unlink()
        except OSError:
            pass


class _SshdInstance:
    def __init__(self, test: "Phase1TunnelTests", name: str, port: int,
                 host_key: Path, authorized_keys: Path):
        self.test = test
        self.name = name
        self.port = port
        self.host_key = host_key
        self.authorized_keys = authorized_keys
        self.dir = test.root / "sshd" / f"{name}-{port}"
        self.dir.mkdir(parents=True, exist_ok=True, mode=0o700)
        os.chmod(self.dir, 0o700)
        self.config_path = self.dir / "sshd_config"
        self.pid_path = self.dir / "sshd.pid"
        self.log_path = self.dir / "sshd.log"
        self.proc: subprocess.Popen | None = None
        self._write_config()

    def _write_config(self) -> None:
        lines = [
            f"Port {self.port}",
            "ListenAddress 127.0.0.1",
            f"HostKey {self.host_key}",
            f"PidFile {self.pid_path}",
            "UsePAM no",
            # Test-only: the temporary tree lives below /tmp, so StrictModes
            # would reject the fixture path. The shipped Match Group cannot
            # select a separate account when sshd runs unprivileged, so the
            # same directives are applied globally here.
            "StrictModes no",
            f"AllowUsers {self.test.user}",
            *self.test._render_sshd_fragment(self.authorized_keys),
        ]
        self.test._write_private_file(self.config_path, "\n".join(lines) + "\n")

    def start(self) -> None:
        if self.proc is not None:
            raise AssertionError("sshd instance already started")
        if _port_open("127.0.0.1", self.port, timeout=0.2):
            raise AssertionError(f"sshd {self.name} port {self.port} is already in use")
        check = subprocess.run(
            [SSHD, "-t", "-f", str(self.config_path)],
            capture_output=True, text=True, timeout=10,
        )
        if check.returncode != 0:
            raise AssertionError(f"sshd config rejected: {check.stderr}")
        log = open(self.log_path, "ab")
        try:
            self.proc = subprocess.Popen(
                [SSHD, "-D", "-e", "-f", str(self.config_path)],
                stdin=subprocess.DEVNULL, stdout=log, stderr=log,
                start_new_session=True,
            )
        finally:
            log.close()
        deadline = time.monotonic() + 10.0
        while time.monotonic() < deadline:
            if self.proc.poll() is not None:
                log_text = self.log_path.read_text(encoding="utf-8", errors="replace")
                raise AssertionError(f"sshd {self.name} exited early:\n{log_text}")
            if _port_open("127.0.0.1", self.port):
                return
            time.sleep(0.02)
        raise AssertionError(f"sshd {self.name} did not start listening")

    def stop(self) -> None:
        proc = self.proc
        if proc is None:
            return
        members = _descendants(proc.pid)
        # Include descendants of any already reparented session child only while
        # the listener tree is intact; collect before signalling the listener.
        self.proc = None
        _terminate_instance(proc.pid, members)
        try:
            proc.wait(timeout=2.0)
        except subprocess.TimeoutExpired:
            pass
        if not _wait_port("127.0.0.1", self.port, open_=False, timeout=5.0):
            raise AssertionError(f"sshd {self.name} listener did not close")


class _Tunnel:
    def __init__(self, test: "Phase1TunnelTests", argv: list[str], log_path: Path):
        self.test = test
        self.argv = argv
        self.log_path = log_path
        self.proc: subprocess.Popen | None = None

    def start(self) -> None:
        if self.proc is not None:
            raise AssertionError("tunnel already started")
        with open(self.log_path, "ab") as log:
            self.proc = subprocess.Popen(
                self.argv, stdin=subprocess.DEVNULL, stdout=log, stderr=log,
                env=self.test._ssh_env(), start_new_session=True,
            )

    def stop(self) -> None:
        proc, self.proc = self.proc, None
        if proc is None:
            return
        if proc.poll() is None:
            try:
                os.killpg(proc.pid, signal.SIGTERM)
            except ProcessLookupError:
                pass
            try:
                proc.wait(timeout=3.0)
            except subprocess.TimeoutExpired:
                try:
                    os.killpg(proc.pid, signal.SIGKILL)
                except ProcessLookupError:
                    pass
                proc.wait(timeout=2.0)
        else:
            proc.wait()


class _TunnelSupervisor:
    def __init__(self, test: "Phase1TunnelTests", argv: list[str], log_path: Path):
        self.test = test
        self.argv = argv
        self.log_path = log_path
        self.proc: subprocess.Popen | None = None
        self.spawns = 0
        self.lock = threading.Lock()
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None

    def start(self) -> None:
        self._thread = threading.Thread(target=self._run, daemon=True)
        self._thread.start()

    def _run(self) -> None:
        while not self._stop.is_set():
            with open(self.log_path, "ab") as log:
                proc = subprocess.Popen(
                    self.argv, stdin=subprocess.DEVNULL, stdout=log, stderr=log,
                    env=self.test._ssh_env(), start_new_session=True,
                )
            with self.lock:
                self.proc = proc
                self.spawns += 1
            while proc.poll() is None and not self._stop.wait(0.02):
                pass
            if proc.poll() is None:
                try:
                    os.killpg(proc.pid, signal.SIGTERM)
                except ProcessLookupError:
                    pass
                try:
                    proc.wait(timeout=2.0)
                except subprocess.TimeoutExpired:
                    try:
                        os.killpg(proc.pid, signal.SIGKILL)
                    except ProcessLookupError:
                        pass
                    proc.wait(timeout=2.0)
            with self.lock:
                if self.proc is proc:
                    self.proc = None
            if not self._stop.is_set():
                self._stop.wait(0.08)

    def stop(self) -> None:
        self._stop.set()
        if self._thread is None:
            return
        with self.lock:
            proc = self.proc
        if proc is not None and proc.poll() is None:
            try:
                os.killpg(proc.pid, signal.SIGTERM)
            except ProcessLookupError:
                pass
        self._thread.join(timeout=5.0)


SKIP_REASON = _skip_reason()


@unittest.skipIf(SKIP_REASON is not None, SKIP_REASON or "")
class Phase1TunnelTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.user = pwd.getpwuid(os.getuid()).pw_name
        cls._ports = set()
        cls._hub_tmp = tempfile.TemporaryDirectory()
        cls.hub_root = Path(cls._hub_tmp.name).resolve()
        os.chmod(cls.hub_root, 0o700)
        cls.hub_backend_port = _next_port(cls._ports)
        cls.n_port = _next_port(cls._ports)
        cls.origin = f"https://127.0.0.1:{cls.n_port}"
        cls.database = cls.hub_root / "hub.sqlite3"
        cls.hub_config_path = cls.hub_root / "hub.json"
        cls.env = {**os.environ, "HUB_TEST_DOT_TOKEN": WORKER_TOKEN}
        generate_hub_key(cls.hub_root / "hub.key")
        cls.ca_pem, cls.cert_pem, cls.key_pem = _certificates(cls.hub_root)
        _write_config(cls.hub_config_path, {
            "mode": "hub", "database": "hub.sqlite3",
            "workers": {"dot": {"token_env": "HUB_TEST_DOT_TOKEN"}},
            "hub": {
                "origin": cls.origin, "key_file": "hub.key",
                "listen": {
                    "mode": "direct-tls", "host": "127.0.0.1", "port": cls.hub_backend_port,
                    "tls": {"cert_file": "tls.crt", "key_file": "tls.key"},
                },
            },
        })
        cls.host_key_path, _, cls.host_public_blob = _generate_ssh_key(cls.hub_root / "host-key")
        cls._hub_process = subprocess.Popen(
            [sys.executable, "-m", "babojubus", "--config", str(cls.hub_config_path), "hub", "start"],
            cwd=ROOT, env=cls.env, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
        )
        deadline = time.monotonic() + 30.0
        while time.monotonic() < deadline:
            if cls._hub_process.poll() is not None:
                out, err = cls._hub_process.communicate()
                raise AssertionError(f"Hub exited early: {out}\n{err}")
            if _port_open("127.0.0.1", cls.hub_backend_port):
                result = _run_cli(cls.hub_config_path, "hub", "status")
                if result.returncode == 0:
                    try:
                        if json.loads(result.stdout)["ready"]:
                            return
                    except (json.JSONDecodeError, KeyError):
                        pass
            time.sleep(0.03)
        cls.tearDownClass()
        raise AssertionError("Hub did not become ready")

    @classmethod
    def tearDownClass(cls):
        process = getattr(cls, "_hub_process", None)
        cls._hub_process = None
        if process is not None:
            if process.poll() is None:
                process.terminate()
                try:
                    process.communicate(timeout=8.0)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.communicate()
            else:
                process.communicate()
        temp = getattr(cls, "_hub_tmp", None)
        cls._hub_tmp = None
        if temp is not None:
            temp.cleanup()

    def setUp(self):
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory())).resolve()
        os.chmod(self.root, 0o700)
        self._ports: set[int] = set(type(self)._ports)
        self._tunnels: list[_Tunnel] = []
        self._supervisors: list[_TunnelSupervisor] = []
        self._sshd_instances: list[_SshdInstance] = []
        self._sentinels: list = []
        self._children: list[subprocess.Popen] = []
        self._nohome = self.root / "nohome"
        self._nohome.mkdir(mode=0o700)

    def tearDown(self):
        for supervisor in self._supervisors:
            supervisor.stop()
        for tunnel in self._tunnels:
            tunnel.stop()
        for child in self._children:
            if child.poll() is None:
                try:
                    os.killpg(child.pid, signal.SIGTERM)
                except ProcessLookupError:
                    pass
                try:
                    child.wait(timeout=2.0)
                except subprocess.TimeoutExpired:
                    try:
                        os.killpg(child.pid, signal.SIGKILL)
                    except ProcessLookupError:
                        pass
        for sshd in self._sshd_instances:
            sshd.stop()
        for sentinel in self._sentinels:
            sentinel.stop()

    def _new_port(self) -> int:
        return _next_port(self._ports)

    def _ssh_env(self) -> dict[str, str]:
        return {
            "PATH": os.environ.get("PATH", "/usr/bin:/bin"),
            "HOME": str(self._nohome),
            "LC_ALL": "C",
        }

    def _write_private_file(self, path: Path, text: str) -> None:
        _write_private_text(path, text)

    def _generate_key(self, path: Path) -> tuple[Path, Path, str]:
        return _generate_ssh_key(path)

    def _render_sshd_fragment(self, authorized_keys: Path) -> list[str]:
        raw = SSHD_FRAGMENT.read_text(encoding="utf-8")
        for expected in (
            "Match Group bb-tunnels",
            "AuthorizedKeysFile /etc/ssh/bb-authorized/%u",
            "PermitOpen 127.0.0.1:8743",
            "Match all",
        ):
            self.assertIn(expected, raw)
        directives = []
        for line in raw.splitlines():
            stripped = line.strip()
            if not stripped or stripped.startswith("Match "):
                continue
            if not line[:1].isspace():
                raise AssertionError(f"Unexpected sshd fragment line: {line!r}")
            rendered = (
                stripped
                .replace("/etc/ssh/bb-authorized/%u", str(authorized_keys))
                .replace("127.0.0.1:8743", f"127.0.0.1:{self.hub_backend_port}")
            )
            directives.append(rendered)
        rendered_text = "\n".join(directives)
        self.assertNotIn("8743", rendered_text)
        return directives

    def _render_client_config(self, node: dict, local_forward: str, tag: str) -> Path:
        raw = CLIENT_FRAGMENT.read_text(encoding="utf-8")
        for expected in (
            "HostName edge.example.invalid",
            "User bb-tun-a",
            "Port 22",
            "UserKnownHostsFile /etc/bb/tunnel/known_hosts",
            "IdentityFile /etc/bb/tunnel/node-key",
            "LocalForward 127.0.0.2:443 127.0.0.1:8743",
        ):
            self.assertIn(expected, raw)
        rendered = []
        for line in raw.splitlines():
            stripped = line.strip()
            if stripped.startswith("HostName "):
                rendered.append("    HostName 127.0.0.1")
            elif stripped.startswith("User "):
                rendered.append(f"    User {self.user}")
            elif stripped.startswith("Port "):
                rendered.append(f"    Port {node['sshd'].port}")
            elif stripped.startswith("UserKnownHostsFile "):
                rendered.append(f"    UserKnownHostsFile {node['known_hosts']}")
            elif stripped.startswith("IdentityFile "):
                rendered.append(f"    IdentityFile {node['key']}")
            elif stripped.startswith("LocalForward "):
                rendered.append(f"    LocalForward {local_forward}")
            else:
                rendered.append(line)
        text = "\n".join(rendered) + "\n"
        self.assertNotIn("8743", text)
        path = node["dir"] / f"client-{tag}.conf"
        self._write_private_file(path, text)
        return path

    def _unit_argv(self, client_config: Path) -> list[str]:
        raw = SERVICE_FRAGMENT.read_text(encoding="utf-8")
        expected = "ExecStart=/usr/bin/ssh -F /etc/bb/tunnel/ssh_config -NT bb-node-path"
        self.assertIn(expected, raw)
        line, = [entry for entry in raw.splitlines() if entry.startswith("ExecStart=")]
        argv = shlex.split(line.split("=", 1)[1])
        argv[argv.index("/usr/bin/ssh")] = SSH
        argv[argv.index("/etc/bb/tunnel/ssh_config")] = str(client_config)
        return argv

    def _write_authorized_keys(self, path: Path, key_blob: str, key_type: str, marker: str) -> None:
        line = (
            f'restrict,port-forwarding,permitopen="127.0.0.1:{self.hub_backend_port}",'
            f'command="/usr/bin/false" {key_type} {key_blob} {marker}\n'
        )
        self._write_private_file(path, line)

    def _start_sshd(self, name: str, port: int | None, host_key: Path,
                    authorized_keys: Path) -> _SshdInstance:
        instance = _SshdInstance(
            self, name, port if port is not None else self._new_port(), host_key, authorized_keys,
        )
        instance.start()
        self._sshd_instances.append(instance)
        return instance

    def _provision_node(self, name: str) -> dict:
        directory = self.root / "nodes" / name
        directory.mkdir(parents=True, mode=0o700)
        os.chmod(directory, 0o700)
        key, _, key_blob = self._generate_key(directory / "node-key")
        sshd_port = self._new_port()
        known_hosts = directory / "known_hosts"
        self._write_private_file(
            known_hosts,
            f"bb-hub-transport ssh-ed25519 {self.host_public_blob}\n",
        )
        authorized_keys = directory / "authorized_keys"
        public_parts = Path(str(key) + ".pub").read_text(encoding="ascii").split()
        self._write_authorized_keys(authorized_keys, public_parts[1], public_parts[0], name)
        sshd = self._start_sshd(name, sshd_port, self.host_key_path, authorized_keys)
        config = directory / "config.json"
        _write_config(config, {
            "mode": "remote",
            "remote": {
                "origin": self.origin,
                "ca_file": str(self.hub_root / "ca.crt"),
                "credential_file": "credential.json",
            },
        })
        return {
            "name": name, "dir": directory, "key": key, "known_hosts": known_hosts,
            "authorized_keys": authorized_keys, "sshd": sshd, "config": config,
        }

    def _invite(self, name: str) -> str:
        output = self.root / name
        result = _run_cli(self.hub_config_path, "hub", "invite", "--ttl", "120", "--output", str(output))
        self.assertEqual(result.returncode, 0, result.stderr)
        return output.read_text(encoding="utf-8").strip()

    def _connect(self, config: Path, invitation: str) -> dict:
        result = _run_cli(config, "remote", "connect", stdin=invitation + "\n")
        self.assertEqual(result.returncode, 0, result.stderr)
        return json.loads(result.stdout)

    def _status(self, config: Path) -> dict:
        result = _run_cli(config, "remote", "status")
        self.assertEqual(result.returncode, 0, result.stderr)
        return json.loads(result.stdout)

    def _wait_status(self, config: Path, node_id: str, hub_id: str, timeout: float = 15.0) -> dict:
        deadline = time.monotonic() + timeout
        last = None
        while time.monotonic() < deadline:
            result = _run_cli(config, "remote", "status", timeout=10)
            if result.returncode == 0:
                try:
                    report = json.loads(result.stdout)
                except json.JSONDecodeError:
                    report = None
                last = report
                if (
                    report is not None and report.get("server_confirmed") is True
                    and report.get("node_id") == node_id and report.get("hub_id") == hub_id
                    and report.get("origin") == self.origin
                ):
                    return report
            time.sleep(0.04)
        self.fail(f"remote status did not confirm identity: {last!r}")

    def _submit_work(self, config: Path, marker: str, batch_id: str = "shared"):
        work = self.root / "work" / marker
        work.mkdir(parents=True, mode=0o700)
        os.chmod(work, 0o700)
        task_path = work / "task-1.json"
        _write_private(task_path, _make_task(marker).model_dump_json())
        manifest = _run_cli(
            config, "manifest", "--work", str(work), "--cli", sys.executable,
            "--batch-id", batch_id, "--worker", "dot", "--channel", "none",
            "--task", str(task_path), timeout=15,
        )
        self.assertEqual(manifest.returncode, 0, manifest.stderr)
        digest = json.loads(manifest.stdout)["sha256"]
        return _run_cli(
            config, "submit", batch_id, "--worker", "dot", "--channel", "none",
            "--cli", sys.executable, "--work", str(work), "--approved-sha256", digest,
            timeout=15,
        )

    def _task_count(self) -> int:
        with closing(sqlite3.connect(f"file:{self.database}?mode=ro", uri=True, timeout=5)) as db:
            return db.execute("SELECT COUNT(*) FROM tasks").fetchone()[0]

    def _task_exists(self, task_id: str) -> bool:
        with closing(sqlite3.connect(f"file:{self.database}?mode=ro", uri=True, timeout=5)) as db:
            return db.execute("SELECT 1 FROM tasks WHERE id = ?", (task_id,)).fetchone() is not None

    def _run_cli_error(self, config: Path, *args: str) -> dict:
        result = _invoke_cli(["--json-errors", "--config", str(config), *args])
        self.assertEqual(result.returncode, 2, result.stdout + result.stderr)
        return json.loads(result.stderr)

    def _start_tunnel(self, argv: list[str], log_path: Path) -> _Tunnel:
        tunnel = _Tunnel(self, argv, log_path)
        tunnel.start()
        self._tunnels.append(tunnel)
        return tunnel

    def _start_supervisor(self, argv: list[str], log_path: Path) -> _TunnelSupervisor:
        supervisor = _TunnelSupervisor(self, argv, log_path)
        supervisor.start()
        self._supervisors.append(supervisor)
        return supervisor

    def _run_ssh(self, config: Path, args: list[str], *, input_bytes: bytes = b"",
                 timeout: float = 10.0) -> subprocess.CompletedProcess:
        argv = [SSH, "-F", str(config), *args]
        try:
            return subprocess.run(
                argv, input=input_bytes, capture_output=True, timeout=timeout,
                env=self._ssh_env(),
            )
        except subprocess.TimeoutExpired as error:
            output = error.stderr or b""
            self.fail(
                f"ssh did not finish: {argv}: "
                f"{output.decode('utf-8', errors='replace')[-2000:]}"
            )

    def _start_ssh_process(self, config: Path, args: list[str]) -> subprocess.Popen:
        argv = [SSH, "-F", str(config), *args]
        proc = subprocess.Popen(
            argv, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
            env=self._ssh_env(), start_new_session=True,
        )
        self._children.append(proc)
        return proc

    def _probe_forward(self, host: str, port: int, timeout: float = 5.0) -> bytes:
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            try:
                with socket.create_connection((host, port), timeout=1.0) as connection:
                    connection.settimeout(1.0)
                    try:
                        connection.sendall(b"probe\n")
                        return connection.recv(64)
                    except OSError:
                        return b""
            except OSError:
                time.sleep(0.03)
        self.fail(f"local forward {host}:{port} did not accept a connection")

    def _sshd_effective(self, instance: _SshdInstance) -> dict[str, str]:
        result = subprocess.run(
            [
                SSHD, "-T", "-f", str(instance.config_path),
                "-C", f"user={self.user},host=localhost,addr=127.0.0.1",
            ],
            capture_output=True, text=True, timeout=10,
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        settings = {}
        for line in result.stdout.splitlines():
            if " " in line:
                key, value = line.split(" ", 1)
                settings[key] = value.strip()
        return settings

    def test_node_forward_only(self):
        node = self._provision_node("node-a")
        effective = self._sshd_effective(node["sshd"])
        self.assertEqual(effective["authenticationmethods"], "publickey")
        self.assertEqual(effective["pubkeyauthentication"], "yes")
        self.assertEqual(effective["passwordauthentication"], "no")
        self.assertEqual(effective["kbdinteractiveauthentication"], "no")
        self.assertEqual(effective["allowtcpforwarding"], "local")
        self.assertEqual(effective["permitopen"], f"127.0.0.1:{self.hub_backend_port}")
        self.assertEqual(effective["permitlisten"], "none")
        self.assertEqual(effective["allowstreamlocalforwarding"], "no")
        self.assertEqual(effective["allowagentforwarding"], "no")
        self.assertEqual(effective["x11forwarding"], "no")
        self.assertEqual(effective["permittty"], "no")
        self.assertEqual(effective["permittunnel"], "no")
        self.assertEqual(effective["permituserrc"], "no")
        self.assertEqual(effective["gatewayports"], "no")
        self.assertEqual(effective["maxsessions"], "0")
        self.assertEqual(effective["forcecommand"], "/usr/bin/false")

        intended = f"127.0.0.1:{self.n_port} 127.0.0.1:{self.hub_backend_port}"
        client_config = self._render_client_config(node, intended, "intended")
        tunnel = self._start_tunnel(self._unit_argv(client_config), node["dir"] / "intended.log")
        self.assertTrue(_wait_port("127.0.0.1", self.n_port, open_=True))
        self.assertIsNotNone(tunnel.proc)
        self.assertIsNone(tunnel.proc.poll())

        for address in _nonloopback_ipv4s():
            with self.subTest(nonloopback=address):
                with self.assertRaises(OSError):
                    with socket.create_connection((address, self.n_port), timeout=1.0):
                        self.fail("local forward listened beyond loopback")

        enrollment = self._connect(node["config"], self._invite("invite-intended"))
        report = self._status(node["config"])
        self.assertTrue(report["server_confirmed"])
        self.assertEqual(report["node_id"], enrollment["node_id"])
        self.assertEqual(report["origin"], self.origin)

        shared_port = self._new_port()
        shared_config = self._render_client_config(
            node, f"127.0.0.2:{shared_port} 127.0.0.1:{self.hub_backend_port}", "shared-dns",
        )
        shared_tunnel = self._start_tunnel(
            self._unit_argv(shared_config), node["dir"] / "shared-dns.log",
        )
        self.assertTrue(_wait_port("127.0.0.2", shared_port, open_=True))
        credential = json.loads(
            (node["dir"] / "credential.json").read_text(encoding="utf-8"),
        )["credential"]
        tls_context = ssl.create_default_context(cafile=str(self.hub_root / "ca.crt"))
        tls_context.minimum_version = ssl.TLSVersion.TLSv1_2
        with socket.create_connection(("127.0.0.2", shared_port), timeout=5.0) as raw:
            with tls_context.wrap_socket(raw, server_hostname="127.0.0.1") as secure:
                request = (
                    f"GET {WHOAMI_PATH} HTTP/1.1\r\nHost: 127.0.0.1:{self.n_port}\r\n"
                    f"Authorization: Bearer {credential}\r\nConnection: close\r\n\r\n"
                )
                secure.sendall(request.encode("ascii"))
                chunks = []
                while True:
                    chunk = secure.recv(4096)
                    if not chunk:
                        break
                    chunks.append(chunk)
        response = b"".join(chunks)
        self.assertIn(b" 200 ", response.split(b"\r\n", 1)[0])
        whoami = json.loads(response.split(b"\r\n\r\n", 1)[1])
        self.assertEqual(whoami["node_id"], enrollment["node_id"])
        self.assertEqual(whoami["origin"], self.origin)
        shared_tunnel.stop()

        restricted_port = self._new_port()
        restricted_config = self._render_client_config(
            node, f"127.0.0.1:{restricted_port} 127.0.0.1:{self.hub_backend_port}", "restricted",
        )
        sentinel_path = self.root / "exec-sentinel"
        denied = self._run_ssh(
            restricted_config, ["bb-node-path", "/usr/bin/touch", str(sentinel_path)],
        )
        self.assertNotEqual(denied.returncode, 0)
        self.assertFalse(sentinel_path.exists())

        pty_path = self.root / "pty-sentinel"
        denied = self._run_ssh(
            restricted_config, ["-tt", "bb-node-path", "/usr/bin/touch", str(pty_path)],
        )
        self.assertNotEqual(denied.returncode, 0)
        self.assertFalse(pty_path.exists())

        denied = self._run_ssh(
            restricted_config, ["-s", "bb-node-path", "sftp"], input_bytes=b"", timeout=10.0,
        )
        self.assertNotEqual(denied.returncode, 0)
        if SFTP:
            sentinel_file = self.root / "sftp-sentinel"
            local_file = self.root / "upload.txt"
            self._write_private_file(local_file, "sentinel payload\n")
            executed = subprocess.run(
                [SFTP, "-F", str(restricted_config), "-b", "-", "bb-node-path"],
                input=f"put {local_file} {sentinel_file}\n", capture_output=True, text=True,
                timeout=10.0, env=self._ssh_env(),
            )
            self.assertNotEqual(executed.returncode, 0)
            self.assertFalse(sentinel_file.exists())

        sentinel_tcp = _SentinelTCP()
        self._sentinels.append(sentinel_tcp)
        remote_port = self._new_port()
        denied = self._run_ssh(
            restricted_config,
            ["-N", "-R", f"127.0.0.1:{remote_port}:127.0.0.1:{sentinel_tcp.port}",
             "bb-node-path"],
            timeout=8.0,
        )
        self.assertNotEqual(denied.returncode, 0)
        self.assertFalse(_port_open("127.0.0.1", remote_port, timeout=0.3))
        self.assertEqual(sentinel_tcp.connections, [])

        remote_socket = self.root / "remote-forward.sock"
        denied = self._run_ssh(
            restricted_config,
            ["-N", "-R", f"{remote_socket}:127.0.0.1:{sentinel_tcp.port}", "bb-node-path"],
            timeout=8.0,
        )
        self.assertNotEqual(denied.returncode, 0)
        self.assertFalse(remote_socket.exists())
        self.assertEqual(sentinel_tcp.connections, [])

        sentinel_unix = _SentinelUnix(self.root / "stream-sentinel.sock")
        self._sentinels.append(sentinel_unix)
        stream_port = self._new_port()
        stream_proc = self._start_ssh_process(
            restricted_config,
            ["-NT", "-L", f"127.0.0.1:{stream_port}:{sentinel_unix.path}", "bb-node-path"],
        )
        self.assertTrue(_wait_port("127.0.0.1", stream_port, open_=True))
        self.assertIsNone(stream_proc.poll())
        self.assertEqual(self._probe_forward("127.0.0.1", stream_port), b"")
        self.assertEqual(sentinel_unix.connections, [])
        stream_proc.terminate()
        stream_proc.wait(timeout=5.0)

        attack_port = self._new_port()
        attack_config = self._render_client_config(
            node, f"127.0.0.1:{attack_port} 127.0.0.1:{sentinel_tcp.port}", "other-destination",
        )
        attack_tunnel = self._start_tunnel(
            self._unit_argv(attack_config), node["dir"] / "other-destination.log",
        )
        self.assertTrue(_wait_port("127.0.0.1", attack_port, open_=True))
        self.assertEqual(self._probe_forward("127.0.0.1", attack_port), b"")
        self.assertEqual(sentinel_tcp.connections, [])
        attack_tunnel.stop()

    def test_pinned_reconnect_and_denial(self):
        baseline = self._task_count()
        node = self._provision_node("node-a")
        intended = f"127.0.0.1:{self.n_port} 127.0.0.1:{self.hub_backend_port}"
        client_config = self._render_client_config(node, intended, "pinned")
        supervisor = self._start_supervisor(
            self._unit_argv(client_config), node["dir"] / "supervisor.log",
        )
        self.assertTrue(_wait_port("127.0.0.1", self.n_port, open_=True))

        enrollment = self._connect(node["config"], self._invite("invite-a"))
        report = self._wait_status(node["config"], enrollment["node_id"], enrollment["hub_id"])
        self.assertEqual(
            (report["origin"], report["hub_id"], report["node_id"]),
            (self.origin, enrollment["hub_id"], enrollment["node_id"]),
        )
        accepted = self._submit_work(node["config"], "before-reconnect")
        self.assertEqual(accepted.returncode, 0, accepted.stderr)
        self.assertEqual(self._task_count(), baseline + 1)

        node["sshd"].stop()
        self.assertTrue(_wait_port("127.0.0.1", self.n_port, open_=False))
        restarted = self._start_sshd(
            "node-a", node["sshd"].port, self.host_key_path, node["authorized_keys"],
        )
        node["sshd"] = restarted
        self.assertTrue(_wait_port("127.0.0.1", self.n_port, open_=True, timeout=15.0))
        deadline = time.monotonic() + 15.0
        while time.monotonic() < deadline and supervisor.spawns < 2:
            time.sleep(0.03)
        self.assertGreaterEqual(supervisor.spawns, 2)
        report = self._wait_status(node["config"], enrollment["node_id"], enrollment["hub_id"])
        self.assertEqual(report["origin"], self.origin)
        resumed = self._submit_work(node["config"], "after-reconnect", "resume")
        self.assertEqual(resumed.returncode, 0, resumed.stderr)
        self.assertEqual(self._task_count(), baseline + 2)
        supervisor.stop()

        node["sshd"].stop()
        new_host_key, _, _ = self._generate_key(self.root / "new-host-key")
        node["sshd"] = self._start_sshd(
            "node-a", node["sshd"].port, new_host_key, node["authorized_keys"],
        )
        denied = self._run_ssh(client_config, ["-NT", "bb-node-path"], timeout=10.0)
        stderr = denied.stderr.decode("utf-8", errors="replace")
        self.assertNotEqual(denied.returncode, 0)
        self.assertTrue(
            "Host key verification failed" in stderr
            or "REMOTE HOST IDENTIFICATION HAS CHANGED" in stderr,
            stderr,
        )
        self.assertFalse(_port_open("127.0.0.1", self.n_port, timeout=0.3))
        before = self._task_count()
        blocked = self._submit_work(node["config"], "changed-host-key", "changed-host")
        self.assertNotEqual(blocked.returncode, 0)
        self.assertEqual(self._task_count(), before)

        node["sshd"].stop()
        node["sshd"] = self._start_sshd(
            "node-a", node["sshd"].port, self.host_key_path, node["authorized_keys"],
        )
        tunnel = self._start_tunnel(
            self._unit_argv(client_config), node["dir"] / "restored.log",
        )
        self.assertTrue(_wait_port("127.0.0.1", self.n_port, open_=True))
        self._wait_status(node["config"], enrollment["node_id"], enrollment["hub_id"])

        remote_config = Config.load(node["config"])
        changed_settings = json.loads(node["config"].read_text(encoding="utf-8"))
        changed_settings["remote"]["ca_file"] = str(self.hub_root / "other-ca.crt")
        _write_config(node["config"], changed_settings)
        Config.load(node["config"])
        before = self._task_count()
        untrusted = self._submit_work(node["config"], "untrusted-tls", "untrusted-tls")
        self.assertNotEqual(untrusted.returncode, 0)
        self.assertEqual(self._task_count(), before)
        denied_status = _run_cli(node["config"], "remote", "status")
        self.assertNotEqual(denied_status.returncode, 0)
        denied_report = json.loads(denied_status.stdout)
        self.assertFalse(denied_report["server_confirmed"])
        self.assertEqual(denied_report["error"], "REMOTE_TLS_UNVERIFIED")
        self.assertEqual(remote_config.remote.origin, self.origin)
        tunnel.stop()

    def test_per_node_revocation(self):
        node_a = self._provision_node("node-a")
        node_b = self._provision_node("node-b")

        intended = f"127.0.0.1:{self.n_port} 127.0.0.1:{self.hub_backend_port}"
        config_a = self._render_client_config(node_a, intended, "a-canonical")
        tunnel_a = self._start_tunnel(self._unit_argv(config_a), node_a["dir"] / "a-canonical.log")
        self.assertTrue(_wait_port("127.0.0.1", self.n_port, open_=True))
        enrollment_a = self._connect(node_a["config"], self._invite("invite-a"))
        accepted_a = self._submit_work(node_a["config"], "a-work", "shared")
        self.assertEqual(accepted_a.returncode, 0, accepted_a.stderr)
        status_a = json.loads(_run_cli(node_a["config"], "status", "shared").stdout)
        task_a = status_a["tasks"][0]["task_id"]
        tunnel_a.stop()
        self.assertTrue(_wait_port("127.0.0.1", self.n_port, open_=False))

        config_b = self._render_client_config(node_b, intended, "b-canonical")
        tunnel_b = self._start_tunnel(self._unit_argv(config_b), node_b["dir"] / "b-canonical.log")
        self.assertTrue(_wait_port("127.0.0.1", self.n_port, open_=True))
        enrollment_b = self._connect(node_b["config"], self._invite("invite-b"))
        accepted_b = self._submit_work(node_b["config"], "b-work", "shared")
        self.assertEqual(accepted_b.returncode, 0, accepted_b.stderr)
        status_b = json.loads(_run_cli(node_b["config"], "status", "shared").stdout)
        task_b = status_b["tasks"][0]["task_id"]
        self.assertNotEqual(task_a, task_b)
        self.assertEqual(status_b["tasks"][0]["result"], None)

        live_port = self._new_port()
        config_a_live = self._render_client_config(
            node_a, f"127.0.0.1:{live_port} 127.0.0.1:{self.hub_backend_port}", "a-live",
        )
        live_a = self._start_tunnel(self._unit_argv(config_a_live), node_a["dir"] / "a-live.log")
        self.assertTrue(_wait_port("127.0.0.1", live_port, open_=True))
        self._write_private_file(node_a["authorized_keys"], "")
        self.assertIsNone(live_a.proc.poll())
        self.assertTrue(_port_open("127.0.0.1", live_port))

        node_a["sshd"].stop()
        deadline = time.monotonic() + 5.0
        while time.monotonic() < deadline and live_a.proc.poll() is None:
            time.sleep(0.03)
        self.assertIsNotNone(live_a.proc.poll())
        self.assertTrue(_wait_port("127.0.0.1", live_port, open_=False))
        self.assertIsNone(node_b["sshd"].proc.poll())
        self.assertIsNone(tunnel_b.proc.poll())
        self.assertTrue(self._status(node_b["config"])["server_confirmed"])

        node_a["sshd"] = self._start_sshd(
            "node-a", node_a["sshd"].port, self.host_key_path, node_a["authorized_keys"],
        )
        reauth_port = self._new_port()
        reauth_config = self._render_client_config(
            node_a, f"127.0.0.1:{reauth_port} 127.0.0.1:{self.hub_backend_port}", "a-reauth",
        )
        reauth = self._run_ssh(
            reauth_config, ["-NT", "bb-node-path"], timeout=10.0,
        )
        self.assertNotEqual(reauth.returncode, 0)
        self.assertIn(b"Permission denied", reauth.stderr)
        self.assertFalse(_port_open("127.0.0.1", reauth_port, timeout=0.3))

        revoked = _run_cli(self.hub_config_path, "hub", "revoke", enrollment_a["node_id"])
        self.assertEqual(revoked.returncode, 0, revoked.stderr)
        nodes = json.loads(_run_cli(self.hub_config_path, "hub", "nodes").stdout)
        states = {row["node_id"]: row["state"] for row in nodes}
        self.assertEqual(states[enrollment_a["node_id"]], "revoked")
        self.assertEqual(states[enrollment_b["node_id"]], "active")
        self.assertTrue(self._task_exists(task_a))
        self.assertTrue(self._task_exists(task_b))

        credential_a = json.loads(
            (node_a["dir"] / "credential.json").read_text(encoding="utf-8"),
        )["credential"]
        tls_context = ssl.create_default_context(cafile=str(self.hub_root / "ca.crt"))
        tls_context.minimum_version = ssl.TLSVersion.TLSv1_2
        with httpx2.Client(
            verify=tls_context, trust_env=False, follow_redirects=False, timeout=10.0,
        ) as client:
            denied = client.get(
                self.origin + WHOAMI_PATH,
                headers={"Authorization": f"Bearer {credential_a}"},
            )
        self.assertEqual(denied.status_code, 401)
        self.assertEqual(denied.json()["error"]["code"], "NODE_AUTH_REQUIRED")

        report_b = self._status(node_b["config"])
        self.assertTrue(report_b["server_confirmed"])
        self.assertEqual(report_b["node_id"], enrollment_b["node_id"])
        own_b = json.loads(_run_cli(node_b["config"], "status", "shared").stdout)
        self.assertEqual(own_b["tasks"][0]["task_id"], task_b)
        foreign = self._run_cli_error(node_b["config"], "status", task_a.rsplit(":", 1)[0])
        missing = self._run_cli_error(node_b["config"], "status", "missing-batch")
        self.assertEqual(foreign, missing)
        self.assertEqual(foreign["error"]["code"], "UNKNOWN_BATCH")
        self.assertIsNone(node_b["sshd"].proc.poll())
        self.assertIsNone(tunnel_b.proc.poll())


class DisposableGuardTests(unittest.TestCase):
    def test_missing_or_wrong_variable_skips_as_unverified(self):
        for environment in ({}, {DISPOSABLE_ENV: ""}, {DISPOSABLE_ENV: "1"}):
            with self.subTest(environment=environment):
                with self.assertRaises(unittest.SkipTest) as caught:
                    disposable_lane_guard(
                        environment=environment, github_actions=True, prerequisites=(),
                    )
                self.assertIn("not verified", str(caught.exception).lower())

    def test_required_refuses_dirty_or_unmarked_host(self):
        environment = {DISPOSABLE_ENV: "required"}
        cases = (
            {"bb_accounts": ("bb-hub",), "github_actions": True},
            {"bb_units": ("bb-hub.service",), "github_actions": True},
            {"etc_bb_exists": True, "github_actions": True},
            {"fixture_paths": ("/srv/bb-export",), "github_actions": True},
            {"hosts_aliases": ("hub.example.invalid",), "github_actions": True},
            {"host_state_errors": ("a systemd unit directory could not be listed",),
             "github_actions": True},
            {"host_state_errors": ("the hosts file could not be read",),
             "github_actions": True},
            {"github_actions": False, "marker_exists": False},
        )
        for case in cases:
            with self.subTest(case=case):
                with self.assertRaises(DisposableHostRefusal):
                    disposable_lane_guard(
                        environment=environment, prerequisites=(), **case,
                    )

    def test_host_state_refuses_unreadable_units_or_hosts(self):
        with patch.object(Path, "iterdir", side_effect=PermissionError("denied")):
            state = _disposable_host_state()
            self.assertTrue(
                any("unit directory" in error for error in state[7]), state[7],
            )
        with patch.object(Path, "read_text", side_effect=PermissionError("denied")):
            state = _disposable_host_state()
            self.assertIn("the hosts file could not be read", state[7])

    def test_hosts_cleanup_removes_only_added_lines(self):
        original = b"127.0.0.1 localhost\n::1 localhost\n"
        additions = (
            b"127.0.0.1 oauth.example.invalid\n",
            b"127.0.0.2 hub.example.invalid\n",
        )
        edited = original + b"".join(additions) + b"192.0.2.1 retained.invalid\n"
        self.assertEqual(
            _remove_hosts_additions(edited, additions),
            original + b"192.0.2.1 retained.invalid\n",
        )

    def test_hosted_runner_environment_contract(self):
        for environment, expected in (
            ({"GITHUB_ACTIONS": "true", "RUNNER_ENVIRONMENT": "github-hosted"}, True),
            ({"GITHUB_ACTIONS": "true", "RUNNER_ENVIRONMENT": "self-hosted"}, False),
            ({"GITHUB_ACTIONS": "true"}, False),
            ({"GITHUB_ACTIONS": "false", "RUNNER_ENVIRONMENT": "github-hosted"}, False),
            ({}, False),
        ):
            with self.subTest(environment=environment):
                with patch.dict(os.environ, {}, clear=False):
                    for key in ("GITHUB_ACTIONS", "RUNNER_ENVIRONMENT"):
                        os.environ.pop(key, None)
                    os.environ.update(environment)
                    state = _disposable_host_state()
                    self.assertEqual(state[5], expected)
                    with patch.dict(os.environ, {DISPOSABLE_ENV: "required"}):
                        guard_environment = {
                            DISPOSABLE_ENV: "required", **environment,
                        }
                        if expected:
                            disposable_lane_guard(
                                environment=guard_environment, prerequisites=(),
                            )
                        else:
                            with self.assertRaises(DisposableHostRefusal):
                                disposable_lane_guard(
                                    environment=guard_environment, prerequisites=(),
                                )

    def test_required_missing_prerequisite_fails_instead_of_skipping(self):
        with self.assertRaises(DisposablePrerequisiteFailure) as caught:
            disposable_lane_guard(
                environment={DISPOSABLE_ENV: "required"}, github_actions=True,
                prerequisites=("root privileges are required",),
            )
        self.assertIn("root privileges are required", str(caught.exception))

    def test_required_clean_marked_host_passes_guard(self):
        disposable_lane_guard(
            environment={DISPOSABLE_ENV: "required"}, github_actions=True, prerequisites=(),
        )
        disposable_lane_guard(
            environment={DISPOSABLE_ENV: "required"}, marker_exists=True, prerequisites=(),
        )

    def test_setup_refusal_registers_no_cleanup(self):
        before = list(getattr(Phase1DisposableTests, "_class_cleanups", ()))
        dirty_states = (
            ((), (), False, ("/srv/bb-export",), (), True, False, ()),
            ((), (), False, (), ("hub.example.invalid",), True, False, ()),
            ((), (), False, (), (), True, False, ("the hosts file could not be read",)),
        )
        for state in dirty_states:
            with self.subTest(state=state):
                with (
                    patch.dict(os.environ, {DISPOSABLE_ENV: "required"}),
                    patch.object(
                        sys.modules[__name__], "_disposable_host_state", return_value=state,
                    ),
                    patch.object(
                        Phase1DisposableTests, "_prepare_base_fixture",
                        side_effect=AssertionError("fixture preparation ran after refusal"),
                    ),
                ):
                    with self.assertRaises(DisposableHostRefusal):
                        Phase1DisposableTests.setUpClass()
                self.assertEqual(
                    list(getattr(Phase1DisposableTests, "_class_cleanups", ())), before,
                )


class Phase1DisposableTests(unittest.TestCase):
    """Root-only disposable VM lane. Never run this on a real machine."""

    @classmethod
    def setUpClass(cls):
        (
            accounts, units, etc_bb, fixture_paths, hosts_aliases,
            github_actions, marker, host_state_errors,
        ) = _disposable_host_state()
        disposable_lane_guard(
            environment=os.environ, bb_accounts=accounts, bb_units=units,
            etc_bb_exists=etc_bb, fixture_paths=fixture_paths,
            hosts_aliases=hosts_aliases, host_state_errors=host_state_errors,
            github_actions=github_actions, marker_exists=marker,
        )
        cls._base_created_run_sshd = False
        cls._created_usr_local_libexec = False
        cls._hosts_additions: tuple[bytes, ...] = ()
        cls._issuer_server: _DisposableOAuthIssuer | None = None
        cls.addClassCleanup(cls._cleanup_base_fixture)
        cls._prepare_base_fixture()

    @classmethod
    def tearDownClass(cls):
        # Class cleanups registered with addClassCleanup perform the teardown.
        pass

    @classmethod
    def _cleanup_base_fixture(cls):
        for unit in (
            "bb-hub-window.timer", "bb-hub-window.service",
            "bb-capture@hub-preflight.service", "bb-capture@hub.service",
            "bb-capture@dispatcher.service", "bb-capture@dispatcher.timer",
            "bb-mirror@hub.timer", "bb-mirror@dispatcher.timer",
            "bb-mirror@hub.service", "bb-mirror@dispatcher.service",
            "bb-export-sshd.service", "bb-sshd-node-a.service", "bb-sshd-node-b.service",
            "bb-tunnel.service", "bb-tunnel-b.service", "bb-hub.service",
        ):
            _systemctl_quiet("disable", "--now", unit, timeout=20)
            _systemctl_quiet("stop", unit, timeout=20)
            _systemctl_quiet("reset-failed", unit, timeout=20)
        server = getattr(cls, "_issuer_server", None)
        if server is not None:
            server.stop()
            cls._issuer_server = None
        for path in _BASE_FIXTURE_PATHS:
            _remove_path_quiet(path)
        for account in (
            "bb-hub", "bb-tun-a", "bb-tun-b", "bb-tunnel", "bb-fetch-hub",
            "bb-fetch-dispatcher", "bb-mirror", "bb-dispatcher",
        ):
            cls._delete_fixture_account(account)
        for group in (
            "bb-hub", "bb-tun-a", "bb-tun-b", "bb-tunnel", "bb-fetch-hub",
            "bb-fetch-dispatcher", "bb-mirror", "bb-dispatcher", "bb-tunnels",
            "bb-read-hub", "bb-read-dispatcher",
        ):
            _root_command(["groupdel", group], timeout=20)
        if cls._hosts_additions:
            try:
                hosts = Path("/etc/hosts")
                current = hosts.read_bytes()
                hosts.write_bytes(_remove_hosts_additions(current, cls._hosts_additions))
            except OSError:
                pass
            cls._hosts_additions = ()
        if getattr(cls, "_base_created_run_sshd", False):
            try:
                Path("/run/sshd").rmdir()
            except OSError:
                pass
            cls._base_created_run_sshd = False
        if getattr(cls, "_created_usr_local_libexec", False):
            try:
                Path("/usr/local/libexec").rmdir()
            except OSError:
                pass
            cls._created_usr_local_libexec = False
        _systemctl_quiet("daemon-reload", timeout=30)

    @classmethod
    def _ensure_run_sshd(cls) -> None:
        path = Path("/run/sshd")
        if not path.exists():
            path.mkdir(mode=0o755)
            os.chmod(path, 0o755)
            cls._base_created_run_sshd = True

    @classmethod
    def _enable_fixture_firewall(cls, uid: int) -> None:
        tools = (shutil.which("iptables"), shutil.which("ip6tables"))
        if any(tool is None for tool in tools):
            raise AssertionError("Fixture firewall tools are missing.")
        for tool in tools:
            result = _root_command([
                tool, "-A", "OUTPUT", "!", "-o", "lo", "-m", "owner",
                "--uid-owner", str(uid), "-j", "REJECT",
            ], timeout=30)
            if result.returncode != 0:
                cls._disable_fixture_firewall(uid)
                raise AssertionError("Could not isolate a fixture account.")

    @classmethod
    def _disable_fixture_firewall(cls, uid: int) -> None:
        for tool in (shutil.which("iptables"), shutil.which("ip6tables")):
            if tool is None:
                continue
            _root_command([
                tool, "-D", "OUTPUT", "!", "-o", "lo", "-m", "owner",
                "--uid-owner", str(uid), "-j", "REJECT",
            ], timeout=30)

    @classmethod
    def _create_account(cls, name: str, *, home: str = "/nonexistent") -> None:
        result = _root_command([
            "useradd", "--system", "--user-group", "--no-create-home",
            "--home-dir", home, "--shell", "/usr/sbin/nologin", name,
        ])
        if result.returncode != 0:
            raise AssertionError(f"Could not create fixture account {name}.")
        entry = pwd.getpwnam(name)
        if entry.pw_uid == 0 or entry.pw_gid == 0:
            raise AssertionError(f"Fixture account {name} has an invalid UID or GID.")
        try:
            cls._enable_fixture_firewall(entry.pw_uid)
        except AssertionError:
            cls._delete_fixture_account(name)
            raise

    @classmethod
    def _create_group(cls, name: str) -> None:
        result = _root_command(["groupadd", "--system", name])
        if result.returncode != 0:
            raise AssertionError(f"Could not create fixture group {name}.")

    @classmethod
    def _allow_ssh_login(cls, name: str) -> None:
        result = _root_command(["usermod", "-p", "*", name], timeout=20)
        if result.returncode != 0:
            raise AssertionError(f"Could not set the SSH login password marker for {name}.")

    @classmethod
    def _delete_fixture_account(cls, name: str) -> None:
        try:
            uid: int | None = pwd.getpwnam(name).pw_uid
        except KeyError:
            uid = None
        if uid is not None:
            cls._disable_fixture_firewall(uid)
        _root_command(["userdel", name], timeout=20)
        _root_command(["groupdel", name], timeout=20)

    @classmethod
    def _delete_fixture_group(cls, name: str) -> None:
        _root_command(["groupdel", name], timeout=20)

    @classmethod
    def _prepare_base_fixture(cls) -> None:
        fixture = Path("/etc/bb-test-fixture")
        _make_root_dir(fixture, mode=0o700)
        cls.fixture_root = fixture
        cls.age_bin = shutil.which("age")
        cls.age_keygen_bin = shutil.which("age-keygen")
        cls._generate_age_identities()
        sentinels = fixture / "sentinels"
        _make_root_dir(sentinels, mode=0o700)
        cls.sentinels = {}
        for label, marker in (
            ("administrator", "SYNTHETIC-ADMINISTRATOR-SENTINEL"),
            ("dispatcher", "SYNTHETIC-DISPATCHER-SENTINEL"),
            ("recovery", "SYNTHETIC-RECOVERY-SENTINEL"),
        ):
            path = sentinels / label
            _write_root_file(path, marker + "\n", mode=0o600)
            cls.sentinels[label] = path
        cls._create_account("bb-hub")
        hub_entry = pwd.getpwnam("bb-hub")
        hub_gid = hub_entry.pw_gid
        _make_root_dir(Path("/etc/bb"), mode=0o755)
        _make_root_dir(Path("/etc/bb/hub"), mode=0o700, uid=hub_entry.pw_uid, gid=hub_gid)
        _make_root_dir(Path("/var/lib/bb-hub"), mode=0o700, uid=hub_entry.pw_uid, gid=hub_gid)
        _make_root_dir(Path("/opt/bb"), mode=0o755)
        _make_root_dir(Path("/opt/bb/bin"), mode=0o755)
        if not Path("/usr/local/libexec").exists():
            cls._created_usr_local_libexec = True
        _make_root_dir(Path("/usr/local/libexec/bb"), mode=0o755)
        launcher = Path("/opt/bb/bin/babojubus")
        _write_root_file(
            launcher,
            f"#!/bin/sh\nexec {shlex.quote(sys.executable)} -B -m babojubus \"$@\"\n",
            mode=0o755,
        )
        shutil.copyfile(ASSETS / "archive.py", Path("/usr/local/libexec/bb/archive.py"))
        shutil.copyfile(ASSETS / "window", Path("/usr/local/libexec/bb/window"))
        os.chmod("/usr/local/libexec/bb/archive.py", 0o755)
        os.chmod("/usr/local/libexec/bb/window", 0o755)
        ca_pem, hub_cert, hub_key, oauth_cert, oauth_key = _test_certificates()
        cls.ca_cert_path = Path("/etc/bb/test-ca.pem")
        _write_root_file(cls.ca_cert_path, ca_pem, mode=0o644)
        _write_root_file(
            Path("/etc/bb/hub/tls.crt"), hub_cert, mode=0o600,
            uid=hub_entry.pw_uid, gid=hub_gid,
        )
        _write_root_file(
            Path("/etc/bb/hub/tls.key"), hub_key, mode=0o600,
            uid=hub_entry.pw_uid, gid=hub_gid,
        )
        oauth_cert_path = fixture / "oauth.crt"
        oauth_key_path = fixture / "oauth.key"
        _write_root_file(oauth_cert_path, oauth_cert, mode=0o600)
        _write_root_file(oauth_key_path, oauth_key, mode=0o600)
        cls._oauth_private_key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
        jwk = json.loads(jwt.algorithms.RSAAlgorithm.to_jwk(cls._oauth_private_key.public_key()))
        jwk.update({"kid": "phase1-test", "use": "sig", "alg": "RS256"})
        cls._issuer_server = _DisposableOAuthIssuer(
            oauth_cert_path, oauth_key_path, {"keys": [jwk]},
        )
        issuer_port = cls._issuer_server.start()
        cls.oauth_issuer_url = f"https://oauth.example.invalid:{issuer_port}"
        cls.oauth_resource_url = "https://hub.example.invalid/mcp"
        cls._append_hosts_entries()
        _write_root_file(
            Path("/etc/bb/hub/config.json"),
            json.dumps({
                "mode": "hub",
                "database": "/var/lib/bb-hub/hub.sqlite3",
                "workers": {"dot": {"oauth_subject": "synthetic-worker"}},
                "oauth": {
                    "issuer": cls.oauth_issuer_url,
                    "jwks_url": cls.oauth_issuer_url + "/jwks",
                    "resource_url": cls.oauth_resource_url,
                    "scope": "bridge:worker",
                },
                "hub": {
                    "origin": "https://hub.example.invalid",
                    "key_file": "/etc/bb/hub/store.key",
                    "listen": {
                        "mode": "direct-tls", "host": "127.0.0.1", "port": 8743,
                        "tls": {
                            "cert_file": "/etc/bb/hub/tls.crt",
                            "key_file": "/etc/bb/hub/tls.key",
                        },
                    },
                },
            }),
            mode=0o600, uid=hub_entry.pw_uid, gid=hub_gid,
        )
        init = _run_as_user("bb-hub", [
            "/opt/bb/bin/babojubus", "--config", "/etc/bb/hub/config.json", "hub", "init-key",
        ])
        cls._require_ok(init, "Hub init-key as bb-hub")
        unit_target = Path("/etc/systemd/system/bb-hub.service")
        _write_root_file(unit_target, (ASSETS / "hub.service").read_text(encoding="utf-8"), mode=0o644)
        dropin_dir = Path("/etc/systemd/system/bb-hub.service.d")
        _make_root_dir(dropin_dir, mode=0o755)
        _write_root_file(
            dropin_dir / "test-oauth-ca.conf",
            "[Service]\nEnvironment=SSL_CERT_FILE=/etc/bb/test-ca.pem\n",
            mode=0o600,
        )
        cls._require_ok(_systemctl_command("daemon-reload"), "systemd daemon-reload")
        cls._require_ok(
            _systemctl_command("enable", "--now", "bb-hub.service"), "enable bb-hub.service",
        )
        cls._wait_hub_ready()
        cls.hub_id = cls._read_hub_id()
        cls._install_capture_fixture()

    @classmethod
    def _install_capture_fixture(cls) -> None:
        hub_entry = pwd.getpwnam("bb-hub")
        hub_gid = hub_entry.pw_gid
        cls._create_group("bb-read-hub")
        cls._create_group("bb-read-dispatcher")
        cls._create_account("bb-dispatcher", home=str(_DISPATCHER_HOME))
        dispatcher_entry = pwd.getpwnam("bb-dispatcher")
        dispatcher_gid = dispatcher_entry.pw_gid
        read_hub_gid = grp.getgrnam("bb-read-hub").gr_gid
        read_dispatcher_gid = grp.getgrnam("bb-read-dispatcher").gr_gid
        _make_root_dir(Path("/srv/bb-export"), mode=0o755)
        _make_root_dir(Path("/srv/bb-export/hub"), mode=0o755)
        _make_root_dir(Path("/srv/bb-export/dispatcher"), mode=0o755)
        _make_root_dir(
            Path("/srv/bb-stage/hub"), mode=0o700,
            uid=hub_entry.pw_uid, gid=hub_gid,
        )
        _make_root_dir(
            Path("/srv/bb-stage/dispatcher"), mode=0o700,
            uid=dispatcher_entry.pw_uid, gid=dispatcher_gid,
        )
        for role, role_uid, _role_gid, read_gid in (
            ("hub", hub_entry.pw_uid, hub_gid, read_hub_gid),
            ("dispatcher", dispatcher_entry.pw_uid, dispatcher_gid, read_dispatcher_gid),
        ):
            published = Path("/srv/bb-export") / role / "published"
            for directory in (published, published / "objects"):
                _make_root_dir(directory, mode=0o2750, uid=role_uid, gid=read_gid)

        dispatcher_home = _DISPATCHER_HOME
        dispatcher_config_dir = dispatcher_home / "config"
        dispatcher_private_dir = dispatcher_home / "private"
        _make_root_dir(
            dispatcher_home, mode=0o700,
            uid=dispatcher_entry.pw_uid, gid=dispatcher_gid,
        )
        _make_root_dir(
            dispatcher_config_dir, mode=0o700,
            uid=dispatcher_entry.pw_uid, gid=dispatcher_gid,
        )
        _make_root_dir(
            dispatcher_private_dir, mode=0o700,
            uid=dispatcher_entry.pw_uid, gid=dispatcher_gid,
        )
        dispatcher_config = dispatcher_config_dir / "config.json"
        dispatcher_credential = dispatcher_private_dir / "credential.json"
        _write_root_file(
            dispatcher_credential,
            b"SYNTHETIC-DISPATCHER-CREDENTIAL-SENTINEL\n", mode=0o600,
            uid=dispatcher_entry.pw_uid, gid=dispatcher_gid,
        )
        _write_root_file(
            dispatcher_config,
            json.dumps({
                "mode": "remote",
                "remote": {
                    "origin": "https://hub.example.invalid",
                    "credential_file": str(dispatcher_credential),
                },
            }),
            mode=0o600, uid=dispatcher_entry.pw_uid, gid=dispatcher_gid,
        )
        dispatcher_known_hosts = dispatcher_config_dir / "ssh-known-hosts"
        known_key_path = Path("/etc/bb-test-fixture/dispatcher-known-host-key")
        _, known_blob = cls._generate_root_key(known_key_path)
        _write_root_file(
            dispatcher_known_hosts,
            f"hub.example.invalid ssh-ed25519 {known_blob}\n",
            mode=0o644, uid=dispatcher_entry.pw_uid, gid=dispatcher_gid,
        )
        dispatcher_profiles = dispatcher_config_dir / "profiles.json"
        _write_root_file(
            dispatcher_profiles,
            json.dumps({
                "version": 2,
                "profiles": {"synthetic-review": {"model": "gpt-6.3-astra", "effort": "high"}},
            }),
            mode=0o600, uid=dispatcher_entry.pw_uid, gid=dispatcher_gid,
        )
        cls.dispatcher_home = dispatcher_home
        cls.dispatcher_config_dir = dispatcher_config_dir
        cls.dispatcher_config = dispatcher_config
        cls.dispatcher_known_hosts = dispatcher_known_hosts
        cls.dispatcher_profiles = dispatcher_profiles

        backup_dir = Path("/etc/bb/backup")
        _make_root_dir(backup_dir, mode=0o755)
        hub_policy = {
            "role": "hub",
            "hub_recipient": cls.hub_age_recipient,
            "dispatcher_recipient": cls.dispatcher_age_recipient,
            "config_file": "/etc/bb/hub/config.json",
            "expected_hub_id": cls.hub_id,
            "expected_origin": "https://hub.example.invalid",
            "max_bytes": 64 * 1024 * 1024,
        }
        dispatcher_policy = {
            "role": "dispatcher",
            "hub_recipient": cls.hub_age_recipient,
            "dispatcher_recipient": cls.dispatcher_age_recipient,
            "config_file": str(dispatcher_config),
            "known_hosts_file": str(dispatcher_known_hosts),
            "profiles_file": str(dispatcher_profiles),
            "max_bytes": 16 * 1024 * 1024,
        }
        _write_root_file(
            backup_dir / "hub.json", json.dumps(hub_policy), mode=0o640,
            uid=0, gid=hub_gid,
        )
        _write_root_file(
            backup_dir / "dispatcher.json", json.dumps(dispatcher_policy), mode=0o640,
            uid=0, gid=dispatcher_gid,
        )
        window_enabled = backup_dir / "window-enabled"
        _write_root_file(window_enabled, b"", mode=0o600)
        cls.window_enabled_path = window_enabled

        systemd_dir = Path("/etc/systemd/system")
        _write_root_file(
            systemd_dir / "bb-hub-window.service",
            (ASSETS / "hub-window.service").read_text(encoding="utf-8"), mode=0o644,
        )
        _write_root_file(
            systemd_dir / "bb-hub-window.timer",
            (ASSETS / "hub-window.timer").read_text(encoding="utf-8"), mode=0o644,
        )
        _write_root_file(
            systemd_dir / "bb-capture@.service",
            (ASSETS / "capture@.service").read_text(encoding="utf-8"), mode=0o644,
        )
        _write_root_file(
            systemd_dir / "bb-capture@dispatcher.timer",
            (ASSETS / "dispatcher-capture.timer").read_text(encoding="utf-8"), mode=0o644,
        )
        preflight_dir = systemd_dir / "bb-capture@hub-preflight.service.d"
        _make_root_dir(preflight_dir, mode=0o755)
        _write_root_file(
            preflight_dir / "override.conf",
            (ASSETS / "capture@hub-preflight.conf").read_text(encoding="utf-8"), mode=0o644,
        )
        dispatcher_dir = systemd_dir / "bb-capture@dispatcher.service.d"
        _make_root_dir(dispatcher_dir, mode=0o755)
        rendered_override = (ASSETS / "capture@dispatcher.conf").read_text(encoding="utf-8")
        for source, replacement in (
            ("<dispatcher-user>", "bb-dispatcher"),
            ("<dispatcher-group>", "bb-dispatcher"),
            ("<dispatcher-uid>", str(dispatcher_entry.pw_uid)),
            ("<dispatcher-gid>", str(dispatcher_gid)),
            ("<config-dir>", str(dispatcher_config_dir)),
            ("<absolute-config>", str(dispatcher_config)),
            ("<absolute-known-hosts>", str(dispatcher_known_hosts)),
            ("<absolute-profiles>", str(dispatcher_profiles)),
        ):
            if source not in rendered_override:
                raise AssertionError("Shipped Dispatcher capture drop-in lost a placeholder.")
            rendered_override = rendered_override.replace(source, replacement)
        profiles_bind = f"# BindReadOnlyPaths={dispatcher_profiles}:{dispatcher_profiles}"
        if profiles_bind not in rendered_override:
            raise AssertionError("Shipped Dispatcher capture drop-in lost its profiles bind.")
        rendered_override = rendered_override.replace(
            profiles_bind,
            f"BindReadOnlyPaths={dispatcher_profiles}:{dispatcher_profiles}",
        )
        for line in rendered_override.splitlines():
            stripped = line.strip()
            if not stripped or stripped.startswith("#"):
                continue
            if "<" in stripped or ">" in stripped:
                raise AssertionError("Dispatcher capture drop-in has an unrendered placeholder.")
        _write_root_file(
            dispatcher_dir / "override.conf", rendered_override, mode=0o644,
        )
        window_dropin = systemd_dir / "bb-hub-window.timer.d"
        _make_root_dir(window_dropin, mode=0o755)
        _write_root_file(
            window_dropin / "test-schedule.conf",
            "[Timer]\nOnCalendar=\nOnActiveSec=1s\nAccuracySec=100ms\n", mode=0o644,
        )
        cls._require_ok(_systemctl_command("daemon-reload"), "systemd daemon-reload")

    @classmethod
    def _generate_age_identities(cls) -> None:
        directory = cls.fixture_root / "identities"
        _make_root_dir(directory, mode=0o700)
        identities = {}
        recipients = {}
        for role in ("hub", "dispatcher"):
            path = directory / f"{role}.age-identity"
            result = _root_command([cls.age_keygen_bin, "-o", str(path)])
            cls._require_ok(result, f"generate {role} test age identity")
            output = result.stdout + result.stderr
            match = re.search(r"Public key:\s*(age1\w+)", output)
            if match is None:
                raise AssertionError(f"age-keygen did not report a {role} public recipient.")
            os.chmod(path, 0o600)
            identities[role] = path
            recipients[role] = match.group(1)
        cls.hub_age_identity = identities["hub"]
        cls.dispatcher_age_identity = identities["dispatcher"]
        cls.hub_age_recipient = recipients["hub"]
        cls.dispatcher_age_recipient = recipients["dispatcher"]

    @classmethod
    def _append_hosts_entries(cls) -> None:
        hosts = Path("/etc/hosts")
        current = hosts.read_bytes()
        added = [f"{address} {name}\n".encode("ascii") for name, address in _HOST_ALIASES.items()]
        if current and not current.endswith(b"\n"):
            added[0] = b"\n" + added[0]
        cls._hosts_additions = tuple(added)
        hosts.write_bytes(current + b"".join(cls._hosts_additions))

    @classmethod
    def _require_ok(cls, result: subprocess.CompletedProcess, label: str) -> None:
        if result.returncode != 0:
            raise AssertionError(f"{label} failed with exit status {result.returncode}.")

    @classmethod
    def _hub_status(cls) -> subprocess.CompletedProcess:
        return _run_as_user("bb-hub", [
            "/opt/bb/bin/babojubus", "--config", "/etc/bb/hub/config.json", "hub", "status",
        ], timeout=30)

    @classmethod
    def _wait_hub_ready(cls, *, timeout: float = 45.0) -> int:
        def ready() -> bool:
            result = cls._hub_status()
            if result.returncode != 0:
                return False
            try:
                report = json.loads(result.stdout)
            except json.JSONDecodeError:
                return False
            return report.get("ready") is True

        _wait_until(ready, timeout=timeout, message="Hub did not become ready.")
        pid = int(_systemctl_show("bb-hub.service", "MainPID") or "0")
        if pid <= 0:
            raise AssertionError("Hub unit did not expose a main process.")
        return pid

    @classmethod
    def _read_hub_id(cls) -> str:
        script = (
            "from babojubus.storage._storage import open_hub\n"
            "store = open_hub('/var/lib/bb-hub/hub.sqlite3', key_source='/etc/bb/hub/store.key')\n"
            "print(store.store_id or '')\n"
        )
        result = _run_as_user("bb-hub", [sys.executable, "-B", "-c", script])
        cls._require_ok(result, "read synthetic Hub ID")
        value = result.stdout.strip().splitlines()[-1] if result.stdout.strip() else ""
        if not value:
            raise AssertionError("Synthetic Hub ID was not available.")
        return value

    @classmethod
    def _run_hub_script(cls, script: str) -> subprocess.CompletedProcess:
        return _run_as_user("bb-hub", [sys.executable, "-B", "-c", script], timeout=60)

    def _permission_denied_as(self, user: str, path: Path, *, write: bool = False) -> None:
        action = "open(path, 'ab').close()" if write else "open(path, 'rb').read(1)"
        mode = "write" if write else "read"
        code = f"import sys\npath = sys.argv[1]\ntry:\n    {action}\nexcept OSError:\n    raise SystemExit(7)\nraise SystemExit(0)\n"
        result = _run_as_user(user, [sys.executable, "-B", "-c", code, str(path)], timeout=15)
        if result.returncode == 0:
            raise DisposableProbeFailure(f"{user} {mode} {result.returncode}")
        if result.returncode != 7:
            raise DisposableProbeFailure(f"{user} {mode} {result.returncode}")

    @classmethod
    def _oauth_token(cls, *, subject: str, scope: str) -> str:
        now = int(time.time())
        return jwt.encode(
            {
                "iss": cls.oauth_issuer_url, "aud": cls.oauth_resource_url,
                "sub": subject, "exp": now + 300, "iat": now, "scope": scope,
            },
            cls._oauth_private_key, algorithm="RS256", headers={"kid": "phase1-test"},
        )

    @classmethod
    def _seed_synthetic_queued_task(cls, batch_id: str, marker: str) -> None:
        script = f"""
from babojubus.storage._storage import open_hub
from babojubus.hub._hub_nodes import HubNodes
from babojubus.queue.queue import HubQueue
from babojubus.core.task_snapshot import Task
store = open_hub('/var/lib/bb-hub/hub.sqlite3', key_source='/etc/bb/hub/store.key', completed_retention=None)
nodes = HubNodes(store, origin='https://hub.example.invalid')
enrollment = nodes.redeem(nodes.issue_invite(ttl=300).invitation)
task = Task(
    task_version=2, project='Phase 1 disposable',
    instruction='Synthetic offline restart work {marker}.',
    model='gpt-6.3-astra', effort='high', allowed_paths=['main.py'],
    artifacts={{'main.py': 'VALUE = 1\\n'}},
)
HubQueue(store, 1800, enrollment.node_id).enqueue({batch_id!r}, 'dot', [task], 'none')
"""
        cls_result = cls._run_hub_script(script)
        cls._require_ok(cls_result, "seed synthetic queued task")

    @classmethod
    def _https_post_mcp(cls, token: str):
        context = ssl.create_default_context(cafile=str(cls.ca_cert_path))
        context.minimum_version = ssl.TLSVersion.TLSv1_2
        with httpx2.Client(
            verify=context, trust_env=False, follow_redirects=False, timeout=10.0,
        ) as client:
            return client.post(
                "https://127.0.0.1:8743/mcp",
                headers={
                    "Authorization": f"Bearer {token}",
                    "Accept": "application/json, text/event-stream",
                    "Content-Type": "application/json",
                },
                content=b"{}",
            )

    async def _worker_claims_and_reports(self, token: str, marker: str) -> None:
        url = "https://127.0.0.1:8743/mcp"
        async with Client(_threaded_worker_transport(url, self.ca_cert_path, token), mode="legacy") as worker:
            claimed = await worker.call_tool("bridge_claim_tasks", {"limit": 1})
            self.assertFalse(claimed.is_error)
            tasks = claimed.structured_content.get("tasks", [])
            self.assertEqual(len(tasks), 1)
            claim = tasks[0]
            read = await worker.call_tool("bridge_get_task", {
                "task_id": claim["task_id"], "claim_token": claim["claim_token"],
            })
            self.assertFalse(read.is_error)
            self.assertIn(marker, read.structured_content.get("instruction", ""))
            progress = await worker.call_tool("bridge_report_progress", {
                "task_id": claim["task_id"], "claim_token": claim["claim_token"],
                "progress": f"working {marker}",
            })
            self.assertFalse(progress.is_error)
            submitted = await worker.call_tool("bridge_submit_result", {
                "task_id": claim["task_id"], "claim_token": claim["claim_token"],
                "revision": claim["revision"],
                "result": {
                    "outcome": "completed", "body": f"Findings: {marker}.",
                    "model": "gpt-6.3-astra", "effort": "high",
                    "run_reference": f"run-{marker}",
                },
            })
            self.assertFalse(submitted.is_error)
            self.assertEqual(submitted.structured_content.get("state"), "completed")

    @classmethod
    def _generate_root_key(cls, path: Path, *, uid: int = 0, gid: int = 0) -> tuple[str, str]:
        result = _root_command([
            shutil.which("ssh-keygen") or "ssh-keygen",
            "-q", "-t", "ed25519", "-N", "", "-f", str(path),
        ])
        cls._require_ok(result, f"ssh-keygen {path.name}")
        public_path = Path(str(path) + ".pub")
        for target in (path, public_path):
            os.chown(target, uid, gid)
            os.chmod(target, 0o600)
        fields = public_path.read_text(encoding="ascii").split()
        return fields[0], fields[1]

    @staticmethod
    def _free_high_port(avoid: set[int] | None = None) -> int:
        blocked = set(avoid or ()) | {22, 80, 443, 8743}
        for _ in range(200):
            candidate = _free_port()
            if candidate not in blocked:
                return candidate
        raise AssertionError("Could not select a fixture TCP port.")

    @classmethod
    def _unit_main_pid(cls, unit: str) -> int:
        try:
            return int(_systemctl_show(unit, "MainPID") or "0")
        except ValueError:
            return 0

    @classmethod
    def _effective_sshd(cls, config_path: Path, user: str) -> dict[str, str]:
        result = _root_command([
            "/usr/sbin/sshd", "-T", "-f", str(config_path),
            "-C", f"user={user},host=localhost,addr=127.0.0.1",
        ])
        cls._require_ok(result, f"sshd -T {config_path.name}")
        settings: dict[str, str] = {}
        for line in result.stdout.splitlines():
            if " " in line:
                key, value = line.split(" ", 1)
                settings[key] = value.strip()
        return settings

    @classmethod
    def _probe_tunnel_tls(cls, address: str, port: int) -> bool:
        context = ssl.create_default_context(cafile=str(cls.ca_cert_path))
        context.minimum_version = ssl.TLSVersion.TLSv1_2
        try:
            with socket.create_connection((address, port), timeout=3.0) as raw:
                with context.wrap_socket(raw, server_hostname="hub.example.invalid") as secure:
                    secure.settimeout(3.0)
                    request = (
                        "GET /hub/v1/nodes/whoami HTTP/1.1\r\n"
                        "Host: hub.example.invalid\r\nConnection: close\r\n\r\n"
                    )
                    secure.sendall(request.encode("ascii"))
                    response = b""
                    while True:
                        chunk = secure.recv(4096)
                        if not chunk:
                            break
                        response += chunk
            return response.startswith(b"HTTP/1.1 401 ")
        except (OSError, ssl.SSLError):
            return False

    @classmethod
    def _open_tunnel_tls(cls, address: str, port: int) -> ssl.SSLSocket:
        context = ssl.create_default_context(cafile=str(cls.ca_cert_path))
        context.minimum_version = ssl.TLSVersion.TLSv1_2
        raw = socket.create_connection((address, port), timeout=5.0)
        secure = context.wrap_socket(raw, server_hostname="hub.example.invalid")
        secure.settimeout(1.0)
        return secure

    @staticmethod
    def _tls_channel_closed(secure: ssl.SSLSocket, *, timeout: float) -> bool:
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            readable, _, _ = select.select([secure], [], [], 0.2)
            if not readable:
                continue
            try:
                data = secure.recv(1)
            except (OSError, ssl.SSLError):
                return True
            if data == b"":
                return True
            return False
        return False

    @classmethod
    def _cleanup_s2_fixture(cls) -> None:
        for unit in (
            "bb-tunnel.service", "bb-tunnel-b.service",
            "bb-sshd-node-a.service", "bb-sshd-node-b.service",
        ):
            _systemctl_quiet("disable", "--now", unit, timeout=20)
            _systemctl_quiet("stop", unit, timeout=20)
            _systemctl_quiet("reset-failed", unit, timeout=20)
        for path in (
            Path("/etc/systemd/system/bb-sshd-node-a.service"),
            Path("/etc/systemd/system/bb-sshd-node-b.service"),
            Path("/etc/systemd/system/bb-tunnel.service"),
            Path("/etc/systemd/system/bb-tunnel-b.service"),
            Path("/etc/bb/tunnel"), Path("/etc/ssh/bb-authorized"),
            Path("/etc/ssh/bb-node-a.conf"), Path("/etc/ssh/bb-node-b.conf"),
            Path("/etc/ssh/bb-node-host-key"), Path("/etc/ssh/bb-node-host-key.pub"),
            Path("/run/bb-sshd-node-a.pid"), Path("/run/bb-sshd-node-b.pid"),
        ):
            _remove_path_quiet(path)
        for account in ("bb-tun-a", "bb-tun-b", "bb-tunnel"):
            cls._delete_fixture_account(account)
        _root_command(["groupdel", "bb-tunnels"], timeout=20)
        _systemctl_quiet("daemon-reload", timeout=30)

    def test_tunnel_account_and_reconnect(self):
        self.addCleanup(self._cleanup_s2_fixture)
        self._ensure_run_sshd()
        self._create_group("bb-tunnels")
        for account in ("bb-tun-a", "bb-tun-b", "bb-tunnel"):
            self._create_account(account)
        for account in ("bb-tun-a", "bb-tun-b"):
            self._allow_ssh_login(account)
        for account in ("bb-tun-a", "bb-tun-b"):
            result = _root_command(["usermod", "-aG", "bb-tunnels", account])
            self._require_ok(result, f"add {account} to bb-tunnels")
        tunnel_entry = pwd.getpwnam("bb-tunnel")
        host_key = Path("/etc/ssh/bb-node-host-key")
        _, host_blob = self._generate_root_key(host_key)
        authorized_dir = Path("/etc/ssh/bb-authorized")
        _make_root_dir(authorized_dir, mode=0o755)
        tunnel_dir = Path("/etc/bb/tunnel")
        _make_root_dir(tunnel_dir, mode=0o750, uid=0, gid=tunnel_entry.pw_gid)
        _write_root_file(
            tunnel_dir / "known_hosts",
            f"bb-hub-transport ssh-ed25519 {host_blob}\n",
            mode=0o644,
        )
        node_ports: dict[str, int] = {}
        node_keys: dict[str, Path] = {}
        for label in ("a", "b"):
            port = self._free_high_port(set(node_ports.values()))
            node_ports[label] = port
            key_path = tunnel_dir / ("node-key" if label == "a" else "node-b-key")
            key_type, key_blob = self._generate_root_key(
                key_path, uid=tunnel_entry.pw_uid, gid=tunnel_entry.pw_gid,
            )
            node_keys[label] = key_path
            authorized = (
                f'restrict,port-forwarding,permitopen="127.0.0.1:8743",'
                f'command="/usr/bin/false" {key_type} {key_blob} node-{label}\n'
            )
            _write_root_file(
                authorized_dir / f"bb-tun-{label}", authorized, mode=0o644,
            )
            fragment = (ASSETS / "tunnel.sshd.conf").read_text(encoding="utf-8").rstrip("\n")
            sshd_config = Path(f"/etc/ssh/bb-node-{label}.conf")
            _write_root_file(
                sshd_config,
                "\n".join([
                    f"Port {port}", "ListenAddress 127.0.0.1", f"HostKey {host_key}",
                    f"PidFile /run/bb-sshd-node-{label}.pid", "UsePAM no", "StrictModes yes",
                    f"AllowUsers bb-tun-{label}", "LogLevel VERBOSE", fragment,
                ]) + "\n",
                mode=0o600,
            )
            check = _root_command(["/usr/sbin/sshd", "-t", "-f", str(sshd_config)])
            self._require_ok(check, f"sshd -t node-{label}")
            effective = self._effective_sshd(sshd_config, f"bb-tun-{label}")
            self.assertEqual(effective.get("authenticationmethods"), "publickey")
            self.assertEqual(effective.get("pubkeyauthentication"), "yes")
            self.assertEqual(effective.get("passwordauthentication"), "no")
            self.assertEqual(effective.get("kbdinteractiveauthentication"), "no")
            self.assertEqual(effective.get("authorizedkeysfile"), "/etc/ssh/bb-authorized/%u")
            self.assertEqual(effective.get("allowtcpforwarding"), "local")
            self.assertEqual(effective.get("permitopen"), "127.0.0.1:8743")
            self.assertEqual(effective.get("permitlisten"), "none")
            self.assertEqual(effective.get("allowstreamlocalforwarding"), "no")
            self.assertEqual(effective.get("allowagentforwarding"), "no")
            self.assertEqual(effective.get("x11forwarding"), "no")
            self.assertEqual(effective.get("permittty"), "no")
            self.assertEqual(effective.get("permittunnel"), "no")
            self.assertEqual(effective.get("permituserrc"), "no")
            self.assertEqual(effective.get("gatewayports"), "no")
            self.assertEqual(effective.get("maxsessions"), "0")
            self.assertEqual(effective.get("forcecommand"), "/usr/bin/false")
            unit_path = Path(f"/etc/systemd/system/bb-sshd-node-{label}.service")
            _write_root_file(
                unit_path,
                "[Unit]\n"
                f"Description=BaboJUBus disposable node sshd {label}\n"
                "[Service]\n"
                "Type=simple\n"
                f"ExecStart=/usr/sbin/sshd -D -e -f /etc/ssh/bb-node-{label}.conf\n"
                "KillMode=control-group\n"
                "Restart=no\n",
                mode=0o644,
            )
        tunnel_asset = (ASSETS / "tunnel.ssh_config").read_text(encoding="utf-8")

        def render_tunnel_config(user: str, port: int, key: Path, forward: str) -> str:
            text = tunnel_asset
            replacements = {
                "HostName edge.example.invalid": "HostName 127.0.0.1",
                "User bb-tun-a": f"User {user}",
                "    Port 22": f"    Port {port}",
                "IdentityFile /etc/bb/tunnel/node-key": f"IdentityFile {key}",
                "LocalForward 127.0.0.2:443 127.0.0.1:8743": f"LocalForward {forward}",
            }
            for source, replacement in replacements.items():
                if source not in text:
                    raise AssertionError("Shipped tunnel client config is missing a required directive.")
                text = text.replace(source, replacement)
            return text

        _write_root_file(
            tunnel_dir / "ssh_config",
            render_tunnel_config(
                "bb-tun-a", node_ports["a"], node_keys["a"],
                "127.0.0.2:443 127.0.0.1:8743",
            ),
            mode=0o644,
        )
        _write_root_file(
            tunnel_dir / "ssh_config-b",
            render_tunnel_config(
                "bb-tun-b", node_ports["b"], node_keys["b"],
                "127.0.0.2:444 127.0.0.1:8743",
            ),
            mode=0o644,
        )
        service_asset = (ASSETS / "tunnel.service").read_text(encoding="utf-8")
        _write_root_file(
            Path("/etc/systemd/system/bb-tunnel.service"), service_asset, mode=0o644,
        )
        b_service = service_asset.replace(
            "ExecStart=/usr/bin/ssh -F /etc/bb/tunnel/ssh_config -NT bb-node-path",
            "ExecStart=/usr/bin/ssh -F /etc/bb/tunnel/ssh_config-b -NT bb-node-path",
        )
        if b_service == service_asset:
            raise AssertionError("Shipped tunnel service lost its fixed ExecStart.")
        _write_root_file(
            Path("/etc/systemd/system/bb-tunnel-b.service"), b_service, mode=0o644,
        )
        self._require_ok(_systemctl_command("daemon-reload"), "systemd daemon-reload")
        for label in ("a", "b"):
            self._require_ok(
                _systemctl_command("enable", "--now", f"bb-sshd-node-{label}.service"),
                f"start bb-sshd-node-{label}.service",
            )
        for unit in ("bb-tunnel.service", "bb-tunnel-b.service"):
            self._require_ok(
                _systemctl_command("enable", "--now", unit), f"start {unit}",
            )
        for label in ("a", "b"):
            _wait_until(
                lambda label=label: _port_open("127.0.0.1", node_ports[label]),
                timeout=15.0, message=f"sshd node-{label} did not listen.",
            )
        for config_path in (tunnel_dir / "ssh_config", tunnel_dir / "ssh_config-b"):
            denied = _root_command([
                "env", "LC_ALL=C", shutil.which("ssh") or "ssh",
                "-F", str(config_path),
                "-o", "PreferredAuthentications=password",
                "-o", "PubkeyAuthentication=no",
                "-o", "KbdInteractiveAuthentication=no",
                "-o", "BatchMode=yes", "-T", "bb-node-path",
            ], timeout=15)
            if denied.returncode == 0:
                raise AssertionError("sshd accepted password authentication for a node account.")
            if "Permission denied" not in denied.stderr:
                raise AssertionError(
                    "Password-denial probe did not reach the node sshd authentication refusal: "
                    + denied.stderr.strip()
                )
            methods = re.search(r"Permission denied \(([^)]*)\)", denied.stderr)
            if methods is None:
                raise AssertionError("Password-denial probe did not report offered server methods.")
            offered = {method.strip() for method in methods.group(1).split(",") if method.strip()}
            if offered & {"password", "keyboard-interactive"}:
                raise AssertionError(
                    f"Node sshd offered password-capable methods: {sorted(offered)}"
                )
        _wait_until(
            lambda: self._probe_tunnel_tls("127.0.0.2", 443),
            timeout=25.0, message="bb-tunnel.service did not forward 127.0.0.2:443.",
        )
        _wait_until(
            lambda: self._probe_tunnel_tls("127.0.0.2", 444),
            timeout=25.0, message="node B tunnel did not forward 127.0.0.2:444.",
        )
        tunnel_pid = self._unit_main_pid("bb-tunnel.service")
        self.assertGreater(tunnel_pid, 0)
        tunnel_status = _read_proc_status(tunnel_pid)
        for field in ("Uid", "Gid"):
            values = [int(value) for value in tunnel_status.get(field, "").split()]
            expected = tunnel_entry.pw_uid if field == "Uid" else tunnel_entry.pw_gid
            self.assertTrue(values and all(value == expected for value in values))
        capability = int(tunnel_status.get("CapEff", "0"), 16)
        self.assertTrue(capability & (1 << 10), "tunnel.service lacks CAP_NET_BIND_SERVICE")
        tunnel_listeners = _pid_listening_addresses(tunnel_pid)
        self.assertIn(("127.0.0.2", 443), tunnel_listeners)
        for address, _port in tunnel_listeners:
            self.assertTrue(ipaddress.ip_address(address).is_loopback)

        old_pid = tunnel_pid
        self._require_ok(
            _systemctl_command("restart", "bb-sshd-node-a.service"),
            "restart bb-sshd-node-a.service",
        )
        _wait_until(
            lambda: _systemctl_show("bb-sshd-node-a.service", "ActiveState") == "active"
            and _port_open("127.0.0.1", node_ports["a"]),
            timeout=15.0, message="sshd node-a did not restart.",
        )
        _wait_until(
            lambda: (lambda pid: pid > 0 and pid != old_pid and self._probe_tunnel_tls("127.0.0.2", 443))(
                self._unit_main_pid("bb-tunnel.service"),
            ),
            timeout=45.0, message="bb-tunnel.service did not reconnect after sshd restart.",
        )

        channel_a = self._open_tunnel_tls("127.0.0.2", 443)
        channel_b = self._open_tunnel_tls("127.0.0.2", 444)
        try:
            self._require_ok(
                _systemctl_command("stop", "bb-sshd-node-a.service"),
                "stop bb-sshd-node-a.service",
            )
            self.assertTrue(
                self._tls_channel_closed(channel_a, timeout=10.0),
                "stopping node A did not close its live channel.",
            )
            self.assertEqual(_systemctl_show("bb-sshd-node-b.service", "ActiveState"), "active")
            try:
                channel_b.sendall(
                    b"GET /hub/v1/nodes/whoami HTTP/1.1\r\n"
                    b"Host: hub.example.invalid\r\nConnection: close\r\n\r\n"
                )
                status_line = b""
                while b"\r\n" not in status_line and len(status_line) < 4096:
                    chunk = channel_b.recv(4096)
                    if not chunk:
                        break
                    status_line += chunk
                self.assertTrue(status_line.startswith(b"HTTP/1.1 401 "))
            except (OSError, ssl.SSLError):
                self.fail("Stopping node A broke the node B live channel.")
        finally:
            for channel in (channel_a, channel_b):
                try:
                    channel.close()
                except OSError:
                    pass

    @classmethod
    def _cleanup_s3_fixture(cls) -> None:
        for unit in (
            "bb-mirror@hub.timer", "bb-mirror@dispatcher.timer",
            "bb-mirror@hub.service", "bb-mirror@dispatcher.service",
            "bb-export-sshd.service",
        ):
            _systemctl_quiet("disable", "--now", unit, timeout=20)
            _systemctl_quiet("stop", unit, timeout=20)
            _systemctl_quiet("reset-failed", unit, timeout=20)
        for unit in (
            "bb-hub-window.timer", "bb-hub-window.service",
            "bb-capture@hub-preflight.service", "bb-capture@hub.service",
            "bb-capture@dispatcher.service",
        ):
            _systemctl_quiet("stop", unit, timeout=20)
            _systemctl_quiet("reset-failed", unit, timeout=20)
        for path in (
            Path("/etc/systemd/system/bb-mirror@.service"),
            Path("/etc/systemd/system/bb-mirror@.timer"),
            Path("/etc/systemd/system/bb-mirror@.timer.d"),
            Path("/etc/systemd/system/bb-export-sshd.service"),
            Path("/etc/bb/mirror"),
            Path("/etc/bb/backup/mirror.json"),
            Path("/var/lib/bb-mirror"),
            Path("/etc/ssh/bb-authorized"),
            Path("/etc/ssh/bb-export-sshd.conf"),
            Path("/etc/ssh/bb-export-host-key"),
            Path("/etc/ssh/bb-export-host-key.pub"),
            Path("/run/bb-export-sshd.pid"),
            Path("/srv/bb-export/hub-outside-sentinel"),
            Path("/srv/bb-export/dispatcher-outside-sentinel"),
            Path("/etc/bb-test-fixture/recovery"),
        ):
            _remove_path_quiet(path)
        for account in ("bb-fetch-hub", "bb-fetch-dispatcher", "bb-mirror"):
            cls._delete_fixture_account(account)
        _systemctl_quiet("daemon-reload", timeout=30)

    def _assert_export_restrictions(
        self, alias: str, jail: Path, outside_sentinel: Path, outside_marker: bytes,
        sentinel_tcp: _SentinelTCP, agent_sentinel: Path,
    ) -> None:
        mirror_entry = pwd.getpwnam("bb-mirror")
        probe = Path("/var/lib/bb-mirror/probe")
        _make_root_dir(probe, mode=0o700, uid=mirror_entry.pw_uid, gid=mirror_entry.pw_gid)
        sftp = shutil.which("sftp")
        ssh = shutil.which("ssh")

        def sftp_batch(batch: str, timeout: float = 15.0) -> subprocess.CompletedProcess:
            return _run_as_user(
                "bb-mirror",
                [sftp, "-q", "-F", "/etc/bb/mirror/ssh_config", "-b", "-", alias],
                home="/var/lib/bb-mirror", timeout=timeout, input_text=batch,
            )

        staging = jail / "published" / ".staging"
        self.assertTrue(staging.is_dir(), "Capture staging directory is missing.")
        self.assertEqual(stat.S_IMODE(staging.stat().st_mode), 0o700)
        self.assertNotEqual(sftp_batch("ls /published/.staging\n").returncode, 0)

        allowed_local = probe / f"{alias}-allowed"
        _remove_path_quiet(allowed_local)
        allowed = sftp_batch(f"get /published/current {allowed_local}\n")
        self._require_ok(allowed, f"allowed SFTP read {alias}")
        self.assertEqual(
            allowed_local.read_bytes(), (jail / "published" / "current").read_bytes(),
        )
        for index, expression in enumerate((
            "/../hub-outside-sentinel",
            "/../../hub-outside-sentinel",
            str(outside_sentinel),
        )):
            local = probe / f"{alias}-outside-{index}"
            _remove_path_quiet(local)
            result = sftp_batch(f"get {expression} {local}\n")
            self.assertNotEqual(result.returncode, 0)
            if local.exists():
                self.assertNotIn(outside_marker, local.read_bytes())
            _remove_path_quiet(local)
        upload = probe / f"{alias}-upload.txt"
        _write_root_file(upload, b"synthetic upload\n", mode=0o600, uid=mirror_entry.pw_uid, gid=mirror_entry.pw_gid)
        self.assertNotEqual(sftp_batch(f"put {upload} /published/uploaded.txt\n").returncode, 0)
        self.assertFalse((jail / "published" / "uploaded.txt").exists())
        current_path = jail / "published" / "current"
        current_before = current_path.read_bytes()
        self.assertNotEqual(
            sftp_batch("rename /published/current /published/renamed\n").returncode, 0,
        )
        self.assertFalse((jail / "published" / "renamed").exists())
        self.assertNotEqual(sftp_batch("rm /published/current\n").returncode, 0)
        self.assertEqual(current_path.read_bytes(), current_before)
        self.assertNotEqual(sftp_batch("mkdir /published/new-directory\n").returncode, 0)
        self.assertFalse((jail / "published" / "new-directory").exists())

        denied_password = _run_as_user(
            "bb-mirror",
            [ssh, "-F", "/etc/bb/mirror/ssh_config", "-o", "PreferredAuthentications=password",
             "-o", "PubkeyAuthentication=no", "-o", "KbdInteractiveAuthentication=no",
             "-o", "BatchMode=yes", "-T", alias],
            home="/var/lib/bb-mirror", timeout=15.0,
        )
        if denied_password.returncode == 0:
            raise AssertionError("Forced-command SSH account accepted password authentication.")
        shell_target = jail / "published" / "shell-sentinel"
        _remove_path_quiet(shell_target)
        try:
            _run_as_user(
                "bb-mirror",
                [ssh, "-F", "/etc/bb/mirror/ssh_config", "-T", alias,
                 f"/bin/sh -c 'echo probe > {shell_target}'"],
                home="/var/lib/bb-mirror", timeout=10.0, input_text="",
            )
        except subprocess.TimeoutExpired:
            pass
        self.assertFalse(shell_target.exists(), "Forced command ran a shell command.")
        self._permission_denied_as("bb-mirror", agent_sentinel)

        try:
            _run_as_user(
                "bb-mirror",
                [ssh, "-F", "/etc/bb/mirror/ssh_config", "-W",
                 f"127.0.0.1:{sentinel_tcp.port}", alias],
                home="/var/lib/bb-mirror", timeout=8.0, input_text="probe\n",
            )
        except subprocess.TimeoutExpired:
            pass
        self.assertEqual(sentinel_tcp.connections, [], "SSH forwarding reached a sentinel.")
        local_port = self._free_high_port({sentinel_tcp.port})
        command = [
            "runuser", "-u", "bb-mirror", "--", "env", "-i",
            "PATH=/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin",
            "HOME=/var/lib/bb-mirror", "LC_ALL=C",
            ssh, "-F", "/etc/bb/mirror/ssh_config", "-N",
            "-L", f"127.0.0.1:{local_port}:127.0.0.1:{sentinel_tcp.port}", alias,
        ]
        process = subprocess.Popen(
            command, stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
            start_new_session=True,
        )
        try:
            deadline = time.monotonic() + 2.0
            while time.monotonic() < deadline and process.poll() is None:
                if _port_open("127.0.0.1", local_port, timeout=0.1):
                    try:
                        with socket.create_connection(("127.0.0.1", local_port), timeout=1.0) as conn:
                            conn.settimeout(1.0)
                            conn.sendall(b"probe\n")
                            try:
                                conn.recv(64)
                            except OSError:
                                pass
                    except OSError:
                        pass
                    break
                time.sleep(0.02)
        finally:
            if process.poll() is None:
                try:
                    os.killpg(process.pid, signal.SIGTERM)
                except ProcessLookupError:
                    pass
                try:
                    process.wait(timeout=3.0)
                except subprocess.TimeoutExpired:
                    try:
                        os.killpg(process.pid, signal.SIGKILL)
                    except ProcessLookupError:
                        pass
                    process.wait(timeout=2.0)
        self.assertEqual(sentinel_tcp.connections, [], "SSH local forwarding reached a sentinel.")

    def _restore_mirrored_backups(self, capture_ids: dict[str, str]) -> None:
        recovery_root = self.fixture_root / "recovery"
        _remove_path_quiet(recovery_root)
        _make_root_dir(recovery_root, mode=0o700)
        for role, identity in (
            ("hub", self.hub_age_identity),
            ("dispatcher", self.dispatcher_age_identity),
        ):
            mirror_dir = Path("/var/lib/bb-mirror") / role
            descriptor = (mirror_dir / "current").read_bytes()
            fields = descriptor.decode("ascii").strip().split()
            if len(fields) != 5 or fields[0] != "v1" or fields[1] != role:
                raise AssertionError("Mirror descriptor is invalid for offline recovery.")
            digest = fields[4]
            binary = (mirror_dir / "objects" / f"{digest}.age").read_bytes()
            if hashlib.sha256(binary).hexdigest() != digest:
                raise AssertionError("Mirror object digest does not match its descriptor.")
            archive_copy = recovery_root / f"{role}-mirror.age"
            _write_root_file(archive_copy, binary, mode=0o600)
            output = recovery_root / f"unpacked-{role}"
            result = _root_command([
                "/usr/bin/python3", "-I", "/usr/local/libexec/bb/archive.py",
                "unpack", role, "--archive", str(archive_copy),
                "--identity", str(identity), "--out", str(output),
            ], timeout=60)
            self._require_ok(result, f"archive.py unpack {role}")
            if not output.is_dir():
                raise AssertionError(f"Unpacked {role} directory is missing.")
        unpacked_dispatcher = recovery_root / "unpacked-dispatcher"
        expected_dispatcher = {
            "node-config.json": self.dispatcher_config,
            "ssh-known-hosts": self.dispatcher_known_hosts,
            "profiles.json": self.dispatcher_profiles,
        }
        unpacked_entries = {
            path.relative_to(unpacked_dispatcher).as_posix()
            for path in unpacked_dispatcher.rglob("*")
        }
        self.assertEqual(unpacked_entries, set(expected_dispatcher))
        for name, source in expected_dispatcher.items():
            path = unpacked_dispatcher / name
            if not path.is_file():
                raise AssertionError("Unpacked Dispatcher archive is missing an approved file.")
            restored = path.read_bytes()
            self.assertEqual(restored, source.read_bytes(), f"Unpacked Dispatcher {name} differs from source.")
            self.assertNotIn(b"SYNTHETIC-DISPATCHER-CREDENTIAL-SENTINEL", restored)
        unpacked_hub = recovery_root / "unpacked-hub"
        for required in ("snapshot/hub.sqlite3", "snapshot/manifest.json", "hub-config.json"):
            if not (unpacked_hub / required).is_file():
                raise AssertionError("Unpacked Hub archive is missing a required file.")
        manifest = json.loads((unpacked_hub / "snapshot" / "manifest.json").read_text(encoding="utf-8"))
        raw_config = (unpacked_hub / "hub-config.json").read_bytes()
        self.assertEqual(hashlib.sha256(raw_config).hexdigest(), manifest["config_sha256"])

        isolated = recovery_root / "hub-restore"
        _make_root_dir(isolated, mode=0o700)
        live_key = isolated / "isolated-live.key"
        shutil.copyfile("/etc/bb/hub/store.key", live_key)
        os.chown(live_key, 0, 0)
        os.chmod(live_key, 0o600)
        tls_cert = isolated / "tls.crt"
        tls_key = isolated / "tls.key"
        shutil.copyfile("/etc/bb/hub/tls.crt", tls_cert)
        shutil.copyfile("/etc/bb/hub/tls.key", tls_key)
        for path in (tls_cert, tls_key):
            os.chown(path, 0, 0)
            os.chmod(path, 0o600)
        settings = json.loads(raw_config)
        settings["database"] = str(isolated / "hub.sqlite3")
        settings["hub"]["key_file"] = str(live_key)
        settings["hub"]["listen"]["port"] = self._free_high_port()
        settings["hub"]["listen"]["tls"] = {
            "cert_file": str(tls_cert), "key_file": str(tls_key),
        }
        isolated_config = isolated / "config.json"
        _write_root_file(isolated_config, json.dumps(settings), mode=0o600)
        origin = "https://hub.example.invalid"
        base_command = [
            "/opt/bb/bin/babojubus", "--config", str(isolated_config), "hub", "restore",
            "--from", str(unpacked_hub / "snapshot"),
            "--expected-hub-id", self.hub_id, "--expected-origin", origin,
        ]
        check_stage = isolated / "check-stage"
        checked = _root_command([
            *base_command, "--stage", str(check_stage), "--check-only",
        ], timeout=60)
        self._require_ok(checked, "Hub restore check-only from mirrored archive")
        checked_report = json.loads(checked.stdout)
        self.assertEqual(checked_report["status"], "checked")
        self.assertTrue(checked_report["check_only"])
        self.assertEqual(checked_report["hub_id"], self.hub_id)
        self.assertEqual(checked_report["origin"], origin)
        self.assertFalse(check_stage.exists())

        stage = isolated / "stage"
        staged = _root_command([
            *base_command, "--stage", str(stage),
            "--revoke-node", capture_ids["node_a"],
        ], timeout=60)
        self._require_ok(staged, "Hub staged restore from mirrored archive")
        staged_report = json.loads(staged.stdout)
        self.assertEqual(staged_report["status"], "staged")
        report_states = {row["node_id"]: row["state"] for row in staged_report["nodes"]}
        self.assertEqual(report_states[capture_ids["node_a"]], "revoked")
        self.assertEqual(report_states[capture_ids["node_b"]], "active")
        self.assertTrue((stage / "hub.sqlite3").is_file())
        self.assertTrue((stage / "maintenance.json").is_file())

        store = open_hub(
            str(stage / "hub.sqlite3"), key_source=str(live_key),
            completed_retention=None,
        )
        restored_nodes = HubNodes(store, origin=origin)
        node_states = {row["node_id"]: row["state"] for row in restored_nodes.list_nodes()}
        self.assertEqual(node_states[capture_ids["node_a"]], "revoked")
        self.assertEqual(node_states[capture_ids["node_b"]], "active")
        b_status = HubQueue(store, 1800, capture_ids["node_b"]).status("accepted-b")
        b_tasks = [task for task in b_status["tasks"] if task["task_id"] == capture_ids["task_b"]]
        self.assertEqual(len(b_tasks), 1)
        self.assertEqual(b_tasks[0]["state"], "queued")
        queue = Queue(store, 1800)
        claim = next(
            (item for item in queue.claim("dot", 6) if item["task_id"] == capture_ids["task_b"]),
            None,
        )
        if claim is None:
            raise AssertionError("The accepted task was not retained in the restored stage.")
        view = queue.get_task("dot", claim["task_id"], claim["claim_token"])
        self.assertIn("node-b-accepted", view["instruction"])

    def test_mirror_timer_chroot_and_readonly(self):
        self.addCleanup(self._cleanup_s3_fixture)
        self._ensure_run_sshd()
        for account in ("bb-fetch-hub", "bb-fetch-dispatcher", "bb-mirror"):
            self._create_account(account)
        for account in ("bb-fetch-hub", "bb-fetch-dispatcher"):
            self._allow_ssh_login(account)
        for account, group in (
            ("bb-fetch-hub", "bb-read-hub"),
            ("bb-fetch-dispatcher", "bb-read-dispatcher"),
        ):
            self._require_ok(
                _root_command(["usermod", "-aG", group, account]),
                f"add {account} to {group}",
            )
        self._require_ok(
            _systemctl_command("stop", "bb-hub.service"), "stop Hub to seed capture fixtures",
        )
        _wait_unit_state(
            "bb-hub.service", {"inactive", "failed"}, timeout=20.0,
            message="Hub did not stop to seed capture fixtures.",
        )
        capture_ids = self._seed_capture_nodes_and_task("node-b-accepted")
        self._require_ok(
            _systemctl_command("start", "bb-hub.service"), "start Hub after capture fixture seed",
        )
        happy_pid = self._wait_hub_ready()
        state, result, exit_status = self._trigger_window_timer()
        self.assertEqual((state, result, exit_status), ("inactive", "success", "0"))
        self.assertNotEqual(self._wait_hub_ready(), happy_pid)
        hub_source_object, hub_payload = self._descriptor_object("hub")
        hub_source_descriptor = Path("/srv/bb-export/hub/published/current").read_bytes()
        hub_source_digest = hashlib.sha256(hub_payload).hexdigest()
        self._require_ok(
            _systemctl_command("start", "bb-capture@dispatcher.service", timeout=90),
            "start bb-capture@dispatcher.service",
        )
        self.assertEqual(_systemctl_show("bb-capture@dispatcher.service", "Result"), "success")
        dispatcher_source_object, dispatcher_payload = self._descriptor_object("dispatcher")
        dispatcher_source_descriptor = Path("/srv/bb-export/dispatcher/published/current").read_bytes()
        dispatcher_source_digest = hashlib.sha256(dispatcher_payload).hexdigest()

        mirror_entry = pwd.getpwnam("bb-mirror")
        mirror_dir = Path("/etc/bb/mirror")
        _make_root_dir(mirror_dir, mode=0o750, uid=0, gid=mirror_entry.pw_gid)
        hub_key_path = mirror_dir / "hub.key"
        dispatcher_key_path = mirror_dir / "dispatcher.key"
        _, hub_client_blob = self._generate_root_key(
            hub_key_path, uid=mirror_entry.pw_uid, gid=mirror_entry.pw_gid,
        )
        _, dispatcher_client_blob = self._generate_root_key(
            dispatcher_key_path, uid=mirror_entry.pw_uid, gid=mirror_entry.pw_gid,
        )
        authorized_dir = Path("/etc/ssh/bb-authorized")
        _make_root_dir(authorized_dir, mode=0o755)
        _write_root_file(
            authorized_dir / "bb-fetch-hub",
            f"restrict ssh-ed25519 {hub_client_blob} fetch-hub\n",
            mode=0o644,
        )
        _write_root_file(
            authorized_dir / "bb-fetch-dispatcher",
            f"restrict ssh-ed25519 {dispatcher_client_blob} fetch-dispatcher\n",
            mode=0o644,
        )
        export_host_key = Path("/etc/ssh/bb-export-host-key")
        _, export_host_blob = self._generate_root_key(export_host_key)
        _write_root_file(
            mirror_dir / "hub.known_hosts",
            f"bb-export-hub ssh-ed25519 {export_host_blob}\n",
            mode=0o644,
        )
        _write_root_file(
            mirror_dir / "dispatcher.known_hosts",
            f"bb-export-dispatcher ssh-ed25519 {export_host_blob}\n",
            mode=0o644,
        )
        export_port = self._free_high_port()
        export_fragment = (ASSETS / "export.sshd.conf").read_text(encoding="utf-8").rstrip("\n")
        dispatcher_fragment = (
            export_fragment
            .replace("bb-fetch-hub", "bb-fetch-dispatcher")
            .replace("/srv/bb-export/hub", "/srv/bb-export/dispatcher")
        )
        export_config = Path("/etc/ssh/bb-export-sshd.conf")
        _write_root_file(
            export_config,
            "\n".join([
                f"Port {export_port}", "ListenAddress 127.0.0.1",
                f"HostKey {export_host_key}", "PidFile /run/bb-export-sshd.pid",
                "UsePAM no", "StrictModes yes", "Subsystem sftp internal-sftp",
                export_fragment, dispatcher_fragment,
            ]) + "\n",
            mode=0o600,
        )
        self._require_ok(
            _root_command(["/usr/sbin/sshd", "-t", "-f", str(export_config)]),
            "sshd -t export",
        )
        for user, jail in (
            ("bb-fetch-hub", "/srv/bb-export/hub"),
            ("bb-fetch-dispatcher", "/srv/bb-export/dispatcher"),
        ):
            effective = self._effective_sshd(export_config, user)
            self.assertEqual(effective.get("chrootdirectory"), jail)
            self.assertEqual(effective.get("forcecommand"), "internal-sftp -R -d /published")
            self.assertEqual(effective.get("authenticationmethods"), "publickey")
            self.assertEqual(effective.get("passwordauthentication"), "no")
            self.assertEqual(effective.get("kbdinteractiveauthentication"), "no")
            self.assertEqual(effective.get("disableforwarding"), "yes")
            self.assertEqual(effective.get("allowtcpforwarding"), "no")
            self.assertEqual(effective.get("allowstreamlocalforwarding"), "no")
            self.assertEqual(effective.get("allowagentforwarding"), "no")
            self.assertEqual(effective.get("x11forwarding"), "no")
            self.assertEqual(effective.get("permittty"), "no")
            self.assertEqual(effective.get("permittunnel"), "no")
            self.assertEqual(effective.get("permituserrc"), "no")
        export_unit = Path("/etc/systemd/system/bb-export-sshd.service")
        _write_root_file(
            export_unit,
            "[Unit]\nDescription=BaboJUBus disposable export sshd\n"
            "[Service]\nType=simple\n"
            "ExecStart=/usr/sbin/sshd -D -e -f /etc/ssh/bb-export-sshd.conf\n"
            "KillMode=control-group\nRestart=no\n",
            mode=0o644,
        )
        marker = b"OUTSIDE-JAIL-SENTINEL-MARKER"
        outside_hub = Path("/srv/bb-export/hub-outside-sentinel")
        outside_dispatcher = Path("/srv/bb-export/dispatcher-outside-sentinel")
        _write_root_file(outside_hub, marker + b"\n", mode=0o644)
        _write_root_file(outside_dispatcher, marker + b"\n", mode=0o644)

        mirror_config = (ASSETS / "mirror.ssh_config").read_text(encoding="utf-8")
        for source, replacement in (
            ("<hub-source-ssh-host>", "127.0.0.1"),
            ("<dispatcher-source-ssh-host>", "127.0.0.1"),
            ("Port 22", f"Port {export_port}"),
        ):
            if source not in mirror_config:
                raise AssertionError("Shipped mirror config lost a required placeholder.")
            mirror_config = mirror_config.replace(source, replacement)
        _write_root_file(mirror_dir / "ssh_config", mirror_config, mode=0o644)
        backup_dir = Path("/etc/bb/backup")
        _write_root_file(
            backup_dir / "mirror.json",
            json.dumps({"role": "mirror", "max_bytes": 64 * 1024 * 1024}),
            mode=0o640, uid=0, gid=mirror_entry.pw_gid,
        )
        mirror_root = Path("/var/lib/bb-mirror")
        _make_root_dir(mirror_root, mode=0o700, uid=mirror_entry.pw_uid, gid=mirror_entry.pw_gid)
        for role in ("hub", "dispatcher"):
            role_dir = mirror_root / role
            for directory in (role_dir, role_dir / "objects", role_dir / "history"):
                _make_root_dir(
                    directory, mode=0o700, uid=mirror_entry.pw_uid, gid=mirror_entry.pw_gid,
                )
            _write_root_file(
                role_dir / "empty", b"v1\n", mode=0o600,
                uid=mirror_entry.pw_uid, gid=mirror_entry.pw_gid,
            )
        _write_root_file(
            Path("/etc/systemd/system/bb-mirror@.service"),
            (ASSETS / "mirror@.service").read_text(encoding="utf-8"), mode=0o644,
        )
        _write_root_file(
            Path("/etc/systemd/system/bb-mirror@.timer"),
            (ASSETS / "mirror@.timer").read_text(encoding="utf-8"), mode=0o644,
        )
        dropin = Path("/etc/systemd/system/bb-mirror@.timer.d")
        _make_root_dir(dropin, mode=0o755)
        _write_root_file(
            dropin / "test-schedule.conf",
            "[Timer]\nOnCalendar=\nOnActiveSec=1s\nAccuracySec=100ms\nRandomizedDelaySec=0\n",
            mode=0o644,
        )
        self._require_ok(_systemctl_command("daemon-reload"), "systemd daemon-reload")
        self._require_ok(
            _systemctl_command("start", "bb-export-sshd.service"),
            "start bb-export-sshd.service",
        )
        _wait_until(
            lambda: _port_open("127.0.0.1", export_port), timeout=15.0,
            message="Export sshd did not listen.",
        )
        before_triggers = {
            role: _systemctl_show(f"bb-mirror@{role}.timer", "LastTriggerUSec")
            for role in ("hub", "dispatcher")
        }
        self._require_ok(
            _systemctl_command(
                "start", "bb-mirror@hub.timer", "bb-mirror@dispatcher.timer",
            ),
            "start mirror timers",
        )
        expected_sources = (
            ("hub", hub_source_descriptor, hub_source_digest, hub_payload),
            ("dispatcher", dispatcher_source_descriptor, dispatcher_source_digest, dispatcher_payload),
        )

        def both_pulled() -> bool:
            for role, descriptor, digest, payload in expected_sources:
                role_dir = mirror_root / role
                try:
                    if (role_dir / "current").read_bytes() != descriptor:
                        return False
                    if (role_dir / "objects" / f"{digest}.age").read_bytes() != payload:
                        return False
                except OSError:
                    return False
                if _systemctl_show(f"bb-mirror@{role}.service", "Result") != "success":
                    return False
                if _systemctl_show(f"bb-mirror@{role}.service", "ActiveState") != "inactive":
                    return False
            return True

        _wait_until(
            both_pulled, timeout=30.0,
            message="Timer-triggered mirror pull did not verify and promote both sources.",
        )
        for role in ("hub", "dispatcher"):
            self.assertNotEqual(
                _systemctl_show(f"bb-mirror@{role}.timer", "LastTriggerUSec"),
                before_triggers[role],
            )
        self._permission_denied_as("bb-mirror", self.hub_age_identity)
        self._permission_denied_as("bb-mirror", self.dispatcher_age_identity)

        sentinel_tcp = _SentinelTCP()
        self.addCleanup(sentinel_tcp.stop)
        self._assert_export_restrictions(
            "bb-export-hub", Path("/srv/bb-export/hub"), outside_hub, marker, sentinel_tcp,
            self.hub_age_identity,
        )
        self._assert_export_restrictions(
            "bb-export-dispatcher", Path("/srv/bb-export/dispatcher"), outside_dispatcher,
            marker, sentinel_tcp, self.dispatcher_age_identity,
        )
        self._restore_mirrored_backups(capture_ids)

    @classmethod
    def _cleanup_s4_fixture(cls) -> None:
        delay_dropin = Path("/etc/systemd/system/bb-capture@hub.service.d/test-delay.conf")
        _remove_path_quiet(delay_dropin)
        try:
            delay_dropin.parent.rmdir()
        except OSError:
            pass
        for unit in (
            "bb-hub-window.timer", "bb-hub-window.service",
            "bb-capture@hub-preflight.service", "bb-capture@hub.service",
            "bb-capture@dispatcher.service",
        ):
            _systemctl_quiet("stop", unit, timeout=20)
            _systemctl_quiet("reset-failed", unit, timeout=20)
        window_enabled = getattr(cls, "window_enabled_path", None)
        if window_enabled is not None and not os.path.lexists(window_enabled):
            _write_root_file(window_enabled, b"", mode=0o600)
        _systemctl_quiet("daemon-reload", timeout=30)

    @staticmethod
    def _descriptor_object(export_role: str) -> tuple[Path, bytes]:
        published = Path("/srv/bb-export") / export_role / "published"
        descriptor = (published / "current").read_bytes()
        text = descriptor.decode("ascii").strip().split()
        if len(text) != 5 or text[0] != "v1" or text[1] != export_role:
            raise AssertionError("Fixture publication descriptor is invalid.")
        try:
            sequence = int(text[2])
            size, digest = int(text[3]), text[4]
        except ValueError:
            raise AssertionError("Fixture publication descriptor is invalid.") from None
        if sequence < 1:
            raise AssertionError("Fixture publication descriptor is invalid.")
        object_path = published / "objects" / f"{digest}.age"
        data = object_path.read_bytes()
        if len(data) != size or hashlib.sha256(data).hexdigest() != digest:
            raise AssertionError("Fixture publication object does not match its descriptor.")
        return object_path, data

    def _reset_window_failures(self) -> None:
        for unit in (
            "bb-hub-window.service", "bb-capture@hub-preflight.service",
            "bb-capture@hub.service", "bb-capture@dispatcher.service",
        ):
            _systemctl_quiet("reset-failed", unit, timeout=20)

    def _trigger_window_timer(self, *, timeout: float = 30.0) -> tuple[str, str, str]:
        self._reset_window_failures()
        before_invocation = _systemctl_show("bb-hub-window.service", "InvocationID")
        result = _systemctl_command("restart", "bb-hub-window.timer", timeout=30)
        self._require_ok(result, "restart bb-hub-window.timer")

        def finished() -> bool:
            invocation = _systemctl_show("bb-hub-window.service", "InvocationID")
            state = _systemctl_show("bb-hub-window.service", "ActiveState")
            return bool(invocation) and invocation != before_invocation and state in (
                "inactive", "failed",
            )

        _wait_until(
            finished, timeout=timeout, message="Scheduled window did not finish.",
        )
        return (
            _systemctl_show("bb-hub-window.service", "ActiveState"),
            _systemctl_show("bb-hub-window.service", "Result"),
            _systemctl_show("bb-hub-window.service", "ExecMainStatus"),
        )

    @classmethod
    def _seed_capture_nodes_and_task(cls, marker: str) -> dict[str, str]:
        script = f"""
import json
import sqlite3
from babojubus.storage._storage import open_hub
from babojubus.hub._hub_nodes import HubNodes
from babojubus.queue.queue import HubQueue
from babojubus.core.task_snapshot import Task
store = open_hub('/var/lib/bb-hub/hub.sqlite3', key_source='/etc/bb/hub/store.key', completed_retention=None)
nodes = HubNodes(store, origin='https://hub.example.invalid')
node_a = nodes.redeem(nodes.issue_invite(ttl=300).invitation)
node_b = nodes.redeem(nodes.issue_invite(ttl=300).invitation)
task = Task(
    task_version=2, project='Phase 1 disposable',
    instruction='Synthetic accepted task {marker}.',
    model='gpt-6.3-astra', effort='high', allowed_paths=['main.py'],
    artifacts={{'main.py': 'VALUE = 1\\n'}},
)
queue = HubQueue(store, 1800, node_b.node_id)
queue.enqueue('accepted-b', 'dot', [task], 'none')
with sqlite3.connect('/var/lib/bb-hub/hub.sqlite3') as connection:
    row = connection.execute(
        'SELECT ref FROM dispatcher_batches WHERE owner = ? AND local_id = ?',
        (node_b.node_id, 'accepted-b'),
    ).fetchone()
    connection.execute(
        "UPDATE notifications SET state = 'disabled' WHERE batch = ? AND state = 'pending'",
        (row[0],),
    )
    connection.commit()
status = queue.status('accepted-b')
print(json.dumps({{
    'node_a': node_a.node_id,
    'node_b': node_b.node_id,
    'task_b': status['tasks'][0]['task_id'],
}}))
"""
        result = cls._run_hub_script(script)
        cls._require_ok(result, "seed capture node and accepted task fixture")
        lines = [line for line in result.stdout.splitlines() if line.strip()]
        if not lines:
            raise AssertionError("Could not read the capture fixture identity output.")
        document = json.loads(lines[-1])
        if set(document) != {"node_a", "node_b", "task_b"}:
            raise AssertionError("Capture fixture identity output is invalid.")
        return document

    @classmethod
    def _seed_active_claim(cls, batch_id: str, marker: str) -> None:
        script = f"""
from babojubus.storage._storage import open_hub
from babojubus.hub._hub_nodes import HubNodes
from babojubus.queue.queue import HubQueue, Queue
from babojubus.core.task_snapshot import Task
store = open_hub('/var/lib/bb-hub/hub.sqlite3', key_source='/etc/bb/hub/store.key', completed_retention=None)
nodes = HubNodes(store, origin='https://hub.example.invalid')
enrollment = nodes.redeem(nodes.issue_invite(ttl=300).invitation)
task = Task(
    task_version=2, project='Phase 1 disposable',
    instruction='Synthetic active claim {marker}.',
    model='gpt-6.3-astra', effort='high', allowed_paths=['main.py'],
    artifacts={{'main.py': 'VALUE = 1\\n'}},
)
HubQueue(store, 1800, enrollment.node_id).enqueue({batch_id!r}, 'dot', [task], 'none')
claims = Queue(store, 1800).claim('dot', 1)
if len(claims) != 1:
    raise SystemExit(5)
"""
        cls._require_ok(cls._run_hub_script(script), "seed synthetic active claim")

    def test_window_restores_only_previous_active_service(self):
        self.addCleanup(self._cleanup_s4_fixture)
        window_enabled = self.window_enabled_path
        systemd_dir = Path("/etc/systemd/system")
        self._require_ok(
            _systemctl_command("start", "bb-capture@dispatcher.service", timeout=90),
            "start bb-capture@dispatcher.service",
        )
        self.assertEqual(
            _systemctl_show("bb-capture@dispatcher.service", "Result"), "success",
        )
        dispatcher_object, _dispatcher_ciphertext = self._descriptor_object("dispatcher")
        decrypt = subprocess.run(
            [self.age_bin, "--decrypt", "-i", str(self.dispatcher_age_identity), str(dispatcher_object)],
            stdin=subprocess.DEVNULL, capture_output=True, timeout=30,
        )
        self._require_ok(decrypt, "decrypt Dispatcher fixture archive")
        expected_members = {"node-config.json", "ssh-known-hosts", "profiles.json"}
        member_names: set[str] = set()
        with tarfile.open(fileobj=io.BytesIO(decrypt.stdout)) as archive:
            for member in archive.getmembers():
                self.assertTrue(member.isfile(), "Dispatcher archive contains a non-file member.")
                member_names.add(member.name)
                extracted = archive.extractfile(member)
                data = extracted.read() if extracted is not None else b""
                self.assertNotIn(
                    b"SYNTHETIC-DISPATCHER-CREDENTIAL-SENTINEL", data,
                    "Dispatcher capture exposed the fixture credential.",
                )
                if member.name == "node-config.json":
                    self.assertEqual(json.loads(data)["remote"]["origin"], "https://hub.example.invalid")
        self.assertEqual(member_names, expected_members)

        happy_pid = self._wait_hub_ready()
        state, result, exit_status = self._trigger_window_timer()
        self.assertEqual(state, "inactive")
        self.assertEqual(result, "success")
        self.assertEqual(exit_status, "0")
        happy_new_pid = self._wait_hub_ready()
        self.assertNotEqual(happy_new_pid, happy_pid)
        hub_object, _ = self._descriptor_object("hub")
        self.assertGreater(hub_object.stat().st_size, 0)
        self.assertEqual(_systemctl_show("bb-capture@hub.service", "Result"), "success")
        hub_descriptor_after_happy = Path("/srv/bb-export/hub/published/current").read_bytes()

        current_before_missing = hub_descriptor_after_happy
        pid_before_missing = int(_systemctl_show("bb-hub.service", "MainPID"))
        window_enabled.unlink()
        state, result, exit_status = self._trigger_window_timer()
        self.assertEqual(state, "failed")
        self.assertEqual(exit_status, "3")
        self.assertEqual(int(_systemctl_show("bb-hub.service", "MainPID")), pid_before_missing)
        self._wait_hub_ready()
        self.assertEqual(
            Path("/srv/bb-export/hub/published/current").read_bytes(), current_before_missing,
        )
        _write_root_file(window_enabled, b"", mode=0o600)

        capture_lock = Path("/srv/bb-stage/hub/capture.lock")
        lock_fd = os.open(capture_lock, os.O_RDWR)
        try:
            fcntl.flock(lock_fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            state, result, exit_status = self._trigger_window_timer(timeout=45.0)
            self.assertEqual(state, "failed")
            self.assertEqual(exit_status, "4")
            self._wait_hub_ready()
            self.assertEqual(
                Path("/srv/bb-export/hub/published/current").read_bytes(), current_before_missing,
            )
        finally:
            os.close(lock_fd)

        delay_dir = systemd_dir / "bb-capture@hub.service.d"
        _make_root_dir(delay_dir, mode=0o755)
        delay_dropin = delay_dir / "test-delay.conf"
        _write_root_file(
            delay_dropin, "[Service]\nExecStartPre=/bin/sleep 30\n", mode=0o644,
        )
        self._require_ok(_systemctl_command("daemon-reload"), "systemd daemon-reload")
        self._reset_window_failures()
        before_invocation = _systemctl_show("bb-hub-window.service", "InvocationID")
        self._require_ok(
            _systemctl_command("restart", "bb-hub-window.timer", timeout=30),
            "restart bb-hub-window.timer for kill scenario",
        )

        def window_in_progress() -> bool:
            return (
                Path("/run/bb-window/owned").exists()
                and _systemctl_show("bb-hub.service", "ActiveState") != "active"
                and _systemctl_show("bb-capture@hub.service", "ActiveState") in (
                    "activating", "active",
                )
            )

        _wait_until(
            window_in_progress, timeout=30.0,
            message="Window did not reach the bounded capture phase.",
        )
        window_pid = int(_systemctl_show("bb-hub-window.service", "MainPID") or "0")
        self.assertGreater(window_pid, 0)
        os.kill(window_pid, signal.SIGKILL)
        _wait_until(
            lambda: _systemctl_show("bb-hub-window.service", "ActiveState") == "failed"
            and _systemctl_show("bb-hub.service", "ActiveState") == "active",
            timeout=45.0, message="Killed window did not restore the Hub with a failed unit.",
        )
        self._wait_hub_ready()
        self.assertEqual(_systemctl_show("bb-hub-window.service", "Result"), "signal")
        self.assertFalse(Path("/run/bb-window/owned").exists())
        self.assertFalse(Path("/run/bb-window/fence").exists())
        self.assertEqual(
            Path("/srv/bb-export/hub/published/current").read_bytes(), current_before_missing,
        )
        delay_dropin.unlink()
        self._require_ok(_systemctl_command("daemon-reload"), "systemd daemon-reload")

        self._require_ok(
            _systemctl_command("stop", "bb-hub.service"), "stop Hub for inactive scenario",
        )
        _wait_unit_state(
            "bb-hub.service", {"inactive", "failed"}, timeout=20.0,
            message="Hub did not stop for inactive scenario.",
        )
        state, result, exit_status = self._trigger_window_timer()
        self.assertEqual(state, "failed")
        self.assertEqual(exit_status, "3")
        self.assertNotEqual(_systemctl_show("bb-hub.service", "ActiveState"), "active")
        self._require_ok(
            _systemctl_command("start", "bb-hub.service"), "restart Hub for active claim scenario",
        )
        self._wait_hub_ready()

        self._require_ok(
            _systemctl_command("stop", "bb-hub.service"), "stop Hub to seed active claim",
        )
        _wait_unit_state(
            "bb-hub.service", {"inactive", "failed"}, timeout=20.0,
            message="Hub did not stop to seed active claim.",
        )
        self._seed_active_claim("active-claim", "active-claim")
        self._require_ok(
            _systemctl_command("start", "bb-hub.service"), "start Hub after active claim seed",
        )
        claim_pid = self._wait_hub_ready()
        state, result, exit_status = self._trigger_window_timer()
        self.assertEqual(state, "failed")
        self.assertEqual(exit_status, "3")
        self.assertEqual(int(_systemctl_show("bb-hub.service", "MainPID")), claim_pid)
        self._wait_hub_ready()
        self.assertEqual(
            Path("/srv/bb-export/hub/published/current").read_bytes(), current_before_missing,
        )

    def test_hardened_identity_restarts_and_finishes_offline(self):
        pid = self._wait_hub_ready()
        hub_entry = pwd.getpwnam("bb-hub")
        status = _read_proc_status(pid)
        for field in ("Uid", "Gid"):
            values = [int(value) for value in status.get(field, "").split()]
            expected = hub_entry.pw_uid if field == "Uid" else hub_entry.pw_gid
            self.assertTrue(values and all(value == expected for value in values))
        for field in ("CapInh", "CapPrm", "CapEff", "CapBnd", "CapAmb"):
            self.assertEqual(int(status.get(field, "1"), 16), 0, field)
        listeners = _pid_listening_addresses(pid)
        self.assertIn(("127.0.0.1", 8743), listeners)
        for address, _port in listeners:
            self.assertTrue(
                ipaddress.ip_address(address).is_loopback, "Hub listener left loopback",
            )
        self.assertEqual(_systemctl_show("bb-hub.service", "User"), "bb-hub")
        self.assertEqual(_systemctl_show("bb-hub.service", "NoNewPrivileges"), "yes")
        self.assertEqual(_systemctl_show("bb-hub.service", "ProtectSystem"), "strict")

        key = Path("/etc/bb/hub/store.key")
        key_info = key.lstat()
        self.assertTrue(stat.S_ISREG(key_info.st_mode))
        self.assertEqual((key_info.st_uid, stat.S_IMODE(key_info.st_mode)),
                         (hub_entry.pw_uid, 0o600))
        self._permission_denied_as("nobody", key)
        for label, sentinel in self.sentinels.items():
            sentinel_info = sentinel.lstat()
            self.assertEqual((sentinel_info.st_uid, stat.S_IMODE(sentinel_info.st_mode)),
                             (0, 0o600))
            with self.subTest(sentinel=label):
                self._permission_denied_as("bb-hub", sentinel)
        self._permission_denied_as("bb-hub", self.hub_age_identity)
        etc_probe = Path("/etc/bb-phase1-write-probe")
        self.assertFalse(os.path.lexists(etc_probe))
        self._permission_denied_as("bb-hub", etc_probe, write=True)
        self.assertFalse(etc_probe.exists())
        opt_probe = Path("/opt/bb/bb-phase1-write-probe")
        self.assertFalse(os.path.lexists(opt_probe))
        self._permission_denied_as("bb-hub", opt_probe, write=True)
        self.assertFalse(opt_probe.exists())

        self._seed_synthetic_queued_task("offline-restart", "offline-restart")
        old_pid = int(_systemctl_show("bb-hub.service", "MainPID"))
        self._require_ok(
            _systemctl_command("restart", "bb-hub.service"), "restart bb-hub.service",
        )
        new_pid = self._wait_hub_ready()
        self.assertNotEqual(new_pid, old_pid)
        good_token = self._oauth_token(subject="synthetic-worker", scope="bridge:worker")
        for bad_token in (
            self._oauth_token(subject="wrong-worker", scope="bridge:worker"),
            self._oauth_token(subject="synthetic-worker", scope="wrong-scope"),
        ):
            rejected = self._https_post_mcp(bad_token)
            self.assertIn(rejected.status_code, (401, 403))
        asyncio.run(self._worker_claims_and_reports(good_token, "offline-restart"))


if __name__ == "__main__":
    unittest.main()
