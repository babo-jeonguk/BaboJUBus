"""Unprivileged phase 1 tunnel checks against real sshd, ssh and a TLS Hub."""

from __future__ import annotations

from contextlib import closing, redirect_stderr, redirect_stdout
import io
import json
import os
from pathlib import Path
import pwd
import shlex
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
from unittest.mock import patch

import httpx2

from babojubus.__main__ import main as cli_main
from babojubus.core._node_protocol import WHOAMI_PATH
from babojubus.core.config import Config
from babojubus.core.task_snapshot import Task
from babojubus.dispatch import remote
from babojubus.storage._hub_storage import generate_hub_key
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


if __name__ == "__main__":
    unittest.main()
