"""Unprivileged checks for backup publication and the read-only mirror pull."""

from contextlib import closing, redirect_stdout
import base64
import fcntl
import hashlib
import importlib.machinery
import importlib.util
import io
import json
import os
from pathlib import Path
import pwd
import signal
import shutil
import socket
import sqlite3
import stat
import subprocess
import sys
import tarfile
import tempfile
import time
from types import SimpleNamespace
import unittest
from unittest import mock

REPO_ROOT = Path(__file__).resolve().parent.parent
ASSETS = REPO_ROOT / "skills" / "setup-babojubus-hub" / "assets" / "phase1"
ARCHIVE_PATH = ASSETS / "archive.py"
WINDOW_PATH = ASSETS / "window"
EXPORT_SSHD_CONF = ASSETS / "export.sshd.conf"
MIRROR_SSH_CONFIG = ASSETS / "mirror.ssh_config"
_SPEC = importlib.util.spec_from_file_location("phase1_archive_asset", ARCHIVE_PATH)
archive = importlib.util.module_from_spec(_SPEC)
sys.modules[_SPEC.name] = archive
_SPEC.loader.exec_module(archive)
_WINDOW_LOADER = importlib.machinery.SourceFileLoader("phase1_window_asset", str(WINDOW_PATH))
_WINDOW_SPEC = importlib.util.spec_from_loader(_WINDOW_LOADER.name, _WINDOW_LOADER)
window = importlib.util.module_from_spec(_WINDOW_SPEC)
sys.modules[_WINDOW_LOADER.name] = window
_WINDOW_LOADER.exec_module(window)

SSHD = shutil.which("sshd")
SFTP = shutil.which("sftp")
SSH_KEYGEN = shutil.which("ssh-keygen")
AGE = shutil.which("age")
AGE_KEYGEN = shutil.which("age-keygen")
OPENSSL = shutil.which("openssl")


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def _wait_for_port(process: subprocess.Popen, port: int) -> None:
    deadline = time.monotonic() + 5.0
    while time.monotonic() < deadline:
        if process.poll() is not None:
            raise RuntimeError("sshd exited before accepting connections")
        try:
            with socket.create_connection(("127.0.0.1", port), timeout=0.2):
                return
        except OSError:
            time.sleep(0.02)
    raise RuntimeError("sshd did not start listening")


class LocalSshd:
    def __init__(self, root: Path):
        self.root = root
        self.runtime = root / "sshd"
        self.runtime.mkdir(mode=0o700)
        self.port = _free_port()
        self.user = pwd.getpwuid(os.getuid()).pw_name
        host_key = self.runtime / "host_key"
        subprocess.run(
            [SSH_KEYGEN, "-q", "-t", "ed25519", "-N", "", "-f", str(host_key)],
            check=True,
        )
        host_public = " ".join(host_key.with_suffix(".pub").read_text(encoding="ascii").split()[:2])
        authorized = []
        self.client_keys: dict[str, Path] = {}
        known_hosts = []
        for role in archive.ROLES:
            client_key = self.runtime / f"{role}_key"
            subprocess.run(
                [SSH_KEYGEN, "-q", "-t", "ed25519", "-N", "", "-f", str(client_key)],
                check=True,
            )
            self.client_keys[role] = client_key
            public_line = client_key.with_suffix(".pub").read_text(encoding="ascii")
            authorized.append(public_line.split()[0] + " " + public_line.split()[1])
            known_hosts.append(f"bb-export-{role} {host_public}")
        self.known_hosts = self.runtime / "known_hosts"
        self.known_hosts.write_text("\n".join(known_hosts) + "\n", encoding="ascii")
        self.known_hosts.chmod(0o600)
        authorized_path = self.runtime / "authorized_keys"
        authorized_path.write_text("\n".join(authorized) + "\n", encoding="ascii")
        authorized_path.chmod(0o600)
        directives = []
        for line in EXPORT_SSHD_CONF.read_text(encoding="utf-8").splitlines():
            stripped = line.strip()
            if not stripped or stripped.startswith("#") or stripped.startswith("Match "):
                continue
            if stripped.startswith("ChrootDirectory "):
                continue
            if stripped.startswith("AuthorizedKeysFile "):
                directives.append(f"    AuthorizedKeysFile {authorized_path}")
            elif stripped.startswith("ForceCommand "):
                directives.append(f"    ForceCommand internal-sftp -R -d {self.runtime}")
            else:
                directives.append(line)
        sshd_config = self.runtime / "sshd_config"
        sshd_config.write_text(
            "\n".join([
                "# ChrootDirectory and Match lines are omitted here; they need the root lane.",
                f"Port {self.port}",
                "ListenAddress 127.0.0.1",
                f"HostKey {host_key}",
                "UsePAM no",
                "StrictModes no",
                "LogLevel ERROR",
                "Subsystem sftp internal-sftp",
                *directives,
            ]) + "\n",
            encoding="ascii",
        )
        sshd_config.chmod(0o600)
        log_path = self.runtime / "sshd.log"
        self._log = log_path.open("wb")
        self.process = subprocess.Popen(
            [SSHD, "-D", "-e", "-f", str(sshd_config)],
            stdin=subprocess.DEVNULL, stdout=self._log, stderr=subprocess.STDOUT,
            start_new_session=True,
        )
        _wait_for_port(self.process, self.port)

    def write_ssh_config(self, path: Path) -> None:
        text = MIRROR_SSH_CONFIG.read_text(encoding="utf-8")
        replacements = {
            "<hub-source-ssh-host>": "127.0.0.1",
            "<dispatcher-source-ssh-host>": "127.0.0.1",
            "User bb-fetch-hub": f"User {self.user}",
            "User bb-fetch-dispatcher": f"User {self.user}",
            "Port 22": f"Port {self.port}",
            "/etc/bb/mirror/hub.known_hosts": str(self.known_hosts),
            "/etc/bb/mirror/dispatcher.known_hosts": str(self.known_hosts),
            "/etc/bb/mirror/hub.key": str(self.client_keys["hub"]),
            "/etc/bb/mirror/dispatcher.key": str(self.client_keys["dispatcher"]),
        }
        for source, replacement in replacements.items():
            if source not in text:
                raise AssertionError(f"missing shipped ssh_config token: {source}")
            text = text.replace(source, replacement)
        path.write_text(text, encoding="ascii")
        path.chmod(0o600)

    def close(self) -> None:
        if self.process.poll() is None:
            try:
                os.killpg(self.process.pid, signal.SIGTERM)
            except ProcessLookupError:
                pass
            try:
                self.process.wait(timeout=3)
            except subprocess.TimeoutExpired:
                try:
                    os.killpg(self.process.pid, signal.SIGKILL)
                except ProcessLookupError:
                    pass
                self.process.wait(timeout=3)
        self._log.close()

    def __enter__(self) -> "LocalSshd":
        return self

    def __exit__(self, *_args) -> None:
        self.close()


def _write_policy(path: Path, max_bytes: int = 4096) -> None:
    path.write_text(json.dumps({"role": "mirror", "max_bytes": max_bytes}), encoding="utf-8")
    path.chmod(0o600)


def _write_remote(
    published: Path, role: str, sequence: int, ciphertext: bytes, *,
    descriptor_digest: str | None = None, descriptor_size: int | None = None,
) -> tuple[bytes, str]:
    objects = published / "objects"
    objects.mkdir(parents=True, mode=0o750, exist_ok=True)
    objects.chmod(0o750)
    published.mkdir(mode=0o750, exist_ok=True)
    digest = descriptor_digest or hashlib.sha256(ciphertext).hexdigest()
    size = descriptor_size if descriptor_size is not None else len(ciphertext)
    object_path = objects / f"{digest}.age"
    object_path.write_bytes(ciphertext)
    object_path.chmod(0o640)
    descriptor = archive.format_descriptor(role, sequence, size, digest)
    current = published / "current"
    current.write_bytes(descriptor)
    current.chmod(0o640)
    return descriptor, digest


def _write_remote_head(published: Path, raw: bytes) -> None:
    published.mkdir(mode=0o750, exist_ok=True)
    published.chmod(0o750)
    current = published / "current"
    current.write_bytes(raw)
    current.chmod(0o640)


def _run_pull(
    role: str, *, state_root: Path, policy: Path, ssh_config: Path,
    remote_published: Path, timeout: float = 5.0,
) -> tuple[int, str]:
    output = io.StringIO()
    with redirect_stdout(output):
        code = archive.run_pull(
            role, state_root=state_root, policy_path=policy, ssh_config=ssh_config,
            sftp_bin=SFTP, timeout=timeout, remote_published=str(remote_published),
        )
    return code, output.getvalue()


def _matching_processes(needle: str) -> list[str]:
    found = []
    proc = Path("/proc")
    if not proc.is_dir():
        return found
    encoded = needle.encode()
    for entry in proc.iterdir():
        if not entry.name.isdigit():
            continue
        try:
            raw = (entry / "cmdline").read_bytes()
        except OSError:
            continue
        if not raw:
            continue
        try:
            state = (entry / "stat").read_text(encoding="ascii").split()[2]
        except (OSError, IndexError):
            state = ""
        if state == "Z":
            continue
        if encoded in raw:
            found.append(entry.name)
    return found


class Phase1ArchiveTests(unittest.TestCase):
    def require_openssh(self) -> None:
        missing = [
            name for name, value in (
                ("sshd", SSHD), ("sftp", SFTP), ("ssh-keygen", SSH_KEYGEN),
            ) if value is None
        ]
        if missing:
            self.skipTest("requires OpenSSH " + ", ".join(missing))

    def test_mirror_verifies_without_identity(self):
        self.require_openssh()
        sentinel = "SYNTHETIC-CIPHERTEXT-NOT-A-KEY"
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            policy = root / "mirror.json"
            _write_policy(policy)
            ssh_config = root / "ssh_config"
            state_root = root / "mirror-state"
            with LocalSshd(root) as sshd:
                sshd.write_ssh_config(ssh_config)
                for role in archive.ROLES:
                    with self.subTest(role=role):
                        state = state_root / role
                        _initialize_store(state)
                        published = root / f"source-{role}" / "published"
                        ciphertext = (sentinel + f"-{role}\n").encode("ascii") * 4
                        descriptor, digest = _write_remote(published, role, 1, ciphertext)
                        code, output = _run_pull(
                            role, state_root=state_root, policy=policy,
                            ssh_config=ssh_config, remote_published=published,
                        )
                        self.assertEqual(code, archive.EXIT_OK, output)
                        self.assertEqual(output, f"role={role} step=pull result=ok\n")
                        self.assertEqual((state / "current").read_bytes(), descriptor)
                        stored = state / "objects" / f"{digest}.age"
                        self.assertEqual(stored.read_bytes(), ciphertext)
                        self.assertEqual(stat.S_IMODE(stored.stat().st_mode), 0o600)
                        self.assertFalse((state / archive.EMPTY_MARKER).exists())
                        files = {path.relative_to(state).as_posix() for path in state.rglob("*") if path.is_file()}
                        self.assertFalse(any("identity" in name or name.endswith(".key") for name in files))

                        code, output = _run_pull(
                            role, state_root=state_root, policy=policy,
                            ssh_config=ssh_config, remote_published=published,
                        )
                        self.assertEqual(code, archive.EXIT_OK, output)
                        self.assertEqual(output, f"role={role} step=pull result=unchanged\n")
                        self.assertEqual(len(list((state / "objects").iterdir())), 1)

                        if role == "hub":
                            second = ciphertext + b"-generation-two\n"
                            second_descriptor, second_digest = _write_remote(published, role, 2, second)
                            code, output = _run_pull(
                                role, state_root=state_root, policy=policy,
                                ssh_config=ssh_config, remote_published=published,
                            )
                            self.assertEqual(code, archive.EXIT_OK, output)
                            self.assertEqual(output, "role=hub step=pull result=ok\n")
                            self.assertEqual((state / "current").read_bytes(), second_descriptor)
                            self.assertEqual((state / "objects" / f"{digest}.age").read_bytes(), ciphertext)
                            self.assertEqual(
                                (state / "objects" / f"{second_digest}.age").read_bytes(), second,
                            )
                            history = state / "history" / f"{1:020d}.desc"
                            self.assertEqual(history.read_bytes(), descriptor)

    def test_interrupted_or_bad_pull_preserves_verified_head(self):
        self.require_openssh()
        sentinel = "PLANTED-PRIVATE-SENTINEL"
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            policy = root / "mirror.json"
            _write_policy(policy)
            ssh_config = root / "ssh_config"
            state_root = root / "mirror-state"
            state = state_root / "hub"
            _initialize_store(state)
            published = root / "source" / "published"
            with LocalSshd(root) as sshd:
                sshd.write_ssh_config(ssh_config)
                old_ciphertext = b"verified-generation-five\n"
                old_descriptor, old_digest = _write_remote(published, "hub", 5, old_ciphertext)
                code, output = _run_pull(
                    "hub", state_root=state_root, policy=policy,
                    ssh_config=ssh_config, remote_published=published,
                )
                self.assertEqual(code, archive.EXIT_OK, output)
                old_object = state / "objects" / f"{old_digest}.age"
                self.assertEqual(old_object.read_bytes(), old_ciphertext)

                def assert_preserved():
                    self.assertEqual((state / "current").read_bytes(), old_descriptor)
                    self.assertEqual(old_object.read_bytes(), old_ciphertext)
                    self.assertFalse(list(state.glob("stage-*")))

                def rejected(case, expected_code, expected_step=None):
                    code, output = _run_pull(
                        "hub", state_root=state_root, policy=policy,
                        ssh_config=ssh_config, remote_published=published,
                    )
                    self.assertEqual(code, expected_code, f"{case}: {output}")
                    self.assertRegex(output, r"^role=hub step=[a-z]+ result=[a-z]+\n$")
                    if expected_step is not None:
                        self.assertRegex(output, rf"^role=hub step={expected_step} ")
                    self.assertNotIn(sentinel, output)
                    self.assertNotIn(str(root), output)
                    assert_preserved()

                with self.subTest(case="malformed head"):
                    _write_remote_head(published, f"{sentinel} not-a-descriptor\n".encode("ascii"))
                    rejected("malformed head", archive.EXIT_INTEGRITY, "head")

                with self.subTest(case="enlarged head"):
                    valid = archive.format_descriptor(
                        "hub", 6, len(b"x"), hashlib.sha256(b"x").hexdigest(),
                    )
                    _write_remote_head(published, valid + b"x" * 512)
                    rejected("enlarged head", archive.EXIT_INTEGRITY, "head")

                with self.subTest(case="stale seq"):
                    _write_remote(published, "hub", 4, b"older-generation\n")
                    rejected("stale seq", archive.EXIT_INTEGRITY, "head")

                with self.subTest(case="equivocal seq"):
                    _write_remote(published, "hub", 5, b"conflicting-generation\n")
                    rejected("equivocal seq", archive.EXIT_INTEGRITY, "head")

                with self.subTest(case="wrong hash"):
                    expected = b"expected-object-bytes\n"
                    actual = b"tampered-object-bytes\n"
                    self.assertEqual(len(expected), len(actual))
                    _write_remote(
                        published, "hub", 6, actual,
                        descriptor_digest=hashlib.sha256(expected).hexdigest(),
                    )
                    rejected("wrong hash", archive.EXIT_INTEGRITY, "object")

                with self.subTest(case="wrong size larger"):
                    payload = b"remote-object-size-bytes\n"
                    _write_remote(
                        published, "hub", 6, payload, descriptor_size=len(payload) - 1,
                    )
                    rejected("wrong size larger", archive.EXIT_INTEGRITY, "object")

                with self.subTest(case="wrong size smaller"):
                    payload = b"remote-object-size-bytes\n"
                    _write_remote(
                        published, "hub", 6, payload, descriptor_size=len(payload) + 3,
                    )
                    rejected("wrong size smaller", archive.EXIT_INTEGRITY, "object")

                with self.subTest(case="bounded object download"):
                    payload = b"oversized-object-bytes\n" * 64
                    _write_remote(published, "hub", 6, payload, descriptor_size=16)
                    rejected("bounded object download", archive.EXIT_INTEGRITY, "object")

                with self.subTest(case="nonexistent object"):
                    payload = b"absent-object-bytes\n"
                    digest = hashlib.sha256(payload).hexdigest()
                    _write_remote_head(
                        published,
                        archive.format_descriptor("hub", 6, len(payload), digest),
                    )
                    rejected("nonexistent object", archive.EXIT_IO, "object")

                with self.subTest(case="interrupted fetch"):
                    payload = b"blocked-object-bytes\n"
                    digest = hashlib.sha256(payload).hexdigest()
                    _write_remote_head(
                        published,
                        archive.format_descriptor("hub", 6, len(payload), digest),
                    )
                    fifo = published / "objects" / f"{digest}.age"
                    if fifo.exists() or fifo.is_symlink():
                        fifo.unlink()
                    os.mkfifo(fifo)
                    try:
                        code, output = _run_pull(
                            "hub", state_root=state_root, policy=policy,
                            ssh_config=ssh_config, remote_published=published, timeout=2.0,
                        )
                        self.assertEqual(code, archive.EXIT_IO, output)
                        self.assertEqual(output, "role=hub step=object result=io\n")
                        self.assertNotIn(sentinel, output)
                        self.assertNotIn(str(root), output)
                        assert_preserved()
                        deadline = time.monotonic() + 1.0
                        while _matching_processes(str(ssh_config)) and time.monotonic() < deadline:
                            time.sleep(0.02)
                        self.assertEqual(_matching_processes(str(ssh_config)), [])
                    finally:
                        fifo.unlink()

                new_ciphertext = b"recovered-generation-seven\n"
                new_descriptor, new_digest = _write_remote(published, "hub", 7, new_ciphertext)
                code, output = _run_pull(
                    "hub", state_root=state_root, policy=policy,
                    ssh_config=ssh_config, remote_published=published,
                )
                self.assertEqual(code, archive.EXIT_OK, output)
                self.assertEqual((state / "current").read_bytes(), new_descriptor)
                self.assertEqual((state / "objects" / f"{new_digest}.age").read_bytes(), new_ciphertext)
                self.assertEqual(old_object.read_bytes(), old_ciphertext)
                self.assertEqual(
                    (state / "history" / f"{5:020d}.desc").read_bytes(), old_descriptor,
                )

    def test_history_publication_restart_after_crash(self):
        with tempfile.TemporaryDirectory() as tmp:
            history = Path(tmp) / "history"
            history.mkdir(mode=0o700)
            first = archive.parse_descriptor(
                archive.format_descriptor("hub", 1, 4, "a" * 64), role="hub", step="test"
            )
            temp = archive._write_temp(history, first.raw, 0o600)
            os.link(temp, history / f"{1:020d}.desc")
            archive._save_history(history, first)
            self.assertEqual((history / f"{1:020d}.desc").read_bytes(), first.raw)

            second = archive.parse_descriptor(
                archive.format_descriptor("hub", 2, 4, "b" * 64), role="hub", step="test"
            )
            archive._write_temp(history, second.raw, 0o600)
            archive._save_history(history, second)
            self.assertEqual((history / f"{2:020d}.desc").read_bytes(), second.raw)

    def test_history_existing_descriptor_syncs_before_head(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            role_dir = root / "hub"
            for directory in (role_dir, role_dir / "history", role_dir / "objects"):
                directory.mkdir(mode=0o700)
                directory.chmod(0o700)
            stage = root / "stage"
            stage.mkdir(mode=0o700)
            old = archive.parse_descriptor(
                archive.format_descriptor("hub", 1, 4, "a" * 64), role="hub", step="test"
            )
            new_bytes = b"new mirrored ciphertext\n"
            new = archive.parse_descriptor(
                archive.format_descriptor(
                    "hub", 2, len(new_bytes), hashlib.sha256(new_bytes).hexdigest()
                ),
                role="hub",
                step="test",
            )
            (role_dir / "current").write_bytes(old.raw)
            original_sync = archive._sync_dir
            history = role_dir / "history"
            target = history / f"{1:020d}.desc"

            def stage_object(name: str) -> Path:
                path = stage / name
                path.write_bytes(new_bytes)
                path.chmod(0o600)
                return path

            def failing_sync(path):
                if path == history:
                    raise OSError("history directory sync failed")
                return original_sync(path)

            with mock.patch.object(archive, "_sync_dir", side_effect=failing_sync):
                with self.assertRaises(archive.ArchiveFailure) as caught:
                    archive._promote_mirror(role_dir, old, new, stage_object("one.age"))
            self.assertEqual(caught.exception.code, archive.EXIT_IO)
            self.assertEqual((role_dir / "current").read_bytes(), old.raw)
            self.assertEqual(target.read_bytes(), old.raw)

            with mock.patch.object(archive, "_sync_dir", side_effect=failing_sync):
                with self.assertRaises(archive.ArchiveFailure) as caught:
                    archive._promote_mirror(role_dir, old, new, stage_object("two.age"))
            self.assertEqual(caught.exception.code, archive.EXIT_IO)
            self.assertEqual((role_dir / "current").read_bytes(), old.raw)

            events = []

            def record_sync(path):
                events.append(("sync", path))
                return original_sync(path)

            original_replace = archive.os.replace

            def record_replace(source, destination):
                events.append(("replace", Path(destination)))
                return original_replace(source, destination)

            with mock.patch.object(archive, "_sync_dir", side_effect=record_sync):
                with mock.patch.object(archive.os, "replace", side_effect=record_replace):
                    archive._promote_mirror(role_dir, old, new, stage_object("three.age"))
            self.assertEqual((role_dir / "current").read_bytes(), new.raw)
            self.assertLess(
                events.index(("sync", history)),
                events.index(("replace", role_dir / "current")),
            )

    def test_run_command_stops_unbounded_cli_output(self):
        with tempfile.TemporaryDirectory() as tmp:
            fake = Path(tmp) / "endless-cli"
            fake.write_text(
                f"#!{sys.executable}\n"
                "import os\n"
                "chunk = b'x' * 4096\n"
                "while True:\n"
                "    os.write(1, chunk)\n",
                encoding="utf-8",
            )
            fake.chmod(0o700)
            started = time.monotonic()
            with mock.patch.object(archive, "COMMAND_TIMEOUT", 5.0):
                with self.assertRaises(archive.ArchiveFailure) as caught:
                    archive._cli_json(str(fake), [])
            elapsed = time.monotonic() - started
            self.assertEqual(caught.exception.code, archive.EXIT_INTEGRITY)
            self.assertEqual(caught.exception.result, "integrity")
            self.assertLess(elapsed, 2.0)
            deadline = time.monotonic() + 1.0
            while _matching_processes(str(fake)) and time.monotonic() < deadline:
                time.sleep(0.02)
            self.assertEqual(_matching_processes(str(fake)), [])

    def test_publication_crash_boundaries(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "export" / "hub").mkdir(parents=True, mode=0o750)
            published = root / "export" / "hub" / "published"
            stage = root / "stage"
            stage.mkdir(mode=0o700)

            def staged(name: str, data: bytes) -> Path:
                path = stage / name
                path.write_bytes(data)
                path.chmod(0o600)
                return path

            first_bytes = b"first ciphertext bytes\n"
            first_stage = staged("first.age", first_bytes)
            first = archive.publish_ciphertext(
                first_stage, published, "hub", 1, max_bytes=4096,
            )
            expected_raw = archive.format_descriptor(
                "hub", 1, len(first_bytes), hashlib.sha256(first_bytes).hexdigest(),
            )
            self.assertEqual(first.raw, expected_raw)
            self.assertEqual((published / "current").read_bytes(), expected_raw)
            self.assertEqual(
                (published / "objects" / f"{first.digest}.age").read_bytes(), first_bytes,
            )
            self.assertEqual(stat.S_IMODE((published / "current").stat().st_mode), 0o640)
            current_inode = (published / "current").stat().st_ino
            repeated = archive.publish_ciphertext(
                staged("first-again.age", first_bytes), published, "hub", 1, max_bytes=4096,
            )
            self.assertEqual(repeated.raw, expected_raw)
            self.assertEqual((published / "current").stat().st_ino, current_inode)
            self.assertEqual(len(list((published / "objects").iterdir())), 1)

            conflicting = staged("conflict.age", b"another ciphertext\n")
            with self.assertRaises(archive.ArchiveFailure) as caught:
                archive.publish_ciphertext(conflicting, published, "hub", 1, max_bytes=4096)
            self.assertEqual(caught.exception.code, archive.EXIT_INTEGRITY)
            self.assertEqual((published / "current").read_bytes(), expected_raw)

            second_bytes = b"second ciphertext bytes\n"
            second = archive.publish_ciphertext(
                staged("second.age", second_bytes), published, "hub", 2, max_bytes=4096,
            )
            second_raw = (published / "current").read_bytes()
            second_object = published / "objects" / f"{second.digest}.age"
            self.assertEqual(second.raw, second_raw)
            stale_payload = b"stale overwrite bytes\n"
            with self.assertRaises(archive.ArchiveFailure) as caught:
                archive.publish_ciphertext(
                    staged("stale.age", stale_payload), published, "hub", 1, max_bytes=4096,
                )
            self.assertEqual(caught.exception.code, archive.EXIT_INTEGRITY)
            self.assertEqual((published / "current").read_bytes(), second_raw)
            self.assertEqual(second_object.read_bytes(), second_bytes)

            with self.assertRaises(ValueError):
                archive.format_descriptor("hub", 1, 1, "A" * 64)
            with self.assertRaises(archive.ArchiveFailure):
                archive.parse_descriptor(b"v1 hub 1 1 " + b"a" * 64 + b"\n")
            with self.assertRaises(archive.ArchiveFailure):
                archive.parse_descriptor(
                    archive.format_descriptor(
                        "dispatcher", 1, len(first_bytes), hashlib.sha256(first_bytes).hexdigest(),
                    ),
                    role="hub",
                )

            third_bytes = b"third ciphertext bytes\n"

            def snapshot(path: Path) -> None:
                path.mkdir(parents=True)
                shutil.copytree(published, path / "published", copy_function=shutil.copy2)

            def verify_state(case_published: Path) -> bytes:
                raw = (case_published / "current").read_bytes()
                parsed = archive.parse_descriptor(raw, role="hub", step="test")
                self.assertIn(raw, (second_raw, expected_raw, new_raw_holder["raw"]))
                data = (case_published / "objects" / f"{parsed.digest}.age").read_bytes()
                self.assertEqual(len(data), parsed.size)
                self.assertEqual(hashlib.sha256(data).hexdigest(), parsed.digest)
                old_data = (case_published / "objects" / f"{first.digest}.age").read_bytes()
                self.assertEqual(old_data, first_bytes)
                self.assertFalse(list(case_published.glob(".tmp-*")))
                return raw

            new_raw_holder: dict[str, bytes] = {}

            cases = []
            for call_index in range(1, 5):
                for timing in ("before", "after"):
                    cases.append(("fsync", call_index, timing))
            for timing in ("before", "after"):
                cases.append(("link", 1, timing))
                cases.append(("replace", 1, timing))

            for operation, call_index, timing in cases:
                with self.subTest(operation=operation, call=call_index, timing=timing):
                    case_root = root / f"case-{operation}-{call_index}-{timing}"
                    snapshot(case_root)
                    case_published = case_root / "published"
                    third_stage = case_root / "third.age"
                    third_stage.write_bytes(third_bytes)
                    third_stage.chmod(0o600)
                    expected_third = archive.format_descriptor(
                        "hub", 3, len(third_bytes), hashlib.sha256(third_bytes).hexdigest(),
                    )
                    new_raw_holder["raw"] = expected_third
                    calls = 0
                    original = getattr(archive.os, operation)

                    def fault(*args, _operation=operation, _original=original, **kwargs):
                        nonlocal calls
                        calls += 1
                        if calls != call_index:
                            return _original(*args, **kwargs)
                        if timing == "before":
                            raise OSError("injected failure")
                        _original(*args, **kwargs)
                        raise OSError("injected failure")

                    with mock.patch.object(archive.os, operation, side_effect=fault):
                        with self.assertRaises(archive.ArchiveFailure) as caught:
                            archive.publish_ciphertext(
                                third_stage, case_published, "hub", 3, max_bytes=4096,
                            )
                    self.assertIn(caught.exception.code, (archive.EXIT_IO, archive.EXIT_UNCERTAIN))
                    current_raw = verify_state(case_published)
                    if operation == "replace" and timing == "after":
                        self.assertEqual(current_raw, expected_third)
                        self.assertEqual(caught.exception.code, archive.EXIT_UNCERTAIN)
                    elif operation == "fsync" and call_index == 4:
                        self.assertEqual(current_raw, expected_third)
                        self.assertEqual(caught.exception.code, archive.EXIT_UNCERTAIN)
                    else:
                        self.assertEqual(current_raw, second_raw)
                        self.assertEqual(caught.exception.code, archive.EXIT_IO)
                    retry_stage = case_root / "retry.age"
                    retry_stage.write_bytes(third_bytes)
                    retry_stage.chmod(0o600)
                    archive.publish_ciphertext(
                        retry_stage, case_published, "hub", 3, max_bytes=4096,
                    )
                    self.assertEqual((case_published / "current").read_bytes(), expected_third)
                    verify_state(case_published)
                    self.assertEqual(
                        len(list((case_published / "objects").iterdir())), 3,
                    )

            marker_stage = root / "marker-stage"
            marker_stage.mkdir(mode=0o700)
            marker = marker_stage / archive.CAPTURE_INITIALIZED
            with mock.patch.object(
                archive, "_write_temp", side_effect=OSError("injected marker write failure"),
            ):
                with self.assertRaises(archive.ArchiveFailure) as caught:
                    archive._finish_marker(marker_stage)
            self.assertEqual(caught.exception.code, archive.EXIT_UNCERTAIN)
            self.assertEqual(list(marker_stage.iterdir()), [])
            with mock.patch.object(
                archive, "_rename_no_replace", side_effect=OSError("injected marker publish failure"),
            ):
                with self.assertRaises(archive.ArchiveFailure) as caught:
                    archive._finish_marker(marker_stage)
            self.assertEqual(caught.exception.code, archive.EXIT_UNCERTAIN)
            self.assertEqual(list(marker_stage.iterdir()), [])
            archive._finish_marker(marker_stage)
            self.assertEqual(marker.read_bytes(), archive.CAPTURE_INITIALIZED_BYTES)
            archive._finish_marker(marker_stage)
            self.assertEqual(marker.read_bytes(), archive.CAPTURE_INITIALIZED_BYTES)
            marker.write_bytes(b"")
            with self.assertRaises(archive.ArchiveFailure) as caught:
                archive._finish_marker(marker_stage)
            self.assertEqual(caught.exception.code, archive.EXIT_UNCERTAIN)

            for arguments in (
                ["capture"], ["capture", "bogus"], ["unpack", "hub", "--archive"],
                ["pull", "hub", "extra"], ["pull"],
            ):
                output = io.StringIO()
                with redirect_stdout(output):
                    code = archive.main(arguments)
                self.assertEqual(code, archive.EXIT_INVALID)
                self.assertRegex(output.getvalue(), r"^role=hub step=args result=invalid\n$")


def _initialize_store(role_dir: Path) -> None:
    role_dir.mkdir(parents=True, mode=0o700, exist_ok=True)
    role_dir.chmod(0o700)
    for name in ("objects", "history"):
        directory = role_dir / name
        directory.mkdir(mode=0o700, exist_ok=True)
        directory.chmod(0o700)
    _write_private(role_dir / archive.EMPTY_MARKER, b"v1\n")


def _write_private(path: Path, data: bytes | str, mode: int = 0o600) -> None:
    path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    if isinstance(data, str):
        data = data.encode("utf-8")
    path.write_bytes(data)
    path.chmod(mode)


def _make_age_identity(root: Path, name: str) -> tuple[Path, str]:
    directory = root / f"identity-{name}"
    directory.mkdir(mode=0o700)
    directory.chmod(0o700)
    key = directory / "identity.txt"
    result = subprocess.run(
        [AGE_KEYGEN, "-o", str(key)], capture_output=True, text=True, check=True,
    )
    key.chmod(0o600)
    output = result.stdout + result.stderr
    match = __import__("re").search(r"Public key:\s*(age1\w+)", output)
    if match is None:
        raise AssertionError("age-keygen did not print a public key")
    return key, match.group(1)


def _write_cli_launcher(root: Path) -> Path:
    launcher = root / "babojubus-cli"
    launcher.write_text(
        f"#!{sys.executable}\n"
        "from babojubus.__main__ import main\n"
        "import sys\n"
        "sys.exit(main())\n",
        encoding="utf-8",
    )
    launcher.chmod(0o700)
    return launcher


def _run_cli(cli: Path, *arguments: str) -> subprocess.CompletedProcess:
    return subprocess.run(
        [str(cli), *arguments], capture_output=True, text=True,
        env={**os.environ, "GIT_CONFIG_NOSYSTEM": "1"},
    )


def _decrypt_archive(archive_path: Path, identity: Path) -> tuple[list[tarfile.TarInfo], dict[str, bytes]]:
    result = subprocess.run(
        [AGE, "--decrypt", "-i", str(identity), str(archive_path)],
        capture_output=True, check=True,
    )
    members: list[tarfile.TarInfo] = []
    contents: dict[str, bytes] = {}
    with tarfile.open(fileobj=io.BytesIO(result.stdout)) as tar:
        for info in tar.getmembers():
            members.append(info)
            extracted = tar.extractfile(info)
            contents[info.name] = extracted.read() if extracted is not None else b""
    return members, contents


class EnvironmentBackupTests(unittest.TestCase):
    def setUp(self):
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.root.chmod(0o700)
        self.cli = _write_cli_launcher(self.root)
        self.hub_identity, self.hub_recipient = _make_age_identity(self.root, "hub") if AGE_KEYGEN else (None, None)
        self.dispatcher_identity, self.dispatcher_recipient = (
            _make_age_identity(self.root, "dispatcher") if AGE_KEYGEN else (None, None)
        )

    def require_age(self):
        missing = [
            name for name, value in (("age", AGE), ("age-keygen", AGE_KEYGEN))
            if value is None
        ]
        if missing:
            self.skipTest("requires " + ", ".join(missing) + " on PATH")

    def require_openssl(self):
        if OPENSSL is None:
            self.skipTest("requires openssl on PATH for a public CA fixture")

    def make_hub_fixture(
        self, *, smtp: bool = False, mapping: bool = True, nodes: int = 1,
        shared: bool = True, task: bool = True,
    ) -> dict:
        from babojubus.core._retention_policy import DEFAULT_COMPLETED_RETENTION
        from babojubus.core.task_snapshot import Task
        from babojubus.hub._hub_nodes import HubNodes
        from babojubus.queue.queue import HubQueue
        from babojubus.storage._hub_storage import generate_hub_key
        from babojubus.storage._storage import open_hub

        directory = self.root / "hub-fixture"
        directory.mkdir(mode=0o700)
        directory.chmod(0o700)
        key = directory / "hub.key"
        generate_hub_key(key)
        database = directory / "hub.sqlite3"
        clock = lambda: 10_000
        store = open_hub(
            str(database), key_source=str(key),
            completed_retention=DEFAULT_COMPLETED_RETENTION, clock=clock,
        )
        hub_nodes = HubNodes(store, origin="https://hub.example.test", clock=clock)
        enrollments = [
            hub_nodes.redeem(hub_nodes.issue_invite(ttl=3600).invitation)
            for _ in range(nodes)
        ]
        workers = {"dot": {}}
        if smtp:
            workers = {"dot": {"dot_email": "dot@dotmail.com", "owner_email": "owner@example.com"}}
        document = {
            "mode": "hub",
            "database": "hub.sqlite3",
            "workers": workers,
            "hub": {
                "origin": "https://hub.example.test",
                "key_file": "hub.key",
                "listen": {
                    "mode": "ingress", "trusted_upstream": True,
                    "host": "127.0.0.1", "port": 8743,
                },
            },
        }
        if smtp:
            mapping_value = {"owner@example.com": "TEST_SMTP_PASSWORD"} if mapping else {}
            document["smtp"] = {
                "host": "smtp.example.com", "port": 465, "implicit_tls": True,
                "password_env_by_sender": mapping_value,
            }
        shared_path = None
        if shared:
            shared_path = directory / "shared-profiles.json"
            _write_private(shared_path, json.dumps({
                "version": 2,
                "profiles": {"review": {"model": "custom-model-v2", "effort": "high"}},
            }))
            document["hub"]["shared_profiles_file"] = "shared-profiles.json"
        if task:
            task_value = Task(
                task_version=2, project="Envelope project marker",
                instruction="Envelope task marker.", model="gpt-6.3-astra",
                effort="high", allowed_paths=["main.py"],
                artifacts={"main.py": "ENVELOPE-TASK-MARKER\n"},
            )
            HubQueue(store, enrollments[0].node_id, clock=clock).enqueue(
                "envelope-batch", "dot", [task_value], "none",
            )
            with sqlite3.connect(database) as connection:
                connection.execute("UPDATE notifications SET state = 'disabled'")
                connection.commit()
        config_path = directory / "config.json"
        _write_private(config_path, json.dumps(document))
        secret_sentinel = directory / "unrelated-secret.txt"
        _write_private(secret_sentinel, "HUB-KEY-MATERIAL-SENTINEL")
        return {
            "directory": directory, "config": config_path, "key": key,
            "database": database, "store": store, "nodes": hub_nodes,
            "enrollments": enrollments, "shared": shared_path,
            "sentinel": b"HUB-KEY-MATERIAL-SENTINEL",
            "origin": "https://hub.example.test", "hub_id": store.store_id,
            "document": document,
        }

    def make_dispatcher_fixture(self) -> dict:
        self.require_openssl()
        directory = self.root / "dispatcher-fixture"
        directory.mkdir(mode=0o700)
        directory.chmod(0o700)
        secret_directory = self.root / "fixture-secrets"
        secret_directory.mkdir(mode=0o700)
        secret_directory.chmod(0o700)
        ca_path = directory / "node-ca.pem"
        ca_key = secret_directory / "ca-key.pem"
        subprocess.run(
            [
                OPENSSL, "req", "-x509", "-newkey", "ed25519", "-keyout", str(ca_key),
                "-out", str(ca_path), "-days", "1", "-nodes",
                "-subj", "/CN=test-ca.invalid",
                "-addext", "basicConstraints=critical,CA:TRUE",
            ],
            capture_output=True, check=True,
        )
        ca_path.chmod(0o600)
        profiles_path = directory / "enrolled-profiles.json"
        profiles_bytes = json.dumps({
            "version": 2,
            "profiles": {"dispatcher-review": {"model": "custom-model-v2", "effort": "medium"}},
        }).encode("utf-8")
        _write_private(profiles_path, profiles_bytes)
        known_path = directory / "ssh-known-hosts"
        known_bytes = (
            "hub.example.invalid ssh-ed25519 "
            + base64.b64encode(b"synthetic-public-host-key").decode("ascii") + "\n"
        ).encode("ascii")
        _write_private(known_path, known_bytes)
        credential_path = directory / "credential.json"
        credential_marker = b"REMOTE-CREDENTIAL-SECRET-SENTINEL"
        _write_private(credential_path, credential_marker)
        document = {
            "mode": "remote",
            "remote": {
                "origin": "https://hub.example.test",
                "ca_file": "node-ca.pem",
                "credential_file": "credential.json",
            },
        }
        config_path = directory / "config.json"
        config_bytes = json.dumps(document).encode("utf-8")
        _write_private(config_path, config_bytes)
        return {
            "directory": directory, "config": config_path, "config_bytes": config_bytes,
            "known": known_path, "known_bytes": known_bytes,
            "profiles": profiles_path, "profiles_bytes": profiles_bytes,
            "ca": ca_path, "ca_bytes": ca_path.read_bytes(),
            "ca_key": ca_key, "credential": credential_path,
            "credential_sentinel": credential_marker,
        }

    def write_policy(self, name: str, payload: dict) -> Path:
        path = self.root / f"{name}-policy.json"
        _write_private(path, json.dumps(payload))
        return path

    def run_capture(
        self, instance: str, policy: Path, export: Path, stage: Path, runtime: Path, *,
        cli: Path | None = None, age: str | None = AGE,
    ) -> tuple[int, str]:
        output = io.StringIO()
        with redirect_stdout(output):
            code = archive.run_capture(
                instance, policy_path=policy, cli=str(cli or self.cli), age_bin=age,
                export_root=export, stage_root=stage, runtime_dir=runtime,
                window_enabled=self.root / "window-enabled",
            )
        return code, output.getvalue()

    def run_unpack(self, role: str, archive_path: Path, identity: Path, out: Path) -> tuple[int, str]:
        output = io.StringIO()
        with redirect_stdout(output):
            code = archive.run_unpack(
                ["unpack", role, "--archive", str(archive_path),
                 "--identity", str(identity), "--out", str(out)],
                age_bin=AGE,
            )
        return code, output.getvalue()

    def make_hub_window(self, hub: dict, recipients: tuple[str, str]) -> tuple[Path, Path, Path, Path]:
        """Return the policy, export, stage and runtime paths of an enabled Hub window."""
        policy = self.write_policy("window", {
            "role": "hub",
            "hub_recipient": recipients[0], "dispatcher_recipient": recipients[1],
            "config_file": str(hub["config"]),
            "expected_hub_id": hub["hub_id"], "expected_origin": hub["origin"],
        })
        _write_private(self.root / "window-enabled", b"v1\n")
        export, stage, runtime = (self.root / name / "hub" for name in ("export", "stage", "run"))
        for path, mode in ((export, 0o755), (stage, 0o700), (runtime, 0o700)):
            path.parent.mkdir(mode=0o700)
            path.mkdir(mode=mode)
        # As installed: the preflight measures the free space here before the first capture.
        (export / "published" / "objects").mkdir(parents=True)
        for path in (export / "published", export / "published" / "objects"):
            path.chmod(0o2750)
        return policy, export, stage, runtime

    def make_age_stand_in(self) -> str:
        """Pass the archive through unencrypted, so the backup gates also run without age."""
        path = self.root / "age-stand-in"
        path.write_text("#!/bin/sh\nexec cat\n", encoding="utf-8")
        path.chmod(0o700)
        return str(path)

    def enqueue(self, hub: dict, batch: str) -> str:
        from babojubus.core.task_snapshot import Task
        from babojubus.queue.queue import HubQueue

        task = Task(
            task_version=2, project="Window", instruction="Review the file.", model="gpt-6.3-astra",
            effort="high", allowed_paths=["main.py"], artifacts={"main.py": "value = 1\n"},
        )
        queue = HubQueue(hub["store"], hub["enrollments"][0].node_id, clock=lambda: 10_000)
        return queue.enqueue(batch, "dot", [task], "events")

    def add_settled_unknowns(self, hub: dict) -> dict[str, tuple[str, list[str]]]:
        """Store closed notices with an unknown outcome at either level."""
        notices = {
            self.enqueue(hub, "lost-reply"): ("uncertain", ["disabled", "uncertain"]),
            self.enqueue(hub, "partly-acknowledged"): ("accepted", ["accepted", "uncertain"]),
        }
        with closing(sqlite3.connect(hub["database"])) as db, db:
            for notice_id, (state, attempts) in notices.items():
                db.execute("UPDATE notifications SET state = ? WHERE id = ?", (state, notice_id))
                db.executemany(
                    "INSERT INTO deliveries VALUES (?, ?, 'mcp-events', ?, NULL, 10000)",
                    [(notice_id, number, attempt) for number, attempt in enumerate(attempts, 1)],
                )
        return notices

    def stored_notices(self, database: Path) -> dict[str, tuple[str, list[str]]]:
        with closing(sqlite3.connect(database)) as db:
            return {
                notice_id: (state, [attempt for attempt, in db.execute(
                    "SELECT state FROM deliveries WHERE notification = ? ORDER BY sequence", (notice_id,),
                )])
                for notice_id, state in db.execute("SELECT id, state FROM notifications")
            }

    def test_settled_unknown_deliveries_are_backed_up_as_stored(self):
        self.require_age()
        hub = self.make_hub_fixture(shared=False, task=False)
        notices = self.add_settled_unknowns(hub)
        window_paths = self.make_hub_window(hub, (self.hub_recipient, self.dispatcher_recipient))
        published = window_paths[1] / "published"
        # The rows stay as they are, so the next window meets them again.
        for sequence in (1, 2):
            for instance, step in (("hub-preflight", "preflight"), ("hub", "capture")):
                self.assertEqual(
                    self.run_capture(instance, *window_paths),
                    (archive.EXIT_OK, f"role=hub step={step} result=ok\n"),
                )
            descriptor = archive.parse_descriptor((published / "current").read_bytes(), role="hub")
            self.assertEqual(descriptor.sequence, sequence)
        self.assertEqual(self.stored_notices(hub["database"]), notices)

        recovered = self.root / "recovered"
        code, output = self.run_unpack(
            "hub", published / "objects" / f"{descriptor.digest}.age", self.hub_identity, recovered,
        )
        self.assertEqual(code, archive.EXIT_OK, output)
        isolated = self.root / "isolated"
        _write_private(isolated / "hub.key", hub["key"].read_bytes())
        _write_private(isolated / "config.json", json.dumps(hub["document"]))
        restored = _run_cli(
            self.cli, "--config", str(isolated / "config.json"), "hub", "restore",
            "--from", str(recovered / "snapshot"), "--stage", str(isolated / "stage"),
            "--expected-hub-id", hub["hub_id"], "--expected-origin", hub["origin"],
        )
        self.assertEqual(restored.returncode, 0, restored.stderr + restored.stdout)
        self.assertEqual(
            {
                entry["notification_id"]: (entry["state"], entry["attempt_states"])
                for entry in json.loads(restored.stdout)["uncertain_deliveries"]
            },
            notices,
        )
        self.assertEqual(self.stored_notices(isolated / "stage" / "hub.sqlite3"), notices)

    def test_open_work_defers_the_preflight_and_a_late_capture(self):
        from babojubus.queue.queue import Queue

        hub = self.make_hub_fixture(shared=False)
        partly_acknowledged = list(self.add_settled_unknowns(hub))[1]
        window_paths = self.make_hub_window(hub, ("age1" + "q" * 58, "age1" + "p" * 58))
        published, age = window_paths[1] / "published", self.make_age_stand_in()

        def run(instance):
            return self.run_capture(instance, *window_paths, age=age)

        def update(statement, *parameters):
            with closing(sqlite3.connect(hub["database"])) as db, db:
                self.assertEqual(db.execute(statement, parameters).rowcount, 1)

        preflight_ok = (archive.EXIT_OK, "role=hub step=preflight result=ok\n")
        capture_ok = (archive.EXIT_OK, "role=hub step=capture result=ok\n")
        self.assertEqual(run("hub"), capture_ok)
        quiet = hub["database"].read_bytes()
        for case, change in {
            "pending notice": lambda: self.enqueue(hub, "not-started"),
            "sending notice without attempts": lambda: update(
                "UPDATE notifications SET state = 'sending' WHERE state = 'disabled'",
            ),
            "sending attempt of a closed notice": lambda: update(
                "UPDATE deliveries SET state = 'sending' WHERE notification = ? AND state = 'accepted'",
                partly_acknowledged,
            ),
            "live claim": lambda: Queue(hub["store"], 1800).claim("dot", 1),
        }.items():
            with self.subTest(case=case):
                # Passing first shows that only this change is refused.
                self.assertEqual(run("hub-preflight"), preflight_ok)
                head = (published / "current").read_bytes()
                change()
                self.assertEqual(
                    run("hub"), (archive.EXIT_DEFERRED, "role=hub step=capture result=deferred\n"),
                )
                self.assertEqual((published / "current").read_bytes(), head)
                self.assertEqual(
                    run("hub-preflight"),
                    (archive.EXIT_DEFERRED, "role=hub step=preflight result=deferred\n"),
                )
            hub["database"].write_bytes(quiet)
        self.assertEqual(run("hub"), capture_ok)

    def test_capture_defers_on_a_report_it_cannot_read_as_settled(self):
        hub = self.make_hub_fixture(shared=False)
        window_paths = self.make_hub_window(hub, ("age1" + "q" * 58, "age1" + "p" * 58))
        current, age = window_paths[1] / "published" / "current", self.make_age_stand_in()
        reported = self.root / "reported.json"
        # The real CLI makes the backup. Only the delivery list of its report is replaced.
        cli = self.root / "reporting-cli"
        cli.write_text(
            f"#!{sys.executable}\n"
            "import json, pathlib, subprocess, sys\n"
            f"done = subprocess.run([{str(self.cli)!r}, *sys.argv[1:]], stdout=subprocess.PIPE)\n"
            "report = json.loads(done.stdout)\n"
            "if 'backup' in sys.argv:\n"
            f"    report['uncertain_deliveries'] = json.loads(pathlib.Path({str(reported)!r}).read_text())\n"
            "print(json.dumps(report))\n"
            "sys.exit(done.returncode)\n",
            encoding="utf-8",
        )
        cli.chmod(0o700)

        def capture(deliveries):
            reported.write_text(json.dumps(deliveries), encoding="utf-8")
            return self.run_capture("hub", *window_paths, cli=cli, age=age)[0]

        settled = {"state": "accepted", "attempt_states": ["uncertain"]}
        for case, deliveries in {
            "no list": None,
            "entry is no object": [settled, "uncertain"],
            "no attempt states": [settled, {"state": "uncertain"}],
            "unknown state": [settled, {"state": "uncertain", "attempt_states": ["lost"]}],
            "nothing uncertain": [settled, {"state": "accepted", "attempt_states": ["accepted"]}],
        }.items():
            with self.subTest(case=case):
                self.assertEqual(capture(deliveries), archive.EXIT_DEFERRED)
                self.assertFalse(current.exists())
        self.assertEqual(capture([settled]), archive.EXIT_OK)
        self.assertTrue(current.exists())

    def test_environment_specific_envelopes(self):
        self.require_age()
        hub = self.make_hub_fixture(smtp=True)
        dispatcher = self.make_dispatcher_fixture()
        hub_policy = self.write_policy("hub", {
            "role": "hub",
            "hub_recipient": self.hub_recipient,
            "dispatcher_recipient": self.dispatcher_recipient,
            "config_file": str(hub["config"]),
            "expected_hub_id": hub["hub_id"],
            "expected_origin": hub["origin"],
            "shared_profiles_file": str(hub["shared"]),
        })
        dispatcher_policy = self.write_policy("dispatcher", {
            "role": "dispatcher",
            "hub_recipient": self.hub_recipient,
            "dispatcher_recipient": self.dispatcher_recipient,
            "config_file": str(dispatcher["config"]),
            "known_hosts_file": str(dispatcher["known"]),
            "profiles_file": str(dispatcher["profiles"]),
            "ca_file": str(dispatcher["ca"]),
        })

        # Invalid sender mapping and wrong mode fail before any publication.
        invalid_document = json.loads(json.dumps(hub["document"]))
        invalid_document["smtp"]["password_env_by_sender"] = {}
        invalid_document["database"] = str(hub["database"])
        invalid_document["hub"]["key_file"] = str(hub["key"])
        invalid_document["hub"]["shared_profiles_file"] = str(hub["shared"])
        invalid_config = self.root / "invalid-smtp.json"
        _write_private(invalid_config, json.dumps(invalid_document))
        invalid_policy = self.write_policy("invalid-smtp", {
            "role": "hub",
            "hub_recipient": self.hub_recipient,
            "dispatcher_recipient": self.dispatcher_recipient,
            "config_file": str(invalid_config),
            "expected_hub_id": hub["hub_id"],
            "expected_origin": hub["origin"],
            "shared_profiles_file": str(hub["shared"]),
        })
        export = self.root / "export" / "hub"
        (self.root / "export").mkdir(mode=0o700)
        (self.root / "export").chmod(0o700)
        export.mkdir(mode=0o755)
        stage = self.root / "stage" / "hub"
        (self.root / "stage").mkdir(mode=0o700)
        (self.root / "stage").chmod(0o700)
        stage.mkdir(mode=0o700)
        runtime = self.root / "run" / "bb-capture-hub"
        (self.root / "run").mkdir(mode=0o700)
        (self.root / "run").chmod(0o700)
        runtime.mkdir(mode=0o700)
        code, output = self.run_capture("hub", invalid_policy, export, stage, runtime)
        self.assertEqual(code, archive.EXIT_INVALID, output)
        self.assertFalse((export / "published").exists())

        wrong_mode_document = {
            "mode": "standalone", "database": str(hub["database"]),
            "workers": {"dot": {}},
        }
        wrong_config = self.root / "wrong-mode.json"
        _write_private(wrong_config, json.dumps(wrong_mode_document))
        wrong_policy = self.write_policy("wrong-mode", {
            "role": "hub",
            "hub_recipient": self.hub_recipient,
            "dispatcher_recipient": self.dispatcher_recipient,
            "config_file": str(wrong_config),
            "expected_hub_id": hub["hub_id"],
            "expected_origin": hub["origin"],
        })
        code, output = self.run_capture("hub", wrong_policy, export, stage, runtime)
        self.assertEqual(code, archive.EXIT_INVALID, output)
        self.assertFalse((export / "published").exists())

        code, output = self.run_capture("hub", hub_policy, export, stage, runtime)
        self.assertEqual(code, archive.EXIT_OK, output)
        self.assertEqual(output, "role=hub step=capture result=ok\n")
        hub_head = (export / "published" / "current").read_bytes()
        hub_descriptor = archive.parse_descriptor(hub_head, role="hub")
        hub_archive = export / "published" / "objects" / f"{hub_descriptor.digest}.age"
        self.assertNotIn(b"ENVELOPE-TASK-MARKER", hub_archive.read_bytes())

        members, hub_contents = _decrypt_archive(hub_archive, self.hub_identity)
        self.assertEqual(
            sorted(info.name for info in members),
            ["hub-config.json", "shared-profiles.json", "snapshot/hub.sqlite3",
             "snapshot/manifest.json"],
        )
        self.assertTrue(all(info.isfile() and not info.issym() and not info.isdir() for info in members))
        self.assertEqual(hub_contents["hub-config.json"], hub["config"].read_bytes())
        self.assertEqual(hub_contents["shared-profiles.json"], hub["shared"].read_bytes())
        self.assertNotIn(hub["sentinel"], b"".join(hub_contents.values()))
        self.assertNotIn(hub["key"].read_bytes(), b"".join(hub_contents.values()))
        self.assertTrue(hub_contents["snapshot/hub.sqlite3"].startswith(b"SQLite format 3\x00"))

        # Archive alone, opposite role identity and wrong live key fail at their layers.
        no_identity = subprocess.run(
            [AGE, "--decrypt", str(hub_archive)], capture_output=True,
        )
        self.assertNotEqual(no_identity.returncode, 0)
        recovered_root = self.root / "recovered"
        recovered_root.mkdir(mode=0o700)
        wrong_role_out = recovered_root / "hub-wrong-role"
        code, output = self.run_unpack("hub", hub_archive, self.dispatcher_identity, wrong_role_out)
        self.assertEqual(code, archive.EXIT_INTEGRITY, output)
        self.assertFalse(wrong_role_out.exists())
        hub_out = recovered_root / "hub"
        code, output = self.run_unpack("hub", hub_archive, self.hub_identity, hub_out)
        self.assertEqual(code, archive.EXIT_OK, output)
        self.assertEqual(
            sorted(path.relative_to(hub_out).as_posix() for path in hub_out.rglob("*") if path.is_file()),
            ["hub-config.json", "shared-profiles.json",
             "snapshot/hub.sqlite3", "snapshot/manifest.json"],
        )
        self.assertEqual((hub_out / "snapshot" / "hub.sqlite3").read_bytes(),
                         hub_contents["snapshot/hub.sqlite3"])

        isolated = self.root / "isolated-restore"
        isolated.mkdir(mode=0o700)
        _write_private(isolated / "hub.key", hub["key"].read_bytes())
        wrong_key = isolated / "wrong.key"
        from babojubus.core.errors import BridgeError
        from babojubus.maintenance import hub_maintenance
        from babojubus.storage._hub_storage import generate_hub_key
        generate_hub_key(wrong_key)
        configs = {}
        for label, key_file in (
            ("correct", isolated / "hub.key"),
            ("wrong", wrong_key),
            ("absent", isolated / "absent.key"),
        ):
            document = dict(hub["document"])
            document["database"] = str(isolated / "restored.sqlite3")
            document["hub"] = dict(document["hub"], key_file=str(key_file))
            config_path = isolated / ("config.json" if label == "correct" else f"{label}.json")
            _write_private(config_path, json.dumps(document))
            configs[label] = config_path
        target = isolated / "stage-correct"
        result = _run_cli(
            self.cli, "--config", str(configs["correct"]), "hub", "restore",
            "--from", str(hub_out / "snapshot"), "--stage", str(target),
            "--expected-hub-id", hub["hub_id"], "--expected-origin", hub["origin"],
            "--check-only",
        )
        self.assertEqual(result.returncode, 0, result.stderr + result.stdout)
        self.assertEqual(json.loads(result.stdout)["status"], "checked")
        self.assertFalse(target.exists())
        for label in ("wrong", "absent"):
            bad_target = isolated / f"stage-{label}"
            with self.subTest(key=label), self.assertRaises((BridgeError, ValueError, OSError)):
                hub_maintenance.stage_restore(
                    configs[label], hub_out / "snapshot", bad_target,
                    check_only=True, expected_hub_id=hub["hub_id"],
                    expected_origin=hub["origin"],
                )
            self.assertFalse(bad_target.exists())

        dispatcher_export = self.root / "export" / "dispatcher"
        dispatcher_export.mkdir(mode=0o755)
        dispatcher_stage = self.root / "stage" / "dispatcher"
        dispatcher_stage.mkdir(mode=0o700)
        code, output = self.run_capture(
            "dispatcher", dispatcher_policy, dispatcher_export, dispatcher_stage, runtime,
        )
        self.assertEqual(code, archive.EXIT_OK, output)
        self.assertEqual(output, "role=dispatcher step=capture result=ok\n")
        dispatcher_head = (dispatcher_export / "published" / "current").read_bytes()
        dispatcher_descriptor = archive.parse_descriptor(dispatcher_head, role="dispatcher")
        dispatcher_archive = (
            dispatcher_export / "published" / "objects" / f"{dispatcher_descriptor.digest}.age"
        )
        members, dispatcher_contents = _decrypt_archive(
            dispatcher_archive, self.dispatcher_identity,
        )
        self.assertEqual(
            sorted(info.name for info in members),
            ["node-ca.pem", "node-config.json", "profiles.json", "ssh-known-hosts"],
        )
        self.assertTrue(all(info.isfile() for info in members))
        self.assertEqual(dispatcher_contents["node-config.json"], dispatcher["config_bytes"])
        self.assertEqual(dispatcher_contents["ssh-known-hosts"], dispatcher["known_bytes"])
        self.assertEqual(dispatcher_contents["profiles.json"], dispatcher["profiles_bytes"])
        self.assertEqual(dispatcher_contents["node-ca.pem"], dispatcher["ca_bytes"])
        combined = b"".join(dispatcher_contents.values())
        self.assertNotIn(dispatcher["credential_sentinel"], combined)
        self.assertNotIn(b"PRIVATE KEY", combined)
        self.assertNotIn(dispatcher["ca_key"].read_bytes(), combined)

        dispatcher_wrong_out = recovered_root / "dispatcher-wrong-role"
        code, output = self.run_unpack(
            "dispatcher", dispatcher_archive, self.hub_identity, dispatcher_wrong_out,
        )
        self.assertEqual(code, archive.EXIT_INTEGRITY, output)
        self.assertFalse(dispatcher_wrong_out.exists())
        dispatcher_out = recovered_root / "dispatcher"
        code, output = self.run_unpack(
            "dispatcher", dispatcher_archive, self.dispatcher_identity, dispatcher_out,
        )
        self.assertEqual(code, archive.EXIT_OK, output)
        self.assertEqual(
            (dispatcher_out / "node-config.json").read_bytes(), dispatcher["config_bytes"],
        )
        self.assertEqual(
            (dispatcher_out / "ssh-known-hosts").read_bytes(), dispatcher["known_bytes"],
        )
        self.assertEqual(
            (dispatcher_out / "profiles.json").read_bytes(), dispatcher["profiles_bytes"],
        )
        self.assertEqual((dispatcher_out / "node-ca.pem").read_bytes(), dispatcher["ca_bytes"])

    def test_missing_or_identical_recipients_leaves_head(self):
        export = self.root / "export" / "hub" / "published"
        export.mkdir(parents=True, mode=0o750)
        (self.root / "export").chmod(0o700)
        (self.root / "export" / "hub").chmod(0o700)
        export.chmod(0o750)
        object_bytes = b"existing published object\n"
        digest = hashlib.sha256(object_bytes).hexdigest()
        objects = export / "objects"
        objects.mkdir(mode=0o750)
        (objects / f"{digest}.age").write_bytes(object_bytes)
        head = archive.format_descriptor("hub", 1, len(object_bytes), digest)
        (export / "current").write_bytes(head)
        object_before = (objects / f"{digest}.age").read_bytes()
        stage = self.root / "stage" / "hub"
        (self.root / "stage").mkdir(mode=0o700)
        (self.root / "stage") .chmod(0o700)
        stage.mkdir(mode=0o700)
        runtime = self.root / "run" / "bb-capture-hub"
        (self.root / "run").mkdir(mode=0o700)
        (self.root / "run").chmod(0o700)
        runtime.mkdir(mode=0o700)
        _write_private(self.root / "window-enabled", b"v1\n")
        config = self.root / "unused-config.json"
        base = {
            "role": "hub",
            "config_file": str(config),
            "expected_hub_id": "hub-example",
            "expected_origin": "https://hub.example.test",
        }
        for label, recipients in (
            ("missing", {"hub_recipient": self.hub_recipient}),
            ("identical", {"hub_recipient": self.hub_recipient,
                           "dispatcher_recipient": self.hub_recipient}),
        ):
            with self.subTest(case=label):
                policy = self.write_policy(label, {**base, **recipients})
                output = io.StringIO()
                with redirect_stdout(output):
                    code = archive.run_capture(
                        "hub-preflight", policy_path=policy, cli=str(self.cli),
                        age_bin=AGE or "age", export_root=self.root / "export" / "hub",
                        stage_root=stage, runtime_dir=runtime,
                        window_enabled=self.root / "window-enabled",
                    )
                self.assertEqual(code, archive.EXIT_INVALID, output.getvalue())
                self.assertEqual((export / "current").read_bytes(), head)
                self.assertEqual((objects / f"{digest}.age").read_bytes(), object_before)

    def test_capture_refuses_alias_inputs_without_hardlink(self):
        self.require_age()
        dispatcher = self.make_dispatcher_fixture()
        dispatcher["credential"].unlink()
        dispatcher["credential"].symlink_to(dispatcher["config"])
        policy = self.write_policy("alias-dispatcher", {
            "role": "dispatcher",
            "hub_recipient": self.hub_recipient,
            "dispatcher_recipient": self.dispatcher_recipient,
            "config_file": str(dispatcher["config"]),
            "known_hosts_file": str(dispatcher["known"]),
            "profiles_file": str(dispatcher["profiles"]),
            "ca_file": str(dispatcher["ca"]),
        })
        export = self.root / "alias-export" / "dispatcher"
        (self.root / "alias-export").mkdir(mode=0o700)
        (self.root / "alias-export").chmod(0o700)
        export.mkdir(mode=0o755)
        stage = self.root / "alias-stage" / "dispatcher"
        (self.root / "alias-stage").mkdir(mode=0o700)
        (self.root / "alias-stage").chmod(0o700)
        stage.mkdir(mode=0o700)
        runtime = self.root / "alias-run" / "bb-capture-dispatcher"
        (self.root / "alias-run").mkdir(mode=0o700)
        (self.root / "alias-run").chmod(0o700)
        runtime.mkdir(mode=0o700)
        code, output = self.run_capture("dispatcher", policy, export, stage, runtime)
        self.assertEqual(code, archive.EXIT_INVALID, output)
        self.assertFalse((export / "published").exists())

    def test_capture_staging_removes_only_producer_leftovers(self):
        self.require_age()
        hub = self.make_hub_fixture(shared=False)
        policy = self.write_policy("staging-hub", {
            "role": "hub",
            "hub_recipient": self.hub_recipient,
            "dispatcher_recipient": self.dispatcher_recipient,
            "config_file": str(hub["config"]),
            "expected_hub_id": hub["hub_id"],
            "expected_origin": hub["origin"],
        })
        export = self.root / "staging-export" / "hub"
        (self.root / "staging-export").mkdir(mode=0o700)
        (self.root / "staging-export").chmod(0o700)
        export.mkdir(mode=0o755)
        stage = self.root / "staging-stage" / "hub"
        (self.root / "staging-stage").mkdir(mode=0o700)
        (self.root / "staging-stage").chmod(0o700)
        stage.mkdir(mode=0o700)
        runtime = self.root / "staging-run" / "bb-capture-hub"
        (self.root / "staging-run").mkdir(mode=0o700)
        (self.root / "staging-run").chmod(0o700)
        runtime.mkdir(mode=0o700)
        published = export / "published"
        published.mkdir(mode=0o750)
        staging = published / ".staging"
        staging.mkdir(mode=0o700)
        staging.chmod(0o700)
        cipher = staging / ".cipher-leftover"
        temp = staging / ".tmp-leftover"
        unexpected = staging / "unexpected"
        for path in (cipher, temp, unexpected):
            _write_private(path, b"leftover")
        code, output = self.run_capture("hub", policy, export, stage, runtime)
        self.assertEqual(code, archive.EXIT_INTEGRITY, output)
        self.assertEqual(output, "role=hub step=capture result=integrity\n")
        for path in (cipher, temp, unexpected):
            self.assertTrue(path.exists(), path)
        self.assertFalse((published / "current").exists())
        unexpected.unlink()
        code, output = self.run_capture("hub", policy, export, stage, runtime)
        self.assertEqual(code, archive.EXIT_OK, output)
        self.assertFalse(cipher.exists())
        self.assertFalse(temp.exists())
        self.assertEqual(list(staging.iterdir()), [])

        published.chmod(0o2750)
        staging.chmod(0o2700)
        self.assertEqual(stat.S_IMODE(staging.stat().st_mode), 0o2700)
        code, output = self.run_capture("hub", policy, export, stage, runtime)
        self.assertEqual(code, archive.EXIT_OK, output)
        self.assertEqual(stat.S_IMODE(staging.stat().st_mode), 0o700)
        previous_head = (published / "current").read_bytes()
        staging.chmod(0o750)
        code, output = self.run_capture("hub", policy, export, stage, runtime)
        self.assertEqual(code, archive.EXIT_INTEGRITY, output)
        self.assertEqual(output, "role=hub step=capture result=integrity\n")
        self.assertEqual((published / "current").read_bytes(), previous_head)

    def test_hostile_archive_trailing_data_and_extension_header_rejected(self):
        self.require_age()
        root = self.root / "hostile-archive"
        root.mkdir(mode=0o700)
        root.chmod(0o700)
        out_parent = root / "out"
        out_parent.mkdir(mode=0o700)
        out_parent.chmod(0o700)

        def encrypt(name: str, tar_bytes: bytes) -> Path:
            target = root / f"{name}.age"
            with target.open("wb") as handle:
                subprocess.run(
                    [AGE, "-r", self.hub_recipient], input=tar_bytes,
                    stdout=handle, stderr=subprocess.DEVNULL, check=True,
                )
            target.chmod(0o600)
            return target

        def archive_bytes(member: str, data: bytes, fmt: int, pax=None) -> bytes:
            buffer = io.BytesIO()
            with tarfile.open(fileobj=buffer, mode="w", format=fmt) as tar:
                info = tarfile.TarInfo(member)
                info.size, info.mtime, info.mode, info.type = len(data), 0, 0o600, tarfile.REGTYPE
                if pax is not None:
                    info.pax_headers = pax
                tar.addfile(info, io.BytesIO(data))
            return buffer.getvalue()

        with self.subTest(case="trailing data"):
            encrypted = encrypt("trailing", archive_bytes(
                "hub-config.json", b"{}", tarfile.USTAR_FORMAT,
            ) + b"TRAILING")
            out = out_parent / "trailing"
            code, output = self.run_unpack("hub", encrypted, self.hub_identity, out)
            self.assertEqual(code, archive.EXIT_INTEGRITY, output)
            self.assertFalse(out.exists())

        with self.subTest(case="pax extension header"):
            encrypted = encrypt("pax", archive_bytes(
                "hub-config.json", b"{}", tarfile.PAX_FORMAT, {"comment": "extension"},
            ))
            out = out_parent / "pax"
            code, output = self.run_unpack("hub", encrypted, self.hub_identity, out)
            self.assertEqual(code, archive.EXIT_INTEGRITY, output)
            self.assertFalse(out.exists())

    def test_existing_hub_restore_identity_and_revocation(self):
        self.require_age()
        hub = self.make_hub_fixture(nodes=2, shared=False)
        node_a, node_b = hub["enrollments"]
        hub_policy = self.write_policy("restore-hub", {
            "role": "hub",
            "hub_recipient": self.hub_recipient,
            "dispatcher_recipient": self.dispatcher_recipient,
            "config_file": str(hub["config"]),
            "expected_hub_id": hub["hub_id"],
            "expected_origin": hub["origin"],
        })
        export = self.root / "restore-export" / "hub"
        (self.root / "restore-export").mkdir(mode=0o700)
        (self.root / "restore-export").chmod(0o700)
        export.mkdir(mode=0o755)
        stage_root = self.root / "restore-stage" / "hub"
        (self.root / "restore-stage").mkdir(mode=0o700)
        (self.root / "restore-stage").chmod(0o700)
        stage_root.mkdir(mode=0o700)
        runtime = self.root / "restore-run" / "bb-capture-hub"
        (self.root / "restore-run").mkdir(mode=0o700)
        (self.root / "restore-run").chmod(0o700)
        runtime.mkdir(mode=0o700)
        code, output = self.run_capture("hub", hub_policy, export, stage_root, runtime)
        self.assertEqual(code, archive.EXIT_OK, output)
        head = (export / "published" / "current").read_bytes()
        descriptor = archive.parse_descriptor(head, role="hub")
        archive_path = export / "published" / "objects" / f"{descriptor.digest}.age"
        recovered_root = self.root / "restore-recovered"
        recovered_root.mkdir(mode=0o700)
        recovered = recovered_root / "hub"
        code, output = self.run_unpack("hub", archive_path, self.hub_identity, recovered)
        self.assertEqual(code, archive.EXIT_OK, output)
        snapshot = recovered / "snapshot"
        snapshot_db_bytes = (snapshot / "hub.sqlite3").read_bytes()
        snapshot_manifest_bytes = (snapshot / "manifest.json").read_bytes()
        live_bytes = hub["database"].read_bytes()

        isolated = self.root / "restore-isolated"
        isolated.mkdir(mode=0o700)
        _write_private(isolated / "hub.key", hub["key"].read_bytes())
        document = dict(hub["document"])
        document["database"] = str(isolated / "hub.sqlite3")
        document["hub"] = dict(document["hub"], key_file=str(isolated / "hub.key"))
        config_path = isolated / "config.json"
        _write_private(config_path, json.dumps(document))

        check_target = isolated / "checked"
        checked = _run_cli(
            self.cli, "--config", str(config_path), "hub", "restore",
            "--from", str(snapshot), "--stage", str(check_target),
            "--expected-hub-id", hub["hub_id"], "--expected-origin", hub["origin"],
            "--check-only",
        )
        self.assertEqual(checked.returncode, 0, checked.stderr + checked.stdout)
        self.assertEqual(json.loads(checked.stdout)["status"], "checked")
        self.assertFalse(check_target.exists())

        from babojubus.core.errors import BridgeError
        from babojubus.maintenance import hub_maintenance
        for label, expected_hub_id, expected_origin in (
            ("wrong-id", "wrong-hub-id", hub["origin"]),
            ("wrong-origin", hub["hub_id"], "https://other.example.test"),
        ):
            target = isolated / f"bad-{label}"
            with self.subTest(case=label), self.assertRaises(BridgeError):
                hub_maintenance.stage_restore(
                    config_path, snapshot, target, check_only=True,
                    expected_hub_id=expected_hub_id, expected_origin=expected_origin,
                )
            self.assertFalse(target.exists())

        existing = isolated / "existing"
        existing.mkdir(mode=0o700)
        _write_private(existing / "sentinel.txt", b"KEEP-EXISTING")
        with self.assertRaises(BridgeError):
            hub_maintenance.stage_restore(
                config_path, snapshot, existing,
                expected_hub_id=hub["hub_id"], expected_origin=hub["origin"],
            )
        self.assertEqual((existing / "sentinel.txt").read_bytes(), b"KEEP-EXISTING")

        stage = isolated / "staged"
        restored = _run_cli(
            self.cli, "--config", str(config_path), "hub", "restore",
            "--from", str(snapshot), "--stage", str(stage),
            "--expected-hub-id", hub["hub_id"], "--expected-origin", hub["origin"],
            "--revoke-node", node_a.node_id, "--revoke-node", node_a.node_id,
        )
        self.assertEqual(restored.returncode, 0, restored.stderr + restored.stdout)
        self.assertEqual(json.loads(restored.stdout)["status"], "staged")
        self.assertTrue((stage / "maintenance.json").is_file())
        self.assertEqual((snapshot / "hub.sqlite3").read_bytes(), snapshot_db_bytes)
        self.assertEqual((snapshot / "manifest.json").read_bytes(), snapshot_manifest_bytes)
        self.assertEqual(hub["database"].read_bytes(), live_bytes)

        from babojubus.storage._storage import open_hub
        staged_store = open_hub(
            str(stage / "hub.sqlite3"), key_source=str(isolated / "hub.key"),
        )
        from babojubus.hub._hub_nodes import HubNodes
        staged_nodes = HubNodes(staged_store, origin=hub["origin"])
        with self.assertRaises(ValueError):
            staged_nodes.authenticate(node_a.credential)
        principal_b = staged_nodes.authenticate(node_b.credential)
        self.assertEqual(principal_b.node_id, node_b.node_id)


class WindowTests(unittest.TestCase):
    # Real systemd, cgroups, timers, separate UIDs and chroot coverage belongs
    # to the root-only deployment lane (tests/test_phase1_deployment.py). These
    # tests replace only systemctl with a recording executable; they do not
    # claim a real-systemd pass.
    LIMIT = 30.0  # Only a failing run waits this long for real.

    def setUp(self):
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.root.chmod(0o700)
        self.runtime = self.root / "run" / "bb-window"
        (self.root / "run").mkdir(mode=0o700)
        (self.root / "run").chmod(0o700)
        self.runtime.mkdir(mode=0o700)
        self.lock_parent = self.root / "lock"
        self.lock_parent.mkdir(mode=0o700)
        self.lock_parent.chmod(0o700)
        self.lock = self.lock_parent / "bb-ops.lock"
        self.enabled = self.root / "window-enabled"
        _write_private(self.enabled, b"v1\n")
        self.plan_path = self.root / "plan.json"
        self.status_script = self.root / "hub-status"
        self.status_script.write_text(
            f"#!{sys.executable}\n"
            "import json, pathlib, sys\n"
            f"plan = json.loads(pathlib.Path({str(self.plan_path)!r}).read_text())\n"
            "print(json.dumps({'ready': bool(plan.get('ready', True))}))\n"
            "sys.exit(int(plan.get('status_exit', 0)))\n",
            encoding="utf-8",
        )
        self.status_script.chmod(0o700)

    def make_systemctl(self, plan: dict) -> tuple[Path, Path, Path]:
        plan_path = self.root / "plan.json"
        state_path = self.root / "systemctl-state.json"
        log_path = self.root / "systemctl.log"
        for stale in (state_path, log_path):
            try:
                stale.unlink()
            except FileNotFoundError:
                pass
        _write_private(plan_path, json.dumps(plan))
        script = self.root / "systemctl"
        script.write_text(
            f"#!{sys.executable}\n"
            "import json, pathlib, sys\n"
            f"plan = json.loads(pathlib.Path({str(plan_path)!r}).read_text())\n"
            f"state_path = pathlib.Path({str(state_path)!r})\n"
            f"log_path = pathlib.Path({str(log_path)!r})\n"
            "state = json.loads(state_path.read_text()) if state_path.exists() else {\n"
            "    'hub': plan.get('hub', 'active'), 'capture': plan.get('capture', 'inactive')}\n"
            "args = sys.argv[1:]\n"
            "with log_path.open('a') as handle:\n"
            "    handle.write(' '.join(args) + '\\n')\n"
            "state_path.write_text(json.dumps(state))\n"
            "cmd = args[0] if args else ''\n"
            "svc = args[1] if len(args) > 1 else ''\n"
            "if cmd == 'show' and args[1:4] == ['-p', 'ControlGroup', '--value']:\n"
            "    if plan.get('show_control_group_fail'):\n"
            "        sys.exit(1)\n"
            "    print(plan.get('control_groups', {}).get(args[4], ''))\n"
            "    sys.exit(0)\n"
            "if cmd == 'is-active':\n"
            "    key = 'hub' if svc == 'bb-hub.service' else (\n"
            "        'capture' if svc == 'bb-capture@hub.service' else None)\n"
            "    if key is None:\n"
            "        sys.exit(3)\n"
            "    value = state.get(key, 'inactive')\n"
            "    print(value)\n"
            "    sys.exit(0 if value == 'active' else 3)\n"
            "if cmd == 'start' and svc == 'bb-capture@hub-preflight.service':\n"
            "    sys.exit(1 if plan.get('fail_preflight') else 0)\n"
            "if cmd == 'start' and svc == 'bb-hub.service':\n"
            "    if 'start bb-hub.service' in plan.get('fail', []):\n"
            "        state['hub'] = 'failed'\n"
            "        state_path.write_text(json.dumps(state))\n"
            "        sys.exit(1)\n"
            "    state['hub'] = 'active'\n"
            "    state_path.write_text(json.dumps(state))\n"
            "    sys.exit(0)\n"
            "if cmd == 'stop' and svc == 'bb-hub.service':\n"
            "    if 'stop bb-hub.service' in plan.get('fail', []):\n"
            "        sys.exit(1)\n"
            "    state['hub'] = 'inactive'\n"
            "    state_path.write_text(json.dumps(state))\n"
            "    sys.exit(0)\n"
            "if cmd == 'start' and svc == 'bb-capture@hub.service':\n"
            "    if 'start bb-capture@hub.service' in plan.get('fail', []):\n"
            "        sys.exit(1)\n"
            "    state['capture'] = 'active' if plan.get('capture_stuck') else 'inactive'\n"
            "    state_path.write_text(json.dumps(state))\n"
            "    sys.exit(0)\n"
            "if cmd == 'stop' and svc == 'bb-capture@hub.service':\n"
            "    if not plan.get('capture_stuck'):\n"
            "        state['capture'] = 'inactive'\n"
            "        state_path.write_text(json.dumps(state))\n"
            "    sys.exit(0)\n"
            "sys.exit(1)\n",
            encoding="utf-8",
        )
        script.chmod(0o700)
        return script, state_path, log_path

    def run_window(self, verb: str, script: Path) -> tuple[int, str]:
        output = io.StringIO()
        with redirect_stdout(output):
            code = window.run_window(
                verb, runtime_dir=self.runtime, lock_path=self.lock,
                enabled_path=self.enabled, systemctl=str(script),
                cgroup_root=self.root / "cgroups",
                hub_status_command=(str(self.status_script),), hub_account=None,
                stop_timeout=self.LIMIT, capture_timeout=self.LIMIT, resume_timeout=self.LIMIT,
            )
        return code, output.getvalue()

    def run_window_until_limit(self, script: Path) -> tuple[int, str]:
        """Stop the clock until the window first pauses between two checks, then let its limit pass."""
        now = [0.0]

        def pause(_seconds):
            now[0] += self.LIMIT

        clock = SimpleNamespace(monotonic=lambda: now[0], sleep=pause)
        with mock.patch.object(window, "time", clock):
            return self.run_window("run", script)

    def test_happy_path_order_and_cleanup(self):
        script, _state, log = self.make_systemctl({"hub": "active"})
        code, output = self.run_window("run", script)
        self.assertEqual(code, window.EXIT_OK, output)
        self.assertIn("step=capture result=ok", output)
        self.assertIn("step=resume result=ok", output)
        calls = log.read_text(encoding="utf-8").splitlines()
        expected_order = [
            "is-active bb-hub.service",
            "start bb-capture@hub-preflight.service",
            "stop bb-hub.service",
            "start bb-capture@hub.service",
            "stop bb-capture@hub.service",
            "start bb-hub.service",
        ]
        positions = [calls.index(call) for call in expected_order]
        self.assertEqual(positions, sorted(positions))
        self.assertFalse((self.runtime / "owned").exists())
        self.assertFalse((self.runtime / "fence").exists())

    def test_busy_or_missing_opt_in_never_stops_hub(self):
        script, _state, log = self.make_systemctl({"hub": "active"})
        self.enabled.unlink()
        code, output = self.run_window("run", script)
        self.assertEqual(code, window.EXIT_DEFERRED, output)
        self.assertFalse(log.exists())

        _write_private(self.enabled, b"v1\n")
        descriptor = os.open(self.lock, os.O_RDWR | os.O_CREAT, 0o600)
        try:
            fcntl.flock(descriptor, fcntl.LOCK_EX | fcntl.LOCK_NB)
            code, output = self.run_window("run", script)
            self.assertEqual(code, window.EXIT_DEFERRED, output)
        finally:
            os.close(descriptor)
        self.assertFalse(log.exists())

        failing_script, _state, failing_log = self.make_systemctl({
            "hub": "active", "fail_preflight": True,
        })
        code, output = self.run_window("run", failing_script)
        self.assertEqual(code, window.EXIT_DEFERRED, output)
        calls = failing_log.read_text(encoding="utf-8").splitlines()
        self.assertEqual(calls, [
            "is-active bb-hub.service",
            "start bb-capture@hub-preflight.service",
        ])
        self.assertFalse((self.runtime / "owned").exists())
        self.assertFalse((self.runtime / "fence").exists())

    def test_capture_failure_and_restart_failure_are_reported(self):
        script, _state, _log = self.make_systemctl({
            "hub": "active", "fail": ["start bb-capture@hub.service"],
        })
        code, output = self.run_window("run", script)
        self.assertEqual(code, window.EXIT_IO, output)
        self.assertIn("step=capture result=failed", output)
        self.assertIn("step=resume result=ok", output)
        self.assertFalse((self.runtime / "owned").exists())

        script, _state, _log = self.make_systemctl({
            "hub": "active", "fail": ["start bb-hub.service"],
        })
        code, output = self.run_window("run", script)
        self.assertEqual(code, window.EXIT_UNCERTAIN, output)
        self.assertIn("step=capture result=ok", output)
        self.assertIn("step=resume result=failed", output)
        self.assertTrue((self.runtime / "owned").exists())
        self.assertFalse((self.runtime / "fence").exists())
        (self.runtime / "owned").unlink()

        script, _state, _log = self.make_systemctl({
            "hub": "active",
            "fail": ["start bb-capture@hub.service", "start bb-hub.service"],
        })
        code, output = self.run_window("run", script)
        self.assertEqual(code, window.EXIT_UNCERTAIN, output)
        self.assertIn("step=capture result=failed", output)
        self.assertIn("step=resume result=failed", output)

    def test_previously_inactive_hub_is_never_started(self):
        script, _state, log = self.make_systemctl({"hub": "inactive"})
        code, output = self.run_window("run", script)
        self.assertEqual(code, window.EXIT_DEFERRED, output)
        calls = log.read_text(encoding="utf-8").splitlines()
        self.assertEqual(calls, ["is-active bb-hub.service"])
        self.assertFalse((self.runtime / "owned").exists())
        self.assertFalse((self.runtime / "fence").exists())

    def test_active_service_without_ready_fails_resume(self):
        script, _state, log = self.make_systemctl({"hub": "active", "ready": False})
        code, output = self.run_window_until_limit(script)
        self.assertEqual(code, window.EXIT_UNCERTAIN, output)
        self.assertIn("step=resume result=failed", output)
        calls = log.read_text(encoding="utf-8").splitlines()
        self.assertIn("start bb-hub.service", calls)
        self.assertTrue((self.runtime / "owned").exists())
        self.assertFalse((self.runtime / "fence").exists())

    def test_record_write_failure_after_creation_removes_both_records(self):
        for record in (window.OWNED_NAME, window.FENCE_NAME):
            with self.subTest(record=record):
                script, _state, _log = self.make_systemctl({"hub": "active"})
                original = window._sync_dir
                failed = {"done": False}

                def faulty_sync(path):
                    if not failed["done"] and path == self.runtime and (self.runtime / record).exists():
                        failed["done"] = True
                        raise OSError("directory sync failed")
                    return original(path)

                with mock.patch.object(window, "_sync_dir", side_effect=faulty_sync):
                    code, output = self.run_window("run", script)
                self.assertTrue(failed["done"], output)
                self.assertEqual(code, window.EXIT_IO, output)
                self.assertIn("step=state result=io", output)
                self.assertFalse((self.runtime / window.OWNED_NAME).exists())
                self.assertFalse((self.runtime / window.FENCE_NAME).exists())

    def test_killed_record_write_leaves_no_record_and_next_runs_succeed(self):
        script, _state, _log = self.make_systemctl({"hub": "active"})

        class Killed(BaseException):
            pass

        with mock.patch.object(window.os, "fsync", side_effect=Killed()):
            with self.assertRaises(Killed):
                self.run_window("run", script)
        self.assertFalse((self.runtime / window.OWNED_NAME).exists())
        self.assertFalse((self.runtime / window.FENCE_NAME).exists())
        code, output = self.run_window("resume-if-owned", script)
        self.assertEqual(code, window.EXIT_OK, output)
        self.assertIn("step=resume result=ok", output)
        code, output = self.run_window("run", script)
        self.assertEqual(code, window.EXIT_OK, output)
        self.assertIn("step=capture result=ok", output)
        self.assertFalse((self.runtime / window.OWNED_NAME).exists())
        self.assertFalse((self.runtime / window.FENCE_NAME).exists())

    def test_resume_does_not_run_while_capture_is_active(self):
        script, _state, log = self.make_systemctl({
            "hub": "active", "capture_stuck": True,
        })
        code, output = self.run_window_until_limit(script)
        self.assertEqual(code, window.EXIT_UNCERTAIN, output)
        calls = log.read_text(encoding="utf-8").splitlines()
        self.assertIn("stop bb-capture@hub.service", calls)
        self.assertNotIn("start bb-hub.service", calls)
        self.assertTrue((self.runtime / "owned").exists())
        self.assertTrue((self.runtime / "fence").exists())


if __name__ == "__main__":
    unittest.main()
