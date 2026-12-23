"""Unprivileged checks for backup publication and the read-only mirror pull."""

from contextlib import redirect_stdout
import hashlib
import importlib.util
import io
import json
import os
from pathlib import Path
import pwd
import signal
import shutil
import socket
import stat
import subprocess
import sys
import tempfile
import textwrap
import time
import unittest
from unittest import mock

REPO_ROOT = Path(__file__).resolve().parent.parent
ARCHIVE_PATH = REPO_ROOT / "skills" / "setup-babojubus-hub" / "assets" / "phase1" / "archive.py"
_SPEC = importlib.util.spec_from_file_location("phase1_archive_asset", ARCHIVE_PATH)
archive = importlib.util.module_from_spec(_SPEC)
sys.modules[_SPEC.name] = archive
_SPEC.loader.exec_module(archive)

SSHD = shutil.which("sshd")
SFTP = shutil.which("sftp")
SSH_KEYGEN = shutil.which("ssh-keygen")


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
        sshd_config = self.runtime / "sshd_config"
        sshd_config.write_text(
            textwrap.dedent(
                f"""\
                Port {self.port}
                ListenAddress 127.0.0.1
                HostKey {host_key}
                AuthorizedKeysFile {authorized_path}
                PubkeyAuthentication yes
                PasswordAuthentication no
                KbdInteractiveAuthentication no
                UsePAM no
                StrictModes no
                LogLevel ERROR
                Subsystem sftp internal-sftp
                ForceCommand internal-sftp -R -d {self.runtime}
                """
            ),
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
        stanzas = []
        for role in archive.ROLES:
            stanzas.append(
                textwrap.dedent(
                    f"""\
                    Host bb-export-{role}
                        HostName 127.0.0.1
                        User {self.user}
                        Port {self.port}
                        HostKeyAlias bb-export-{role}
                        UserKnownHostsFile {self.known_hosts}
                        IdentityFile {self.client_keys[role]}
                        GlobalKnownHostsFile /dev/null
                        IdentityAgent none
                        IdentitiesOnly yes
                        BatchMode yes
                        StrictHostKeyChecking yes
                        HostKeyAlgorithms ssh-ed25519
                        PreferredAuthentications publickey
                        ClearAllForwardings yes
                        ControlMaster no
                        ControlPath none
                        RequestTTY no
                        ForwardAgent no
                        ProxyCommand none
                        ConnectTimeout 10
                        ServerAliveInterval 15
                        ServerAliveCountMax 3
                    """
                )
            )
        path.write_text("\n".join(stanzas), encoding="ascii")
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
                        archive.initialize_store(state)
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
            archive.initialize_store(state)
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
            original_fsync = archive._fsync_fd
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
                    original = {
                        "fsync": archive._fsync_fd,
                        "link": archive._link_noreplace,
                        "replace": archive._replace_path,
                    }[operation]

                    def fault(*args, _operation=operation, _original=original, **kwargs):
                        nonlocal calls
                        calls += 1
                        if calls != call_index:
                            return _original(*args, **kwargs)
                        if timing == "before":
                            raise OSError("injected failure")
                        _original(*args, **kwargs)
                        raise OSError("injected failure")

                    attribute = {
                        "fsync": "_fsync_fd", "link": "_link_noreplace", "replace": "_replace_path",
                    }[operation]
                    with mock.patch.object(archive, attribute, side_effect=fault):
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

            for arguments in (["capture", "hub"], ["unpack", "hub"], ["pull", "hub", "extra"]):
                output = io.StringIO()
                with redirect_stdout(output):
                    code = archive.main(arguments)
                self.assertEqual(code, archive.EXIT_INVALID)
                self.assertRegex(output.getvalue(), r"^role=hub step=args result=invalid\n$")


if __name__ == "__main__":
    unittest.main()
