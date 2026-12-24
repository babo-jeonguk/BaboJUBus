import base64
import errno
import fcntl
import hashlib
import importlib.util
from importlib.machinery import SourceFileLoader
import io
import json
import os
import platform
import re
import shlex
import shutil
import signal
import stat
import subprocess
import sys
import sysconfig
import tempfile
import textwrap
import types
import unittest
import zipfile
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path
from unittest import mock

REPO_ROOT = Path(__file__).resolve().parents[1]
VERIFY_PATH = REPO_ROOT / "skills/setup-babojubus-hub/assets/release/verify.py"
SWITCH_PATH = REPO_ROOT / "skills/setup-babojubus-hub/assets/release/switch"
SSH_KEYGEN = "/usr/bin/ssh-keygen"
CODE_NAMES = {2: "INVALID", 3: "UNVERIFIED", 4: "IO"}
H = "kit/skills/setup-babojubus-hub/"


def load_verifier():
    spec = importlib.util.spec_from_file_location("release_verify_under_test", VERIFY_PATH)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


VERIFY = load_verifier()


def host_target(role):
    machine = platform.machine()
    libc = re.fullmatch(r"glibc (\d+)\.(\d+)", os.confstr("CS_GNU_LIBC_VERSION"))
    soabi = sysconfig.get_config_var("SOABI")
    assert machine in ("x86_64", "aarch64") and libc and soabi
    return (f"{role}-linux-{machine}-glibc{libc[1]}.{libc[2]}"
            f"-cp{sys.version_info[0]}{sys.version_info[1]}-{soabi}")


def sha256_bytes(data):
    return hashlib.sha256(data).hexdigest()


def sha256_file(path):
    return sha256_bytes(Path(path).read_bytes())


def build_wheel(path, name, version, *, requires=(), entry_points="", sentinel=None,
                package_files=None):
    module = name.replace("-", "_")
    dist_info = f"{module}-{version}.dist-info"
    metadata = f"Metadata-Version: 2.1\nName: {name}\nVersion: {version}\n"
    metadata += "".join(f"Requires-Dist: {req}\n" for req in requires)
    if package_files is None:
        entries = {f"{module}/__init__.py": f"NAME = {name!r}\n"}
        if module == "babojubus":
            entries["babojubus/marker.py"] = "def main():\n    print('bb-release-marker-ok')\n"
        if sentinel is not None:
            entries[f"{module}/__init__.py"] = (
                "from pathlib import Path\n"
                f"Path({str(sentinel)!r}).write_text('wheel-executed', encoding='utf-8')\n"
            )
    else:
        entries = dict(package_files)
    entries[f"{dist_info}/METADATA"] = metadata
    entries[f"{dist_info}/WHEEL"] = (
        "Wheel-Version: 1.0\nGenerator: test\nRoot-Is-Purelib: true\nTag: py3-none-any\n"
    )
    if entry_points:
        entries[f"{dist_info}/entry_points.txt"] = entry_points
    record = []
    for filename, text in entries.items():
        data = text.encode("utf-8") if isinstance(text, str) else text
        digest = base64.urlsafe_b64encode(hashlib.sha256(data).digest()).rstrip(b"=").decode()
        record.append(f"{filename},sha256={digest},{len(data)}")
    record.append(f"{dist_info}/RECORD,,")
    entries[f"{dist_info}/RECORD"] = "\n".join(record) + "\n"
    with zipfile.ZipFile(path, "w", zipfile.ZIP_DEFLATED) as archive:
        for filename in sorted(entries):
            info = zipfile.ZipInfo(filename, date_time=(2020, 1, 1, 0, 0, 0))
            info.compress_type = zipfile.ZIP_DEFLATED
            info.external_attr = 0o644 << 16
            archive.writestr(info, entries[filename])


def sign_manifest(input_dir, key_path, namespace="babojubus-release-v1"):
    sig_path = input_dir / "SHA256SUMS.sig"
    if sig_path.exists() or sig_path.is_symlink():
        sig_path.unlink()
    subprocess.run(
        [SSH_KEYGEN, "-Y", "sign", "-f", str(key_path), "-n", namespace, "SHA256SUMS"],
        cwd=input_dir, check=True, capture_output=True,
    )
    return sha256_file(input_dir / "SHA256SUMS")


def rewrite_manifest(input_dir, key_path):
    paths = []
    for current, _dirs, filenames in os.walk(input_dir, followlinks=False):
        for filename in filenames:
            path = Path(current) / filename
            rel = path.relative_to(input_dir).as_posix()
            if rel in ("SHA256SUMS", "SHA256SUMS.sig"):
                continue
            paths.append(rel)
    paths.sort(key=lambda value: value.encode("ascii"))
    lines = "".join(f"{sha256_file(input_dir / rel)}  {rel}\n" for rel in paths)
    (input_dir / "SHA256SUMS").write_bytes(lines.encode("ascii"))
    return sign_manifest(input_dir, key_path)


class ReleaseApprovalTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls._keys = tempfile.TemporaryDirectory()
        root = Path(cls._keys.name)
        cls.key_path = root / "release_key"
        cls.foreign_key = root / "foreign_key"
        for key in (cls.key_path, cls.foreign_key):
            subprocess.run(
                [SSH_KEYGEN, "-q", "-t", "ed25519", "-N", "", "-f", str(key), "-C", "test"],
                check=True, capture_output=True,
            )
        cls.allowed_signers = root / "allowed_signers"
        cls.write_allowed_signers(cls.allowed_signers)
        cls.empty_krl = root / "empty.krl"
        subprocess.run(
            [SSH_KEYGEN, "-k", "-f", str(cls.empty_krl)],
            check=True, capture_output=True,
        )
        cls.empty_krl.chmod(0o600)

    @classmethod
    def tearDownClass(cls):
        cls._keys.cleanup()

    @staticmethod
    def write_allowed_signers(path, *, principal="babojubus-release", key_path=None,
                              namespace="babojubus-release-v1"):
        key_path = key_path or ReleaseApprovalTests.key_path
        public = Path(str(key_path) + ".pub").read_text(encoding="ascii").split()
        path.write_text(
            f'{principal} namespaces="{namespace}" {public[0]} {public[1]}\n', encoding="ascii",
        )

    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)

    def make_release(self, *, role="hub", name="input", sequence=42, release_id="rehearsal-42",
                     target=None, sentinel=None):
        input_dir = self.root / name
        input_dir.mkdir()
        wheels = input_dir / "wheels"
        wheels.mkdir()
        target = target or host_target(role)
        babojubus = wheels / "babojubus-1.0.0-py3-none-any.whl"
        dependency = wheels / "tiny_dep-1.0.0-py3-none-any.whl"
        build_wheel(
            babojubus, "babojubus", "1.0.0", requires=("tiny-dep==1.0.0",),
            entry_points="[console_scripts]\nbb-release-marker = babojubus.marker:main\n",
            sentinel=sentinel,
        )
        build_wheel(dependency, "tiny-dep", "1.0.0")
        requirements = (
            f"babojubus==1.0.0 --hash=sha256:{sha256_file(babojubus)}\n"
            f"tiny-dep==1.0.0 --hash=sha256:{sha256_file(dependency)}\n"
        )
        (input_dir / "requirements.txt").write_bytes(requirements.encode("ascii"))
        for rel in VERIFY.KIT[role]:
            path = input_dir / rel
            path.parent.mkdir(parents=True, exist_ok=True)
            if rel == H + "assets/phase1/archive.py":
                if sentinel is not None:
                    text = (
                        "from pathlib import Path\n"
                        f"Path({str(sentinel)!r}).write_text('kit-executed', encoding='utf-8')\n"
                    )
                else:
                    text = "print('kit-marker-ok')\n"
            else:
                text = f"synthetic source for {rel}\n"
            path.write_bytes(text.encode("ascii"))
        release = (
            "product: babojubus\n"
            f"release_id: {release_id}\n"
            f"sequence: {sequence}\n"
            "source_commit: 0123456789abcdef0123456789abcdef01234567\n"
            f"role: {role}\n"
            f"target: {target}\n"
            "compatibility_epoch: lease-v1\n"
        )
        (input_dir / "RELEASE.txt").write_bytes(release.encode("ascii"))
        digest = rewrite_manifest(input_dir, self.key_path)
        return {
            "input": input_dir, "root": self.root, "role": role, "target": target,
            "sequence": str(sequence), "release_id": release_id, "manifest_digest": digest,
        }

    def copy_release(self, fixture):
        root = Path(tempfile.mkdtemp(dir=self.root, prefix="variant-"))
        destination = root / "input"
        shutil.copytree(fixture["input"], destination, symlinks=True)
        return {**fixture, "input": destination, "root": root}

    def verify(self, fixture, *, stage=None, allowed_signers=None, krl=None,
               use_default_krl=False, **overrides):
        if stage is None:
            parent = Path(tempfile.mkdtemp(dir=fixture["root"], prefix="stage-parent-"))
            stage = parent / "bundle"
        values = {
            "input": fixture["input"], "stage": stage,
            "expected-manifest": fixture["manifest_digest"], "target": fixture["target"],
            "sequence": fixture["sequence"], "role": fixture["role"],
            "release-id": fixture["release_id"],
        }
        for key, value in overrides.items():
            values[key.replace("_", "-")] = value
        argv = []
        for key in ("input", "stage", "expected-manifest", "target", "sequence", "role",
                    "release-id"):
            argv.extend([f"--{key}", str(values[key])])
        if allowed_signers is None:
            allowed_signers = self.allowed_signers
        if krl is None and not use_default_krl:
            krl = self.empty_krl
        stdout, stderr = io.StringIO(), io.StringIO()
        kwargs = {"allowed_signers": str(allowed_signers)}
        if not use_default_krl:
            kwargs["krl"] = str(krl)
        with redirect_stdout(stdout), redirect_stderr(stderr):
            code = VERIFY.main(argv, **kwargs)
        return code, stdout.getvalue(), stderr.getvalue()

    def assert_refused(self, fixture, expected_code=2, **kwargs):
        code, stdout, stderr = self.verify(fixture, **kwargs)
        self.assertEqual(code, expected_code)
        self.assertEqual(stdout, "")
        self.assertEqual(stderr, f"bb-release-verify: {CODE_NAMES[expected_code]}\n")

    def assert_verified(self, fixture, **kwargs):
        code, stdout, stderr = self.verify(fixture, **kwargs)
        self.assertEqual(code, 0)
        self.assertEqual(stderr, "")
        self.assertEqual(stdout, f"VERIFIED {fixture['sequence']} {fixture['manifest_digest']}\n")

    def recheck(self, bundle, expected, *, allowed_signers=None, krl=None,
                use_default_krl=False):
        if allowed_signers is None:
            allowed_signers = self.allowed_signers
        if krl is None and not use_default_krl:
            krl = self.empty_krl
        kwargs = {"allowed_signers": str(allowed_signers)}
        if not use_default_krl:
            kwargs["krl"] = str(krl)
        stdout, stderr = io.StringIO(), io.StringIO()
        with redirect_stdout(stdout), redirect_stderr(stderr):
            code = VERIFY.main(
                ["--recheck", str(bundle), "--expected-manifest", str(expected)],
                **kwargs,
            )
        return code, stdout.getvalue(), stderr.getvalue()

    def test_recheck_installed_bundle_uses_current_policy_without_copy(self):
        fixture = self.make_release(name="recheck-input")
        stage = self.root / "recheck-stage"
        self.assert_verified(fixture, stage=stage)
        snapshot = self.snapshot(self.root, self.root / "unused-exclusion")
        code, stdout, stderr = self.recheck(stage, fixture["manifest_digest"])
        expected = (0, f"VERIFIED {fixture['manifest_digest']}\n", "")
        self.assertEqual((code, stdout, stderr), expected)
        self.assertEqual(self.snapshot(self.root, self.root / "unused-exclusion"), snapshot)
        code, stdout, stderr = self.recheck(stage, "0" * 64)
        self.assertEqual((code, stdout), (2, ""))
        self.assertEqual(stderr, "bb-release-verify: INVALID\n")
        krl = self.root / "recheck-revoked.krl"
        subprocess.run(
            [SSH_KEYGEN, "-k", "-f", str(krl), str(self.key_path) + ".pub"],
            check=True, capture_output=True,
        )
        code, stdout, stderr = self.recheck(stage, fixture["manifest_digest"], krl=krl)
        self.assertEqual((code, stdout), (3, ""))
        self.assertEqual(stderr, "bb-release-verify: UNVERIFIED\n")
        missing = self.root / "missing-bundle"
        code, stdout, stderr = self.recheck(missing, fixture["manifest_digest"])
        self.assertEqual((code, stdout), (4, ""))
        self.assertEqual(stderr, "bb-release-verify: IO\n")
        for argv in (
            ["--recheck"],
            ["--recheck", str(stage)],
            ["--recheck", str(stage), "--expected-manifest"],
            ["--recheck", str(stage), "--expected-manifest", "0" * 64, "--extra", "x"],
            ["--recheck", str(stage), "--wrong", "0" * 64],
        ):
            stdout, stderr = io.StringIO(), io.StringIO()
            with redirect_stdout(stdout), redirect_stderr(stderr):
                code = VERIFY.main(
                    argv, allowed_signers=str(self.allowed_signers), krl=str(self.empty_krl),
                )
            self.assertEqual((code, stdout.getvalue()), (2, ""), argv)
            self.assertEqual(stderr.getvalue(), "bb-release-verify: INVALID\n", argv)

    def test_copy_tree_counts_copied_bytes_and_limits_during_traversal(self):
        fixture = self.make_release(name="copy-limits")
        sizes = {
            path.relative_to(fixture["input"]).as_posix(): path.stat().st_size
            for path in fixture["input"].rglob("*")
            if path.is_file() and not path.is_symlink()
        }
        total = sum(sizes.values())
        faked = ("RELEASE.txt", "requirements.txt")
        old_total = total - sum(sizes[name] - 1 for name in faked)
        self.assertLess(old_total, total - 1)
        real_stat = os.stat

        def fake_stat(name, *args, **kwargs):
            info = real_stat(name, *args, **kwargs)
            if kwargs.get("dir_fd") is not None and name in faked:
                values = list(info)
                values[stat.ST_SIZE] = 1
                return os.stat_result(values)
            return info

        stage = self.root / "copied-bytes-stage"
        stage.mkdir(mode=0o700)
        with mock.patch.object(VERIFY, "MAX_TOTAL", total - 1), \
                mock.patch.object(VERIFY.os, "stat", side_effect=fake_stat):
            with self.assertRaises(VERIFY.Refusal) as caught:
                VERIFY.copy_tree(fixture["input"], stage, "hub")
        self.assertEqual(caught.exception.code, 2)
        with tempfile.TemporaryDirectory(dir=self.root) as temporary:
            small = Path(temporary) / "input"
            small.mkdir()
            for name in ("RELEASE.txt", "requirements.txt", "SHA256SUMS", "SHA256SUMS.sig"):
                (small / name).write_bytes(b"x\n")
            target = Path(temporary) / "stage"
            target.mkdir(mode=0o700)
            real_scandir = os.scandir
            seen = {"count": 0}

            class Counting:
                def __init__(self, iterator):
                    self.iterator = iterator

                def __iter__(self):
                    return self

                def __next__(self):
                    entry = next(self.iterator)
                    seen["count"] += 1
                    return entry

                def __enter__(self):
                    return self

                def __exit__(self, *exc_info):
                    self.iterator.close()

            def counting_scandir(path):
                return Counting(real_scandir(path))

            with mock.patch.object(VERIFY, "MAX_FILES", 2), \
                    mock.patch.object(VERIFY.os, "scandir", side_effect=counting_scandir):
                with self.assertRaises(VERIFY.Refusal) as caught:
                    VERIFY.copy_tree(small, target, "hub")
            self.assertEqual(caught.exception.code, 2)
            self.assertLess(seen["count"], 4)

    def test_cli_entrypoint_rejects_bad_arguments(self):
        result = subprocess.run(
            [sys.executable, "-I", str(VERIFY_PATH), "--bad"],
            capture_output=True, text=True,
        )
        self.assertEqual(result.returncode, 2)
        self.assertEqual(result.stdout, "")
        self.assertEqual(result.stderr, "bb-release-verify: INVALID\n")

    def test_verifies_roles_and_never_runs_candidates(self):
        for role in ("hub", "dispatcher"):
            with self.subTest(role=role):
                sentinel = self.root / f"{role}-sentinel"
                fixture = self.make_release(role=role, name=f"input-{role}", sentinel=sentinel)
                script = fixture["input"] / H / "assets/phase1/archive.py"
                script.chmod(0o755)
                stage = self.root / f"stage-{role}"
                self.assert_verified(fixture, stage=stage)
                self.assertFalse(sentinel.exists())
                self.assertEqual(stat.S_IMODE(stage.stat().st_mode), 0o700)
                for rel in ("RELEASE.txt", "wheels/babojubus-1.0.0-py3-none-any.whl",
                            H + "assets/phase1/archive.py"):
                    copied = stage / rel
                    self.assertEqual(copied.read_bytes(), (fixture["input"] / rel).read_bytes())
                    self.assertEqual(stat.S_IMODE(copied.stat().st_mode), 0o600)
                # Stage holds one private copy; later source changes never alter it.
                original = (stage / "RELEASE.txt").read_bytes()
                (fixture["input"] / "RELEASE.txt").write_bytes(b"changed\n")
                self.assertEqual((stage / "RELEASE.txt").read_bytes(), original)

    def test_content_approval_and_target_mismatches_refused(self):
        base = self.make_release()
        for name, rel in (("wheel", "wheels/babojubus-1.0.0-py3-none-any.whl"),
                          ("dependency", "wheels/tiny_dep-1.0.0-py3-none-any.whl"),
                          ("kit", H + "assets/phase1/window")):
            with self.subTest(altered=name):
                variant = self.copy_release(base)
                path = variant["input"] / rel
                path.write_bytes(path.read_bytes() + b"tampered\n")
                self.assert_refused(variant, 2)
        with self.subTest(kind="requirements content"):
            variant = self.copy_release(base)
            path = variant["input"] / "requirements.txt"
            path.write_bytes(path.read_bytes().replace(b"tiny-dep", b"tiny_dep"))
            self.assert_refused(variant, 2)
        for flag, value in (
            ("expected_manifest", "0" * 64),
            ("release_id", "other-42"),
            ("sequence", "43"),
            ("target", host_target("dispatcher")),
            ("role", "dispatcher"),
        ):
            with self.subTest(override=flag):
                self.assert_refused(base, 2, **{flag: value})
        with self.subTest(kind="wrong host ABI"):
            abi = host_target("hub").replace(
                f"-cp{sys.version_info[0]}{sys.version_info[1]}-", "-cp999-", 1)
            variant = self.make_release(name="wrong-abi", target=abi)
            self.assert_refused(variant, 2)
        with self.subTest(kind="dispatcher signing presented as hub"):
            dispatcher = self.make_release(role="dispatcher", name="dispatcher-input")
            self.assert_refused(dispatcher, 2, role="hub", target=host_target("hub"))

    def rewrite_release(self, fixture, rel, transform):
        variant = self.copy_release(fixture)
        path = variant["input"] / rel
        path.write_bytes(transform(path.read_bytes()))
        variant["manifest_digest"] = rewrite_manifest(variant["input"], self.key_path)
        return variant

    def test_literal_grammars_refuse_even_when_signed(self):
        base = self.make_release()
        release_mutations = (
            ("missing final LF", lambda text: text[:-1]),
            ("CRLF", lambda text: text.replace(b"\n", b"\r\n")),
            ("trailing space", lambda text: text.replace(b"product: babojubus\n",
                                                         b"product: babojubus \n")),
            ("reordered keys", lambda text: text.replace(
                b"product: babojubus\nrelease_id: rehearsal-42\n",
                b"release_id: rehearsal-42\nproduct: babojubus\n")),
            ("extra key", lambda text: text + b"extra: value\n"),
            ("leading zero sequence", lambda text: text.replace(b"sequence: 42\n",
                                                                b"sequence: 042\n")),
            ("bad commit", lambda text: text.replace(b"0123456789abcdef", b"0123456789ABCDEF")),
            ("bad role", lambda text: text.replace(b"role: hub\n", b"role: worker\n")),
            ("bad epoch", lambda text: text.replace(b"lease-v1", b"lease-v2")),
        )
        for name, transform in release_mutations:
            with self.subTest(release=name):
                self.assert_refused(self.rewrite_release(base, "RELEASE.txt", transform), 2)
        req = base["input"] / "requirements.txt"
        babo_line = req.read_bytes().splitlines()[0]
        dep_line = req.read_bytes().splitlines()[1]
        req_mutations = (
            ("wildcard", lambda text: text.replace(b"babojubus==1.0.0", b"babojubus==1.*")),
            ("marker", lambda text: text.replace(b"babojubus==1.0.0", b"babojubus==1.0.0; marker")),
            ("duplicate", lambda text: text + babo_line + b"\n"),
            ("unsorted", lambda text: dep_line + b"\n" + babo_line + b"\n"),
            ("uppercase hash", lambda text: text.replace(b"sha256:", b"sha256:A", 1)),
            ("sdist or url", lambda text: text.replace(
                b"babojubus==1.0.0", b"babojubus @ https://example.invalid/bad")),
        )
        for name, transform in req_mutations:
            with self.subTest(requirements=name):
                self.assert_refused(self.rewrite_release(base, "requirements.txt", transform), 2)

        manifest_path = base["input"] / "SHA256SUMS"
        manifest_lines = manifest_path.read_bytes().splitlines()
        manifest_mutations = (
            ("single space", lambda text: text.replace(b"  ", b" ", 1)),
            ("duplicate path", lambda text: text + manifest_lines[0] + b"\n"),
            ("unsorted", lambda text: manifest_lines[1] + b"\n" + manifest_lines[0] + b"\n"
             + b"\n".join(manifest_lines[2:]) + b"\n"),
            ("unlisted path", lambda text: text + b"0" * 64 + b"  ../escape\n"),
        )
        for name, transform in manifest_mutations:
            with self.subTest(manifest=name):
                variant = self.copy_release(base)
                path = variant["input"] / "SHA256SUMS"
                path.write_bytes(transform(path.read_bytes()))
                variant["manifest_digest"] = sign_manifest(variant["input"], self.key_path)
                self.assert_refused(variant, 2)

    def test_extra_missing_and_unlisted_files_refuse_with_matching_hashes(self):
        base = self.make_release()
        with self.subTest(case="extra file"):
            variant = self.copy_release(base)
            (variant["input"] / "extra.txt").write_bytes(b"extra\n")
            variant["manifest_digest"] = rewrite_manifest(variant["input"], self.key_path)
            self.assert_refused(variant, 2)
        with self.subTest(case="missing kit file"):
            variant = self.copy_release(base)
            (variant["input"] / H / "assets/phase1/window").unlink()
            variant["manifest_digest"] = rewrite_manifest(variant["input"], self.key_path)
            self.assert_refused(variant, 2)
        with self.subTest(case="unlisted wheel"):
            variant = self.copy_release(base)
            extra_wheel = variant["input"] / "wheels/unlisted-1.0.0-py3-none-any.whl"
            build_wheel(extra_wheel, "unlisted", "1.0.0")
            variant["manifest_digest"] = rewrite_manifest(variant["input"], self.key_path)
            self.assert_refused(variant, 2)
        with self.subTest(case="missing project wheel"):
            variant = self.copy_release(base)
            (variant["input"] / "wheels/babojubus-1.0.0-py3-none-any.whl").unlink()
            req = variant["input"] / "requirements.txt"
            req.write_bytes(b"\n".join(req.read_bytes().splitlines()[1:]) + b"\n")
            variant["manifest_digest"] = rewrite_manifest(variant["input"], self.key_path)
            self.assert_refused(variant, 2)
        with self.subTest(case="extraneous directory"):
            variant = self.copy_release(base)
            (variant["input"] / H / "assets/phase1/empty").mkdir()
            self.assert_refused(variant, 2)

    def test_links_special_files_and_unsafe_layout_refused(self):
        base = self.make_release()
        target_file = H + "assets/phase1/window"
        with self.subTest(case="symlink file"):
            variant = self.copy_release(base)
            path = variant["input"] / target_file
            path.unlink()
            path.symlink_to("hub.service")
            self.assert_refused(variant, 2)
        with self.subTest(case="hardlink"):
            variant = self.copy_release(base)
            path = variant["input"] / target_file
            outside = variant["root"] / "outside"
            outside.write_bytes(path.read_bytes())
            path.unlink()
            os.link(outside, path)
            self.assert_refused(variant, 2)
        with self.subTest(case="fifo"):
            variant = self.copy_release(base)
            path = variant["input"] / target_file
            path.unlink()
            os.mkfifo(path)
            self.assert_refused(variant, 2)
        with self.subTest(case="symlink input directory"):
            link = self.root / "input-link"
            link.symlink_to(base["input"], target_is_directory=True)
            self.assert_refused({**base, "input": link}, 2)
        for name in ("bad wheel name.whl", "babojubus-1.0.0.tar.gz"):
            with self.subTest(case=f"invalid wheel {name}"):
                variant = self.copy_release(base)
                (variant["input"] / "wheels" / name).write_bytes(b"not a wheel\n")
                self.assert_refused(variant, 2)
        with self.subTest(case="wheel subdirectory"):
            variant = self.copy_release(base)
            (variant["input"] / "wheels/sub").mkdir()
            self.assert_refused(variant, 2)
        with self.subTest(case="existing stage"):
            stage = self.root / "occupied"
            stage.mkdir()
            self.assert_refused(base, 2, stage=stage)
            self.assertEqual(list(stage.iterdir()), [])
        with self.subTest(case="bad flags"):
            stdout, stderr = io.StringIO(), io.StringIO()
            argv = ["--input", "x", "--stage", str(self.root / "s"), "--target", "t",
                    "--sequence", "1", "--role", "hub", "--release-id", "r",
                    "--expected-manifest", "a" * 64]
            duplicated = argv[:2] + ["--input", "y"] + argv[2:]
            for args in (argv[:-2], duplicated, argv + ["--extra", "x"]):
                with self.subTest(args=args[:2]):
                    with redirect_stdout(stdout), redirect_stderr(stderr):
                        code = VERIFY.main(args, allowed_signers=str(self.allowed_signers))
                    self.assertEqual((code, stdout.getvalue()), (2, ""))
                    self.assertEqual(stderr.getvalue(), "bb-release-verify: INVALID\n")
                    stdout.seek(0); stderr.seek(0)
                    stdout.truncate(); stderr.truncate()
            for overrides in (
                {"expected_manifest": "A" * 64}, {"sequence": "0"}, {"release_id": "Bad"},
                {"stage": "relative/path"},
            ):
                with self.subTest(overrides=overrides):
                    self.assert_refused(base, 2, **overrides)

    def test_fifo_swap_after_stat_does_not_hang(self):
        base = self.make_release()
        variant = self.copy_release(base)
        path = variant["input"] / H / "assets/phase1/window"
        path.unlink()
        os.mkfifo(path)
        real_stat = os.stat

        def fake_stat(name, *args, **kwargs):
            if name == "window" and kwargs.get("dir_fd") is not None:
                return real_stat(variant["input"] / H / "assets/phase1/hub.service")
            return real_stat(name, *args, **kwargs)

        def timeout(signum, frame):
            raise TimeoutError("verifier blocked opening a FIFO")

        previous = signal.signal(signal.SIGALRM, timeout)
        signal.alarm(10)
        try:
            with mock.patch.object(VERIFY.os, "stat", side_effect=fake_stat):
                self.assert_refused(variant, 2)
        finally:
            signal.alarm(0)
            signal.signal(signal.SIGALRM, previous)

    def test_signature_signer_policy_and_revocation_refused(self):
        base = self.make_release()
        with self.subTest(case="foreign signer"):
            variant = self.copy_release(base)
            sign_manifest(variant["input"], self.foreign_key)
            self.assert_refused(variant, 3)
        with self.subTest(case="wrong namespace"):
            variant = self.copy_release(base)
            sign_manifest(variant["input"], self.key_path, namespace="wrong-namespace")
            self.assert_refused(variant, 3)
        with self.subTest(case="wrong principal"):
            signers = self.root / "other_principal"
            self.write_allowed_signers(signers, principal="other-principal")
            self.assert_refused(base, 3, allowed_signers=signers)
        with self.subTest(case="missing signers file"):
            self.assert_refused(base, 3, allowed_signers=self.root / "missing_signers")
        with self.subTest(case="missing explicit KRL"):
            self.assert_refused(base, 3, krl=self.root / "missing.krl")
        with self.subTest(case="missing default KRL"):
            missing = self.root / "missing-default.krl"
            with mock.patch.object(VERIFY, "REVOKED_KRL", str(missing)):
                self.assert_refused(base, 3, use_default_krl=True)
        with self.subTest(case="revoked signer key"):
            krl = self.root / "revoked.krl"
            subprocess.run(
                [SSH_KEYGEN, "-k", "-f", str(krl), str(self.key_path) + ".pub"],
                check=True, capture_output=True,
            )
            self.assert_refused(base, 3, krl=krl)
        with self.subTest(case="corrupt signature"):
            variant = self.copy_release(base)
            (variant["input"] / "SHA256SUMS.sig").write_bytes(b"not a signature\n")
            self.assert_refused(variant, 3)

    def snapshot(self, root, excluded):
        result = {}
        for path in sorted(root.rglob("*")):
            if path == excluded or excluded in path.parents:
                continue
            rel = path.relative_to(root).as_posix()
            mode = stat.S_IMODE(path.lstat().st_mode)
            if path.is_symlink():
                result[rel] = ("link", os.readlink(path), mode)
            elif path.is_dir():
                result[rel] = ("dir", mode)
            else:
                result[rel] = ("file", path.read_bytes(), mode)
        return result

    def test_failure_changes_nothing_outside_stage_and_maps_io_errors(self):
        base = self.make_release()
        active = self.root / "active-release"
        active.symlink_to("older-release")
        (self.root / "unrelated.txt").write_bytes(b"keep\n")
        stage = self.root / "failed-stage"
        variant = self.copy_release(base)
        (variant["input"] / "wheels/tiny_dep-1.0.0-py3-none-any.whl").write_bytes(b"bad\n")
        before = self.snapshot(self.root, stage)
        self.assert_refused(variant, 2, stage=stage)
        self.assertEqual(self.snapshot(self.root, stage), before)
        self.assertEqual(active.readlink(), Path("older-release"))
        spaced = self.root / "no-space-stage"
        before = self.snapshot(self.root, spaced)
        with mock.patch.object(VERIFY.os, "makedirs",
                               side_effect=OSError(errno.ENOSPC, "No space left on device")):
            self.assert_refused(base, 4, stage=spaced)
        self.assertEqual(self.snapshot(self.root, spaced), before)
        self.assertTrue(spaced.is_dir())

    def test_guide_inventory_commands_produce_verified_release(self):
        text = (REPO_ROOT / "skills/setup-babojubus-hub/references/releases.md").read_text(
            encoding="utf-8",
        )
        blocks = re.findall(r"```bash\n(.*?)\n```", text, re.DOTALL)
        inventory, = [block for block in blocks if "kit_files=(" in block]
        check_block, = [block for block in blocks if "sha256sum --strict --check" in block]
        sign_block, = [block for block in blocks if "ssh-keygen -Y sign" in block]
        self.assertTrue(inventory.startswith("set -euo pipefail\n"))
        for role in ("hub", "dispatcher"):
            with self.subTest(role=role):
                case = Path(tempfile.mkdtemp(dir=self.root, prefix="guide-"))
                source = case / "source"
                for rel in VERIFY.KIT[role]:
                    path = source / rel.removeprefix("kit/")
                    path.parent.mkdir(parents=True, exist_ok=True)
                    path.write_bytes(f"source for {rel}\n".encode("ascii"))
                original = self.make_release(role=role, name=f"fixture-{role}")
                stage = case / "stage"
                (stage / "wheels").mkdir(parents=True)
                for wheel in (original["input"] / "wheels").iterdir():
                    (stage / "wheels" / wheel.name).write_bytes(wheel.read_bytes())
                env = {
                    "PATH": "/usr/bin:/bin",
                    "LC_ALL": "C",
                    "stage": str(stage),
                    "source_tree": str(source),
                    "builder_python": sys.executable,
                    "role": role,
                    "target": original["target"],
                    "release_id": original["release_id"],
                    "sequence": original["sequence"],
                    "source_commit": "0123456789abcdef0123456789abcdef01234567",
                }
                result = subprocess.run(
                    ["bash", "-c", inventory],
                    cwd=source, env=env, capture_output=True, text=True, check=True,
                )
                digests = re.findall(r"(?m)^([0-9a-f]{64})$", result.stdout)
                self.assertEqual(len(digests), 1, result.stdout + result.stderr)
                self.assertFalse((stage / "SHA256SUMS.sig").exists())

                custodian_env = {
                    "PATH": "/usr/bin:/bin",
                    "LC_ALL": "C",
                    "candidate": str(stage),
                }
                checked = subprocess.run(
                    ["bash", "-c", check_block],
                    env=custodian_env, capture_output=True, text=True, check=True,
                )
                self.assertIn(digests[0], checked.stdout.splitlines())
                self.assertFalse((stage / "SHA256SUMS.sig").exists())
                subprocess.run(
                    ["bash", "-c", sign_block],
                    env={**custodian_env, "offline_approval_key": str(self.key_path)},
                    capture_output=True, text=True, check=True,
                )
                self.assertTrue((stage / "SHA256SUMS.sig").is_file())
                verified = {
                    **original,
                    "input": stage,
                    "manifest_digest": digests[0],
                }
                self.assert_verified(verified)

        failed = Path(tempfile.mkdtemp(dir=self.root, prefix="guide-failed-"))
        stage = failed / "stage"
        (stage / "wheels").mkdir(parents=True)
        result = subprocess.run(
            ["bash", "-c", inventory],
            cwd=failed,
            env={
                "PATH": "/usr/bin:/bin",
                "LC_ALL": "C",
                "stage": str(stage),
                "source_tree": str(failed / "missing-source"),
                "builder_python": sys.executable,
                "role": "hub",
                "target": host_target("hub"),
                "release_id": "failed",
                "sequence": "42",
                "source_commit": "0123456789abcdef0123456789abcdef01234567",
            },
            capture_output=True, text=True,
        )
        self.assertNotEqual(result.returncode, 0)
        self.assertIsNone(re.search(r"(?m)^[0-9a-f]{64}$", result.stdout))

    def test_first_managed_installation_save_and_return_guides(self):
        guide = (
            REPO_ROOT / "skills/setup-babojubus-hub/references/releases.md"
        ).read_text(encoding="utf-8")
        blocks = [
            textwrap.dedent(block)
            for block in re.findall(
                r"^[ \t]*```(?:bash|sh)\n(.*?)\n[ \t]*```[ \t]*$",
                guide, re.DOTALL | re.M,
            )
        ]
        save_block, = [
            block for block in blocks
            if '"$sysroot$dest" "$phase1_save/files$dest"' in block
        ]
        return_block, = [block for block in blocks if "systemctl reload ssh.service" in block]
        export_block, = [block for block in blocks if "export phase1_save=" in block]
        step3_block, = [
            block for block in blocks
            if "for pass in timer other" in block
            and "is queued or running" in block
        ]
        step4_block, = [
            block for block in blocks
            if 'ln -sfn -- "releases/<baseline-id>" /opt/bb/.current-first' in block
        ]
        step8_hub_block, = [
            block for block in blocks
            if ': > "$phase1_save/closed"' in block
            and "bb-hub.service bb-hub-window.timer bb-expiry@hub.timer" in block
        ]
        step8_dispatcher_block, = [
            block for block in blocks
            if ': > "$phase1_save/closed"' in block
            and "bb-tunnel.service bb-capture@dispatcher.timer bb-expiry@dispatcher.timer"
            in block
        ]

        case = Path(tempfile.mkdtemp(dir=self.root, prefix="first-install-"))
        root = case / "root"
        root.mkdir(mode=0o700)
        render_id = "42-" + "b" * 64
        render_map = root / "etc/bb/release/renders" / f"{render_id}.json"
        render_map.parent.mkdir(parents=True)
        render_destinations = [
            "/etc/systemd/system/bb-hub.service",
            "/etc/systemd/system/bb-capture@hub.service.d/override.conf",
            "/etc/ssh/bb-export.conf",
            "/etc/nginx/conf.d/bb.conf",
            "/etc/systemd/system/bb-expiry@.service",
        ]
        render_map.write_text(
            json.dumps([
                {
                    "source": "kit/kit/example",
                    "source_sha256": "a" * 64,
                    "dest": dest,
                    "rendered_sha256": "b" * 64,
                    "mode": "0644",
                }
                for dest in render_destinations
            ]),
            encoding="ascii",
        )
        old_files = {
            "/etc/systemd/system/bb-hub.service": (b"old hub unit\n", 0o640),
            "/etc/systemd/system/bb-capture@hub.service.d/override.conf": (b"old drop-in\n", 0o600),
            "/etc/ssh/bb-export.conf": (b"old ssh config\n", 0o600),
            "/opt/bb/bin/babojubus": (b"#!/bin/sh\n", 0o750),
            "/usr/local/libexec/bb/archive.py": (b"old archive\n", 0o755),
        }
        for dest, (content, mode) in old_files.items():
            path = root / dest.lstrip("/")
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_bytes(content)
            path.chmod(mode)

        bin_dir = case / "bin"
        bin_dir.mkdir()
        state_dir = case / "systemctl-state"
        (state_dir / "active").mkdir(parents=True)
        (state_dir / "enabled").mkdir(parents=True)
        calls = case / "calls.log"
        systemctl = bin_dir / "systemctl"
        systemctl_script = (
            "#!/bin/sh\n"
            "printf 'systemctl %s\\n' \"$*\" >> \"$CALLS_LOG\"\n"
            "cmd=$1\n"
            "shift\n"
            "unit=\"\"\n"
            "for arg in \"$@\"; do case \"$arg\" in -*) ;; *) unit=\"$arg\";; esac; done\n"
            "if [ -n \"${SYSTEMCTL_FAIL_MARKER:-}\" ] && [ -e \"$SYSTEMCTL_FAIL_MARKER\" ]; then\n"
            "  if [ -z \"${SYSTEMCTL_FAIL_UNIT:-}\" ] || [ \"$unit\" = \"$SYSTEMCTL_FAIL_UNIT\" ]; then exit 7; fi\n"
            "fi\n"
            "active_file=\"$SYSTEMCTL_STATE/active/$unit\"\n"
            "enabled_file=\"$SYSTEMCTL_STATE/enabled/$unit\"\n"
            "known=0\n"
            "if [ -e \"$active_file\" ] || [ -e \"$enabled_file\" ]; then known=1; fi\n"
            "if [ -n \"${SYSTEMCTL_UNIT_ROOT:-}\" ]; then\n"
            "  if [ -e \"$SYSTEMCTL_UNIT_ROOT/etc/systemd/system/$unit\" ]; then known=1; else known=0; fi\n"
            "fi\n"
            "if [ \"$cmd\" = show ] && [ -n \"${SYSTEMCTL_FAIL_PROPERTY:-}\" ]; then\n"
            "  case \" $* \" in\n"
            "    *\" -p $SYSTEMCTL_FAIL_PROPERTY --value \"*) exit 7 ;;\n"
            "  esac\n"
            "fi\n"
            "case \"$cmd\" in\n"
            "  show)\n"
            "    case \" $* \" in\n"
            "      *' -p LoadState --value '*)\n"
            "        if [ \"$known\" = 1 ]; then printf 'loaded\\n'; else printf 'not-found\\n'; fi\n"
            "        exit 0 ;;\n"
            "      *' -p ActiveState --value '*)\n"
            "        if [ -n \"${SYSTEMCTL_FLIP_ACTIVE_UNIT:-}\" ] && [ \"$unit\" = \"$SYSTEMCTL_FLIP_ACTIVE_UNIT\" ]; then\n"
            "          if [ -e \"$SYSTEMCTL_STATE/flipped-$unit\" ]; then\n"
            "            printf 'activating\\n'\n"
            "          else\n"
            "            : > \"$SYSTEMCTL_STATE/flipped-$unit\"\n"
            "            cat \"$active_file\" 2>/dev/null || printf 'inactive\\n'\n"
            "          fi\n"
            "        else\n"
            "          cat \"$active_file\" 2>/dev/null || printf 'inactive\\n'\n"
            "        fi\n"
            "        exit 0 ;;\n"
            "      *' -p UnitFileState --value '*)\n"
            "        cat \"$enabled_file\" 2>/dev/null || printf '\\n'; exit 0 ;;\n"
            "      *' -p Job --value '*)\n"
            "        cat \"$SYSTEMCTL_STATE/jobs/$unit\" 2>/dev/null || true; exit 0 ;;\n"
            "    esac\n"
            "    if [ \"$known\" = 1 ]; then\n"
            "      active_state=\"$(cat \"$active_file\" 2>/dev/null || true)\"\n"
            "      [ -n \"$active_state\" ] || active_state=inactive\n"
            "      enabled_state=\"$(cat \"$enabled_file\" 2>/dev/null || true)\"\n"
            "      [ -n \"$enabled_state\" ] || enabled_state=disabled\n"
            "      printf 'LoadState=loaded\\nActiveState=%s\\nUnitFileState=%s\\n' \"$active_state\" \"$enabled_state\"\n"
            "    else\n"
            "      printf 'LoadState=not-found\\nActiveState=inactive\\nUnitFileState=\\n'\n"
            "    fi\n"
            "    exit 0 ;;\n"
            "  is-active)\n"
            "    if [ \"$known\" = 1 ]; then\n"
            "      state=\"$(cat \"$active_file\" 2>/dev/null || true)\"\n"
            "      [ -n \"$state\" ] || state=inactive\n"
            "    else\n"
            "      state=unknown\n"
            "    fi\n"
            "    printf '%s\\n' \"$state\"\n"
            "    [ \"$state\" = active ] && exit 0\n"
            "    exit 3 ;;\n"
            "  is-enabled)\n"
            "    if [ \"$known\" = 1 ]; then\n"
            "      state=\"$(cat \"$enabled_file\" 2>/dev/null || true)\"\n"
            "      [ -n \"$state\" ] || state=disabled\n"
            "      printf '%s\\n' \"$state\"\n"
            "      if [ \"$state\" = enabled ] || [ \"$state\" = static ]; then exit 0; fi\n"
            "      exit 1\n"
            "    fi\n"
            "    printf 'not-found\\n'\n"
            "    exit 1 ;;\n"
            "  stop)\n"
            "    [ \"$known\" = 1 ] || [ \"$(cat \"$active_file\" 2>/dev/null)\" = active ] || exit 1\n"
            "    printf 'inactive\\n' > \"$active_file\"\n"
            "    if [ \"${SYSTEMCTL_KEEP_JOB_UNIT:-}\" != \"$unit\" ]; then\n"
            "      rm -f \"$SYSTEMCTL_STATE/jobs/$unit\"\n"
            "    fi ;;\n"
            "  start)\n"
            "    [ \"$known\" = 1 ] || exit 1\n"
            "    printf 'active\\n' > \"$active_file\" ;;\n"
            "  enable)\n"
            "    [ \"$known\" = 1 ] || exit 1\n"
            "    if [ -n \"${SYSTEMCTL_CLOSED_PATH:-}\" ]; then\n"
            "      if [ -e \"$SYSTEMCTL_CLOSED_PATH\" ]; then\n"
            "        printf 'closed-before-enable\\n' >> \"$CALLS_LOG\"\n"
            "      else\n"
            "        printf 'closed-missing-before-enable\\n' >> \"$CALLS_LOG\"\n"
            "      fi\n"
            "    fi\n"
            "    printf 'enabled\\n' > \"$enabled_file\" ;;\n"
            "  disable)\n"
            "    [ \"$known\" = 1 ] || exit 1\n"
            "    if [ \"${SYSTEMCTL_FAIL_DISABLE_UNIT:-}\" = \"$unit\" ]; then exit 8; fi\n"
            "    if [ \"$(cat \"$enabled_file\" 2>/dev/null)\" = static ]; then exit 1; fi\n"
            "    printf 'disabled\\n' > \"$enabled_file\" ;;\n"
            "  daemon-reload|reload) exit 0 ;;\n"
            "  *) exit 2 ;;\n"
            "esac\n"
        )
        systemctl.write_text(systemctl_script, encoding="ascii")
        systemctl.chmod(0o755)
        for name in ("sshd", "nginx"):
            script = bin_dir / name
            script.write_text(
                f"#!/bin/sh\nprintf '{name} %s\\n' \"$*\" >> \"$CALLS_LOG\"\n",
                encoding="ascii",
            )
            script.chmod(0o755)
        old_units = {
            "bb-hub.service": ("active", "enabled"),
            "bb-hub-window.timer": ("active", "enabled"),
            "bb-expiry@hub.service": ("inactive", "static"),
            "bb-expiry@hub.timer": ("inactive", "disabled"),
            "bb-capture@hub.service": ("inactive", "disabled"),
        }
        for unit, (active, enabled) in old_units.items():
            (state_dir / "active" / unit).write_text(active + "\n", encoding="ascii")
            (state_dir / "enabled" / unit).write_text(enabled + "\n", encoding="ascii")
        save_dir = case / "phase1-save"
        env = {
            **os.environ,
            "PATH": f"{bin_dir}:{os.environ['PATH']}",
            "CALLS_LOG": str(calls),
            "SYSTEMCTL_STATE": str(state_dir),
            "sysroot": str(root),
            "phase1_save": str(save_dir),
            "render_map": str(render_map),
            "commissioned_units": " ".join(old_units),
            "trusted_python": sys.executable,
        }
        trusted_marker = case / "trusted-python-used"
        trusted_wrapper = case / "trusted-python"
        trusted_wrapper.write_text(
            "#!/bin/sh\n"
            f"printf 'used\\n' > {shlex.quote(str(trusted_marker))}\n"
            f"exec {shlex.quote(sys.executable)} \"$@\"\n",
            encoding="ascii",
        )
        trusted_wrapper.chmod(0o755)
        save_file = case / "first-save.sh"
        save_file.write_text(save_block + "\n", encoding="utf-8")
        export_script = (
            export_block
            .replace("/etc/bb/release/phase1-save-<baseline-id>", str(save_dir))
            .replace("/etc/bb/release/renders/<baseline-id>.json", str(render_map))
            .replace("<space-separated approved units>", " ".join(old_units))
        )
        parent_script = case / "run-first-save.sh"
        parent_script.write_text(
            "set -euo pipefail\n"
            f"sysroot={shlex.quote(str(root))}\n"
            f"trusted_python={shlex.quote(str(trusted_wrapper))}\n"
            f"{export_script}\n"
            f"bash {shlex.quote(str(save_file))}\n",
            encoding="utf-8",
        )
        saved = subprocess.run(
            ["bash", str(parent_script)],
            env={
                key: value for key, value in env.items()
                if key not in {
                    "phase1_save", "render_map", "commissioned_units",
                    "sysroot", "trusted_python",
                }
            },
            capture_output=True, text=True,
        )
        self.assertEqual(saved.returncode, 0, saved.stderr)
        self.assertTrue(trusted_marker.is_file())
        self.assertTrue(save_dir.is_dir())
        paths = (save_dir / "paths.tsv").read_text(encoding="utf-8")
        self.assertIn("missing\t/etc/nginx/conf.d/bb.conf", paths)
        self.assertIn("file\t/etc/ssh/bb-export.conf", paths)
        units = (save_dir / "units.tsv").read_text(encoding="utf-8")
        self.assertIn("bb-hub.service\tactive\tenabled", units)
        self.assertIn("bb-hub-window.timer\tactive\tenabled", units)
        self.assertIn("bb-expiry@hub.service\tinactive\tstatic", units)
        self.assertIn("bb-expiry@hub.timer\tinactive\tdisabled", units)

        existing = subprocess.run(
            ["bash", "-c", save_block], env=env, capture_output=True, text=True,
        )
        self.assertNotEqual(existing.returncode, 0)
        self.assertIn("already exists", existing.stderr)

        complete = save_dir / "complete"
        self.assertTrue(complete.is_file())
        complete.rename(save_dir / "incomplete")
        calls.write_text("", encoding="ascii")
        incomplete_return = subprocess.run(
            ["bash", "-c", return_block], env=env, capture_output=True, text=True,
        )
        self.assertNotEqual(incomplete_return.returncode, 0)
        self.assertIn("incomplete Phase 1 save", incomplete_return.stderr)
        self.assertEqual(calls.read_text(encoding="ascii"), "")
        for dest, (content, mode) in old_files.items():
            path = root / dest.lstrip("/")
            self.assertEqual(path.read_bytes(), content, dest)
            self.assertEqual(stat.S_IMODE(path.stat().st_mode), mode, dest)
        for unit, (active, enabled) in old_units.items():
            self.assertEqual(
                (state_dir / "active" / unit).read_text(encoding="ascii").strip(), active, unit,
            )
            self.assertEqual(
                (state_dir / "enabled" / unit).read_text(encoding="ascii").strip(), enabled, unit,
            )
        (save_dir / "incomplete").rename(complete)

        stop_file = case / "first-stop.sh"
        stop_file.write_text(step3_block + "\n", encoding="utf-8")
        for attempt in range(2):
            stopped = subprocess.run(
                ["bash", str(stop_file)], env=env, capture_output=True, text=True,
            )
            self.assertEqual(stopped.returncode, 0, stopped.stderr)
            for unit in old_units:
                self.assertEqual(
                    (state_dir / "active" / unit).read_text(encoding="ascii").strip(),
                    "inactive",
                    unit,
                )
                self.assertNotEqual(
                    (state_dir / "enabled" / unit).read_text(encoding="ascii").strip(),
                    "enabled",
                    unit,
                )

        for dest in render_destinations:
            path = root / dest.lstrip("/")
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_bytes(f"baseline {dest}\n".encode("ascii"))
            path.chmod(0o644)
        current = root / "opt/bb/current"
        current.symlink_to("releases/" + render_id)
        for dest in (
            "/opt/bb/bin/babojubus",
            "/usr/local/libexec/bb/archive.py",
            "/usr/local/libexec/bb/window",
        ):
            path = root / dest.lstrip("/")
            path.unlink(missing_ok=True)
            path.symlink_to("/opt/bb/current" + dest)
        hold_dropin = root / "etc/systemd/system/bb-hub.service.d/10-bb-release-hold.conf"
        hold_dropin.parent.mkdir(parents=True, exist_ok=True)
        hold_dropin.write_bytes(b"[Unit]\nConditionPathExists=!/var/lib/bb-release/hold\n")
        hold_dropin.chmod(0o644)
        (root / "etc/bb/release/host.json").write_text("{}\n", encoding="ascii")
        high_water = root / "var/lib/bb-release/high-water"
        high_water.parent.mkdir(parents=True)
        high_water.write_text("{\"v\":1}\n", encoding="ascii")
        baseline_units = {
            "bb-hub.service": ("active", "enabled"),
            "bb-hub-window.timer": ("inactive", "disabled"),
            "bb-expiry@hub.service": ("active", "static"),
            "bb-expiry@hub.timer": ("active", "enabled"),
            "bb-capture@hub.service": ("inactive", "disabled"),
        }
        for unit, (active, enabled) in baseline_units.items():
            (state_dir / "active" / unit).write_text(active + "\n", encoding="ascii")
            (state_dir / "enabled" / unit).write_text(enabled + "\n", encoding="ascii")
        baseline_stopped = subprocess.run(
            ["bash", str(stop_file)], env=env, capture_output=True, text=True,
        )
        self.assertEqual(baseline_stopped.returncode, 0, baseline_stopped.stderr)
        calls.write_text("", encoding="ascii")

        return_file = case / "first-return.sh"
        return_file.write_text(return_block + "\n", encoding="utf-8")
        parent_return = case / "run-first-return.sh"
        parent_return.write_text(
            "set -euo pipefail\n"
            f"sysroot={shlex.quote(str(root))}\n"
            f"trusted_python={shlex.quote(str(trusted_wrapper))}\n"
            f"{export_script}\n"
            f"bash {shlex.quote(str(return_file))}\n",
            encoding="utf-8",
        )
        returned = subprocess.run(
            ["bash", str(parent_return)],
            env={
                key: value for key, value in env.items()
                if key not in {
                    "phase1_save", "render_map", "commissioned_units",
                    "sysroot", "trusted_python",
                }
            },
            capture_output=True, text=True,
        )
        self.assertEqual(returned.returncode, 0, returned.stderr)
        for dest, (content, mode) in old_files.items():
            path = root / dest.lstrip("/")
            self.assertFalse(path.is_symlink(), dest)
            self.assertEqual(path.read_bytes(), content, dest)
            self.assertEqual(stat.S_IMODE(path.stat().st_mode), mode, dest)
        for dest in (
            "/etc/nginx/conf.d/bb.conf",
            "/etc/systemd/system/bb-expiry@.service",
            "/usr/local/libexec/bb/window",
            "/opt/bb/current",
            "/etc/bb/release/host.json",
            "/var/lib/bb-release/high-water",
        ):
            path = root / dest.lstrip("/")
            self.assertFalse(path.exists() or path.is_symlink(), dest)
        self.assertFalse(hold_dropin.exists())
        for unit, (active, enabled) in old_units.items():
            self.assertEqual(
                (state_dir / "active" / unit).read_text(encoding="ascii").strip(), active, unit,
            )
            self.assertEqual(
                (state_dir / "enabled" / unit).read_text(encoding="ascii").strip(), enabled, unit,
            )
        recorded = calls.read_text(encoding="ascii").splitlines()
        for expected in (
            "systemctl daemon-reload",
            "sshd -t",
            "nginx -t",
            "systemctl reload ssh.service",
            "systemctl reload nginx.service",
            "systemctl enable bb-hub-window.timer",
            "systemctl start bb-hub.service",
            "systemctl start bb-hub-window.timer",
        ):
            self.assertIn(expected, recorded)
        self.assertFalse(
            [
                line for line in recorded
                if line.startswith(("systemctl stop ", "systemctl disable "))
            ],
        )
        self.assertEqual(
            [line for line in recorded if line.startswith("systemctl start ")],
            ["systemctl start bb-hub.service", "systemctl start bb-hub-window.timer"],
        )
        self.assertEqual(
            [line for line in recorded if line.startswith("systemctl enable ")],
            ["systemctl enable bb-hub.service", "systemctl enable bb-hub-window.timer"],
        )
        enables = [i for i, line in enumerate(recorded) if line.startswith("systemctl enable ")]
        starts = [i for i, line in enumerate(recorded) if line.startswith("systemctl start ")]
        daemon = recorded.index("systemctl daemon-reload")
        reloads = [
            i for i, line in enumerate(recorded)
            if line in ("sshd -t", "nginx -t", "systemctl reload ssh.service", "systemctl reload nginx.service")
        ]
        self.assertLess(max(enables), min(reloads))
        self.assertLess(max(reloads), min(starts))
        self.assertLess(daemon, min(enables))

        with self.subTest(case="return after failure right after step 4"):
            fail_case = Path(tempfile.mkdtemp(dir=self.root, prefix="first-install-early-"))
            fail_root = fail_case / "root"
            fail_root.mkdir(mode=0o700)
            fail_render_map = fail_root / "etc/bb/release/renders" / f"{render_id}.json"
            fail_render_map.parent.mkdir(parents=True)
            fail_render_map.write_text(
                json.dumps([{
                    "source": "kit/kit/example",
                    "source_sha256": "a" * 64,
                    "dest": "/etc/systemd/system/bb-hub.service",
                    "rendered_sha256": "b" * 64,
                    "mode": "0644",
                }]),
                encoding="ascii",
            )
            fail_unit = fail_root / "etc/systemd/system/bb-hub.service"
            fail_unit.parent.mkdir(parents=True)
            fail_unit.write_bytes(b"phase1 hub unit\n")
            fail_unit.chmod(0o640)
            fail_launcher = fail_root / "opt/bb/bin/babojubus"
            fail_launcher.parent.mkdir(parents=True)
            fail_launcher.write_bytes(b"#!/bin/sh\n")
            fail_launcher.chmod(0o750)
            fail_bin = fail_case / "bin"
            fail_bin.mkdir()
            fail_systemctl = fail_bin / "systemctl"
            fail_systemctl.write_text(systemctl_script, encoding="ascii")
            fail_systemctl.chmod(0o755)
            fail_state = fail_case / "state"
            (fail_state / "active").mkdir(parents=True)
            (fail_state / "enabled").mkdir(parents=True)
            fail_calls = fail_case / "calls.log"
            known = {
                "bb-hub.service": ("active", "enabled"),
                "bb-hub-window.timer": ("active", "enabled"),
            }
            for unit, (active, enabled) in known.items():
                (fail_state / "active" / unit).write_text(active + "\n", encoding="ascii")
                (fail_state / "enabled" / unit).write_text(enabled + "\n", encoding="ascii")
            fail_save = fail_case / "save"
            fail_env = {
                **env,
                "PATH": f"{fail_bin}:{os.environ['PATH']}",
                "CALLS_LOG": str(fail_calls),
                "SYSTEMCTL_STATE": str(fail_state),
                "sysroot": str(fail_root),
                "phase1_save": str(fail_save),
                "render_map": str(fail_render_map),
                "commissioned_units": (
                    "bb-hub.service bb-hub-window.timer bb-unknown.service bb-unknown.timer"
                ),
            }
            saved_early = subprocess.run(
                ["bash", "-c", save_block], env=fail_env, capture_output=True, text=True,
            )
            self.assertEqual(saved_early.returncode, 0, saved_early.stderr)
            self.assertIn(
                "bb-unknown.service\tunknown\tnot-found",
                (fail_save / "units.tsv").read_text(encoding="utf-8"),
            )
            early_stop = fail_case / "first-stop.sh"
            early_stop.write_text(step3_block + "\n", encoding="utf-8")
            stopped_early = subprocess.run(
                ["bash", str(early_stop)], env=fail_env, capture_output=True, text=True,
            )
            self.assertEqual(stopped_early.returncode, 0, stopped_early.stderr)
            (fail_root / "opt/bb/current").symlink_to("releases/" + render_id)
            for command in (
                ["systemctl", "stop", "bb-unknown.service"],
                ["systemctl", "disable", "bb-unknown.service"],
                ["systemctl", "enable", "bb-unknown.service"],
            ):
                consumed = subprocess.run(
                    command, env=fail_env, capture_output=True, text=True,
                )
                self.assertNotEqual(consumed.returncode, 0)
            stopped_again = subprocess.run(
                ["bash", str(early_stop)], env=fail_env, capture_output=True, text=True,
            )
            self.assertEqual(stopped_again.returncode, 0, stopped_again.stderr)
            fail_calls.write_text("", encoding="ascii")
            returned_early = subprocess.run(
                ["bash", "-c", return_block], env=fail_env, capture_output=True, text=True,
            )
            self.assertEqual(returned_early.returncode, 0, returned_early.stderr)
            self.assertEqual(fail_unit.read_bytes(), b"phase1 hub unit\n")
            self.assertEqual(stat.S_IMODE(fail_unit.stat().st_mode), 0o640)
            self.assertEqual(fail_launcher.read_bytes(), b"#!/bin/sh\n")
            self.assertEqual(stat.S_IMODE(fail_launcher.stat().st_mode), 0o750)
            self.assertFalse((fail_root / "opt/bb/current").exists())
            for unit, (active, enabled) in known.items():
                self.assertEqual(
                    (fail_state / "active" / unit).read_text(encoding="ascii").strip(), active,
                )
                self.assertEqual(
                    (fail_state / "enabled" / unit).read_text(encoding="ascii").strip(), enabled,
                )
            early_calls = fail_calls.read_text(encoding="ascii").splitlines()
            self.assertNotIn("systemctl stop bb-unknown.service", early_calls)
            self.assertNotIn("systemctl enable bb-unknown.service", early_calls)
            self.assertNotIn("systemctl start bb-unknown.service", early_calls)
            self.assertFalse(
                [
                    line for line in early_calls
                    if line.startswith(("systemctl stop ", "systemctl disable "))
                ],
            )
            self.assertEqual(
                [line for line in early_calls if line.startswith("systemctl start ")],
                ["systemctl start bb-hub.service", "systemctl start bb-hub-window.timer"],
            )

        for name, active_state, enabled_state, expected_error in (
            ("transitional", "activating", "enabled", "in transition"),
            ("enabled-runtime", "active", "enabled-runtime", "unsupported enabled state"),
        ):
            with self.subTest(case=f"save refuses {name}"):
                refuse_case = Path(tempfile.mkdtemp(dir=self.root, prefix=f"first-install-{name}-"))
                refuse_root = refuse_case / "root"
                refuse_root.mkdir(mode=0o700)
                refuse_map = refuse_root / "etc/bb/release/renders" / f"{render_id}.json"
                refuse_map.parent.mkdir(parents=True)
                refuse_map.write_text("[]\n", encoding="ascii")
                refuse_launcher = refuse_root / "opt/bb/bin/babojubus"
                refuse_launcher.parent.mkdir(parents=True)
                refuse_launcher.write_bytes(b"original\n")
                refuse_launcher.chmod(0o750)
                refuse_state = refuse_case / "state"
                (refuse_state / "active").mkdir(parents=True)
                (refuse_state / "enabled").mkdir(parents=True)
                refuse_calls = refuse_case / "calls.log"
                (refuse_state / "active" / "bb-hub.service").write_text(
                    active_state + "\n", encoding="ascii",
                )
                (refuse_state / "enabled" / "bb-hub.service").write_text(
                    enabled_state + "\n", encoding="ascii",
                )
                refuse_save = refuse_case / "save"
                refuse_env = {
                    **env,
                    "CALLS_LOG": str(refuse_calls),
                    "SYSTEMCTL_STATE": str(refuse_state),
                    "sysroot": str(refuse_root),
                    "phase1_save": str(refuse_save),
                    "render_map": str(refuse_map),
                    "commissioned_units": "bb-hub.service",
                }
                refused = subprocess.run(
                    ["bash", "-c", save_block], env=refuse_env,
                    capture_output=True, text=True,
                )
                self.assertNotEqual(refused.returncode, 0)
                self.assertIn(expected_error, refused.stderr)
                self.assertFalse(refuse_save.exists())
                self.assertEqual(refuse_launcher.read_bytes(), b"original\n")
                self.assertEqual(stat.S_IMODE(refuse_launcher.stat().st_mode), 0o750)

        with self.subTest(case="save aborts on failed unit query"):
            query_case = Path(tempfile.mkdtemp(dir=self.root, prefix="first-install-query-save-"))
            query_root = query_case / "root"
            query_root.mkdir(mode=0o700)
            query_map = query_root / "etc/bb/release/renders" / f"{render_id}.json"
            query_map.parent.mkdir(parents=True)
            query_map.write_text("[]\n", encoding="ascii")
            query_launcher = query_root / "opt/bb/bin/babojubus"
            query_launcher.parent.mkdir(parents=True)
            query_launcher.write_bytes(b"original\n")
            query_launcher.chmod(0o750)
            query_state = query_case / "state"
            (query_state / "active").mkdir(parents=True)
            (query_state / "enabled").mkdir(parents=True)
            (query_state / "active" / "bb-hub.service").write_text(
                "active\n", encoding="ascii",
            )
            (query_state / "enabled" / "bb-hub.service").write_text(
                "enabled\n", encoding="ascii",
            )
            query_calls = query_case / "calls.log"
            fail_marker = query_case / "fail"
            fail_marker.write_text("", encoding="ascii")
            query_save = query_case / "save"
            query_env = {
                **env,
                "CALLS_LOG": str(query_calls),
                "SYSTEMCTL_STATE": str(query_state),
                "SYSTEMCTL_FAIL_MARKER": str(fail_marker),
                "sysroot": str(query_root),
                "phase1_save": str(query_save),
                "render_map": str(query_map),
                "commissioned_units": "bb-hub.service",
            }
            query_failed = subprocess.run(
                ["bash", "-c", save_block], env=query_env,
                capture_output=True, text=True,
            )
            self.assertNotEqual(query_failed.returncode, 0)
            self.assertFalse(query_save.exists())
            self.assertEqual(query_launcher.read_bytes(), b"original\n")
            self.assertEqual(stat.S_IMODE(query_launcher.stat().st_mode), 0o750)

        with self.subTest(case="step 3 aborts on failed disable"):
            dis_case = Path(tempfile.mkdtemp(dir=self.root, prefix="first-install-disable-"))
            dis_root = dis_case / "root"
            dis_root.mkdir(mode=0o700)
            dis_map = dis_root / "etc/bb/release/renders" / f"{render_id}.json"
            dis_map.parent.mkdir(parents=True)
            dis_map.write_text("[]\n", encoding="ascii")
            dis_state = dis_case / "state"
            (dis_state / "active").mkdir(parents=True)
            (dis_state / "enabled").mkdir(parents=True)
            (dis_state / "active" / "bb-hub.service").write_text(
                "active\n", encoding="ascii",
            )
            (dis_state / "enabled" / "bb-hub.service").write_text(
                "enabled\n", encoding="ascii",
            )
            dis_calls = dis_case / "calls.log"
            dis_save = dis_case / "save"
            dis_env = {
                **env,
                "CALLS_LOG": str(dis_calls),
                "SYSTEMCTL_STATE": str(dis_state),
                "sysroot": str(dis_root),
                "phase1_save": str(dis_save),
                "render_map": str(dis_map),
                "commissioned_units": "bb-hub.service",
            }
            saved_dis = subprocess.run(
                ["bash", "-c", save_block], env=dis_env, capture_output=True, text=True,
            )
            self.assertEqual(saved_dis.returncode, 0, saved_dis.stderr)
            dis_env.update(SYSTEMCTL_FAIL_DISABLE_UNIT="bb-hub.service")
            dis_calls.write_text("", encoding="ascii")
            dis_stop = dis_case / "first-stop.sh"
            dis_stop.write_text(step3_block + "\n", encoding="utf-8")
            stopped_dis = subprocess.run(
                ["bash", str(dis_stop)], env=dis_env, capture_output=True, text=True,
            )
            self.assertNotEqual(stopped_dis.returncode, 0)
            self.assertEqual(
                (dis_state / "active" / "bb-hub.service").read_text(
                    encoding="ascii",
                ).strip(),
                "active",
            )
            self.assertIn(
                "systemctl disable bb-hub.service",
                dis_calls.read_text(encoding="ascii").splitlines(),
            )

        def make_saved_case(prefix, unit_states, *, jobs=(), old_files=None):
            item = Path(tempfile.mkdtemp(dir=self.root, prefix=prefix))
            item_root = item / "root"
            item_root.mkdir(mode=0o700)
            item_map = item_root / "etc/bb/release/renders" / f"{render_id}.json"
            item_map.parent.mkdir(parents=True)
            old_files = {} if old_files is None else old_files
            rows = []
            for dest, (content, mode) in old_files.items():
                path = item_root / dest.lstrip("/")
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_bytes(content)
                path.chmod(mode)
                rows.append({
                    "source": "kit/kit/example",
                    "source_sha256": "a" * 64,
                    "dest": dest,
                    "rendered_sha256": "b" * 64,
                    "mode": "0644",
                })
            item_map.write_text(json.dumps(rows) + "\n", encoding="ascii")
            launcher = item_root / "opt/bb/bin/babojubus"
            launcher.parent.mkdir(parents=True)
            launcher.write_bytes(b"original\n")
            launcher.chmod(0o750)
            item_state = item / "state"
            (item_state / "active").mkdir(parents=True)
            (item_state / "enabled").mkdir(parents=True)
            (item_state / "jobs").mkdir()
            for unit, (active, enabled) in unit_states.items():
                (item_state / "active" / unit).write_text(active + "\n", encoding="ascii")
                (item_state / "enabled" / unit).write_text(enabled + "\n", encoding="ascii")
            for unit in jobs:
                (item_state / "jobs" / unit).write_text("start\n", encoding="ascii")
            item_calls = item / "calls.log"
            item_calls.write_text("", encoding="ascii")
            item_save = item / "save"
            item_env = {
                **env,
                "CALLS_LOG": str(item_calls),
                "SYSTEMCTL_STATE": str(item_state),
                "sysroot": str(item_root),
                "phase1_save": str(item_save),
                "render_map": str(item_map),
                "commissioned_units": " ".join(unit_states),
            }
            saved_item = subprocess.run(
                ["bash", "-c", save_block], env=item_env,
                capture_output=True, text=True,
            )
            self.assertEqual(saved_item.returncode, 0, saved_item.stderr)
            return item, item_root, item_state, item_calls, item_save, item_env, launcher

        with self.subTest(case="step 3 stops inactive unit with pending job"):
            job_case, _, job_state, job_calls, _, job_env, _ = make_saved_case(
                "first-install-job-", {"bb-hub.service": ("inactive", "disabled")},
                jobs=("bb-hub.service",),
            )
            job_stop = job_case / "first-stop.sh"
            job_stop.write_text(step3_block + "\n", encoding="utf-8")
            stopped_job = subprocess.run(
                ["bash", str(job_stop)], env=job_env, capture_output=True, text=True,
            )
            self.assertEqual(stopped_job.returncode, 0, stopped_job.stderr)
            self.assertEqual(
                (job_state / "active" / "bb-hub.service").read_text(
                    encoding="ascii",
                ).strip(),
                "inactive",
            )
            self.assertFalse((job_state / "jobs" / "bb-hub.service").exists())
            self.assertIn(
                "systemctl stop bb-hub.service",
                job_calls.read_text(encoding="ascii").splitlines(),
            )

        with self.subTest(case="step 3 refuses a pending job after stop"):
            keep_case, _, keep_state, keep_calls, _, keep_env, _ = make_saved_case(
                "first-install-keep-job-", {"bb-hub.service": ("inactive", "disabled")},
                jobs=("bb-hub.service",),
            )
            keep_env.update(SYSTEMCTL_KEEP_JOB_UNIT="bb-hub.service")
            keep_stop = keep_case / "first-stop.sh"
            keep_stop.write_text(step3_block + "\n", encoding="utf-8")
            kept_job = subprocess.run(
                ["bash", str(keep_stop)], env=keep_env, capture_output=True, text=True,
            )
            self.assertNotEqual(kept_job.returncode, 0)
            self.assertIn("pending job", kept_job.stderr)
            self.assertTrue((keep_state / "jobs" / "bb-hub.service").exists())
            self.assertIn(
                "systemctl stop bb-hub.service",
                keep_calls.read_text(encoding="ascii").splitlines(),
            )

        with self.subTest(case="closed marker refuses step 3 and return"):
            closed_case, closed_root, closed_state, closed_calls, closed_save, closed_env, closed_launcher = (
                make_saved_case(
                    "first-install-closed-",
                    {"bb-hub.service": ("inactive", "disabled")},
                )
            )
            (closed_save / "closed").write_text("", encoding="ascii")
            closed_calls.write_text("", encoding="ascii")
            before_files = {
                path.relative_to(closed_root): (path.read_bytes(), stat.S_IMODE(path.stat().st_mode))
                for path in closed_root.rglob("*") if path.is_file()
            }
            closed_stop = closed_case / "first-stop.sh"
            closed_stop.write_text(step3_block + "\n", encoding="utf-8")
            refused_stop = subprocess.run(
                ["bash", str(closed_stop)], env=closed_env, capture_output=True, text=True,
            )
            self.assertNotEqual(refused_stop.returncode, 0)
            closed_return = subprocess.run(
                ["bash", "-c", return_block], env=closed_env,
                capture_output=True, text=True,
            )
            self.assertNotEqual(closed_return.returncode, 0)
            self.assertEqual(closed_calls.read_text(encoding="ascii"), "")
            after_files = {
                path.relative_to(closed_root): (path.read_bytes(), stat.S_IMODE(path.stat().st_mode))
                for path in closed_root.rglob("*") if path.is_file()
            }
            self.assertEqual(after_files, before_files)
            self.assertEqual(closed_launcher.read_bytes(), b"original\n")
            self.assertEqual(
                (closed_state / "enabled" / "bb-hub.service").read_text(
                    encoding="ascii",
                ).strip(),
                "disabled",
            )

        with self.subTest(case="step 8 Hub block records closed before enabling"):
            self.assertIn("bb-tunnel.service", step8_dispatcher_block)
            self.assertIn("exec 9>&-", step8_dispatcher_block)
            s8_case = Path(tempfile.mkdtemp(dir=self.root, prefix="first-install-step8-"))
            s8_state = s8_case / "state"
            (s8_state / "active").mkdir(parents=True)
            (s8_state / "enabled").mkdir(parents=True)
            (s8_state / "jobs").mkdir()
            for unit in (
                "bb-hub.service", "bb-hub-window.timer", "bb-expiry@hub.timer",
            ):
                (s8_state / "active" / unit).write_text("inactive\n", encoding="ascii")
                (s8_state / "enabled" / unit).write_text("disabled\n", encoding="ascii")
            s8_save = s8_case / "save"
            s8_save.mkdir(mode=0o700)
            s8_calls = s8_case / "calls.log"
            s8_calls.write_text("", encoding="ascii")
            s8_lock = s8_case / "lock"
            s8_lock.write_text("", encoding="ascii")
            s8_file = s8_case / "step8.sh"
            s8_file.write_text(step8_hub_block + "\n", encoding="utf-8")
            s8_wrapper = s8_case / "run-step8.sh"
            s8_wrapper.write_text(
                "set -euo pipefail\n"
                f"exec 9<>{shlex.quote(str(s8_lock))}\n"
                f"bash {shlex.quote(str(s8_file))}\n",
                encoding="utf-8",
            )
            s8_env = {
                **env,
                "CALLS_LOG": str(s8_calls),
                "SYSTEMCTL_STATE": str(s8_state),
                "phase1_save": str(s8_save),
                "SYSTEMCTL_CLOSED_PATH": str(s8_save / "closed"),
            }
            step8_result = subprocess.run(
                ["bash", str(s8_wrapper)], env=s8_env, capture_output=True, text=True,
            )
            self.assertEqual(step8_result.returncode, 0, step8_result.stderr)
            self.assertTrue((s8_save / "closed").exists())
            s8_recorded = s8_calls.read_text(encoding="ascii").splitlines()
            self.assertIn("closed-before-enable", s8_recorded)
            self.assertNotIn("closed-missing-before-enable", s8_recorded)

        with self.subTest(case="step 8 Hub block skips enable when closed cannot be written"):
            s8_fail_case = Path(tempfile.mkdtemp(dir=self.root, prefix="first-install-step8-fail-"))
            s8_state = s8_fail_case / "state"
            (s8_state / "active").mkdir(parents=True)
            (s8_state / "enabled").mkdir(parents=True)
            (s8_state / "jobs").mkdir()
            for unit in (
                "bb-hub.service", "bb-hub-window.timer", "bb-expiry@hub.timer",
            ):
                (s8_state / "active" / unit).write_text("inactive\n", encoding="ascii")
                (s8_state / "enabled" / unit).write_text("disabled\n", encoding="ascii")
            blocked_save = s8_fail_case / "save-is-file"
            blocked_save.write_text("not a directory\n", encoding="ascii")
            s8_calls = s8_fail_case / "calls.log"
            s8_calls.write_text("", encoding="ascii")
            s8_lock = s8_fail_case / "lock"
            s8_lock.write_text("", encoding="ascii")
            s8_file = s8_fail_case / "step8.sh"
            s8_file.write_text(step8_hub_block + "\n", encoding="utf-8")
            s8_wrapper = s8_fail_case / "run-step8.sh"
            s8_wrapper.write_text(
                "set -euo pipefail\n"
                f"exec 9<>{shlex.quote(str(s8_lock))}\n"
                f"bash {shlex.quote(str(s8_file))}\n",
                encoding="utf-8",
            )
            s8_env = {
                **env,
                "CALLS_LOG": str(s8_calls),
                "SYSTEMCTL_STATE": str(s8_state),
                "phase1_save": str(blocked_save),
                "SYSTEMCTL_CLOSED_PATH": str(blocked_save / "closed"),
            }
            blocked_result = subprocess.run(
                ["bash", str(s8_wrapper)], env=s8_env, capture_output=True, text=True,
            )
            self.assertNotEqual(blocked_result.returncode, 0)
            self.assertEqual(s8_calls.read_text(encoding="ascii"), "")

        with self.subTest(case="step 3 refuses capture with waiting job"):
            con_case, _, con_state, con_calls, _, con_env, _ = make_saved_case(
                "first-install-capture-job-",
                {"bb-capture@hub.service": ("inactive", "disabled")},
                jobs=("bb-capture@hub.service",),
            )
            con_stop = con_case / "first-stop.sh"
            con_stop.write_text(step3_block + "\n", encoding="utf-8")
            con_result = subprocess.run(
                ["bash", str(con_stop)], env=con_env, capture_output=True, text=True,
            )
            self.assertNotEqual(con_result.returncode, 0)
            self.assertIn("is queued or running; wait and run again", con_result.stderr)
            self.assertEqual(
                (con_state / "active" / "bb-capture@hub.service").read_text(
                    encoding="ascii",
                ).strip(),
                "inactive",
            )
            self.assertTrue((con_state / "jobs" / "bb-capture@hub.service").exists())
            self.assertFalse(
                [
                    line for line in con_calls.read_text(encoding="ascii").splitlines()
                    if line == "systemctl stop bb-capture@hub.service"
                ],
            )

        with self.subTest(case="step 3 catches capture activating on second query"):
            flip_case, _, flip_state, flip_calls, _, flip_env, _ = make_saved_case(
                "first-install-capture-flip-",
                {"bb-capture@hub.service": ("inactive", "disabled")},
            )
            flip_env.update(SYSTEMCTL_FLIP_ACTIVE_UNIT="bb-capture@hub.service")
            flip_stop = flip_case / "first-stop.sh"
            flip_stop.write_text(step3_block + "\n", encoding="utf-8")
            flip_result = subprocess.run(
                ["bash", str(flip_stop)], env=flip_env, capture_output=True, text=True,
            )
            self.assertNotEqual(flip_result.returncode, 0)
            self.assertIn("activating", flip_result.stderr)
            self.assertTrue((flip_state / "flipped-bb-capture@hub.service").exists())
            self.assertFalse(
                [
                    line for line in flip_calls.read_text(encoding="ascii").splitlines()
                    if line == "systemctl stop bb-capture@hub.service"
                ],
            )

        for label, unit, active, enabled, waiting_job in (
            ("enabled timer", "bb-hub-window.timer", "inactive", "enabled", False),
            ("waiting expiry job", "bb-expiry@hub.service", "inactive", "disabled", True),
            ("running capture", "bb-capture@hub.service", "active", "disabled", False),
        ):
            with self.subTest(case=f"return refuses {label}"):
                ref_case, ref_root, ref_state, ref_calls, ref_save, ref_env, ref_launcher = (
                    make_saved_case(
                        "first-install-return-refuse-",
                        {unit: ("inactive", "disabled")},
                    )
                )
                (ref_state / "active" / unit).write_text(active + "\n", encoding="ascii")
                (ref_state / "enabled" / unit).write_text(enabled + "\n", encoding="ascii")
                if waiting_job:
                    (ref_state / "jobs" / unit).write_text("start\n", encoding="ascii")
                ref_current = ref_root / "opt/bb/current"
                ref_current.symlink_to("releases/" + render_id)
                ref_calls.write_text("", encoding="ascii")
                ref_result = subprocess.run(
                    ["bash", "-c", return_block], env=ref_env,
                    capture_output=True, text=True,
                )
                self.assertNotEqual(ref_result.returncode, 0)
                self.assertTrue(ref_current.is_symlink())
                self.assertEqual(ref_launcher.read_bytes(), b"original\n")
                self.assertFalse(
                    [
                        line for line in ref_calls.read_text(encoding="ascii").splitlines()
                        if line.startswith((
                            "systemctl stop ", "systemctl disable ",
                            "systemctl enable ", "systemctl start ",
                        ))
                    ],
                )

        for prop in ("LoadState", "ActiveState", "UnitFileState", "Job"):
            with self.subTest(case=f"return query failure leaves files ({prop})"):
                prop_case, prop_root, prop_state, prop_calls, prop_save, prop_env, prop_launcher = (
                    make_saved_case(
                        "first-install-return-query-",
                        {"bb-hub.service": ("inactive", "disabled")},
                    )
                )
                prop_current = prop_root / "opt/bb/current"
                prop_current.symlink_to("releases/" + render_id)
                prop_env.update(
                    SYSTEMCTL_FAIL_UNIT="bb-hub.service",
                    SYSTEMCTL_FAIL_PROPERTY=prop,
                )
                prop_calls.write_text("", encoding="ascii")
                prop_result = subprocess.run(
                    ["bash", "-c", return_block], env=prop_env,
                    capture_output=True, text=True,
                )
                self.assertNotEqual(prop_result.returncode, 0)
                self.assertTrue(prop_current.is_symlink())
                self.assertEqual(prop_launcher.read_bytes(), b"original\n")
                self.assertFalse(
                    [
                        line for line in prop_calls.read_text(encoding="ascii").splitlines()
                        if line.startswith((
                            "systemctl stop ", "systemctl disable ",
                            "systemctl enable ", "systemctl start ",
                        ))
                    ],
                )

        with self.subTest(case="interrupted return repeats step 3 and return"):
            old_units = {
                "/etc/systemd/system/bb-hub.service": (b"old hub unit\n", 0o640),
                "/etc/systemd/system/bb-other.service": (b"old other unit\n", 0o600),
            }
            int_case, int_root, int_state, int_calls, int_save, int_env, int_launcher = (
                make_saved_case(
                    "first-install-interrupted-",
                    {
                        "bb-hub.service": ("active", "enabled"),
                        "bb-other.service": ("active", "enabled"),
                    },
                    old_files=old_units,
                )
            )
            int_env["SYSTEMCTL_UNIT_ROOT"] = str(int_root)
            int_stop = int_case / "first-stop.sh"
            int_stop.write_text(step3_block + "\n", encoding="utf-8")
            int_return = int_case / "first-return.sh"
            int_return.write_text(return_block + "\n", encoding="utf-8")
            first_stop = subprocess.run(
                ["bash", str(int_stop)], env=int_env, capture_output=True, text=True,
            )
            self.assertEqual(first_stop.returncode, 0, first_stop.stderr)
            for dest, (content, _mode) in old_units.items():
                path = int_root / dest.lstrip("/")
                path.write_bytes(b"baseline " + content)
                path.chmod(0o644)
            int_launcher.write_bytes(b"baseline launcher\n")
            int_launcher.chmod(0o755)
            for unit in ("bb-hub.service", "bb-other.service"):
                (int_state / "active" / unit).write_text("active\n", encoding="ascii")
                (int_state / "enabled" / unit).write_text("enabled\n", encoding="ascii")
            baseline_stop = subprocess.run(
                ["bash", str(int_stop)], env=int_env, capture_output=True, text=True,
            )
            self.assertEqual(baseline_stop.returncode, 0, baseline_stop.stderr)
            restored_hub = int_root / "etc/systemd/system/bb-hub.service"
            restored_hub.write_bytes(b"old hub unit\n")
            restored_hub.chmod(0o640)
            (int_root / "etc/systemd/system/bb-other.service").unlink()
            (int_state / "active/bb-other.service").write_text("active\n", encoding="ascii")
            unsafe_return = subprocess.run(
                ["bash", str(int_return)], env=int_env, capture_output=True, text=True,
            )
            self.assertNotEqual(unsafe_return.returncode, 0)
            self.assertFalse((int_root / "etc/systemd/system/bb-other.service").exists())
            repeat_stop = subprocess.run(
                ["bash", str(int_stop)], env=int_env, capture_output=True, text=True,
            )
            self.assertEqual(repeat_stop.returncode, 0, repeat_stop.stderr)
            self.assertEqual(
                (int_state / "active/bb-other.service").read_text(encoding="ascii").strip(),
                "inactive",
            )
            (int_state / "active/bb-other.service").write_text("failed\n", encoding="ascii")
            failed_stop = subprocess.run(
                ["bash", str(int_stop)], env=int_env, capture_output=True, text=True,
            )
            self.assertEqual(failed_stop.returncode, 0, failed_stop.stderr)
            repeat_return = subprocess.run(
                ["bash", str(int_return)], env=int_env, capture_output=True, text=True,
            )
            self.assertEqual(repeat_return.returncode, 0, repeat_return.stderr)
            for dest, (content, mode) in old_units.items():
                path = int_root / dest.lstrip("/")
                self.assertEqual(path.read_bytes(), content, dest)
                self.assertEqual(stat.S_IMODE(path.stat().st_mode), mode, dest)
            self.assertEqual(int_launcher.read_bytes(), b"original\n")
            self.assertEqual(stat.S_IMODE(int_launcher.stat().st_mode), 0o750)
            for unit in ("bb-hub.service", "bb-other.service"):
                self.assertEqual(
                    (int_state / "active" / unit).read_text(encoding="ascii").strip(),
                    "active",
                )
                self.assertEqual(
                    (int_state / "enabled" / unit).read_text(encoding="ascii").strip(),
                    "enabled",
                )

        for label, first_exists, current_exists in (
            ("existing .current-first", True, False),
            ("existing current", False, True),
            ("both existing", True, True),
        ):
            with self.subTest(case=f"step 4 replaces {label}"):
                s4_case = Path(tempfile.mkdtemp(dir=self.root, prefix="first-install-step4-"))
                s4_opt = s4_case / "opt/bb"
                s4_opt.mkdir(parents=True)
                if first_exists:
                    (s4_opt / ".current-first").symlink_to("releases/elsewhere")
                if current_exists:
                    (s4_opt / "current").symlink_to("releases/old-current")
                s4_block = (
                    step4_block
                    .replace("/opt/bb", str(s4_opt))
                    .replace("<baseline-id>", render_id)
                )
                s4_result = subprocess.run(
                    ["bash", "-c", s4_block], capture_output=True, text=True,
                )
                self.assertEqual(s4_result.returncode, 0, s4_result.stderr)
                self.assertEqual(
                    os.readlink(s4_opt / "current"), "releases/" + render_id,
                )
                self.assertFalse((s4_opt / ".current-first").exists() or (s4_opt / ".current-first").is_symlink())

    def test_kit_paths_required_by_verifier_exist_in_repository(self):
        for role, paths in VERIFY.KIT.items():
            for rel in paths:
                with self.subTest(role=role, path=rel):
                    path = REPO_ROOT / rel.removeprefix("kit/")
                    self.assertTrue(path.is_file(), f"Verifier kit path is missing: {rel}")

    def test_krl_update_with_dash_u_keeps_two_revoked_keys_refused(self):
        first_key = self.root / "first_key"
        second_key = self.root / "second_key"
        for key in (first_key, second_key):
            subprocess.run(
                ["/usr/bin/ssh-keygen", "-q", "-t", "ed25519", "-N", "", "-f", str(key)],
                check=True, capture_output=True,
            )
        allowed = self.root / "allowed"
        lines = []
        for key in (first_key, second_key):
            public = Path(str(key) + ".pub").read_text(encoding="ascii").split()
            lines.append(
                f'babojubus-release namespaces="babojubus-release-v1" {public[0]} {public[1]}\n'
            )
        allowed.write_text("".join(lines), encoding="ascii")
        signatures = []
        for key in (first_key, second_key):
            directory = Path(tempfile.mkdtemp(dir=self.root, prefix="manifest-"))
            (directory / "SHA256SUMS").write_bytes(b"data\n")
            sign_manifest(directory, key)
            signatures.append(directory)
        krl = self.root / "revoked.krl"
        subprocess.run(
            ["/usr/bin/ssh-keygen", "-k", "-f", str(krl), str(first_key) + ".pub"],
            check=True, capture_output=True,
        )
        subprocess.run(
            ["/usr/bin/ssh-keygen", "-k", "-u", "-f", str(krl), str(second_key) + ".pub"],
            check=True, capture_output=True,
        )
        for directory in signatures:
            result = subprocess.run(
                ["/usr/bin/ssh-keygen", "-Y", "verify", "-f", str(allowed),
                 "-I", "babojubus-release", "-n", "babojubus-release-v1", "-r", str(krl),
                 "-s", str(directory / "SHA256SUMS.sig")],
                input=(directory / "SHA256SUMS").read_bytes(), capture_output=True,
            )
            self.assertNotEqual(result.returncode, 0)

    def test_offline_install_at_final_path_using_trusted_pip(self):
        if importlib.util.find_spec("pip") is None or importlib.util.find_spec("ensurepip") is None:
            self.skipTest("SKIP — unverified: interpreter lacks pip and ensurepip for offline venv")
        fixture = self.make_release(name="input-install")
        final = (self.root / "opt" / "bb" / "releases"
                 / f"{fixture['sequence']}-{fixture['manifest_digest']}")
        final.mkdir(parents=True, mode=0o700)
        stage = final / "bundle"
        self.assert_verified(fixture, stage=stage)
        home = self.root / "empty-home"
        home.mkdir()
        env = {"PATH": "/usr/bin:/bin", "HOME": str(home), "LC_ALL": "C",
               "PIP_CONFIG_FILE": "/dev/null"}
        kit_script = stage / H / "assets/phase1/archive.py"
        kit = subprocess.run([sys.executable, "-I", str(kit_script)], env=env,
                             capture_output=True, text=True, check=True)
        self.assertEqual(kit.stdout, "kit-marker-ok\n")
        venv_dir = final / "venv"
        subprocess.run([sys.executable, "-I", "-m", "venv", str(venv_dir)], env=env,
                       capture_output=True, check=True)
        python = venv_dir / "bin" / "python"
        subprocess.run(
            [str(python), "-I", "-m", "pip", "--isolated", "install",
             "--disable-pip-version-check", "--no-input", "--no-cache-dir", "--no-index",
             "--find-links", str(stage / "wheels"), "--only-binary=:all:", "--require-hashes",
             "--no-deps", "-r", str(stage / "requirements.txt")],
            env=env, capture_output=True, check=True,
        )
        subprocess.run([str(python), "-I", "-m", "pip", "--isolated", "check"],
                       env=env, capture_output=True, check=True)
        closure = subprocess.run(
            [str(python), "-I", "-c",
             "import importlib.metadata as m, json; "
             "print(json.dumps(sorted((d.metadata['Name'], d.version) for d in m.distributions())))"],
            env=env, capture_output=True, text=True, check=True,
        )
        installed = {name for name, _version in json.loads(closure.stdout)}
        self.assertEqual(installed - {"pip", "setuptools", "wheel"}, {"babojubus", "tiny-dep"})
        marker = subprocess.run([str(venv_dir / "bin" / "bb-release-marker")], env=env,
                                capture_output=True, text=True, check=True)
        self.assertEqual(marker.stdout, "bb-release-marker-ok\n")
        self.assertTrue((stage / "kit/skills/setup-babojubus-hub/references/releases.md").is_file())



def unit_file_name(unit):
    if "@" not in unit:
        return unit
    prefix, rest = unit.split("@", 1)
    return f"{prefix}@.{rest.rsplit('.', 1)[-1]}"


def load_switch():
    loader = SourceFileLoader(
        "release_switch_under_test",
        str(SWITCH_PATH),
    )
    module = importlib.util.module_from_spec(importlib.util.spec_from_loader(loader.name, loader))
    loader.exec_module(module)
    return module


SWITCH = load_switch()


def reference_tree_digest(release_dir):
    entries = []

    def walk(directory, prefix):
        for name in sorted(os.listdir(directory)):
            path = directory / name
            rel = f"{prefix}/{name}"
            info = os.lstat(path)
            if stat.S_ISLNK(info.st_mode):
                entries.append((rel, f"link  {rel} -> {os.readlink(path)}\n"))
            elif stat.S_ISDIR(info.st_mode):
                walk(path, rel)
            else:
                entries.append((rel, f"{sha256_file(path)}  {rel}\n"))

    for root_name in ("bundle", "venv"):
        walk(release_dir / root_name, root_name)
    entries.sort(key=lambda item: item[0].encode("utf-8", "surrogateescape"))
    return sha256_bytes("".join(line for _, line in entries).encode("utf-8", "surrogateescape"))


SYSTEMCTL_STANDIN = """#!/bin/sh
dir=${0%/*}
root="$dir/standin"
printf 'systemctl %s\\n' "$*" >> "$root/calls"
cmd=$1
shift
case "$cmd" in
  is-active)
    unit=$1
    if [ -r "$root/active/$unit" ]; then read state < "$root/active/$unit"; else state=inactive; fi
    printf '%s\\n' "$state"
    if [ "$state" = active ]; then exit 0; else exit 3; fi
    ;;
  is-enabled)
    unit=$1
    if [ -r "$root/enabled/$unit" ]; then read state < "$root/enabled/$unit"; else state=disabled; fi
    printf '%s\\n' "$state"
    if [ "$state" = enabled ]; then exit 0; else exit 1; fi
    ;;
  start)
    unit=$1
    printf 'active\\n' > "$root/active/$unit"
    printf '1234\\n' > "$root/pid/$unit"
    if [ -e "$root/trigger-oneshot" ]; then
      case "$unit" in
        *.timer)
          svc="${unit%.timer}.service"
          printf 'active\\n' > "$root/active/$svc"
          printf '4321\\n' > "$root/pid/$svc"
          ;;
      esac
    fi
    exit 0
    ;;
  stop)
    unit=$1
    printf 'inactive\\n' > "$root/active/$unit"
    : > "$root/pid/$unit"
    exit 0
    ;;
  show)
    prop=""
    unit=""
    while [ "$#" -gt 0 ]; do
      case "$1" in
        -p)
          prop=$2
          shift 2
          ;;
        --value)
          shift
          ;;
        *)
          unit=$1
          shift
          ;;
      esac
    done
    case "$prop" in
      ControlGroup)
        printf '\\n'
        exit 0
        ;;
      MainPID)
        if [ -r "$root/pid/$unit" ]; then read pid < "$root/pid/$unit"; else pid=""; fi
        printf '%s\\n' "$pid"
        exit 0
        ;;
      FragmentPath)
        if [ -r "$root/missing-unit/$unit" ]; then
          exit 0
        fi
        case "$unit" in
          *@*)
            prefix=${unit%%@*}
            rest=${unit#*@}
            suffix=${rest##*.}
            fragment="$prefix@.$suffix"
            ;;
          *)
            fragment=$unit
            ;;
        esac
        if [ -f "$dir/etc/systemd/system/$fragment" ]; then
          printf '%s\\n' "$dir/etc/systemd/system/$fragment"
        fi
        exit 0
        ;;
      DropInPaths)
        directory="$dir/etc/systemd/system/$unit.d"
        separator=""
        for dropin in "$directory"/*.conf; do
          if [ -f "$dropin" ]; then
            printf '%s%s' "$separator" "$dropin"
            separator=" "
          fi
        done
        printf '\\n'
        exit 0
        ;;
      NeedDaemonReload)
        if [ -r "$root/need-reload/$unit" ]; then
          read value < "$root/need-reload/$unit"
          printf '%s\\n' "$value"
        else
          printf 'no\\n'
        fi
        exit 0
        ;;
    esac
    exit 0
    ;;
  daemon-reload)
    exit 0
    ;;
  *)
    exit 99
    ;;
esac
"""

VERIFIER_STANDIN = """#!/bin/sh
dir=${0%/*}
root="$dir/standin"
printf 'verifier %s\\n' "$*" >> "$root/calls"
if [ -r "$root/verifier-exit" ]; then
  read code < "$root/verifier-exit"
  printf 'verifier tool output\\n'
  printf 'verifier tool error\\n' >&2
  exit "${code:-3}"
fi
printf 'VERIFIED standin\\n'
exit 0
"""

LAUNCHER_STANDIN = """#!/bin/sh
dir=${0%/*}
root="$dir/standin"
printf 'launcher %s\\n' "$*" >> "$root/calls"
if [ -r "$root/fail-probes" ]; then
  read count < "$root/fail-probes"
  if [ "${count:-0}" -gt 0 ] 2>/dev/null; then
    count=$((count - 1))
    printf '%s\\n' "$count" > "$root/fail-probes"
    exit 1
  fi
fi
if [ -e "$root/fail-probe" ]; then exit 1; fi
case "$*" in
  *" hub status")
    printf '{"ready":true,"origin":"https://hub.example.invalid","hub_id":"hub-1"}\\n'
    ;;
  *" remote status")
    printf '{"server_confirmed":true,"origin":"https://hub.example.invalid","hub_id":"hub-1","node_id":"node-1"}\\n'
    ;;
  *" remote credential-health")
    if [ -r "$root/credential-health" ]; then
      cat "$root/credential-health"
    else
      printf '{"version":1,"role":"dispatcher","outcome":"ok","checks":['
      printf '{"subject":"node","code":"OK","severity":"ok","days_left":60,'
      printf '"node_id":"node-1","generation":3},'
      printf '{"subject":"peer_tls","code":"OK","severity":"ok","days_left":60}]}\\n'
    fi
    if [ -r "$root/credential-health-exit" ]; then
      read status < "$root/credential-health-exit"
      exit "$status"
    fi
    exit 0
    ;;
  *)
    exit 2
    ;;
esac
"""


class SwitchTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)

    def write_pinned(self, path, data):
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(data)
        path.chmod(0o600)

    def write_json(self, path, value):
        self.write_pinned(
            path,
            (json.dumps(value, ensure_ascii=True, separators=(",", ":")) + "\n").encode("ascii"),
        )

    def make_fixture(self, *, role="hub", same_renders=True, active=None, enabled=None,
                     sign_key=None):
        case = Path(tempfile.mkdtemp(dir=self.root, prefix="switch-"))
        state_dir = case / "var/lib/bb-release"
        state_dir.mkdir(parents=True)
        state_dir.chmod(0o700)
        window_dir = case / "run/bb-window"
        window_dir.mkdir(parents=True)
        window_dir.chmod(0o700)
        probe_dir = case / "run/bb-release"
        probe_dir.mkdir(parents=True)
        probe_dir.chmod(0o700)
        lock = case / "run/lock/bb-ops.lock"
        lock.parent.mkdir(parents=True)
        lock.write_bytes(b"")
        lock.chmod(0o600)
        etc_release = case / "etc/bb/release"
        renders_dir = etc_release / "renders"
        renders_dir.mkdir(parents=True)
        host_profile = etc_release / "host.json"
        approval = etc_release / "approval.json"
        hub_config = case / "etc/bb/hub/config.json"
        hub_config.parent.mkdir(parents=True)
        hub_config.write_text("{}\n", encoding="ascii")
        systemd_dir = case / "etc/systemd/system"
        systemd_dir.mkdir(parents=True)
        releases_dir = case / "opt/bb/releases"
        releases_dir.mkdir(parents=True)
        current_link = case / "opt/bb/current"
        standin = case / "standin"
        for name in ("active", "enabled", "pid"):
            (standin / name).mkdir(parents=True)
        systemctl = case / "systemctl"
        systemctl.write_text(SYSTEMCTL_STANDIN, encoding="ascii")
        systemctl.chmod(0o755)
        launcher = case / "babojubus"
        launcher.write_text(LAUNCHER_STANDIN, encoding="ascii")
        launcher.chmod(0o755)
        verifier = case / "verifier"
        verifier.write_text(VERIFIER_STANDIN, encoding="ascii")
        verifier.chmod(0o755)
        if role == "hub":
            units = list(SWITCH.HUB_UNITS)
            target = "hub-linux-x86_64-glibc2.39-cp312-cpython-312-x86_64-linux-gnu"
            user = "bb-hub"
            node_id = None
            serving = "bb-hub.service"
        else:
            units = sorted(set(SWITCH.REQUIRED_DISPATCHER) | {"bb-tunnel.service"})
            target = "dispatcher-linux-x86_64-glibc2.39-cp311-cpython-311-x86_64-linux-gnu"
            user = "bb-dispatcher"
            node_id = "node-1"
            serving = "bb-tunnel.service"
        if active is None:
            timer = next(unit for unit in units if unit.endswith(".timer"))
            active = {serving, timer}
        active = set(active)
        if enabled is None:
            disabled = next(
                (unit for unit in units if unit.endswith(".service") and unit not in active), None,
            )
            enabled = set(units) - ({disabled} if disabled else set())
        enabled = set(enabled)
        for unit in units:
            directory = systemd_dir / f"{unit}.d"
            directory.mkdir()
            directory.chmod(0o755)
            dropin = directory / "10-bb-release-hold.conf"
            bytes_value = SWITCH.SERVING_DROPIN if unit == serving else SWITCH.HOLD_DROPIN
            dropin.write_bytes(bytes_value)
            dropin.chmod(0o644)
            (standin / "active" / unit).write_text(
                "active\n" if unit in active else "inactive\n", encoding="ascii",
            )
            (standin / "enabled" / unit).write_text(
                "enabled\n" if unit in enabled else "disabled\n", encoding="ascii",
            )
            if unit in active:
                (standin / "pid" / unit).write_text("1234\n", encoding="ascii")
        fixture = {
            "case": case,
            "role": role,
            "target": target,
            "units": units,
            "serving": serving,
            "active": active,
            "enabled": enabled,
            "state_dir": state_dir,
            "window_dir": window_dir,
            "probe_path": probe_dir / "probe",
            "lock": lock,
            "renders_dir": renders_dir,
            "host_profile": host_profile,
            "approval": approval,
            "releases_dir": releases_dir,
            "current_link": current_link,
            "systemd_dir": systemd_dir,
            "cgroup_root": case / "sys/fs/cgroup",
            "systemctl": systemctl,
            "launcher": launcher,
            "verifier": verifier,
            "standin": standin,
            "hub_config": hub_config,
            "same_renders": same_renders,
            "releases": {},
            "paths": {
                "state_dir": state_dir,
                "ops_lock": lock,
                "window_dir": window_dir,
                "probe_path": probe_dir / "probe",
                "host_profile": host_profile,
                "approval": approval,
                "renders_dir": renders_dir,
                "releases_dir": releases_dir,
                "current_link": current_link,
                "systemd_dir": systemd_dir,
                "cgroup_root": case / "sys/fs/cgroup",
                "systemctl": str(systemctl),
                "launcher": str(launcher),
                "verifier": str(verifier),
                "hub_config": str(hub_config),
            },
        }
        profile = {
            "v": 1,
            "role": role,
            "target": target,
            "units": units,
            "user": user,
            "config": str(hub_config),
            "expect": {
                "origin": "https://hub.example.invalid",
                "hub_id": "hub-1",
                "node_id": node_id,
            },
        }
        self.write_json(host_profile, profile)
        fixture["profile"] = profile
        if sign_key is None:
            self.add_switch_release(fixture, f"41-{'a' * 64}")
            self.add_switch_release(fixture, f"42-{'b' * 64}")
            fixture["from_id"] = f"41-{'a' * 64}"
            fixture["to_id"] = f"42-{'b' * 64}"
        else:
            fixture["from_id"] = self.add_signed_switch_release(fixture, 41, sign_key)["id"]
            fixture["to_id"] = self.add_signed_switch_release(fixture, 42, sign_key)["id"]
        from_info = fixture["releases"][fixture["from_id"]]
        for row in from_info["rows"]:
            dest = Path(row["dest"])
            dest.write_bytes(from_info["rendered"][row["dest"]])
            dest.chmod(0o644)
        current_link.symlink_to("releases/" + fixture["from_id"])
        self.write_json(
            state_dir / "high-water",
            {"v": 1, "role": role, "max": fixture["from_id"]},
        )
        self.write_approval(fixture, "forward", fixture["from_id"], fixture["to_id"])
        return fixture

    def add_switch_release(self, fixture, release_id, *, same_renders=None):
        if same_renders is None:
            same_renders = fixture["same_renders"]
        release_dir = fixture["releases_dir"] / release_id
        release_dir.mkdir()
        source_rel = "skills/setup-babojubus-hub/assets/phase1/archive.py"
        source_bytes = f"source {release_id}\n".encode("ascii")
        source = release_dir / "bundle/kit" / source_rel
        source.parent.mkdir(parents=True)
        source.write_bytes(source_bytes)
        (release_dir / "bundle/RELEASE.txt").write_bytes(f"release {release_id}\n".encode("ascii"))
        venv_bin = release_dir / "venv/bin"
        venv_bin.mkdir(parents=True)
        (venv_bin / "marker").write_bytes(f"marker {release_id}\n".encode("ascii"))
        (venv_bin / "python").symlink_to("/usr/bin/python3")
        rows = []
        rendered = {}
        for unit in sorted({unit_file_name(unit) for unit in fixture["units"]}):
            dest = str(fixture["systemd_dir"] / unit)
            if same_renders:
                content = f"unit {unit}\n".encode("ascii")
            else:
                content = f"unit {unit} {release_id}\n".encode("ascii")
            rendered[dest] = content
            rows.append({
                "source": source_rel,
                "source_sha256": sha256_bytes(source_bytes),
                "dest": dest,
                "rendered_sha256": sha256_bytes(content),
                "mode": "0644",
            })
        render_file = fixture["renders_dir"] / f"{release_id}.json"
        render_bytes = (
            json.dumps(rows, ensure_ascii=True, separators=(",", ":")) + "\n"
        ).encode("ascii")
        self.write_pinned(render_file, render_bytes)
        receipt = {
            "v": 1,
            "id": release_id,
            "role": fixture["role"],
            "target": fixture["target"],
            "epoch": "lease-v1",
            "renders_sha256": sha256_bytes(render_bytes),
            "tree_sha256": reference_tree_digest(release_dir),
        }
        self.write_json(release_dir / "receipt.json", receipt)
        info = {
            "id": release_id,
            "dir": release_dir,
            "rows": rows,
            "rendered": rendered,
            "receipt": receipt,
        }
        fixture["releases"][release_id] = info
        return info

    def add_signed_switch_release(self, fixture, sequence, key_path, *, same_renders=None):
        if same_renders is None:
            same_renders = fixture["same_renders"]
        staging = Path(tempfile.mkdtemp(dir=fixture["case"], prefix="signed-release-"))
        bundle = staging / "bundle"
        bundle.mkdir()
        source_rel = "skills/setup-babojubus-hub/assets/phase1/archive.py"
        source_bytes = f"source signed {sequence}\n".encode("ascii")
        source = bundle / "kit" / source_rel
        source.parent.mkdir(parents=True)
        source.write_bytes(source_bytes)
        (bundle / "RELEASE.txt").write_bytes(f"release {sequence}\n".encode("ascii"))
        (bundle / "SHA256SUMS").write_bytes(f"manifest {sequence}\n".encode("ascii"))
        digest = sign_manifest(bundle, key_path)
        release_id = f"{sequence}-{digest}"
        release_dir = fixture["releases_dir"] / release_id
        staging.rename(release_dir)
        venv_bin = release_dir / "venv/bin"
        venv_bin.mkdir(parents=True)
        (venv_bin / "marker").write_bytes(f"marker {release_id}\n".encode("ascii"))
        (venv_bin / "python").symlink_to("/usr/bin/python3")
        rows = []
        rendered = {}
        for unit in sorted({unit_file_name(unit) for unit in fixture["units"]}):
            dest = str(fixture["systemd_dir"] / unit)
            if same_renders:
                content = f"unit {unit}\n".encode("ascii")
            else:
                content = f"unit {unit} {release_id}\n".encode("ascii")
            rendered[dest] = content
            rows.append({
                "source": source_rel,
                "source_sha256": sha256_bytes(source_bytes),
                "dest": dest,
                "rendered_sha256": sha256_bytes(content),
                "mode": "0644",
            })
        render_file = fixture["renders_dir"] / f"{release_id}.json"
        render_bytes = (
            json.dumps(rows, ensure_ascii=True, separators=(",", ":")) + "\n"
        ).encode("ascii")
        self.write_pinned(render_file, render_bytes)
        receipt = {
            "v": 1,
            "id": release_id,
            "role": fixture["role"],
            "target": fixture["target"],
            "epoch": "lease-v1",
            "renders_sha256": sha256_bytes(render_bytes),
            "tree_sha256": reference_tree_digest(release_dir),
        }
        self.write_json(release_dir / "receipt.json", receipt)
        info = {
            "id": release_id,
            "dir": release_dir,
            "rows": rows,
            "rendered": rendered,
            "receipt": receipt,
        }
        fixture["releases"][release_id] = info
        return info

    def write_approval(self, fixture, mode, from_id, to_id):
        self.write_json(
            fixture["approval"],
            {
                "v": 1,
                "mode": mode,
                "from": from_id,
                "to": to_id,
                "role": fixture["role"],
                "target": fixture["target"],
                "epoch": "lease-v1",
            },
        )

    def run_switch(self, fixture, *args, **overrides):
        mapping = {
            "state_dir": "STATE_DIR", "ops_lock": "OPS_LOCK", "window_dir": "WINDOW_DIR",
            "probe_path": "PROBE_PATH", "host_profile": "HOST_PROFILE",
            "approval": "APPROVAL", "renders_dir": "RENDERS_DIR",
            "releases_dir": "RELEASES_DIR", "current_link": "CURRENT_LINK",
            "systemd_dir": "SYSTEMD_DIR", "cgroup_root": "CGROUP_ROOT",
            "systemctl": "SYSTEMCTL", "launcher": "LAUNCHER",
            "verifier": "VERIFIER", "hub_config": "HUB_CONFIG",
        }
        patches = {constant: fixture["paths"][key] for key, constant in mapping.items()}
        for key, constant in (("probe_timeout", "PROBE_TIMEOUT"),
                              ("probe_interval", "PROBE_INTERVAL")):
            if key in overrides:
                patches[constant] = overrides.pop(key)
        patches.update(overrides)
        real_replace = SWITCH._replace_current
        def logged_replace(release_id):
            calls = fixture["standin"] / "calls"
            with calls.open("a", encoding="ascii") as handle:
                handle.write(f"pointer {release_id}\n")
            return real_replace(release_id)
        stdout, stderr = io.StringIO(), io.StringIO()
        with mock.patch.multiple(SWITCH, **patches), \
                mock.patch.object(SWITCH, "_replace_current", logged_replace):
            with redirect_stdout(stdout), redirect_stderr(stderr):
                code = SWITCH.main(list(args))
        return code, stdout.getvalue(), stderr.getvalue()

    def calls(self, fixture):
        path = fixture["standin"] / "calls"
        return path.read_text(encoding="ascii").splitlines() if path.exists() else []

    def state_bytes(self, fixture):
        result = {}
        for name in ("high-water", "hold", "transition"):
            path = fixture["state_dir"] / name
            result[name] = path.read_bytes() if path.exists() else None
        link = fixture["current_link"]
        result["current"] = os.readlink(link) if link.is_symlink() else None
        result["probe"] = fixture["probe_path"].exists()
        for name in ("active", "enabled"):
            result[name] = {
                path.name: path.read_text(encoding="ascii")
                for path in sorted((fixture["standin"] / name).iterdir())
            }
        return result

    def assert_unchanged(self, fixture, before, method, *args):
        code, _, _ = self.run_switch(fixture, method, fixture["role"], *args)
        self.assertEqual(code, 3)
        self.assertEqual(self.state_bytes(fixture), before)

    def test_hold_dropins_match_shipped_assets(self):
        assets = REPO_ROOT / "skills/setup-babojubus-hub/assets/release"
        self.assertEqual((assets / "hold.conf").read_bytes(), SWITCH.HOLD_DROPIN)
        self.assertEqual((assets / "hold-serving.conf").read_bytes(), SWITCH.SERVING_DROPIN)

    def test_cli_entrypoint_rejects_bad_arguments(self):
        result = subprocess.run(
            [sys.executable, "-I", str(SWITCH_PATH), "resume", "bogus-role"],
            capture_output=True, text=True,
        )
        self.assertEqual(result.returncode, 2)
        self.assertEqual(result.stdout, "stage=args result=invalid\n")
        self.assertEqual(result.stderr, "")
        for verb in ("begin", "rollback"):
            for release_id in ("missing-digest", "41-" + "A" * 64, "041-" + "a" * 64):
                with self.subTest(verb=verb, release_id=release_id):
                    result = subprocess.run(
                        [
                            sys.executable, "-I", str(SWITCH_PATH), verb, "hub",
                            "41-" + "a" * 64, release_id,
                        ],
                        capture_output=True, text=True,
                    )
                    self.assertEqual(result.returncode, 2)
                    self.assertEqual(result.stdout, "stage=args result=invalid\n")
                    self.assertEqual(result.stderr, "")

    def test_missing_role_account_returns_fixed_probe_failure(self):
        with mock.patch.object(SWITCH.os, "geteuid", return_value=0), \
                mock.patch.object(SWITCH.pwd, "getpwnam", side_effect=KeyError("bb-hub")):
            with self.assertRaises(SWITCH.Failure) as caught:
                SWITCH._run(["cmd"], 5.0, account="bb-hub")
        self.assertEqual(
            (caught.exception.stage, caught.exception.result, caught.exception.code),
            ("probe", "failed", 4),
        )
        self.assertEqual(str(caught.exception), "probe:failed")

    def test_forward_switch_and_commit(self):
        fixture = self.make_fixture()
        code, output, _ = self.run_switch(
            fixture, "begin", "hub", fixture["from_id"], fixture["to_id"],
        )
        self.assertEqual(code, 6, output)
        self.assertEqual(os.readlink(fixture["current_link"]), "releases/" + fixture["to_id"])
        transition = json.loads((fixture["state_dir"] / "transition").read_bytes())
        self.assertEqual((transition["selected"], transition["phase"]), ("to", "testing"))
        self.assertTrue((fixture["state_dir"] / "hold").exists())
        self.assertTrue(fixture["probe_path"].exists())
        self.assertTrue((fixture["standin"] / "active" / fixture["serving"]).read_text().strip() == "active")
        self.assertTrue(
            (fixture["standin"] / "active" / "bb-hub-window.timer").read_text().strip() == "inactive",
        )
        code, output, _ = self.run_switch(fixture, "commit", "hub")
        self.assertEqual(code, 0, output)
        self.assertEqual(os.readlink(fixture["current_link"]), "releases/" + fixture["to_id"])
        self.assertEqual(sorted(p.name for p in fixture["state_dir"].iterdir()), ["high-water"])
        highwater = json.loads((fixture["state_dir"] / "high-water").read_bytes())
        self.assertEqual(highwater["max"], fixture["to_id"])
        self.assertFalse(fixture["probe_path"].exists())
        active_now = {
            p.name for p in (fixture["standin"] / "active").iterdir()
            if p.read_text().strip() == "active"
        }
        self.assertEqual(active_now, fixture["active"])
        enabled_now = {
            p.name for p in (fixture["standin"] / "enabled").iterdir()
            if p.read_text().strip() == "enabled"
        }
        self.assertEqual(enabled_now, fixture["enabled"])
        calls = self.calls(fixture)
        self.assertFalse(any(" enable " in line or " disable " in line for line in calls))
        starts = [line for line in calls if line.startswith("systemctl start ")]
        for unit in fixture["active"]:
            self.assertLessEqual(starts.count(f"systemctl start {unit}"), 1)
        for unit in set(fixture["units"]) - fixture["active"]:
            self.assertNotIn(f"systemctl start {unit}", starts)
        code, output, _ = self.run_switch(
            fixture, "begin", "hub", fixture["from_id"], fixture["to_id"],
        )
        self.assertEqual(code, 0, output)

    def test_reject_returns_to_from_and_failed_from_stays_held(self):
        fixture = self.make_fixture()
        code, output, _ = self.run_switch(
            fixture, "begin", "hub", fixture["from_id"], fixture["to_id"],
        )
        self.assertEqual(code, 6, output)
        code, output, _ = self.run_switch(fixture, "reject", "hub")
        self.assertEqual(code, 6, output)
        self.assertEqual(os.readlink(fixture["current_link"]), "releases/" + fixture["from_id"])
        transition = json.loads((fixture["state_dir"] / "transition").read_bytes())
        self.assertEqual((transition["selected"], transition["phase"]), ("from", "testing"))
        code, output, _ = self.run_switch(fixture, "commit", "hub")
        self.assertEqual(code, 0, output)
        highwater = json.loads((fixture["state_dir"] / "high-water").read_bytes())
        self.assertEqual(highwater["max"], fixture["to_id"])
        self.assertEqual(
            {p.name for p in (fixture["standin"] / "active").iterdir()
             if p.read_text().strip() == "active"},
            fixture["active"],
        )
        failed = self.make_fixture()
        code, output, _ = self.run_switch(
            failed, "begin", "hub", failed["from_id"], failed["to_id"],
        )
        self.assertEqual(code, 6, output)
        (failed["standin"] / "fail-probe").write_text("1\n", encoding="ascii")
        code, output, _ = self.run_switch(
            failed, "reject", "hub", probe_timeout=0.05, probe_interval=0.01,
        )
        self.assertEqual(code, 4, output)
        self.assertEqual(os.readlink(failed["current_link"]), "releases/" + failed["from_id"])
        self.assertTrue((failed["state_dir"] / "hold").exists())
        transition = json.loads((failed["state_dir"] / "transition").read_bytes())
        self.assertEqual((transition["selected"], transition["phase"]), ("from", "testing"))
        self.assertTrue(failed["probe_path"].exists())

    def test_rollback_needs_approval_and_keeps_high_water(self):
        fixture = self.make_fixture()
        code, output, _ = self.run_switch(
            fixture, "begin", "hub", fixture["from_id"], fixture["to_id"],
        )
        self.assertEqual(code, 6, output)
        code, output, _ = self.run_switch(fixture, "commit", "hub")
        self.assertEqual(code, 0, output)
        highwater_before = (fixture["state_dir"] / "high-water").read_bytes()
        before = self.state_bytes(fixture)
        code, _, _ = self.run_switch(
            fixture, "rollback", "hub", fixture["to_id"], fixture["from_id"],
        )
        self.assertEqual(code, 3)
        self.assertEqual(self.state_bytes(fixture), before)
        self.write_approval(fixture, "rollback", fixture["to_id"], fixture["from_id"])
        code, output, _ = self.run_switch(
            fixture, "rollback", "hub", fixture["to_id"], fixture["from_id"],
        )
        self.assertEqual(code, 6, output)
        self.assertEqual(os.readlink(fixture["current_link"]), "releases/" + fixture["from_id"])
        code, output, _ = self.run_switch(fixture, "commit", "hub")
        self.assertEqual(code, 0, output)
        self.assertEqual((fixture["state_dir"] / "high-water").read_bytes(), highwater_before)
        self.assertEqual(os.readlink(fixture["current_link"]), "releases/" + fixture["from_id"])

    def test_refusals_leave_state_unchanged(self):
        fixture = self.make_fixture()
        before = self.state_bytes(fixture)
        with self.subTest(case="changed installed unit"):
            target = Path(fixture["releases"][fixture["from_id"]]["rows"][0]["dest"])
            original = target.read_bytes()
            target.write_bytes(b"changed unit\n")
            self.assert_unchanged(
                fixture, before, "begin", fixture["from_id"], fixture["to_id"],
            )
            target.write_bytes(original)
            target.chmod(0o644)
        with self.subTest(case="missing drop-in"):
            dropin = fixture["systemd_dir"] / "bb-hub.service.d/10-bb-release-hold.conf"
            original = dropin.read_bytes()
            dropin.unlink()
            self.assert_unchanged(
                fixture, before, "begin", fixture["from_id"], fixture["to_id"],
            )
            dropin.write_bytes(original)
            dropin.chmod(0o644)
        with self.subTest(case="malformed approval release ID"):
            self.write_approval(fixture, "forward", "not-a-release", fixture["to_id"])
            self.assert_unchanged(
                fixture, before, "begin", fixture["from_id"], fixture["to_id"],
            )
            self.write_approval(fixture, "forward", fixture["from_id"], fixture["to_id"])
        with self.subTest(case="malformed high-water release ID"):
            self.write_json(
                fixture["state_dir"] / "high-water",
                {"v": 1, "role": "hub", "max": "not-a-release"},
            )
            malformed_before = self.state_bytes(fixture)
            self.assert_unchanged(
                fixture, malformed_before, "begin", fixture["from_id"], fixture["to_id"],
            )
            self.write_json(
                fixture["state_dir"] / "high-water",
                {"v": 1, "role": "hub", "max": fixture["from_id"]},
            )
        with self.subTest(case="same sequence another digest"):
            self.write_approval(fixture, "forward", fixture["from_id"], f"41-{'c' * 64}")
            self.assert_unchanged(
                fixture, before, "begin", fixture["from_id"], f"41-{'c' * 64}",
            )
            self.write_approval(fixture, "forward", fixture["from_id"], fixture["to_id"])
        with self.subTest(case="same sequence high-water digest"):
            self.add_switch_release(fixture, f"43-{'c' * 64}")
            self.write_json(
                fixture["state_dir"] / "high-water",
                {"v": 1, "role": "hub", "max": f"43-{'c' * 64}"},
            )
            before_hw = self.state_bytes(fixture)
            self.add_switch_release(fixture, f"43-{'d' * 64}")
            self.write_approval(fixture, "forward", fixture["from_id"], f"43-{'d' * 64}")
            self.assert_unchanged(
                fixture, before_hw, "begin", fixture["from_id"], f"43-{'d' * 64}",
            )
            self.write_json(
                fixture["state_dir"] / "high-water",
                {"v": 1, "role": "hub", "max": fixture["from_id"]},
            )
            before = self.state_bytes(fixture)
        with self.subTest(case="lower sequence"):
            lower = f"40-{'e' * 64}"
            self.add_switch_release(fixture, lower)
            self.write_approval(fixture, "forward", fixture["from_id"], lower)
            self.assert_unchanged(
                fixture, before, "begin", fixture["from_id"], lower,
            )
            self.write_approval(fixture, "forward", fixture["from_id"], fixture["to_id"])
        with self.subTest(case="below high-water sequence"):
            self.add_switch_release(fixture, f"44-{'c' * 64}")
            self.write_json(
                fixture["state_dir"] / "high-water",
                {"v": 1, "role": "hub", "max": f"44-{'c' * 64}"},
            )
            below = self.state_bytes(fixture)
            code, _, _ = self.run_switch(
                fixture, "begin", "hub", fixture["from_id"], fixture["to_id"],
            )
            self.assertEqual(code, 3)
            self.assertEqual(self.state_bytes(fixture), below)
            self.write_json(
                fixture["state_dir"] / "high-water",
                {"v": 1, "role": "hub", "max": fixture["from_id"]},
            )
            before = self.state_bytes(fixture)
        with self.subTest(case="phase 1 predecessor lacks lease receipt"):
            receipt_path = fixture["releases_dir"] / fixture["to_id"] / "receipt.json"
            original = receipt_path.read_bytes()
            receipt = json.loads(original)
            receipt["epoch"] = "phase1"
            self.write_json(receipt_path, receipt)
            self.assert_unchanged(
                fixture, before, "begin", fixture["from_id"], fixture["to_id"],
            )
            receipt_path.write_bytes(original)
            receipt_path.chmod(0o600)
        with self.subTest(case="busy lock"):
            descriptor = os.open(fixture["lock"], os.O_RDWR)
            try:
                fcntl.flock(descriptor, fcntl.LOCK_EX | fcntl.LOCK_NB)
                code, _, _ = self.run_switch(
                    fixture, "begin", "hub", fixture["from_id"], fixture["to_id"],
                )
                self.assertEqual(code, 5)
                self.assertEqual(self.state_bytes(fixture), before)
            finally:
                os.close(descriptor)
        with self.subTest(case="owned backup window"):
            marker = fixture["window_dir"] / "owned"
            marker.write_bytes(b"active\n")
            code, _, _ = self.run_switch(
                fixture, "begin", "hub", fixture["from_id"], fixture["to_id"],
            )
            self.assertEqual(code, 5)
            self.assertEqual(self.state_bytes(fixture), before)
            marker.unlink()
        with self.subTest(case="changed approval"):
            code, output, _ = self.run_switch(
                fixture, "begin", "hub", fixture["from_id"], fixture["to_id"],
            )
            self.assertEqual(code, 6, output)
            held_before = self.state_bytes(fixture)
            approval = json.loads(fixture["approval"].read_bytes())
            approval["target"] = "hub-linux-aarch64-glibc2.39-cp312-cpython-312-aarch64-linux-gnu"
            self.write_json(fixture["approval"], approval)
            code, _, _ = self.run_switch(fixture, "commit", "hub")
            self.assertEqual(code, 3)
            self.assertEqual(self.state_bytes(fixture), held_before)

    def test_units_inactive_and_enablement_unchanged(self):
        fixture = self.make_fixture()
        inactive_unit = next(
            unit for unit in fixture["units"]
            if unit != fixture["serving"]
            and unit not in fixture["active"]
            and unit in fixture["enabled"]
        )
        disabled_unit = next(
            unit for unit in fixture["units"]
            if unit not in fixture["enabled"]
        )
        for unit in (inactive_unit, disabled_unit):
            (fixture["standin"] / "active" / unit).write_text("inactive\n", encoding="ascii")
        fixture["active"].discard(inactive_unit)
        fixture["active"].discard(disabled_unit)
        code, output, _ = self.run_switch(
            fixture, "begin", "hub", fixture["from_id"], fixture["to_id"],
        )
        self.assertEqual(code, 6, output)
        code, output, _ = self.run_switch(fixture, "commit", "hub")
        self.assertEqual(code, 0, output)
        for unit in fixture["units"]:
            expected = "active" if unit in fixture["active"] else "inactive"
            self.assertEqual(
                (fixture["standin"] / "active" / unit).read_text(encoding="ascii").strip(),
                expected,
            )
            expected_enabled = "enabled" if unit in fixture["enabled"] else "disabled"
            self.assertEqual(
                (fixture["standin"] / "enabled" / unit).read_text(encoding="ascii").strip(),
                expected_enabled,
            )
        self.assertFalse(any(" enable " in line or " disable " in line for line in self.calls(fixture)))
        self.assertNotIn(f"systemctl start {inactive_unit}", self.calls(fixture))
        self.assertNotIn(f"systemctl start {disabled_unit}", self.calls(fixture))

    def test_dispatcher_forward_switch_and_commit(self):
        fixture = self.make_fixture(role="dispatcher")
        code, output, _ = self.run_switch(
            fixture, "begin", "dispatcher", fixture["from_id"], fixture["to_id"],
        )
        self.assertEqual(code, 6, output)
        self.assertEqual(os.readlink(fixture["current_link"]), "releases/" + fixture["to_id"])
        launcher_calls = [
            line for line in self.calls(fixture) if line.startswith("launcher ")
        ]
        self.assertTrue(any(" remote status" in line for line in launcher_calls))
        self.assertTrue(
            any(line.endswith(" remote credential-health") and "--summary" not in line
                for line in launcher_calls),
        )
        code, output, _ = self.run_switch(fixture, "commit", "dispatcher")
        self.assertEqual(code, 0, output)
        self.assertEqual(
            {p.name for p in (fixture["standin"] / "active").iterdir()
             if p.read_text().strip() == "active"},
            fixture["active"],
        )

    def test_leftover_temporary_state_files_do_not_block_resume(self):
        fixture = self.make_fixture()
        for name in (
            ".high-water.abcdef123456.tmp",
            ".hold.abcdef123456.tmp",
            ".transition.abcdef123456.tmp",
        ):
            (fixture["state_dir"] / name).write_bytes(b"leftover\n")
        code, output, _ = self.run_switch(fixture, "resume", "hub")
        self.assertEqual(code, 0, output)
        code, output, _ = self.run_switch(
            fixture, "begin", "hub", fixture["from_id"], fixture["to_id"],
        )
        self.assertEqual(code, 6, output)
        code, output, _ = self.run_switch(fixture, "resume", "hub")
        self.assertEqual(code, 6, output)
        self.assertEqual(os.readlink(fixture["current_link"]), "releases/" + fixture["to_id"])

    def test_probe_retries_until_ready(self):
        fixture = self.make_fixture()
        (fixture["standin"] / "fail-probes").write_text("2\n", encoding="ascii")
        code, output, _ = self.run_switch(
            fixture, "begin", "hub", fixture["from_id"], fixture["to_id"],
            probe_interval=0.01,
        )
        self.assertEqual(code, 6, output)
        probes = [
            line for line in self.calls(fixture)
            if line.startswith("launcher ") and " hub status" in line
        ]
        self.assertGreaterEqual(len(probes), 3)
        self.assertEqual(os.readlink(fixture["current_link"]), "releases/" + fixture["to_id"])

    def test_reentry_clears_permit_stops_and_restarts_serving_after_pointer(self):
        fixture = self.make_fixture()
        code, output, _ = self.run_switch(
            fixture, "begin", "hub", fixture["from_id"], fixture["to_id"],
        )
        self.assertEqual(code, 6, output)
        real_unlink = SWITCH._durable_unlink
        real_write = SWITCH._atomic_write
        def log_unlink(path):
            result = real_unlink(path)
            if Path(path) == fixture["probe_path"]:
                with (fixture["standin"] / "calls").open("a", encoding="ascii") as handle:
                    handle.write("unlink-probe\n")
            return result
        def log_write(path, data):
            result = real_write(path, data)
            if Path(path) == fixture["probe_path"]:
                with (fixture["standin"] / "calls").open("a", encoding="ascii") as handle:
                    handle.write("write-probe\n")
            return result
        with mock.patch.object(SWITCH, "_durable_unlink", log_unlink), \
                mock.patch.object(SWITCH, "_atomic_write", log_write):
            code, output, _ = self.run_switch(fixture, "resume", "hub")
        self.assertEqual(code, 6, output)
        calls = self.calls(fixture)
        unlink_index = max(i for i, line in enumerate(calls) if line == "unlink-probe")
        stop_index = max(
            i for i, line in enumerate(calls)
            if line == f"systemctl stop {fixture['serving']}"
        )
        write_index = max(i for i, line in enumerate(calls) if line == "write-probe")
        start_index = max(
            i for i, line in enumerate(calls)
            if line == f"systemctl start {fixture['serving']}"
        )
        probe_index = max(
            i for i, line in enumerate(calls)
            if line.startswith("launcher ") and " hub status" in line
        )
        self.assertLess(unlink_index, stop_index)
        self.assertLess(stop_index, write_index)
        self.assertLess(write_index, start_index)
        self.assertLess(start_index, probe_index)
        pointer_index = max(
            i for i, line in enumerate(calls)
            if line == f"pointer {fixture['to_id']}"
        )
        self.assertLess(pointer_index, start_index)
        starts = [line for line in calls if line.startswith("systemctl start ")]
        self.assertEqual(set(starts), {f"systemctl start {fixture['serving']}"})
        self.assertTrue(fixture["probe_path"].exists())

    def test_commit_ignores_oneshot_started_by_restored_timer(self):
        fixture = self.make_fixture(active={"bb-hub-window.timer"})
        (fixture["standin"] / "trigger-oneshot").write_text("1\n", encoding="ascii")
        code, output, _ = self.run_switch(
            fixture, "begin", "hub", fixture["from_id"], fixture["to_id"],
        )
        self.assertEqual(code, 6, output)
        code, output, _ = self.run_switch(fixture, "commit", "hub")
        self.assertEqual(code, 0, output)
        self.assertEqual(
            (fixture["standin"] / "active" / "bb-hub-window.timer").read_text().strip(), "active",
        )
        self.assertEqual(
            (fixture["standin"] / "active" / "bb-hub.service").read_text().strip(), "inactive",
        )
        self.assertEqual(
            (fixture["standin"] / "active" / "bb-hub-window.service").read_text().strip(), "active",
        )

    def test_run_sets_account_supplementary_groups(self):
        class Entry:
            pw_uid = 111
            pw_gid = 222
        done = types.SimpleNamespace(returncode=0, stdout=b"ok")
        with mock.patch.object(SWITCH.os, "geteuid", return_value=0), \
                mock.patch.object(SWITCH.pwd, "getpwnam", return_value=Entry()), \
                mock.patch.object(SWITCH.os, "getgrouplist", return_value=[222, 333]) as groups, \
                mock.patch.object(SWITCH.subprocess, "run", return_value=done) as run:
            result = SWITCH._run(["cmd"], 5.0, account="bb-hub")
        self.assertEqual(result, (0, b"ok", False))
        groups.assert_called_once_with("bb-hub", 222)
        kwargs = run.call_args.kwargs
        self.assertEqual(kwargs["user"], 111)
        self.assertEqual(kwargs["group"], 222)
        self.assertEqual(kwargs["extra_groups"], [222, 333])

    def configure_recheck_policy(self, fixture, key_path):
        public = Path(str(key_path) + ".pub").read_text(encoding="ascii").split()
        allowed = fixture["case"] / "allowed_signers"
        allowed.write_text(
            f'babojubus-release namespaces="babojubus-release-v1" {public[0]} {public[1]}\n',
            encoding="ascii",
        )
        krl = fixture["case"] / "revoked.krl"
        subprocess.run(
            [SSH_KEYGEN, "-k", "-f", str(krl)], check=True, capture_output=True,
        )
        log = fixture["standin"] / "calls"
        wrapper = fixture["case"] / "recheck-verifier"
        wrapper.write_text(
            f"#!{sys.executable} -I\n"
            "import importlib.util, sys\n"
            f"spec = importlib.util.spec_from_file_location('verify', {str(VERIFY_PATH)!r})\n"
            "module = importlib.util.module_from_spec(spec)\n"
            "spec.loader.exec_module(module)\n"
            f"with open({str(log)!r}, 'a', encoding='ascii') as handle:\n"
            "    handle.write('verifier ' + ' '.join(sys.argv[1:]) + '\\n')\n"
            "sys.exit(module.main(sys.argv[1:], "
            f"allowed_signers={str(allowed)!r}, krl={str(krl)!r}))\n",
            encoding="ascii",
        )
        wrapper.chmod(0o755)
        fixture["paths"]["verifier"] = str(wrapper)
        return allowed, krl, wrapper

    def revoke_switch_key(self, krl, key_path):
        subprocess.run(
            [SSH_KEYGEN, "-k", "-u", "-f", str(krl), str(key_path) + ".pub"],
            check=True, capture_output=True,
        )

    def test_transition_revalidates_approval_on_resume_reject_and_commit(self):
        for record in ("held", "committed"):
            for mutation in ("changed_bytes", "reversed", "different_pair"):
                for verb in ("resume", "reject", "commit"):
                    with self.subTest(record=record, mutation=mutation, verb=verb):
                        fixture = self.make_fixture()
                        code, output, _ = self.run_switch(
                            fixture, "begin", "hub", fixture["from_id"], fixture["to_id"],
                        )
                        self.assertEqual(code, 6, output)
                        if mutation == "different_pair":
                            self.add_switch_release(fixture, f"43-{'c' * 64}")
                        if record == "committed":
                            transition_path = fixture["state_dir"] / "transition"
                            transition = json.loads(transition_path.read_bytes())
                            transition["phase"] = "committed"
                            self.write_json(transition_path, transition)
                            (fixture["state_dir"] / "hold").unlink()
                        approval = json.loads(fixture["approval"].read_bytes())
                        if mutation == "changed_bytes":
                            raw = (json.dumps(approval, ensure_ascii=True, indent=2)
                                   + "\n").encode("ascii")
                            self.write_pinned(fixture["approval"], raw)
                        elif mutation == "reversed":
                            self.write_approval(
                                fixture, "rollback", fixture["to_id"], fixture["from_id"],
                            )
                        else:
                            approval["to"] = f"43-{'c' * 64}"
                            self.write_json(fixture["approval"], approval)
                        before = self.state_bytes(fixture)
                        code, output, _ = self.run_switch(fixture, verb, "hub")
                        self.assertEqual(code, 3, output)
                        self.assertEqual(self.state_bytes(fixture), before)

    def test_switch_rechecks_current_signer_policy_with_real_key_and_krl(self):
        key = self.root / "release_key"
        subprocess.run(
            [SSH_KEYGEN, "-q", "-t", "ed25519", "-N", "", "-f", str(key), "-C", "test"],
            check=True, capture_output=True,
        )
        fixture = self.make_fixture(sign_key=key)
        _allowed, krl, _wrapper = self.configure_recheck_policy(fixture, key)
        self.revoke_switch_key(krl, key)
        before = self.state_bytes(fixture)
        code, output, stderr = self.run_switch(
            fixture, "begin", "hub", fixture["from_id"], fixture["to_id"],
        )
        self.assertEqual((code, output, stderr), (3, "stage=verifier result=refused\n", ""))
        self.assertEqual(self.state_bytes(fixture), before)
        digest = fixture["to_id"].split("-", 1)[1]
        bundle = fixture["releases_dir"] / fixture["to_id"] / "bundle"
        self.assertIn(
            f"verifier --recheck {bundle} --expected-manifest {digest}",
            self.calls(fixture),
        )
        fixture = self.make_fixture(sign_key=key)
        _allowed, krl, _wrapper = self.configure_recheck_policy(fixture, key)
        code, output, _ = self.run_switch(
            fixture, "begin", "hub", fixture["from_id"], fixture["to_id"],
        )
        self.assertEqual(code, 6, output)
        self.revoke_switch_key(krl, key)
        before = self.state_bytes(fixture)
        code, output, _ = self.run_switch(fixture, "commit", "hub")
        self.assertEqual((code, output), (3, "stage=verifier result=refused\n"))
        self.assertEqual(self.state_bytes(fixture), before)
        fixture = self.make_fixture(sign_key=key)
        _allowed, krl, _wrapper = self.configure_recheck_policy(fixture, key)
        code, output, _ = self.run_switch(
            fixture, "begin", "hub", fixture["from_id"], fixture["to_id"],
        )
        self.assertEqual(code, 6, output)
        self.revoke_switch_key(krl, key)
        code, output, _ = self.run_switch(fixture, "reject", "hub")
        self.assertEqual((code, output), (3, "stage=verifier result=refused\n"))
        self.assertTrue((fixture["state_dir"] / "hold").exists())
        transition = json.loads((fixture["state_dir"] / "transition").read_bytes())
        self.assertEqual((transition["selected"], transition["phase"]), ("from", "preparing"))
        digest = fixture["from_id"].split("-", 1)[1]
        bundle = fixture["releases_dir"] / fixture["from_id"] / "bundle"
        self.assertIn(
            f"verifier --recheck {bundle} --expected-manifest {digest}",
            self.calls(fixture),
        )
        fixture = self.make_fixture(sign_key=key)
        _allowed, krl, _wrapper = self.configure_recheck_policy(fixture, key)
        code, output, _ = self.run_switch(
            fixture, "begin", "hub", fixture["from_id"], fixture["to_id"],
        )
        self.assertEqual(code, 6, output)
        self.revoke_switch_key(krl, key)
        before = self.state_bytes(fixture)
        code, output, _ = self.run_switch(fixture, "resume", "hub")
        self.assertEqual((code, output), (3, "stage=verifier result=refused\n"))
        self.assertEqual(self.state_bytes(fixture), before)

    def test_committed_record_cleanup_skips_recheck(self):
        for verb in ("resume", "commit"):
            with self.subTest(verb=verb):
                fixture = self.make_fixture()
                code, output, _ = self.run_switch(
                    fixture, "begin", "hub", fixture["from_id"], fixture["to_id"],
                )
                self.assertEqual(code, 6, output)
                transition_path = fixture["state_dir"] / "transition"
                transition = json.loads(transition_path.read_bytes())
                transition["phase"] = "committed"
                self.write_json(transition_path, transition)
                (fixture["state_dir"] / "hold").unlink()
                (fixture["standin"] / "verifier-exit").write_text("3\n", encoding="ascii")
                code, output, _ = self.run_switch(fixture, verb, "hub")
                self.assertEqual(code, 0, output)
                self.assertEqual(sorted(p.name for p in fixture["state_dir"].iterdir()),
                                 ["high-water"])

    def test_cleanup_rechecks_effective_units_before_restoring(self):
        fixture = self.make_fixture()
        code, output, _ = self.run_switch(
            fixture, "begin", "hub", fixture["from_id"], fixture["to_id"],
        )
        self.assertEqual(code, 6, output)
        transition_path = fixture["state_dir"] / "transition"
        transition = json.loads(transition_path.read_bytes())
        transition["phase"] = "committed"
        self.write_json(transition_path, transition)
        (fixture["state_dir"] / "hold").unlink()
        (fixture["standin"] / "active" / fixture["serving"]).write_text(
            "inactive\n", encoding="ascii",
        )
        extra = fixture["systemd_dir"] / f"{fixture['serving']}.d/unlisted.conf"
        extra.write_bytes(b"[Service]\nEnvironment=BAD=1\n")
        extra.chmod(0o644)
        before = self.state_bytes(fixture)
        before_calls = self.calls(fixture)
        code, output, _ = self.run_switch(fixture, "resume", "hub")
        self.assertEqual((code, output), (3, "stage=unit result=invalid\n"))
        self.assertEqual(self.state_bytes(fixture), before)
        new_calls = self.calls(fixture)[len(before_calls):]
        self.assertFalse(any(line.startswith("systemctl start ") for line in new_calls))
        extra.unlink()
        code, output, _ = self.run_switch(fixture, "resume", "hub")
        self.assertEqual((code, output), (0, "stage=done result=ok\n"))
        self.assertEqual(sorted(p.name for p in fixture["state_dir"].iterdir()),
                         ["high-water"])
        self.assertEqual(
            (fixture["standin"] / "active" / fixture["serving"]).read_text(
                encoding="ascii"
            ).strip(),
            "active",
        )

    def test_probe_requires_managed_node_check_in_full_report(self):
        def report(outcome, checks):
            return json.dumps(
                {
                    "version": 1,
                    "role": "dispatcher",
                    "outcome": outcome,
                    "checks": checks,
                    "last_unused_invite_expires_at": None,
                },
                separators=(",", ":"),
            ) + "\n"
        peer = {"subject": "peer_tls", "code": "OK", "severity": "ok", "days_left": 60}
        node_ok = {
            "subject": "node",
            "code": "OK",
            "severity": "ok",
            "days_left": 60,
            "node_id": "node-1",
            "generation": 3,
        }
        node_due = {
            "subject": "node",
            "code": "NODE_DUE",
            "severity": "warning",
            "days_left": 2,
            "node_id": "node-1",
            "generation": 3,
        }
        node_legacy = {
            "subject": "node",
            "code": "NODE_LEGACY",
            "severity": "warning",
            "days_left": None,
            "node_id": "node-1",
            "generation": 3,
        }
        missing_generation = dict(node_ok)
        missing_generation.pop("generation")
        boolean_generation = {**node_ok, "generation": True}
        zero_generation = {**node_ok, "generation": 0}
        wrong_node = {**node_ok, "node_id": "node-other"}
        missing_days = dict(node_ok)
        missing_days.pop("days_left")
        negative_days = {**node_ok, "days_left": -1}
        cases = (
            ("ok", 0, report("ok", [node_ok, peer]), 6),
            ("near_warning", 3, report("warning", [node_due, peer]), 6),
            ("legacy", 3, report("warning", [node_legacy, peer]), 4),
            ("empty", 0, report("ok", []), 4),
            ("tls_only", 0, report("ok", [peer]), 4),
            ("missing_generation", 0, report("ok", [missing_generation, peer]), 4),
            ("boolean_generation", 0, report("ok", [boolean_generation, peer]), 4),
            ("zero_generation", 0, report("ok", [zero_generation, peer]), 4),
            ("wrong_node", 0, report("ok", [wrong_node, peer]), 4),
            ("missing_days", 0, report("ok", [missing_days, peer]), 4),
            ("negative_days", 0, report("ok", [negative_days, peer]), 4),
            ("malformed", 0, "not json\n", 4),
            ("wrong_exit", 1, report("ok", [node_ok, peer]), 4),
        )
        for name, exit_code, payload, expected in cases:
            with self.subTest(case=name):
                fixture = self.make_fixture(role="dispatcher")
                (fixture["standin"] / "credential-health").write_text(
                    payload, encoding="ascii",
                )
                (fixture["standin"] / "credential-health-exit").write_text(
                    f"{exit_code}\n", encoding="ascii",
                )
                code, output, _ = self.run_switch(
                    fixture, "begin", "dispatcher", fixture["from_id"], fixture["to_id"],
                    probe_timeout=0.05, probe_interval=0.01,
                )
                self.assertEqual(code, expected, output)
                self.assertNotIn("subject", output)
                health_calls = [
                    line for line in self.calls(fixture)
                    if line.endswith("remote credential-health")
                ]
                self.assertTrue(health_calls)
                if expected == 6:
                    self.assertEqual(
                        os.readlink(fixture["current_link"]), "releases/" + fixture["to_id"],
                    )
                else:
                    self.assertEqual(output, "stage=probe result=failed\n")
                    self.assertTrue((fixture["state_dir"] / "hold").exists())

    def test_prepare_resume_syncs_pointer_parent_when_already_switched(self):
        fixture = self.make_fixture(same_renders=False)
        code, output, _ = self.run_switch(
            fixture, "begin", "hub", fixture["from_id"], fixture["to_id"],
        )
        self.assertEqual(code, 6, output)
        for row in fixture["releases"][fixture["to_id"]]["rows"]:
            dest = Path(row["dest"])
            dest.write_bytes(fixture["releases"][fixture["to_id"]]["rendered"][row["dest"]])
            dest.chmod(0o644)
        link = fixture["current_link"]
        manual = link.parent / ".manual-pointer"
        manual.symlink_to("releases/" + fixture["to_id"])
        os.replace(manual, link)
        events = []
        real_sync = SWITCH._sync_dir
        real_write = SWITCH._write_transition

        def record_sync(path):
            events.append(("sync", Path(path)))
            return real_sync(path)

        def record_write(plan, hold_sha, selected, phase):
            events.append(("write", phase))
            return real_write(plan, hold_sha, selected, phase)

        with mock.patch.object(SWITCH, "_sync_dir", side_effect=record_sync), \
                mock.patch.object(SWITCH, "_write_transition", side_effect=record_write):
            code, output, _ = self.run_switch(fixture, "resume", "hub")
        self.assertEqual(code, 6, output)
        syncs = [i for i, event in enumerate(events) if event == ("sync", link.parent)]
        writes = [i for i, event in enumerate(events) if event == ("write", "switched")]
        self.assertTrue(syncs and writes)
        self.assertLess(min(syncs), min(writes))

    def test_cleanup_after_hold_removed_stops_recorded_inactive_units(self):
        class Crash(Exception):
            pass

        cases = (
            ("enabled_timer", "bb-hub-window.timer", set(SWITCH.HUB_UNITS),
             {"bb-hub.service"}, "enabled", False),
            ("disabled_timer", "bb-hub-window.timer",
             set(SWITCH.HUB_UNITS) - {"bb-hub-window.timer"},
             {"bb-hub.service"}, "disabled", False),
            ("inactive_serving", "bb-hub.service", set(SWITCH.HUB_UNITS),
             set(), "enabled", False),
            ("active_disabled_timer", "bb-hub-window.timer",
             set(SWITCH.HUB_UNITS) - {"bb-hub-window.timer"},
             {"bb-hub.service", "bb-hub-window.timer"}, "disabled", True),
        )
        for name, target, enabled, active, expected_enabled, final_active in cases:
            with self.subTest(case=name):
                fixture = self.make_fixture(active=active, enabled=enabled)
                code, output, _ = self.run_switch(
                    fixture, "begin", "hub", fixture["from_id"], fixture["to_id"],
                )
                self.assertEqual(code, 6, output)
                real_unlink = SWITCH._durable_unlink

                def crash_after_hold(path):
                    real_unlink(path)
                    if Path(path) == fixture["state_dir"] / "hold":
                        raise Crash()

                with mock.patch.object(SWITCH, "_durable_unlink", side_effect=crash_after_hold):
                    with self.assertRaises(Crash):
                        self.run_switch(fixture, "commit", "hub")
                self.assertFalse((fixture["state_dir"] / "hold").exists())
                self.assertEqual(
                    json.loads((fixture["state_dir"] / "transition").read_bytes())["phase"],
                    "committed",
                )
                if name == "inactive_serving":
                    self.assertEqual(
                        (fixture["standin"] / "active" / target).read_text(
                            encoding="ascii"
                        ).strip(),
                        "inactive",
                    )
                if not final_active:
                    (fixture["standin"] / "active" / target).write_text(
                        "active\n", encoding="ascii",
                    )
                    (fixture["standin"] / "pid" / target).write_text(
                        "4321\n", encoding="ascii",
                    )
                code, output, _ = self.run_switch(fixture, "resume", "hub")
                self.assertEqual(code, 0, output)
                self.assertEqual(
                    (fixture["standin"] / "active" / target).read_text(encoding="ascii").strip(),
                    "active" if final_active else "inactive",
                )
                self.assertEqual(
                    (fixture["standin"] / "enabled" / target).read_text(
                        encoding="ascii"
                    ).strip(),
                    expected_enabled,
                )
                self.assertFalse(any(
                    " enable " in line or " disable " in line for line in self.calls(fixture)
                ))

    def test_effective_units_refuse_unlisted_dropins_pending_or_missing(self):
        fixture = self.make_fixture()
        extra = fixture["systemd_dir"] / "bb-capture@hub-preflight.service.d/unlisted.conf"
        extra.write_bytes(b"[Service]\nEnvironment=BAD=1\n")
        extra.chmod(0o644)
        before = self.state_bytes(fixture)
        code, output, _ = self.run_switch(
            fixture, "begin", "hub", fixture["from_id"], fixture["to_id"],
        )
        self.assertEqual((code, output), (3, "stage=unit result=invalid\n"))
        self.assertEqual(self.state_bytes(fixture), before)
        fixture = self.make_fixture()
        pending = fixture["standin"] / "need-reload"
        pending.mkdir()
        (pending / "bb-capture@hub.service").write_text("yes\n", encoding="ascii")
        before = self.state_bytes(fixture)
        code, output, _ = self.run_switch(
            fixture, "begin", "hub", fixture["from_id"], fixture["to_id"],
        )
        self.assertEqual((code, output), (3, "stage=unit result=invalid\n"))
        self.assertEqual(self.state_bytes(fixture), before)
        fixture = self.make_fixture()
        missing = fixture["standin"] / "missing-unit"
        missing.mkdir()
        (missing / "bb-capture@hub.service").write_text("1\n", encoding="ascii")
        before = self.state_bytes(fixture)
        code, output, _ = self.run_switch(
            fixture, "begin", "hub", fixture["from_id"], fixture["to_id"],
        )
        self.assertEqual((code, output), (3, "stage=unit result=invalid\n"))
        self.assertEqual(self.state_bytes(fixture), before)
        fixture = self.make_fixture()
        code, output, _ = self.run_switch(
            fixture, "begin", "hub", fixture["from_id"], fixture["to_id"],
        )
        self.assertEqual(code, 6, output)
        extra = fixture["systemd_dir"] / f"{fixture['serving']}.d/unlisted.conf"
        extra.write_bytes(b"[Service]\nEnvironment=BAD=1\n")
        extra.chmod(0o644)
        before = self.state_bytes(fixture)
        code, output, _ = self.run_switch(fixture, "commit", "hub")
        self.assertEqual((code, output), (3, "stage=unit result=invalid\n"))
        self.assertEqual(self.state_bytes(fixture), before)
        fixture = self.make_fixture(same_renders=False)
        code, output, _ = self.run_switch(
            fixture, "begin", "hub", fixture["from_id"], fixture["to_id"],
        )
        self.assertEqual(code, 6, output)
        for row in fixture["releases"][fixture["to_id"]]["rows"]:
            dest = Path(row["dest"])
            dest.write_bytes(fixture["releases"][fixture["to_id"]]["rendered"][row["dest"]])
            dest.chmod(0o644)
        extra = fixture["systemd_dir"] / "bb-capture@hub-preflight.service.d/unlisted.conf"
        extra.write_bytes(b"[Service]\nEnvironment=BAD=1\n")
        extra.chmod(0o644)
        code, output, _ = self.run_switch(fixture, "resume", "hub")
        self.assertEqual((code, output), (3, "stage=unit result=invalid\n"))
        self.assertEqual(
            (fixture["standin"] / "active" / fixture["serving"]).read_text(
                encoding="ascii"
            ).strip(),
            "inactive",
        )
        self.assertNotIn(f"systemctl start {fixture['serving']}", self.calls(fixture))

        def add_template_dropin_row(fixture):
            dest = fixture["systemd_dir"] / "bb-capture@.service.d" / "expected.conf"
            source_rel = "skills/setup-babojubus-hub/assets/phase1/capture@hub-preflight.conf"
            content = b"rendered template dropin\n"
            dest.parent.mkdir(parents=True, exist_ok=True)
            dest.write_bytes(content)
            dest.chmod(0o644)
            for release_id in (fixture["from_id"], fixture["to_id"]):
                release = fixture["releases_dir"] / release_id
                source = release / "bundle/kit" / source_rel
                source_bytes = content + b" source\n"
                source.write_bytes(source_bytes)
                source.chmod(0o644)
                render_path = fixture["renders_dir"] / f"{release_id}.json"
                rows = json.loads(render_path.read_bytes())
                rows.append({
                    "source": source_rel,
                    "source_sha256": sha256_bytes(source_bytes),
                    "dest": str(dest),
                    "rendered_sha256": sha256_bytes(content),
                    "mode": "0644",
                })
                render_bytes = (json.dumps(rows, separators=(",", ":")) + "\n").encode("ascii")
                self.write_pinned(render_path, render_bytes)
                self.write_json(
                    release / "receipt.json",
                    {
                        "v": 1,
                        "id": release_id,
                        "role": fixture["role"],
                        "target": fixture["target"],
                        "epoch": "lease-v1",
                        "renders_sha256": sha256_bytes(render_bytes),
                        "tree_sha256": reference_tree_digest(release),
                    },
                )
            return dest

        fixture = self.make_fixture()
        add_template_dropin_row(fixture)
        before = self.state_bytes(fixture)
        code, output, _ = self.run_switch(
            fixture, "begin", "hub", fixture["from_id"], fixture["to_id"],
        )
        self.assertEqual((code, output), (3, "stage=unit result=invalid\n"))
        self.assertEqual(self.state_bytes(fixture), before)

    def test_resume_from_switched_or_testing_rechecks_effective_units(self):
        for phase in ("switched", "testing"):
            with self.subTest(phase=phase):
                fixture = self.make_fixture()
                code, output, _ = self.run_switch(
                    fixture, "begin", "hub", fixture["from_id"], fixture["to_id"],
                )
                self.assertEqual(code, 6, output)
                if phase == "switched":
                    transition_path = fixture["state_dir"] / "transition"
                    transition = json.loads(transition_path.read_bytes())
                    transition["phase"] = "switched"
                    self.write_json(transition_path, transition)
                    fixture["probe_path"].unlink()
                    serving_state = fixture["standin"] / "active" / fixture["serving"]
                    serving_state.write_text("inactive\n", encoding="ascii")
                extra = fixture["systemd_dir"] / f"{fixture['serving']}.d/unlisted.conf"
                extra.write_bytes(b"[Service]\nEnvironment=BAD=1\n")
                extra.chmod(0o644)
                links_before = os.readlink(fixture["current_link"])
                before_calls = len(self.calls(fixture))
                code, output, _ = self.run_switch(fixture, "resume", "hub")
                self.assertEqual((code, output), (3, "stage=unit result=invalid\n"))
                self.assertTrue((fixture["state_dir"] / "hold").exists())
                self.assertTrue((fixture["state_dir"] / "transition").exists())
                self.assertFalse(fixture["probe_path"].exists())
                self.assertEqual(
                    (fixture["standin"] / "active" / fixture["serving"]).read_text(
                        encoding="ascii"
                    ).strip(),
                    "inactive",
                )
                self.assertEqual(os.readlink(fixture["current_link"]), links_before)
                new_calls = self.calls(fixture)[before_calls:]
                self.assertNotIn(f"systemctl start {fixture['serving']}", new_calls)

    def test_render_map_requires_every_commissioned_unit_file(self):
        def add_extra_row(fixture, content):
            extra_dest = Path(
                fixture["systemd_dir"] / "bb-capture@hub-preflight.service.d" / "override.conf"
            )
            source_rel = "skills/setup-babojubus-hub/assets/phase1/capture@hub-preflight.conf"
            for release_id in (fixture["from_id"], fixture["to_id"]):
                release = fixture["releases_dir"] / release_id
                source = release / "bundle/kit" / source_rel
                source.parent.mkdir(parents=True, exist_ok=True)
                source_bytes = content + b" source\n"
                source.write_bytes(source_bytes)
                source.chmod(0o644)
                renders = fixture["renders_dir"] / f"{release_id}.json"
                rows = json.loads(renders.read_bytes())
                rows.append({
                    "source": source_rel,
                    "source_sha256": sha256_bytes(source_bytes),
                    "dest": str(extra_dest),
                    "rendered_sha256": sha256_bytes(content),
                    "mode": "0644",
                })
                render_bytes = (json.dumps(rows, separators=(",", ":")) + "\n").encode("ascii")
                self.write_pinned(renders, render_bytes)
                receipt_path = release / "receipt.json"
                receipt = {
                    "v": 1,
                    "id": release_id,
                    "role": "hub",
                    "target": fixture["target"],
                    "epoch": "lease-v1",
                    "renders_sha256": sha256_bytes(render_bytes),
                    "tree_sha256": reference_tree_digest(release),
                }
                self.write_json(receipt_path, receipt)
            extra_dest.parent.mkdir(parents=True, exist_ok=True)
            extra_dest.write_bytes(content)
            extra_dest.chmod(0o644)
            return extra_dest
        with self.subTest(case="additional drop-in row accepted"):
            fixture = self.make_fixture()
            add_extra_row(fixture, b"rendered drop-in\n")
            code, output, _ = self.run_switch(
                fixture, "begin", "hub", fixture["from_id"], fixture["to_id"],
            )
            self.assertEqual(code, 6, output)
            self.assertEqual(
                os.readlink(fixture["current_link"]), "releases/" + fixture["to_id"],
            )
        with self.subTest(case="additional drop-in row drift detected"):
            fixture = self.make_fixture()
            extra = add_extra_row(fixture, b"rendered drop-in\n")
            extra.write_bytes(b"drifted drop-in\n")
            before = self.state_bytes(fixture)
            code, _, _ = self.run_switch(
                fixture, "begin", "hub", fixture["from_id"], fixture["to_id"],
            )
            self.assertEqual(code, 3)
            self.assertEqual(self.state_bytes(fixture), before)
        with self.subTest(case="missing unit file refused"):
            fixture = self.make_fixture()
            render_path = fixture["renders_dir"] / f"{fixture['to_id']}.json"
            rows = json.loads(render_path.read_bytes())
            missing_dest = str(fixture["systemd_dir"] / unit_file_name("bb-capture@hub.service"))
            kept = [row for row in rows if row["dest"] != missing_dest]
            self.assertEqual(len(kept), len(rows) - 1)
            render_bytes = (json.dumps(kept, separators=(",", ":")) + "\n").encode("ascii")
            self.write_pinned(render_path, render_bytes)
            receipt_path = fixture["releases_dir"] / fixture["to_id"] / "receipt.json"
            receipt = json.loads(receipt_path.read_bytes())
            receipt["renders_sha256"] = sha256_bytes(render_bytes)
            self.write_json(receipt_path, receipt)
            before = self.state_bytes(fixture)
            code, _, _ = self.run_switch(
                fixture, "begin", "hub", fixture["from_id"], fixture["to_id"],
            )
            self.assertEqual(code, 3)
            self.assertEqual(self.state_bytes(fixture), before)

    def test_interruption_before_and_after_every_durable_write(self):
        probe_fixture = self.make_fixture()
        writes = []
        originals = {
            "_atomic_write": SWITCH._atomic_write,
            "_replace_current": SWITCH._replace_current,
            "_durable_unlink": SWITCH._durable_unlink,
        }

        def recording(names):
            def wrap(name, original):
                def wrapped(*args, **kwargs):
                    names.append(name)
                    return original(*args, **kwargs)
                return wrapped
            return wrap

        for name, original in originals.items():
            setattr(SWITCH, name, recording(writes)(name, original))
        try:
            code, output, _ = self.run_switch(
                probe_fixture, "begin", "hub", probe_fixture["from_id"], probe_fixture["to_id"],
            )
            self.assertEqual(code, 6, output)
            begin_count = len(writes)
            code, output, _ = self.run_switch(probe_fixture, "commit", "hub")
            self.assertEqual(code, 0, output)
            commit_count = len(writes) - begin_count
        finally:
            for name, original in originals.items():
                setattr(SWITCH, name, original)
        self.assertGreater(begin_count, 0)
        self.assertGreater(commit_count, 0)

        class Crash(Exception):
            pass

        def install_raiser(index, after):
            counter = {"n": 0}

            def wrap(name, original):
                def wrapped(*args, **kwargs):
                    current = counter["n"]
                    counter["n"] += 1
                    if current == index and not after:
                        raise Crash()
                    result = original(*args, **kwargs)
                    if current == index and after:
                        raise Crash()
                    return result
                return wrapped
            return wrap

        def restore():
            for name, original in originals.items():
                setattr(SWITCH, name, original)

        for phase in ("before", "after"):
            for index in range(begin_count):
                with self.subTest(phase=phase, operation="begin", write=index):
                    fixture = self.make_fixture()
                    for name, original in originals.items():
                        setattr(SWITCH, name, install_raiser(index, phase == "after")(name, original))
                    crashed = False
                    try:
                        self.run_switch(fixture, "begin", "hub", fixture["from_id"], fixture["to_id"])
                    except Crash:
                        crashed = True
                    finally:
                        restore()
                    recorded = (fixture["state_dir"] / "hold").exists()
                    if not recorded:
                        self.assertTrue(crashed)
                        code, output, _ = self.run_switch(fixture, "resume", "hub")
                        self.assertEqual(code, 0, output)
                        self.assertEqual(
                            os.readlink(fixture["current_link"]), "releases/" + fixture["from_id"],
                        )
                        self.assertEqual(
                            {p.name for p in (fixture["standin"] / "active").iterdir()
                             if p.read_text().strip() == "active"},
                            fixture["active"],
                        )
                        continue
                    code, output, _ = self.run_switch(fixture, "resume", "hub")
                    self.assertIn(code, (0, 6), output)
                    if code == 6:
                        code, output, _ = self.run_switch(fixture, "commit", "hub")
                        self.assertEqual(code, 0, output)
                    self.assertEqual(os.readlink(fixture["current_link"]), "releases/" + fixture["to_id"])
                    self.assertEqual(
                        {p.name for p in (fixture["standin"] / "active").iterdir()
                         if p.read_text().strip() == "active"},
                        fixture["active"],
                    )
                    calls = self.calls(fixture)
                    self.assertFalse(any(" enable " in line or " disable " in line for line in calls))
                    pointer_lines = [
                        index for index, line in enumerate(calls)
                        if line == f"pointer {fixture['to_id']}"
                    ]
                    start_lines = [
                        index for index, line in enumerate(calls)
                        if line == f"systemctl start {fixture['serving']}"
                    ]
                    self.assertTrue(pointer_lines and start_lines)
                    self.assertLess(pointer_lines[-1], start_lines[-1])
        for phase in ("before", "after"):
            for index in range(commit_count):
                with self.subTest(phase=phase, operation="commit", write=index):
                    fixture = self.make_fixture()
                    code, output, _ = self.run_switch(
                        fixture, "begin", "hub", fixture["from_id"], fixture["to_id"],
                    )
                    self.assertEqual(code, 6, output)
                    for name, original in originals.items():
                        setattr(SWITCH, name, install_raiser(index, phase == "after")(name, original))
                    try:
                        self.run_switch(fixture, "commit", "hub")
                    except Crash:
                        pass
                    finally:
                        restore()
                    code, output, _ = self.run_switch(fixture, "resume", "hub")
                    self.assertIn(code, (0, 6), output)
                    if code == 6:
                        code, output, _ = self.run_switch(fixture, "commit", "hub")
                        self.assertEqual(code, 0, output)
                    self.assertEqual(os.readlink(fixture["current_link"]), "releases/" + fixture["to_id"])
                    self.assertEqual(sorted(p.name for p in fixture["state_dir"].iterdir()), ["high-water"])
                    self.assertEqual(
                        {p.name for p in (fixture["standin"] / "active").iterdir()
                         if p.read_text().strip() == "active"},
                        fixture["active"],
                    )
                    calls = self.calls(fixture)
                    pointer_lines = [
                        index for index, line in enumerate(calls)
                        if line == f"pointer {fixture['to_id']}"
                    ]
                    start_lines = [
                        index for index, line in enumerate(calls)
                        if line == f"systemctl start {fixture['serving']}"
                    ]
                    if pointer_lines and start_lines:
                        self.assertLess(pointer_lines[-1], start_lines[-1])

    def test_renders_pause_for_operator_change_and_guide_tree_digest(self):
        fixture = self.make_fixture(same_renders=False)
        code, output, _ = self.run_switch(
            fixture, "begin", "hub", fixture["from_id"], fixture["to_id"],
        )
        self.assertEqual(code, 6, output)
        transition = json.loads((fixture["state_dir"] / "transition").read_bytes())
        self.assertEqual((transition["selected"], transition["phase"]), ("to", "preparing"))
        self.assertEqual(os.readlink(fixture["current_link"]), "releases/" + fixture["from_id"])
        for row in fixture["releases"][fixture["to_id"]]["rows"]:
            dest = Path(row["dest"])
            dest.write_bytes(fixture["releases"][fixture["to_id"]]["rendered"][row["dest"]])
            dest.chmod(0o644)
        code, output, _ = self.run_switch(fixture, "resume", "hub")
        self.assertEqual(code, 6, output)
        self.assertEqual(os.readlink(fixture["current_link"]), "releases/" + fixture["to_id"])
        code, output, _ = self.run_switch(fixture, "commit", "hub")
        self.assertEqual(code, 0, output)
        release = fixture["releases_dir"] / fixture["to_id"]
        self.assertEqual(SWITCH._tree_digest(release), reference_tree_digest(release))
        guide = (
            REPO_ROOT / "skills/setup-babojubus-hub/references/releases.md"
        ).read_text(encoding="utf-8")
        blocks = re.findall(r"```bash\n(.*?)\n```", guide, re.DOTALL)
        pipeline = [block for block in blocks if "tree_sha256=" in block]
        self.assertEqual(len(pipeline), 1)
        self.assertTrue(pipeline[0].startswith("set -euo pipefail\n"))
        result = subprocess.run(
            ["bash", "-c", pipeline[0]],
            env={"PATH": "/usr/bin:/bin", "LC_ALL": "C", "release": str(release)},
            capture_output=True, text=True, check=True,
        )
        digest = SWITCH._tree_digest(release)
        self.assertEqual(result.stdout.strip(), digest)
        receipt_blocks = [block for block in blocks if "release_name=" in block]
        self.assertEqual(len(receipt_blocks), 1)
        script = receipt_blocks[0].replace("<sequence>-<digest>", fixture["to_id"])
        script = script.replace("/etc/bb/release/renders", str(fixture["renders_dir"]))
        script = script.replace("/opt/bb/releases", str(fixture["releases_dir"]))
        subprocess.run(
            ["bash", "-c", script],
            env={"PATH": "/usr/bin:/bin", "LC_ALL": "C", "tree_sha256": digest,
                 "role": "hub", "target": fixture["target"]},
            capture_output=True, text=True, check=True,
        )
        receipt_path = fixture["releases_dir"] / fixture["to_id"] / "receipt.json"
        receipt = json.loads(receipt_path.read_bytes())
        render_path = fixture["renders_dir"] / f"{fixture['to_id']}.json"
        self.assertEqual(receipt["id"], fixture["to_id"])
        self.assertEqual(receipt["role"], "hub")
        self.assertEqual(receipt["target"], fixture["target"])
        self.assertEqual(receipt["renders_sha256"], sha256_file(render_path))
        self.assertEqual(receipt["tree_sha256"], digest)
        self.assertEqual(stat.S_IMODE(receipt_path.stat().st_mode), 0o600)


if __name__ == "__main__":
    unittest.main()
