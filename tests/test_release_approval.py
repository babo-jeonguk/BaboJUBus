import base64
import errno
import hashlib
import importlib.util
import io
import json
import os
import platform
import re
import shutil
import signal
import stat
import subprocess
import sys
import sysconfig
import tempfile
import unittest
import zipfile
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path
from unittest import mock

REPO_ROOT = Path(__file__).resolve().parents[1]
VERIFY_PATH = REPO_ROOT / "skills/setup-babojubus-hub/assets/release/verify.py"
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


def build_wheel(path, name, version, *, requires=(), entry_points="", sentinel=None):
    module = name.replace("-", "_")
    dist_info = f"{module}-{version}.dist-info"
    metadata = f"Metadata-Version: 2.1\nName: {name}\nVersion: {version}\n"
    metadata += "".join(f"Requires-Dist: {req}\n" for req in requires)
    entries = {
        f"{module}/__init__.py": f"NAME = {name!r}\n",
        f"{dist_info}/METADATA": metadata,
        f"{dist_info}/WHEEL": (
            "Wheel-Version: 1.0\nGenerator: test\nRoot-Is-Purelib: true\nTag: py3-none-any\n"
        ),
    }
    if entry_points:
        entries[f"{dist_info}/entry_points.txt"] = entry_points
    if module == "babojubus":
        entries["babojubus/marker.py"] = "def main():\n    print('bb-release-marker-ok')\n"
    if sentinel is not None:
        entries[f"{module}/__init__.py"] = (
            "from pathlib import Path\n"
            f"Path({str(sentinel)!r}).write_text('wheel-executed', encoding='utf-8')\n"
        )
    record = []
    for filename, text in entries.items():
        data = text.encode("utf-8")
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
        blocks = re.findall(r"```sh\n(.*?)\n```", text, re.DOTALL)
        inventory, = [block for block in blocks if "kit_files=(" in block]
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
                    "offline_approval_key": str(self.key_path),
                }
                result = subprocess.run(
                    ["bash", "-eu", "-c", inventory],
                    cwd=source, env=env, capture_output=True, text=True, check=True,
                )
                digests = re.findall(r"(?m)^([0-9a-f]{64})$", result.stdout)
                self.assertEqual(len(digests), 1, result.stdout + result.stderr)
                verified = {
                    **original,
                    "input": stage,
                    "manifest_digest": digests[0],
                }
                self.assert_verified(verified)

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


if __name__ == "__main__":
    unittest.main()
