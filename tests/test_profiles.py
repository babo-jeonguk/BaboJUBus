import json
import os
import stat
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from babojubus.dispatch import profiles
from babojubus.dispatch.profiles import (
    MAX_PROFILES,
    PROFILES_V1_MIGRATION,
    ResolvedProfile,
    load_catalog,
    resolve_profile,
    resolve_profiles,
    resolve_profiles_path,
)
from babojubus.core._profile_contract import MAX_PROFILES_BYTES


class ProfileTests(unittest.TestCase):
    def setUp(self):
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory())).resolve()
        self.directory = self.root / "private"
        self.directory.mkdir(mode=0o700)
        if os.name == "posix":
            os.chmod(self.directory, 0o700)
        self.path = self.directory / "profiles.json"
        self.config = self.directory / "config.json"
        self.config.write_text(json.dumps({"workers": {"dot": {}}}))
        self.write_catalog({
            "version": 2,
            "profiles": {
                "fast-review": {"model": "custom-model-v2", "effort": "medium"},
                "paper-compare": {"model": "example-model-v3"},
            },
        })

    def write_catalog(self, value, *, mode=0o600, as_text=False):
        if as_text:
            self.path.write_text(value, encoding="utf-8")
        else:
            self.path.write_text(json.dumps(value), encoding="utf-8")
        if os.name == "posix":
            os.chmod(self.path, mode)

    def resolve(self, *names):
        return resolve_profiles(names, config=str(self.config))

    def test_builtin_names_are_overridable_and_default_catalog_is_optional(self):
        self.write_catalog({"version": 2, "profiles": {"reviewer": {"model": "private-model"}}})
        self.assertEqual(resolve_profile("reviewer", config=self.config),
                         ResolvedProfile("reviewer", "private-model", "high"))
        self.path.unlink()
        self.assertEqual(self.resolve("reviewer")["reviewer"].source, "builtin")
        with self.assertRaisesRegex(ValueError, "not found"):
            resolve_profile("reviewer", config=self.config, profiles_file=self.path)

    def test_remote_lookup_is_lazy_once_per_batch_and_validates_response(self):
        self.config.write_text(json.dumps({"mode": "remote", "remote": {
            "origin": "https://hub.example.test", "credential_file": "credential.json",
        }}))
        shared = {"model": "shared-model", "effort": "medium"}
        with patch("babojubus.dispatch._node_credential.bound_destination"), \
                patch("babojubus.dispatch.remote.work_call") as call:
            self.resolve("fast-review")
            call.assert_not_called()
            call.return_value = {"version": 2, "profiles": {"reviewer": shared, "fast-review": shared}}
            result = self.resolve("reviewer", "analyst", "fast-review", "reviewer")
            call.assert_called_once()
            self.assertEqual([p.source for p in result.values()], ["shared", "builtin", "local"])
            for document in (
                {"version": 2, "profiles": {"reviewer": {"model": "missing-effort"}}},
                {"version": 2, "profiles": {}, "extra": "hidden"},
                {"version": 2.0, "profiles": {}},
                {"version": 2, "profiles": {"a": {**shared, "source": "builtin"}}},
            ):
                call.return_value = document
                with self.assertRaisesRegex(ValueError, "^Invalid Hub profiles response"):
                    self.resolve("reviewer")

    def test_custom_profiles_resolve_with_catalog_defaults_once(self):
        original = profiles.load_catalog
        with patch.object(profiles, "load_catalog", wraps=original) as load:
            resolved = self.resolve("fast-review", "reviewer", "paper-compare", "fast-review")
        self.assertEqual(load.call_count, 1)
        self.assertEqual(resolved, {
            "fast-review": ResolvedProfile(
                profile_id="fast-review", model="custom-model-v2", effort="medium",
            ),
            "reviewer": profiles.BUILTIN_PROFILES["reviewer"],
            "paper-compare": ResolvedProfile(
                profile_id="paper-compare", model="example-model-v3", effort="high",
            ),
        })

    def test_profiles_path_is_lexical_sibling_and_explicit_path_must_be_absolute(self):
        self.assertEqual(
            resolve_profiles_path(None, config="/home/user/.config/babojubus/config.json", platform="linux"),
            Path("/home/user/.config/babojubus/profiles.json"),
        )
        self.assertEqual(
            resolve_profiles_path(None, env={"XDG_CONFIG_HOME": "/xdg"}, platform="linux", home=Path("/home/user")),
            Path("/xdg/babojubus/profiles.json"),
        )
        explicit = self.directory / "custom.json"
        self.assertEqual(resolve_profiles_path(explicit), explicit)
        for raw in ("profiles.json", "~/.config/babojubus/profiles.json", "", " \t", "bad\x00name"):
            with self.subTest(raw=raw), self.assertRaisesRegex(ValueError, "profiles path"):
                resolve_profiles_path(raw)

    def test_loader_accepts_private_regular_catalog_and_rejects_unsafe_paths(self):
        catalog = load_catalog(self.path)
        self.assertEqual(set(catalog), {"fast-review", "paper-compare"})
        with self.assertRaisesRegex(ValueError, r"must not contain '\.\.'"):
            load_catalog(self.directory / ".." / "private" / "profiles.json")
        with self.assertRaisesRegex(ValueError, "regular file"):
            load_catalog(self.directory)
        with self.assertRaisesRegex(ValueError, "Profiles file not found"):
            load_catalog(self.directory / "missing.json")

    @unittest.skipUnless(os.name == "posix", "POSIX permissions")
    def test_loader_enforces_posix_modes_and_rejects_symlinks(self):
        for mode in (0o644, 0o400):
            with self.subTest(file_mode=oct(mode)):
                os.chmod(self.path, mode)
                with self.assertRaisesRegex(ValueError, "mode 0600"):
                    load_catalog(self.path)
                os.chmod(self.path, 0o600)

        os.chmod(self.directory, 0o755)
        with self.assertRaisesRegex(ValueError, "mode 0700"):
            load_catalog(self.path)
        os.chmod(self.directory, 0o700)

        link = self.directory / "link.json"
        link.symlink_to(self.path)
        with self.assertRaisesRegex(ValueError, "must not contain symlinks"):
            load_catalog(link)
        if hasattr(os, "mkfifo"):
            fifo = self.directory / "fifo"
            os.mkfifo(fifo, 0o600)
            script = (
                "import sys\n"
                "from babojubus.dispatch.profiles import load_catalog\n"
                "try:\n"
                "    load_catalog(sys.argv[1])\n"
                "except ValueError as error:\n"
                "    if 'regular file' not in str(error):\n"
                "        print(error, file=sys.stderr)\n"
                "        raise SystemExit(3)\n"
                "    print('rejected')\n"
                "else:\n"
                "    raise SystemExit(2)\n"
            )
            completed = subprocess.run(
                [sys.executable, "-c", script, str(fifo)],
                capture_output=True, text=True, timeout=5,
            )
            self.assertEqual(
                (completed.returncode, completed.stdout.strip()), (0, "rejected"), completed.stderr,
            )

    def test_loader_rejects_oversize_invalid_utf8_and_json(self):
        self.path.write_bytes(b"x" * (MAX_PROFILES_BYTES + 1))
        if os.name == "posix":
            os.chmod(self.path, 0o600)
        with self.assertRaisesRegex(ValueError, "allowed size"):
            load_catalog(self.path)
        self.path.write_bytes(b'{"version":2,"profiles":{"p":{"model":"\xff"}}}')
        if os.name == "posix":
            os.chmod(self.path, 0o600)
        with self.assertRaisesRegex(ValueError, "valid UTF-8"):
            load_catalog(self.path)
        self.write_catalog("{not json", as_text=True)
        with self.assertRaisesRegex(ValueError, "not valid JSON"):
            load_catalog(self.path)
        self.write_catalog('{"version":2,"profiles":{},"profiles":{}}', as_text=True)
        with self.assertRaisesRegex(ValueError, "duplicate JSON key"):
            load_catalog(self.path)

    def test_v1_profiles_reject_with_redacted_migration_diagnostic(self):
        self.write_catalog({
            "version": 1,
            "profiles": {
                "private-profile-id-marker": {
                    "role": "reviewer", "model": "private-model-marker", "effort": "medium",
                },
            },
        })
        with self.assertRaises(ValueError) as error:
            load_catalog(self.path)
        self.assertEqual(str(error.exception), PROFILES_V1_MIGRATION)
        message = str(error.exception)
        for token in ("version 1", "remove role", "instructions", "version to 2", "validate"):
            self.assertIn(token, message)
        self.assertNotIn("private-profile-id-marker", message)
        self.assertNotIn("private-model-marker", message)

    def test_duplicate_private_profile_key_is_redacted(self):
        self.write_catalog(
            '{"version":2,"profiles":{'
            '"private-profile-id-marker":{"model":"m"},'
            '"private-profile-id-marker":{"model":"m"}}}',
            as_text=True,
        )
        with self.assertRaisesRegex(
            ValueError, r"^The profiles file contains a duplicate JSON key\.$",
        ) as error:
            load_catalog(self.path)
        self.assertNotIn("private-profile-id-marker", str(error.exception))

    def test_loader_sanitizes_schema_errors_and_enforces_catalog_limits(self):
        hidden_entries = {
            "private-profile-id": {
                "model": "private-model-marker", "effort": "low", "extra": "private-extra-marker",
            },
        }
        for value, private_value in (
            ({"version": 3, "profiles": {}}, "private-version-marker"),
            ({"version": 2, "profiles": {"bad id": {"model": "m"}}}, "bad id"),
            ({"version": 2, "profiles": hidden_entries}, "private-profile-id"),
            ({"version": 2, "profiles": {}, "extra": "private-top-level-marker"}, "private-top-level-marker"),
            ({"version": 2, "profiles": {"p": {"model": "private-model-marker", "role": None}}}, "private-model-marker"),
            ({"version": 2, "profiles": {"p": {"model": "private-model-marker", "role": "reviewer"}}}, "private-model-marker"),
            ({"version": 2, "profiles": {"p": {"model": "private-model-marker", "effort": "High"}}}, "private-model-marker"),
        ):
            with self.subTest(private_value=private_value):
                self.write_catalog(value)
                with self.assertRaises(ValueError) as error:
                    load_catalog(self.path)
                self.assertIn("Invalid profiles file", str(error.exception))
                self.assertNotIn(private_value, str(error.exception))
                self.assertNotIn("private-", str(error.exception))

        at_limit = {
            "version": 2,
            "profiles": {
                f"p{index}": {"model": "model-1"}
                for index in range(MAX_PROFILES + 1)
            },
        }
        self.write_catalog(at_limit)
        with self.assertRaisesRegex(ValueError, "Invalid profiles file"):
            load_catalog(self.path)
        at_limit["profiles"].pop("p0")
        self.write_catalog(at_limit)
        self.assertEqual(len(load_catalog(self.path)), MAX_PROFILES)

    @unittest.skipUnless(os.name == "posix", "POSIX ownership checks")
    def test_loader_checks_owner_on_posix(self):
        with patch("babojubus.dispatch.profiles.os.geteuid", return_value=os.geteuid() + 1):
            with self.assertRaisesRegex(ValueError, "owned by the current user"):
                load_catalog(self.path)

    def test_unknown_and_invalid_profile_names_are_explicit(self):
        with self.assertRaisesRegex(ValueError, r"^Unknown profile: missing\.$"):
            self.resolve("reviewer", "missing")
        with self.assertRaisesRegex(ValueError, r"^Unknown profiles: missing, absent\.$"):
            self.resolve("missing", "absent")
        for name in ("bad id", "bad/id", "", "é"):
            with self.subTest(name=name), self.assertRaisesRegex(ValueError, "profile IDs"):
                self.resolve(name)
        with self.assertRaisesRegex(ValueError, "absolute path"):
            resolve_profiles(["fast-review"], profiles_file="relative.json", config=str(self.config))

    def test_doctor_style_catalog_count_does_not_expose_values(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp).resolve()
            directory = root / "private"
            directory.mkdir(mode=0o700)
            if os.name == "posix":
                os.chmod(directory, 0o700)
            path = directory / "profiles.json"
            path.write_text(json.dumps({
                "version": 2,
                "profiles": {"private-profile": {"model": "private-model-marker"}},
            }), encoding="utf-8")
            if os.name == "posix":
                os.chmod(path, 0o600)
                self.assertEqual(stat.S_IMODE(path.stat().st_mode), 0o600)
            self.assertEqual(len(load_catalog(path)), 1)


if __name__ == "__main__":
    unittest.main()
