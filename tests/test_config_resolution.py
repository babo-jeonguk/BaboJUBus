import errno
import json
import os
import sys
import tempfile
import unittest
from pathlib import Path, PurePosixPath, PureWindowsPath
from unittest.mock import patch

from babojubus.configuration import settings as config
from babojubus.core.errors import BridgeError


OVERRIDE_HINT = "Pass --config PATH or set BABOJUBUS_CONFIG."


class ConfigResolutionTests(unittest.TestCase):
    def test_explicit_path_takes_precedence_without_reading_lower_priority_options(self):
        selected = config.resolve_config_path(
            PurePosixPath("../configs/settings.json"),
            env={"BABOJUBUS_CONFIG": "\x00", "XDG_CONFIG_HOME": "\x00", "APPDATA": "\x00"},
            platform="linux",
            cwd=PurePosixPath("/workspace/checkout"),
        )
        self.assertEqual(selected, PurePosixPath("/workspace/checkout/../configs/settings.json"))

    def test_env_config_takes_precedence_over_malformed_platform_default(self):
        for platform in ("linux", "win32"):
            with self.subTest(platform=platform):
                expected = (
                    PureWindowsPath(r"C:\user settings\설정.json") if platform == "win32"
                    else PurePosixPath("/user settings/설정.json")
                )
                self.assertEqual(
                    config.resolve_config_path(
                        env={"BABOJUBUS_CONFIG": str(expected), "XDG_CONFIG_HOME": "\x00", "APPDATA": "\x00"},
                        platform=platform,
                    ),
                    expected,
                )

    def test_config_overrides_reject_invalid_values(self):
        for source in ("--config", "BABOJUBUS_CONFIG"):
            for raw in ("", " \t", "config\x00.json", "~someone/config.json", "~someone"):
                with self.subTest(source=source, raw=raw):
                    explicit = raw if source == "--config" else None
                    env = {"BABOJUBUS_CONFIG": raw if explicit is None else "/valid/config.json"}
                    with self.assertRaisesRegex(ValueError, source) as error:
                        config.resolve_config_path(explicit, env=env, platform="linux")
                    self.assertIn(OVERRIDE_HINT, str(error.exception))

    def test_relative_explicit_path_preserves_unicode_and_whitespace(self):
        self.assertEqual(
            config.resolve_config_path(
                " 설정 폴더/config.json ", env={}, platform="linux", cwd=PurePosixPath("/work"),
            ),
            PurePosixPath("/work/ 설정 폴더/config.json "),
        )

    def test_env_config_path_is_literal(self):
        raw = "/설정 folder/$USER/${HOME}/%APPDATA%/*.json "
        self.assertEqual(
            config.resolve_config_path(
                env={"BABOJUBUS_CONFIG": raw, "USER": "another", "HOME": "/home/another", "APPDATA": "/another"},
                platform="linux",
            ),
            PurePosixPath(raw),
        )

    def test_relative_env_config_is_rejected_even_with_a_usable_default(self):
        with self.assertRaisesRegex(ValueError, "BABOJUBUS_CONFIG must be an absolute path"):
            config.resolve_config_path(
                env={"BABOJUBUS_CONFIG": "relative/config.json", "XDG_CONFIG_HOME": "/xdg"},
                platform="linux",
            )

    def test_overrides_expand_current_user_home(self):
        cases = [
            ("linux", PurePosixPath("/home/user"), "~", PurePosixPath("/home/user")),
            ("linux", PurePosixPath("/home/user"), "~/설정.json", PurePosixPath("/home/user/설정.json")),
            ("linux", PurePosixPath("/"), "~/설정.json", PurePosixPath("/설정.json")),
            ("win32", PureWindowsPath(r"C:\Users\A User"), "~", PureWindowsPath(r"C:\Users\A User")),
            ("win32", PureWindowsPath(r"C:\Users\A User"), r"~\설정.json", PureWindowsPath(r"C:\Users\A User\설정.json")),
            ("win32", PureWindowsPath(r"C:\Users\A User"), "~/설정.json", PureWindowsPath(r"C:\Users\A User\설정.json")),
        ]
        for source in ("--config", "BABOJUBUS_CONFIG"):
            for platform, home, raw, expected in cases:
                with self.subTest(source=source, platform=platform, raw=raw):
                    explicit = raw if source == "--config" else None
                    env = {"BABOJUBUS_CONFIG": raw} if explicit is None else {}
                    self.assertEqual(
                        config.resolve_config_path(explicit, env=env, platform=platform, home=home),
                        expected,
                    )

    def test_posix_default_obeys_xdg(self):
        cases = [
            ("/xdg/Config Files", "/xdg/Config Files/babojubus/config.json"),
            (None, "/home/user/.config/babojubus/config.json"),
            ("", "/home/user/.config/babojubus/config.json"),
            ("relative/xdg", "/home/user/.config/babojubus/config.json"),
        ]
        for platform in ("linux", "freebsd"):
            for xdg, expected in cases:
                with self.subTest(platform=platform, xdg=xdg):
                    env = {} if xdg is None else {"XDG_CONFIG_HOME": xdg}
                    self.assertEqual(
                        config.resolve_config_path(env=env, platform=platform, home=PurePosixPath("/home/user")),
                        PurePosixPath(expected),
                    )

    def test_xdg_nul_is_an_actionable_error(self):
        with self.assertRaisesRegex(ValueError, "XDG_CONFIG_HOME.*NUL") as error:
            config.resolve_config_path(env={"XDG_CONFIG_HOME": "/xdg\x00"}, platform="linux")
        self.assertIn(OVERRIDE_HINT, str(error.exception))

    def test_macos_default_uses_application_support(self):
        self.assertEqual(
            config.resolve_config_path(
                env={"XDG_CONFIG_HOME": "\x00", "APPDATA": "\x00"},
                platform="darwin",
                home=PurePosixPath("/Users/user"),
            ),
            PurePosixPath("/Users/user/Library/Application Support/babojubus/config.json"),
        )

    def test_windows_default_uses_roaming_appdata(self):
        cases = [
            (r"D:\App Data", r"D:\App Data\babojubus\config.json"),
            (r"\\server\share\App Data", r"\\server\share\App Data\babojubus\config.json"),
            (None, r"C:\Users\user\AppData\Roaming\babojubus\config.json"),
            ("", r"C:\Users\user\AppData\Roaming\babojubus\config.json"),
        ]
        for appdata, expected in cases:
            with self.subTest(appdata=appdata):
                env = {} if appdata is None else {"APPDATA": appdata}
                self.assertEqual(
                    config.resolve_config_path(env=env, platform="win32", home=PureWindowsPath(r"C:\Users\user")),
                    PureWindowsPath(expected),
                )

    def test_windows_env_paths_must_be_clean_and_absolute(self):
        for source in ("APPDATA", "BABOJUBUS_CONFIG"):
            for raw in (" \t", "C:\\bad\x00dir", r"relative\config", r"C:relative", r"\rooted", r"\\server"):
                with self.subTest(source=source, raw=raw):
                    with self.assertRaisesRegex(ValueError, source) as error:
                        config.resolve_config_path(
                            env={source: raw}, platform="win32", home=PureWindowsPath(r"C:\Users\user"),
                        )
                    self.assertIn(OVERRIDE_HINT, str(error.exception))

    def test_windows_env_config_accepts_unc_path(self):
        raw = r"\\server\share\config.json"
        self.assertEqual(
            config.resolve_config_path(env={"BABOJUBUS_CONFIG": raw}, platform="win32"),
            PureWindowsPath(raw),
        )

    def test_windows_explicit_path_rejects_ambiguous_anchors(self):
        for raw in (r"C:config.json", r"\config.json"):
            with self.subTest(raw=raw):
                with self.assertRaisesRegex(ValueError, "--config must be an absolute path"):
                    config.resolve_config_path(raw, env={}, platform="win32", cwd=PureWindowsPath(r"C:\work"))

    def test_windows_relative_explicit_path_is_anchored_lexically(self):
        self.assertEqual(
            config.resolve_config_path(
                r"..\설정 folder\config.json",
                env={"BABOJUBUS_CONFIG": "\x00", "APPDATA": "\x00"},
                platform="win32",
                cwd=PureWindowsPath(r"C:\work"),
            ),
            PureWindowsPath(r"C:\work\..\설정 folder\config.json"),
        )

    def test_default_does_not_probe_checkout_configs(self):
        home = PurePosixPath("/home/user")
        previous_cwd = os.getcwd()
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            try:
                for name in ("first-checkout", "second-checkout"):
                    checkout = tmp_path / name
                    decoy = checkout / ".babojubus" / "config.json"
                    decoy.parent.mkdir(parents=True)
                    decoy.write_text('{"workers":{"decoy":{}}}', encoding="utf-8")
                    os.chdir(checkout)

                    def unexpected_io(*args, **kwargs):
                        self.fail("Config selection attempted filesystem I/O")

                    with (
                        patch.object(Path, "stat", unexpected_io),
                        patch.object(Path, "open", unexpected_io),
                        patch.object(Path, "mkdir", unexpected_io),
                    ):
                        selected = config.resolve_config_path(env={}, platform="linux", home=home)

                    self.assertEqual(selected, PurePosixPath("/home/user/.config/babojubus/config.json"))
            finally:
                os.chdir(previous_cwd)

    def test_load_anchors_relative_database_at_config_symlink_location(self):
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            link_dir = tmp_path / "checkout"
            link_dir.mkdir()
            target_dir = tmp_path / "config-files"
            target_dir.mkdir()
            target = target_dir / "settings.json"
            target.write_text('{"workers":{"dot":{}},"database":"../state/queue.sqlite"}', encoding="utf-8")
            link = link_dir / "settings.json"
            try:
                link.symlink_to(target)
            except NotImplementedError as error:
                self.skipTest(f"Symlinks are unavailable: {error}")
            except OSError as error:
                if (
                    error.errno in (errno.EACCES, errno.EPERM, errno.ENOSYS, errno.ENOTSUP)
                    or getattr(error, "winerror", None) in (50, 1314)
                ):
                    self.skipTest(f"Symlink creation is unavailable: {error}")
                raise
            path = config.resolve_config_path("settings.json", cwd=link_dir)

            self.assertEqual(config.Config.load(Path(path)).database, str(link_dir / "../state/queue.sqlite"))

    def test_load_anchors_relative_database_lexically(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "config.json"
            path.write_text('{"workers":{"dot":{}},"database":"../state/queue.sqlite"}', encoding="utf-8")

            self.assertEqual(config.Config.load(path).database, str(path.parent / "../state/queue.sqlite"))

    def test_load_preserves_absolute_database(self):
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            database = f"{tmp_path / 'database'}/./queue.sqlite"
            path = tmp_path / "settings" / "config.json"
            path.parent.mkdir()
            path.write_text(json.dumps({"workers": {"dot": {}}, "database": database}), encoding="utf-8")

            self.assertEqual(config.Config.load(path).database, database)

    def test_load_rejects_invalid_database_without_exposing_its_value(self):
        cases = [
            ("", "The database must be a non-blank path without NUL characters."),
            (" \t\n", "The database must be a non-blank path without NUL characters."),
            ("private-queue\x00.sqlite3", "The database must be a non-blank path without NUL characters."),
        ]
        if sys.platform == "win32":
            detail = "The database must be an absolute path or a relative path without a drive or root."
            cases.extend([(r"C:private-queue.sqlite3", detail), (r"\private-queue.sqlite3", detail)])

        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "selected.json"
            for database, detail in cases:
                with self.subTest(database=database):
                    path.write_text(json.dumps({"workers": {"dot": {}}, "database": database}), encoding="utf-8")
                    with self.assertRaises(ValueError) as error:
                        config.Config.load(path)

                    self.assertEqual(str(error.exception), f"Could not load config at {path}: {detail} {OVERRIDE_HINT}")

    def test_windows_database_path_rejects_ambiguous_anchors(self):
        directory = PureWindowsPath(r"C:\config")
        for database in (r"C:private-queue.sqlite3", r"D:private-queue.sqlite3", r"\private-queue.sqlite3"):
            with self.subTest(database=database):
                with self.assertRaisesRegex(ValueError, "without a drive or root") as error:
                    config._resolve_database_path(database, directory)
                self.assertNotIn("private-queue", str(error.exception))

    def test_windows_database_path_accepts_relative_and_absolute_paths(self):
        directory = PureWindowsPath(r"C:\config")
        self.assertEqual(
            config._resolve_database_path(r"..\상태\queue.sqlite", directory),
            r"C:\config\..\상태\queue.sqlite",
        )
        for database in ("D:/state/./queue.sqlite", r"\\server\share\queue.sqlite"):
            with self.subTest(database=database):
                self.assertEqual(config._resolve_database_path(database, directory), database)

    def test_load_file_errors_report_selected_path_and_override(self):
        cases = [
            ("missing", os.strerror(errno.ENOENT)),
            ("directory", os.strerror(errno.EACCES if sys.platform == "win32" else errno.EISDIR)),
            ("unreadable", os.strerror(errno.EACCES)),
            ("invalid-utf8", "UTF-8"),
            ("invalid-json", "Invalid JSON"),
        ]
        for case, detail in cases:
            with self.subTest(case=case), tempfile.TemporaryDirectory() as tmp:
                path = Path(tmp) / "selected.json"
                if case == "directory":
                    path.mkdir()
                elif case == "invalid-utf8":
                    path.write_bytes(b"secret-file-contents\xff")
                elif case == "invalid-json":
                    path.write_text('{"secret-file-contents": ', encoding="utf-8")

                if case == "unreadable":
                    with patch.object(Path, "read_text", side_effect=PermissionError(errno.EACCES, detail, path)):
                        with self.assertRaises(ValueError) as error:
                            config.Config.load(path)
                else:
                    with self.assertRaises(ValueError) as error:
                        config.Config.load(path)

                message = str(error.exception)
                self.assertIn(str(path), message)
                self.assertIn(detail, message)
                self.assertIn(OVERRIDE_HINT, message)
                self.assertNotIn("secret-file-contents", message)

    def test_load_reports_schema_errors_without_exposing_config_contents(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "invalid.json"
            path.write_text(json.dumps({
                "workers": {"private-worker-id": {"token_env": "secret-token-value"}},
                "oauth": {
                    "issuer": "https://private-oauth-host／example.com",
                    "jwks_url": "https://example.com/jwks",
                    "resource_url": "https://example.com/mcp",
                },
                "secret-extra-key": "secret-extra-value",
            }), encoding="utf-8")

            with self.assertRaises(ValueError) as error:
                config.Config.load(path)

            message = str(error.exception)
            self.assertIn(str(path), message)
            self.assertIn(OVERRIDE_HINT, message)
            self.assertIn("workers.<worker>.token_env", message)
            self.assertIn("oauth.issuer", message)
            self.assertIn("extra_forbidden", message)
            for secret in (
                "private-worker-id", "secret-token-value", "private-oauth-host",
                "secret-extra-key", "secret-extra-value",
            ):
                self.assertNotIn(secret, message)

    def test_only_verified_reads_reject_duplicate_keys_and_oversized_files(self):
        document = b'{"workers":{"dot":{}},"database":"secret-first.sqlite3","database":"last.sqlite3"}'
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "config.json"
            path.write_bytes(document)
            self.assertEqual(config.Config.load(path).database, str(path.parent / "last.sqlite3"))
            for read in (config.Config.load_verified, lambda path: config.Config.parse_verified(document, path)):
                with self.assertRaises(BridgeError) as error:
                    read(path)
                self.assertEqual(error.exception.code, "CONFIG_INVALID")
                self.assertIn("duplicate keys", str(error.exception))
                self.assertNotIn("secret", str(error.exception))

            valid, limit = b'{"workers":{"dot":{}}}', 1024 * 1024
            path.write_bytes(valid.ljust(limit))
            self.assertEqual(list(config.Config.load_verified(path).workers), ["dot"])
            path.write_bytes(valid.ljust(limit + 1))
            self.assertEqual(list(config.Config.load(path).workers), ["dot"])
            with self.assertRaises(BridgeError) as error:
                config.Config.load_verified(path)
            self.assertEqual(error.exception.code, "CONFIG_INVALID")
            self.assertIn("exceeds the allowed size", str(error.exception))

    def test_verified_reads_reject_unusable_files_without_exposing_their_contents(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "config.json"
            for content, detail in (
                (b"secret-contents\xff", "UTF-8"),
                (b'{"secret-contents": ', "Invalid JSON"),
                (b'{"workers":{"dot":{}},"secret-field":"secret-value"}', "extra_forbidden"),
            ):
                with self.subTest(detail=detail):
                    path.write_bytes(content)
                    with self.assertRaises(BridgeError) as error:
                        config.Config.load_verified(path)
                    self.assertEqual(error.exception.code, "CONFIG_INVALID")
                    self.assertIn(detail, str(error.exception))
                    self.assertNotIn("secret", str(error.exception))


if __name__ == "__main__":
    unittest.main()
