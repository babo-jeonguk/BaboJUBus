import hashlib
import io
import json
import os
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from pydantic import ValidationError

from babojubus.prepare import model_catalog
from babojubus.prepare.model_catalog import (
    MAX_CATALOG_BYTES,
    CatalogSource,
    ModelCatalog,
    ModelRecord,
    catalog_payload,
    load_bundled_catalog,
    normalize_codex_catalog,
    parse_model_catalog,
    read_bounded_file,
    read_bounded_stream,
    render_model_catalog,
    semantic_model_records,
    validate_model_selection,
    validate_profile_selection,
    visible_models,
)


REPO_ROOT = Path(__file__).resolve().parent.parent
SCRIPT = REPO_ROOT / "scripts" / "update_codex_models.py"
APPLY_SCRIPT = REPO_ROOT / "scripts" / "apply_proposed_codex_catalog.py"
UPSTREAM_FIXTURE = REPO_ROOT / "tests" / "fixtures" / "codex_models_upstream_fixture.json"


def _catalog(models=None, *, version="9.9.9", raw_sha="0" * 64):
    if models is None:
        models = [
            {"id": "alpha", "visibility": "list", "default_effort": "low", "supported_efforts": ["low", "high"]},
            {
                "id": "hidden", "visibility": "hide", "default_effort": "medium",
                "supported_efforts": ["low", "medium", "high", "max"], "priority": 2,
            },
        ]
    return {
        "schema_version": 1,
        "source": {"kind": "codex-bundled", "version": version, "artifact_sha256": raw_sha},
        "models": models,
    }


def _raw(models=None):
    if models is None:
        models = [
            {
                "slug": "gpt-6.2-astra", "visibility": "list", "default_reasoning_level": "low",
                "supported_reasoning_levels": [{"effort": "high", "description": "h"}, {"effort": "low", "description": "l"}],
                "priority": 2, "description": "private metadata", "model_messages": "ignored",
            },
            {
                "slug": "gpt-6.3-astra", "visibility": "hide", "default_reasoning_level": "medium",
                "supported_reasoning_levels": [
                    {"effort": "persistent", "description": "p"}, {"effort": "medium", "description": "m"},
                    {"effort": "low", "description": "l"},
                ],
                "priority": 1,
            },
        ]
    return json.dumps({"models": models}).encode("utf-8")


class ModelCatalogTests(unittest.TestCase):
    def test_bundled_catalog_shape_and_selection_invariants(self):
        catalog = load_bundled_catalog()
        self.assertEqual(catalog.source.kind, "codex-bundled")
        self.assertRegex(catalog.source.version, r"^[0-9A-Za-z][0-9A-Za-z._+-]{0,63}$")
        self.assertRegex(catalog.source.artifact_sha256, r"^[0-9a-f]{64}$")
        self.assertTrue(1 <= len(catalog.models) <= 512)
        parsed = json.loads(model_catalog._bundled_catalog_bytes())
        self.assertEqual(set(parsed), {"schema_version", "source", "models"})
        self.assertEqual(set(parsed["source"]), {"kind", "version", "artifact_sha256"})
        for entry in parsed["models"]:
            self.assertTrue(set(entry) <= {
                "id", "visibility", "default_effort", "supported_efforts", "priority",
            })
        visible = visible_models(catalog)
        self.assertTrue(visible)
        self.assertTrue(all(model.visibility == "list" for model in visible))
        expected = sorted(
            (model for model in catalog.models if model.visibility == "list"),
            key=lambda model: (
                model.priority is None,
                model.priority if model.priority is not None else 0,
                model.id,
            ),
        )
        self.assertEqual(visible, expected)
        hidden = visible_models(catalog, include_hidden=True)
        self.assertEqual(len(hidden), len(catalog.models))
        self.assertEqual(parse_model_catalog(render_model_catalog(catalog).encode("utf-8")), catalog)

    def test_frozen_upstream_fixture_projection_is_exact(self):
        raw = UPSTREAM_FIXTURE.read_bytes()
        self.assertEqual(
            hashlib.sha256(raw).hexdigest(),
            "a8ada971410fbdaa906ca0901b60cb00bf9251746b18de27db2989286a3635b9",
        )
        catalog = normalize_codex_catalog(raw, codex_version="0.178.0")
        self.assertEqual(catalog.source.artifact_sha256, hashlib.sha256(raw).hexdigest())
        self.assertEqual(catalog_payload(catalog), {
            "schema_version": 1,
            "source": {
                "kind": "codex-bundled", "version": "0.178.0",
                "artifact_sha256": "a8ada971410fbdaa906ca0901b60cb00bf9251746b18de27db2989286a3635b9",
            },
            "models": [
                {
                    "id": "gpt-6.2-astra", "visibility": "list", "default_effort": "low",
                    "supported_efforts": ["low", "high"], "priority": 2,
                },
                {
                    "id": "gpt-6.3-astra", "visibility": "hide", "default_effort": "medium",
                    "supported_efforts": ["low", "medium", "persistent"], "priority": 1,
                },
            ],
        })

    def test_parse_rejects_malformed_catalog_entries_without_leaking_values(self):
        base = _catalog()
        invalid_cases = []
        invalid_cases.append({**base, "schema_version": 2})
        invalid_cases.append({**base, "extra": "secret-top-level"})
        invalid_cases.append({
            **base, "source": {**base["source"], "kind": "secret-kind"},
        })
        invalid_cases.append({
            **base, "source": {**base["source"], "artifact_sha256": "secret-sha"},
        })
        invalid_cases.append({**base, "models": []})
        invalid_cases.append({**base, "models": [base["models"][0], base["models"][0]]})
        invalid_cases.append({
            **base, "models": [{**base["models"][0], "id": "secret model"}],
        })
        invalid_cases.append({
            **base, "models": [{**base["models"][0], "visibility": "secret-visibility"}],
        })
        invalid_cases.append({
            **base, "models": [{**base["models"][0], "default_effort": "max"}],
        })
        invalid_cases.append({
            **base, "models": [{**base["models"][0], "supported_efforts": ["high", "high"]}],
        })
        invalid_cases.append({
            **base, "models": [{**base["models"][0], "supported_efforts": ["High"]}],
        })
        invalid_cases.append({
            **base, "models": [{**base["models"][0], "priority": True}],
        })
        invalid_cases.append({
            **base, "models": [{**base["models"][0], "extra": "secret-entry"}],
        })
        for payload in invalid_cases:
            with self.subTest(payload=payload):
                with self.assertRaises(ValueError) as error:
                    parse_model_catalog(json.dumps(payload).encode("utf-8"))
                message = str(error.exception)
                self.assertIn("Invalid model catalog", message)
                for secret in ("secret-", "High", "max"):
                    self.assertNotIn(secret, message)

        for data, message in (
            (b"", "empty"),
            (b"{not json", "valid JSON"),
            (b"{", "valid JSON"),
            (b"\xff", "valid UTF-8"),
        ):
            with self.subTest(data=data), self.assertRaisesRegex(ValueError, message):
                parse_model_catalog(data)
        with patch("babojubus.prepare.model_catalog.MAX_CATALOG_BYTES", 10), \
                self.assertRaisesRegex(ValueError, "allowed size"):
            parse_model_catalog(b"x" * 11)
        with self.assertRaisesRegex(ValueError, "duplicate JSON key"):
            parse_model_catalog(
                b'{"schema_version":1,"schema_version":1,"source":'
                b'{"kind":"codex-bundled","version":"1","artifact_sha256":"' + b"0" * 64 + b'"},"models":[]}',
            )

    def test_normalize_projects_orders_and_rejects_bad_raw_catalogs(self):
        raw = _raw()
        catalog = normalize_codex_catalog(raw, codex_version="9.9.9")
        self.assertEqual(catalog.source.artifact_sha256, hashlib.sha256(raw).hexdigest())
        self.assertEqual([model.id for model in catalog.models], ["gpt-6.2-astra", "gpt-6.3-astra"])
        self.assertEqual(catalog.models[0].supported_efforts, ("low", "high"))
        self.assertEqual(catalog.models[1].supported_efforts, ("low", "medium", "persistent"))
        payload = catalog_payload(catalog)
        self.assertEqual(set(payload), {"schema_version", "source", "models"})
        self.assertEqual(set(payload["models"][0]), {
            "id", "visibility", "default_effort", "supported_efforts", "priority",
        })
        self.assertNotIn("description", json.dumps(payload))

        for bad in (
            _raw([]),
            b'{"models": {}}',
            b"not json",
            b"\xff",
            _raw([{"slug": "a", "visibility": "unknown", "default_reasoning_level": "low",
                   "supported_reasoning_levels": [{"effort": "low"}]}]),
            _raw([{"slug": "a", "visibility": "list", "default_reasoning_level": "high",
                   "supported_reasoning_levels": [{"effort": "low"}]}]),
            _raw([{"slug": "a", "visibility": "list", "default_reasoning_level": "low",
                   "supported_reasoning_levels": [{"effort": "low"}]},
                  {"slug": "a", "visibility": "list", "default_reasoning_level": "low",
                   "supported_reasoning_levels": [{"effort": "low"}]}]),
            _raw([{"slug": "a", "visibility": "list", "default_reasoning_level": "low",
                   "supported_reasoning_levels": [{"effort": "low"}], "priority": True}]),
            _raw([{"slug": "a", "visibility": "list", "default_reasoning_level": "low",
                   "supported_reasoning_levels": []}]),
        ):
            with self.subTest(bad=bad[:120]), self.assertRaises(ValueError):
                normalize_codex_catalog(bad, codex_version="9.9.9")

        with self.assertRaisesRegex(ValueError, "missing or unreadable"):
            with patch("babojubus.prepare.model_catalog._bundled_catalog_bytes", side_effect=OSError):
                load_bundled_catalog()
        with self.assertRaisesRegex(ValueError, "bundled Codex model catalog is invalid"):
            with patch("babojubus.prepare.model_catalog._bundled_catalog_bytes", return_value=b"not json"):
                load_bundled_catalog()
        class Resource:
            def joinpath(self, name):
                self.name = name
                return self

            def open(self, mode):
                self.mode = mode
                return io.BytesIO(b"x" * 11)

        resource = Resource()
        with patch("babojubus.prepare.model_catalog.files", return_value=resource), \
                patch("babojubus.prepare.model_catalog.MAX_CATALOG_BYTES", 10), \
                self.assertRaisesRegex(ValueError, "allowed size of 10 bytes"):
            load_bundled_catalog()
        self.assertEqual(resource.mode, "rb")

    def test_selection_rules_for_direct_profile_hidden_and_unknown_requests(self):
        catalog = parse_model_catalog(json.dumps(_catalog()).encode("utf-8"))
        self.assertEqual(
            validate_model_selection(catalog, "alpha"),
            ("alpha", "low"),
        )
        self.assertEqual(
            validate_model_selection(catalog, "alpha", effort="high"),
            ("alpha", "high"),
        )
        with self.assertRaisesRegex(ValueError, "valid efforts: low, high"):
            validate_model_selection(catalog, "alpha", effort="max")
        with self.assertRaisesRegex(ValueError, "hidden in catalog codex-bundled 9.9.9"):
            validate_model_selection(catalog, "hidden")
        with self.assertRaisesRegex(ValueError, "Unknown model 'missing'"):
            validate_model_selection(catalog, "missing")

        legacy_catalog = parse_model_catalog(json.dumps(_catalog([
            {"id": "gpt-6.3-astra", "visibility": "list", "default_effort": "low",
             "supported_efforts": ["low", "medium", "high", "xhigh", "max", "ultra", "persistent"]},
            {"id": "limited", "visibility": "list", "default_effort": "low",
             "supported_efforts": ["low", "high", "xhigh"]},
            {"id": "hidden", "visibility": "hide", "default_effort": "low",
             "supported_efforts": ["low", "high", "max"]},
        ])).encode("utf-8"))
        validate_profile_selection(legacy_catalog, "limited", "xhigh")
        validate_profile_selection(legacy_catalog, "limited", "high")
        with self.assertRaisesRegex(ValueError, "valid efforts: low, high, xhigh"):
            validate_profile_selection(legacy_catalog, "limited", "medium")
        with self.assertRaisesRegex(ValueError, "valid efforts: low, high, xhigh"):
            validate_profile_selection(legacy_catalog, "limited", "persistent")
        validate_profile_selection(legacy_catalog, "unknown-custom-model", "future_effort")
        validate_profile_selection(legacy_catalog, "hidden", "max")
        with self.assertRaisesRegex(ValueError, "valid efforts: low, high, max"):
            validate_profile_selection(legacy_catalog, "hidden", "persistent")

        with self.assertRaisesRegex(ValueError, "packaging error.*missing-builtin"):
            validate_profile_selection(legacy_catalog, "missing-builtin", "high", builtin_profile="reviewer")
        with self.assertRaisesRegex(ValueError, "packaging error.*limited"):
            validate_profile_selection(legacy_catalog, "limited", "medium", builtin_profile="reviewer")

    def test_bounded_catalog_reads_stop_at_limit_plus_one(self):
        class TrackingStream:
            def __init__(self, data):
                self.data = data
                self.offset = 0
                self.largest = 0

            def read(self, size=-1):
                self.largest = max(self.largest, size)
                if self.offset >= len(self.data):
                    return b""
                end = min(len(self.data), self.offset + size)
                chunk = self.data[self.offset:end]
                self.offset = end
                return chunk

        stream = TrackingStream(b"x" * 100)
        with self.assertRaisesRegex(ValueError, "allowed size of 10 bytes"):
            read_bounded_stream(stream, limit=10)
        self.assertLessEqual(stream.largest, 11)
        self.assertLessEqual(stream.offset, 11)
        self.assertEqual(read_bounded_stream(TrackingStream(b"short"), limit=10), b"short")
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "raw.json"
            path.write_bytes(b"x" * 100)
            with self.assertRaisesRegex(ValueError, "allowed size of 10 bytes"):
                read_bounded_file(path, limit=10)
        with patch("babojubus.prepare.model_catalog.MAX_CATALOG_BYTES", 10), \
                self.assertRaisesRegex(ValueError, "allowed size of 10 bytes"):
            read_bounded_stream(TrackingStream(b"x" * 11))
        self.assertGreater(MAX_CATALOG_BYTES, 10)

    def test_catalog_limits_accept_the_maximum_and_reject_one_more(self):
        def entry(name="m", efforts=1, priority=0):
            levels = [f"e{index}" for index in range(efforts)]
            return {"id": name, "visibility": "list", "default_effort": "e0", "supported_efforts": levels,
                    "priority": priority}

        def raw(entry):
            return {"slug": entry["id"], "visibility": entry["visibility"], "priority": entry["priority"],
                    "default_reasoning_level": entry["default_effort"],
                    "supported_reasoning_levels": [{"effort": effort} for effort in entry["supported_efforts"]]}

        def readers(models):
            yield lambda: parse_model_catalog(json.dumps(_catalog(models)).encode("utf-8"))
            yield lambda: normalize_codex_catalog(_raw([raw(model) for model in models]), codex_version="9.9.9")

        for limit, at, over in (
            ("models", *([entry(f"m{index}") for index in range(count)] for count in (512, 513))),
            ("efforts", [entry(efforts=64)], [entry(efforts=65)]),
            ("priority", [entry(priority=10000)], [entry(priority=10001)]),
        ):
            with self.subTest(limit=limit):
                for read in readers(at):
                    self.assertEqual(len(read().models), len(at))
                for read in readers(over):
                    self.assertRaises(ValueError, read)

        size = 8 * 1024 * 1024
        document = json.dumps(_catalog()).encode("utf-8")
        self.assertEqual(len(parse_model_catalog(read_bounded_stream(io.BytesIO(document.ljust(size)))).models), 2)
        self.assertEqual(len(normalize_codex_catalog(_raw().ljust(size), codex_version="9.9.9").models), 2)
        for read in (
            lambda: read_bounded_stream(io.BytesIO(document.ljust(size + 1))),
            lambda: parse_model_catalog(document.ljust(size + 1)),
            lambda: normalize_codex_catalog(_raw().ljust(size + 1), codex_version="9.9.9"),
        ):
            with self.assertRaisesRegex(ValueError, "exceeds the allowed size"):
                read()

    def test_update_script_semantic_noop_check_and_failure_safety(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            raw_path = root / "raw.json"
            out_path = root / "catalog.json"
            raw_path.write_bytes(_raw())
            result = subprocess.run(
                [sys.executable, str(SCRIPT), "--codex-version", "9.9.9", "--raw", str(raw_path),
                 "--output", str(out_path)],
                cwd=REPO_ROOT, capture_output=True, text=True,
            )
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertIn("Updated", result.stdout)
            initial = out_path.read_bytes()
            catalog = parse_model_catalog(initial)
            self.assertEqual(catalog.source.version, "9.9.9")
            self.assertEqual(catalog.source.artifact_sha256, hashlib.sha256(raw_path.read_bytes()).hexdigest())

            raw_path.write_bytes(json.dumps({
                "etag": "ignored",
                "models": list(reversed(json.loads(raw_path.read_text())["models"])),
            }).encode("utf-8"))
            replay = subprocess.run(
                [sys.executable, str(SCRIPT), "--codex-version", "9.9.10", "--raw", str(raw_path),
                 "--output", str(out_path)],
                cwd=REPO_ROOT, capture_output=True, text=True,
            )
            self.assertEqual(replay.returncode, 0, replay.stderr)
            self.assertIn("No semantic", replay.stdout)
            self.assertEqual(out_path.read_bytes(), initial)

            raw_path.write_bytes(_raw([
                {"slug": "new-model", "visibility": "list", "default_reasoning_level": "low",
                 "supported_reasoning_levels": [{"effort": "low"}, {"effort": "high"}]},
            ]))
            check = subprocess.run(
                [sys.executable, str(SCRIPT), "--codex-version", "9.9.10", "--raw", str(raw_path),
                 "--output", str(out_path), "--check"],
                cwd=REPO_ROOT, capture_output=True, text=True,
            )
            self.assertEqual(check.returncode, 1, check.stderr)
            self.assertEqual(out_path.read_bytes(), initial)

            bad_checksum = subprocess.run(
                [sys.executable, str(SCRIPT), "--codex-version", "9.9.10", "--raw", str(raw_path),
                 "--expected-raw-sha256", "0" * 64, "--output", str(out_path)],
                cwd=REPO_ROOT, capture_output=True, text=True,
            )
            self.assertEqual(bad_checksum.returncode, 2)
            self.assertIn("does not match", bad_checksum.stderr)
            self.assertEqual(out_path.read_bytes(), initial)

            bad_input = subprocess.run(
                [sys.executable, str(SCRIPT), "--codex-version", "9.9.10", "--raw", str(SCRIPT),
                 "--output", str(out_path)],
                cwd=REPO_ROOT, capture_output=True, text=True,
            )
            self.assertEqual(bad_input.returncode, 2)
            self.assertEqual(out_path.read_bytes(), initial)

    def test_apply_proposed_catalog_requires_one_private_regular_file(self):
        bundled = load_bundled_catalog()
        bundled_bytes = (REPO_ROOT / "babojubus" / "codex_models.json").read_bytes()
        changed_payload = catalog_payload(bundled)
        changed_payload["models"][0]["visibility"] = (
            "list" if changed_payload["models"][0]["visibility"] == "hide" else "hide"
        )
        changed_bytes = json.dumps(changed_payload, indent=4).encode("utf-8")
        rendered = render_model_catalog(parse_model_catalog(changed_bytes)).encode("utf-8")
        identical_payload = catalog_payload(bundled)
        identical_payload["source"].update(version="0.0.0-source-only", artifact_sha256="f" * 64)

        def run_case(name, setup, expect_success):
            with self.subTest(case=name), tempfile.TemporaryDirectory() as tmp:
                root = Path(tmp)
                work = root / "checkout"
                (work / "babojubus").mkdir(parents=True)
                destination = work / "babojubus" / "codex_models.json"
                destination.write_bytes(bundled_bytes)
                unrelated = work / "babojubus" / "unrelated.txt"
                unrelated.write_bytes(b"keep\n")
                proposed = root / "proposed"
                proposed.mkdir(mode=0o700)
                setup(root, proposed)
                result = subprocess.run(
                    [sys.executable, "-I", str(APPLY_SCRIPT), str(proposed)],
                    cwd=work, capture_output=True, text=True,
                )
                if expect_success:
                    self.assertEqual(result.returncode, 0, result.stderr)
                    self.assertEqual(destination.read_bytes(), rendered)
                    files = sorted(path.relative_to(work).as_posix() for path in work.rglob("*") if path.is_file())
                    self.assertEqual(files, ["babojubus/codex_models.json", "babojubus/unrelated.txt"])
                else:
                    self.assertNotEqual(result.returncode, 0)
                    self.assertEqual(destination.read_bytes(), bundled_bytes)
                self.assertEqual(unrelated.read_bytes(), b"keep\n")

        def file(data):
            return lambda root, directory: (directory / "codex_models.json").write_bytes(data)

        def with_extra(relative, data):
            def setup(root, directory):
                (directory / "codex_models.json").write_bytes(changed_bytes)
                path = directory / relative
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_bytes(data)
            return setup

        def special(kind):
            def setup(root, directory):
                path = directory / "codex_models.json"
                if kind in ("symlink", "hardlink"):
                    target = root / "outside.json"
                    target.write_bytes(changed_bytes)
                    (path.symlink_to if kind == "symlink" else path.hardlink_to)(target)
                elif kind == "fifo":
                    os.mkfifo(path)
                elif kind == "directory":
                    path.mkdir()
                elif kind == "oversized":
                    with path.open("wb") as handle:
                        handle.truncate(MAX_CATALOG_BYTES + 1)
                elif kind == "not private":
                    directory.chmod(0o755)
                    path.write_bytes(changed_bytes)
            return setup

        run_case("semantic change", file(changed_bytes), True)
        run_case("invalid JSON", file(b"{not json"), False)
        run_case("semantically identical", file(json.dumps(identical_payload).encode("utf-8")), False)
        run_case("empty directory", lambda root, directory: None, False)
        for name, relative, data in (
            ("extra file", "other.json", b"{}"),
            ("nested file", "nested/codex_models.json", changed_bytes),
        ):
            run_case(name, with_extra(relative, data), False)
        for kind in ("symlink", "hardlink", "fifo", "directory", "oversized", "not private"):
            run_case(kind, special(kind), False)

        with tempfile.TemporaryDirectory() as tmp:
            proposed = Path(tmp) / "proposed"
            proposed.mkdir(mode=0o700)
            for arguments in ([], [str(proposed), str(proposed)]):
                result = subprocess.run(
                    [sys.executable, "-I", str(APPLY_SCRIPT), *arguments],
                    cwd=tmp, capture_output=True, text=True,
                )
                self.assertNotEqual(result.returncode, 0)

    def test_profile_catalog_effort_tokens_are_bounded_not_enums(self):
        self.assertEqual(
            ModelRecord(id="m", visibility="list", default_effort="persistent", supported_efforts=("persistent",)).model_dump(),
            {"id": "m", "visibility": "list", "default_effort": "persistent",
             "supported_efforts": ("persistent",), "priority": None},
        )
        for effort in ("High", "1low", "", "a" * 33, "low space"):
            with self.subTest(effort=effort), self.assertRaises(ValidationError):
                ModelRecord(id="m", visibility="list", default_effort=effort, supported_efforts=(effort,))


if __name__ == "__main__":
    unittest.main()
