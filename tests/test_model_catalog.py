import hashlib
import json
import os
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from pydantic import ValidationError

from babojubus import model_catalog
from babojubus.model_catalog import (
    CatalogSource,
    ModelCatalog,
    ModelRecord,
    catalog_payload,
    load_bundled_catalog,
    normalize_codex_catalog,
    parse_model_catalog,
    render_model_catalog,
    semantic_model_records,
    validate_legacy_role_selection,
    validate_model_selection,
    validate_profile_selection,
    visible_models,
)


REPO_ROOT = Path(__file__).resolve().parent.parent
SCRIPT = REPO_ROOT / "scripts" / "update_codex_models.py"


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
    def test_bundled_catalog_is_valid_and_only_projects_public_fields(self):
        catalog = load_bundled_catalog()
        self.assertEqual(catalog.source.kind, "codex-bundled")
        self.assertEqual(catalog.source.version, "0.178.0")
        self.assertEqual(len(catalog.models), 15)
        self.assertEqual(catalog.source.artifact_sha256, "64d913c365e4aeceadf0e7325df540e98b3bf926237c77e2304c54c03685fcac")
        raw = model_catalog._bundled_catalog_bytes()
        self.assertNotIn(b"model_messages", raw)
        self.assertNotIn(b"identity", raw)
        self.assertNotIn(b"etag", raw)
        self.assertNotIn(b"fetched_at", raw)
        self.assertNotIn(b"/home/", raw)
        visible = visible_models(catalog)
        self.assertEqual(len(visible), 12)
        self.assertTrue(all(model.visibility == "list" for model in visible))
        self.assertIn("gpt-6.2-astra", [model.id for model in visible])
        self.assertIn("gpt-5.5", [model.id for model in visible])
        self.assertNotIn("codex-auto-review", [model.id for model in visible])
        self.assertEqual(visible[0].id, "gpt-6.3-astra")
        hidden = visible_models(catalog, include_hidden=True)
        self.assertEqual(len(hidden), 15)
        self.assertEqual(
            next(model for model in catalog.models if model.id == "gpt-6.3-astra").supported_efforts,
            ("low", "medium", "high", "xhigh", "max", "ultra", "persistent"),
        )
        self.assertNotIn(
            "persistent",
            next(model for model in catalog.models if model.id == "gpt-6.2-astra").supported_efforts,
        )
        self.assertEqual(parse_model_catalog(render_model_catalog(catalog).encode("utf-8")), catalog)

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
        with patch("babojubus.model_catalog.MAX_CATALOG_BYTES", 10), \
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
            with patch("babojubus.model_catalog._bundled_catalog_bytes", side_effect=OSError):
                load_bundled_catalog()
        with self.assertRaisesRegex(ValueError, "bundled Codex model catalog is invalid"):
            with patch("babojubus.model_catalog._bundled_catalog_bytes", return_value=b"not json"):
                load_bundled_catalog()

    def test_selection_rules_for_direct_legacy_profile_hidden_and_unknown_requests(self):
        catalog = parse_model_catalog(json.dumps(_catalog()).encode("utf-8"))
        self.assertEqual(
            validate_model_selection(catalog, "alpha"),
            ("reviewer", "alpha", "low"),
        )
        self.assertEqual(
            validate_model_selection(catalog, "alpha", effort="high", role="analyst"),
            ("analyst", "alpha", "high"),
        )
        with self.assertRaisesRegex(ValueError, "valid efforts: low, high"):
            validate_model_selection(catalog, "alpha", effort="max")
        with self.assertRaisesRegex(ValueError, "hidden in catalog codex-bundled 9.9.9"):
            validate_model_selection(catalog, "hidden")
        with self.assertRaisesRegex(ValueError, "Unknown model 'missing'"):
            validate_model_selection(catalog, "missing")

        self.assertEqual(validate_legacy_role_selection(catalog, role="reviewer"), ("reviewer", "gpt-6.3-astra", "high"))
        self.assertEqual(
            validate_legacy_role_selection(catalog, role="reviewer", effort="medium"),
            ("reviewer", "gpt-6.3-astra", "medium"),
        )
        with self.assertRaisesRegex(ValueError, "Default model 'gpt-6.3-astra' is missing"):
            validate_legacy_role_selection(catalog, role="reviewer", effort="low")

        real = load_bundled_catalog()
        self.assertEqual(
            validate_legacy_role_selection(real, role="analyst", effort="low"),
            ("analyst", "gpt-6.3-astra", "low"),
        )
        with self.assertRaisesRegex(ValueError, "valid efforts: low, medium, high, xhigh, max, ultra, persistent"):
            validate_legacy_role_selection(real, role="reviewer", effort="bogus")
        validate_profile_selection(real, "gpt-6.2-astra", "max")
        validate_profile_selection(real, "gpt-5.5", "medium")
        validate_profile_selection(real, "gpt-5.6-sol", "max")
        with self.assertRaisesRegex(ValueError, "Unsupported effort 'persistent'"):
            validate_profile_selection(real, "gpt-5.5", "persistent")
        validate_profile_selection(real, "unknown-custom-model", "future_effort")
        validate_profile_selection(real, "codex-auto-review", "max")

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
