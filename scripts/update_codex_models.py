#!/usr/bin/env python3
"""Regenerate the bundled Codex model catalog from `codex debug models --bundled` JSON."""

import argparse
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from babojubus.prepare.model_catalog import (  # noqa: E402
    normalize_codex_catalog,
    parse_model_catalog,
    read_bounded_file,
    read_bounded_stream,
    render_model_catalog,
    semantic_model_records,
)


def update_catalog(raw: bytes, *, codex_version: str, output: Path, check: bool = False) -> bool:
    """Write a changed catalog; return True when a semantic update is needed/was written."""
    catalog = normalize_codex_catalog(raw, codex_version=codex_version)
    if output.exists():
        try:
            existing = parse_model_catalog(read_bounded_file(output))
        except ValueError as error:
            raise ValueError(f"Existing model catalog is invalid: {error}") from None
        if semantic_model_records(existing) == semantic_model_records(catalog):
            return False
    if not check:
        rendered = render_model_catalog(catalog)
        output.parent.mkdir(parents=True, exist_ok=True)
        temporary = output.with_name(f".{output.name}.tmp")
        temporary.write_text(rendered, encoding="utf-8")
        temporary.replace(output)
    return True


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--codex-version", required=True, help="Codex CLI version used to render the raw catalog")
    parser.add_argument("--raw", type=Path, help="Path to `codex debug models --bundled` JSON; defaults to stdin")
    parser.add_argument(
        "--expected-raw-sha256", default=None,
        help="Optional expected SHA-256 of the raw catalog artifact; mismatch fails without writing",
    )
    parser.add_argument(
        "--output", type=Path, default=ROOT / "babojubus" / "codex_models.json",
        help="Normalized catalog output path",
    )
    parser.add_argument(
        "--check", action="store_true", help="Exit 1 if a semantic catalog change is needed without writing",
    )
    args = parser.parse_args()
    try:
        raw = (
            read_bounded_file(args.raw)
            if args.raw is not None
            else read_bounded_stream(sys.stdin.buffer)
        )
        if args.expected_raw_sha256 is not None:
            import hashlib
            actual = hashlib.sha256(raw).hexdigest()
            if actual != args.expected_raw_sha256:
                raise ValueError(
                    "Raw Codex model catalog SHA-256 does not match --expected-raw-sha256; catalog left unchanged.",
                )
        changed = update_catalog(raw, codex_version=args.codex_version, output=args.output, check=args.check)
    except ValueError as error:
        print(error, file=sys.stderr)
        return 2
    if args.check:
        if changed:
            print("Codex model catalog update required.")
            return 1
        print("Codex model catalog is up to date.")
        return 0
    print("Updated Codex model catalog." if changed else "No semantic model catalog changes.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
