#!/usr/bin/env python3
"""Apply exactly one proposed Codex model catalog artifact when semantics change."""

import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from babojubus.core.model_catalog import (  # noqa: E402
    load_bundled_catalog,
    parse_model_catalog,
    read_bounded_file,
    semantic_model_records,
)


def main() -> int:
    proposed_matches = list(Path("proposed").rglob("codex_models.json"))
    if len(proposed_matches) != 1:
        raise SystemExit("Expected exactly one proposed codex_models.json artifact.")
    data = read_bounded_file(proposed_matches[0])
    proposed = parse_model_catalog(data)
    existing = load_bundled_catalog()
    if semantic_model_records(proposed) == semantic_model_records(existing):
        raise SystemExit("Proposed catalog has no semantic model change.")
    Path("babojubus/codex_models.json").write_bytes(data)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
