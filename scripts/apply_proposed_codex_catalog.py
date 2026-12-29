#!/usr/bin/env python3
"""Apply exactly one proposed Codex model catalog artifact when semantics change."""

import os
import stat
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from babojubus.prepare.model_catalog import (  # noqa: E402
    MAX_CATALOG_BYTES,
    load_bundled_catalog,
    parse_model_catalog,
    read_bounded_stream,
    render_model_catalog,
    semantic_model_records,
)


def read_proposed(directory: str) -> bytes:
    dir_fd = os.open(directory, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        info = os.fstat(dir_fd)
        if not stat.S_ISDIR(info.st_mode) or info.st_uid != os.geteuid() or info.st_mode & 0o077:
            raise ValueError("Proposed catalog directory must be private and owned by the current user.")
        if sorted(os.listdir(dir_fd)) != ["codex_models.json"]:
            raise ValueError("Proposed catalog directory must contain only codex_models.json.")
        file_fd = os.open("codex_models.json", os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=dir_fd)
        with os.fdopen(file_fd, "rb") as handle:
            info = os.fstat(handle.fileno())
            if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1 or info.st_size > MAX_CATALOG_BYTES:
                raise ValueError("Proposed catalog must be a regular single-link file within the size limit.")
            return read_bounded_stream(handle)
    finally:
        os.close(dir_fd)


def main() -> int:
    if len(sys.argv) != 2:
        print("Usage: apply_proposed_codex_catalog.py DIRECTORY", file=sys.stderr)
        return 2
    try:
        proposed = parse_model_catalog(read_proposed(sys.argv[1]))
        existing = load_bundled_catalog()
    except OSError as error:
        print(f"Cannot read proposed catalog: {error.strerror or error}.", file=sys.stderr)
        return 2
    except ValueError as error:
        print(error, file=sys.stderr)
        return 2
    if semantic_model_records(proposed) == semantic_model_records(existing):
        print("Proposed catalog has no semantic model change.", file=sys.stderr)
        return 1
    Path("babojubus/codex_models.json").write_text(render_model_catalog(proposed), encoding="utf-8")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
