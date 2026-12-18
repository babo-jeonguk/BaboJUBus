"""Read a local file within a caller-supplied byte limit."""

from pathlib import Path


_CHUNK_BYTES = 64 * 1024


def read_bytes(path: Path, limit: int, message: str) -> bytes:
    if limit < 0:
        raise ValueError(message)
    chunks: list[bytes] = []
    total = 0
    with path.open("rb", buffering=0) as handle:
        while True:
            chunk = handle.read(min(_CHUNK_BYTES, limit + 1 - total))
            if not chunk:
                break
            total += len(chunk)
            if total > limit:
                raise ValueError(message)
            chunks.append(chunk)
    return b"".join(chunks)


def read_text(path: Path, limit: int, message: str) -> str:
    return read_bytes(path, limit, message).decode("utf-8")
