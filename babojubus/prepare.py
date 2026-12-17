import os
import re
import stat
import subprocess
import tempfile
from pathlib import Path

from pydantic import TypeAdapter

from .queue import Instruction, Task, validate_path


DIFF_ARTIFACT = ".dot-bridge/diff.patch"
_DIFF_MISMATCH = "Git diff did not match the selected regular files."
_instruction_adapter = TypeAdapter(Instruction)


def _regular_entry(output: bytes, path: str, oid_length: int) -> tuple[bytes, bytes] | None:
    if not output:
        return None
    record, end, trailing = output.partition(b"\0")
    metadata, tab, filename = record.partition(b"\t")
    fields = metadata.split(b" ")
    if (
        end and not trailing and tab and filename == path.encode()
        and len(fields) == 3 and fields[0] in (b"100644", b"100755") and fields[1] == b"blob"
        and len(fields[2]) == oid_length and re.fullmatch(rb"[0-9a-f]+", fields[2])
    ):
        return fields[0], fields[2]
    raise ValueError(f"Expected an exact regular Git file at {path}.")


def _selected_patch(output: bytes, expected: dict[bytes, bytes]) -> str:
    if not expected:
        if output:
            raise ValueError(_DIFF_MISMATCH)
        return ""
    offset = 0
    remaining = expected.copy()
    while remaining:
        metadata_end = output.find(b"\0", offset)
        path_end = output.find(b"\0", metadata_end + 1)
        if metadata_end < 0 or path_end < 0:
            raise ValueError(_DIFF_MISMATCH)
        metadata = output[offset:metadata_end]
        path = output[metadata_end + 1:path_end]
        if remaining.pop(path, None) != metadata:
            raise ValueError(_DIFF_MISMATCH)
        offset = path_end + 1
    if not output.startswith(b"\0diff --git ", offset):
        raise ValueError(_DIFF_MISMATCH)
    return output[offset + 1:].decode("utf-8")


def prepare_task(repo: Path, role: str, project: str, effort: str, instruction: Path,
                 base: str, head: str, includes: list[str], *, attachments: list[str] | None = None) -> Task:
    """Build a snapshot task from selected committed Git files, a scoped diff, and explicit local text files."""

    # Match the shared-workspace ref lookups. Keep Git config local to the repository.
    env = {k: os.environ[k] for k in ("PATH", "SYSTEMROOT", "TEMP", "TMP") if k in os.environ}
    env.update(GIT_CONFIG_GLOBAL=os.devnull, GIT_CONFIG_NOSYSTEM="1", GIT_TERMINAL_PROMPT="0")

    def git(*arguments: str) -> bytes:
        process = subprocess.run(
            ["git", "--no-replace-objects", "--literal-pathspecs", "-C", str(repo), *arguments],
            env=env, capture_output=True, timeout=30, check=False,
        )
        if process.returncode:
            raise ValueError(process.stderr.decode("utf-8", errors="replace").strip() or "Git command failed.")
        return process.stdout

    if not includes:
        raise ValueError("Include at least one Git file.")
    attachment_paths = []
    for attachment in attachments or ():
        destination, separator, source = attachment.partition("=")
        if not separator or not source:
            raise ValueError("Pass attachments as --artifact ARTIFACT_PATH=LOCAL_FILE.")
        attachment_paths.append((destination, Path(source)))

    allowed_paths = [*includes, DIFF_ARTIFACT, *(path for path, _ in attachment_paths)]
    if len(allowed_paths) != len(set(allowed_paths)):
        raise ValueError("Provide distinct file paths and leave the bridge's generated diff path free.")
    for path in allowed_paths:
        validate_path(path)
    text = _instruction_adapter.validate_python(instruction.read_bytes().decode("utf-8"))
    root = Path(git("rev-parse", "--show-toplevel").decode("utf-8").rstrip("\n")).resolve()
    if root != repo.resolve():
        raise ValueError("--repo must point to the Git worktree root.")
    base_sha = git("rev-parse", "--verify", "--end-of-options", f"{base}^{{commit}}").decode("ascii").strip()
    head_sha = git("rev-parse", "--verify", "--end-of-options", f"{head}^{{commit}}").decode("ascii").strip()

    absent = (b"000000", b"0" * len(head_sha))
    snapshots = {}
    expected = {}
    for path in includes:
        old, new = (
            _regular_entry(git("ls-tree", "--full-tree", "-z", revision, "--", path), path, len(revision))
            for revision in (base_sha, head_sha)
        )
        if old is None and new is None:
            raise ValueError(f"Expected a Git file at {path} in the base or head commit.")
        if new is not None:
            snapshots[path] = new[1]
        if old != new:
            old_mode, old_oid = old or absent
            new_mode, new_oid = new or absent
            status = b"A" if old is None else b"D" if new is None else b"M"
            expected[path.encode()] = b":" + b" ".join((old_mode, new_mode, old_oid, new_oid, status))

    patch = _selected_patch(git(
        "diff", "--patch-with-raw", "-z", "--no-abbrev", "--no-renames", "--no-ext-diff", "--no-textconv",
        "--no-color", "--no-relative", "--src-prefix=a/", "--dst-prefix=b/", base_sha, head_sha, "--", *includes,
    ), expected)
    artifacts = {path: git("cat-file", "blob", oid.decode("ascii")).decode("utf-8") for path, oid in snapshots.items()}
    artifacts[DIFF_ARTIFACT] = f"Base commit {base_sha}\nHead commit {head_sha}\n" + (f"\n{patch}" if patch else "")
    for path, source in attachment_paths:
        artifacts[path] = source.read_text(encoding="utf-8")
    return Task(
        role=role, project=project, effort=effort, instruction=text,
        allowed_paths=allowed_paths, artifacts=artifacts,
    )


def save_workspace(task: Task) -> dict[str, str]:
    """Keep the private workspace available for inspection and subsequent submission."""
    if os.name != "posix":
        raise ValueError("Private workspaces require POSIX permissions. Use WSL or prepare to stdout.")
    work = Path(tempfile.mkdtemp(prefix="babojubus-")).resolve()
    path = work / "task-1.json"
    try:
        work.chmod(0o700)
        with open(path, "x", encoding="utf-8", opener=lambda p, flags: os.open(p, flags, 0o600)) as file:
            os.fchmod(file.fileno(), 0o600)
            if stat.S_IMODE(os.fstat(file.fileno()).st_mode) != 0o600:
                raise OSError("Could not secure the prepared task file.")
            file.write(task.model_dump_json(indent=2) + "\n")
    except OSError:
        path.unlink(missing_ok=True)
        work.rmdir()
        raise
    return {"work": str(work), "task": str(path)}
