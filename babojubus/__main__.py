import argparse
import asyncio
import json
import sqlite3
import subprocess
import sys
import time
from pathlib import Path
from typing import get_args

from ._encoding import MAX_TASK_BYTES
from ._storage import _Store
from ._subscriptions import EventSubscriptions
from .config import Config, resolve_config_path
from .dispatcher import Dispatcher
from .doctor import diagnose, render_text
from .errors import BridgeError
from .doorbell import Channel, Doorbell
from .manifest import create_manifest, load_approved_manifest
from .model_catalog import load_bundled_catalog, visible_models
from .prepare import GitSource, load_task_specs, prepare_task, prepare_tasks, require_private_workspace, save_workspace
from .queue import Queue, Task, parse_task_json, validate_batch_identity, validate_batch_submission
from .server import dispatcher_server, worker_server


_WIRE_CHUNK_BYTES = 64 * 1024


def _read_bounded_binary(stream, limit: int) -> bytes:
    chunks: list[bytes] = []
    total = 0
    while True:
        chunk = stream.read(min(_WIRE_CHUNK_BYTES, limit + 1 - total))
        if not chunk:
            break
        if total + len(chunk) > limit:
            raise ValueError("Task payload exceeds the allowed size.")
        chunks.append(chunk)
        total += len(chunk)
    return b"".join(chunks)


def _read_wire_source(source: str, limit: int) -> bytes:
    if source == "-":
        binary = getattr(sys.stdin, "buffer", None)
        if binary is not None:
            return _read_bounded_binary(binary, limit)
        chunks: list[bytes] = []
        total = 0
        while True:
            remaining = limit - total
            char_budget = min(_WIRE_CHUNK_BYTES, max(1, remaining // 4))
            piece = sys.stdin.read(char_budget)
            if not piece:
                break
            data = piece.encode("utf-8")
            if total + len(data) > limit:
                raise ValueError("Task payload exceeds the allowed size.")
            chunks.append(data)
            total += len(data)
        return b"".join(chunks)
    with Path(source).open("rb") as handle:
        return _read_bounded_binary(handle, limit)


def load_dispatch_tasks(args) -> list[Task]:
    sources = args.task or ["-"]
    validate_batch_identity(args.batch_id, len(sources))
    if sources.count("-") > 1:
        raise ValueError("Read at most one task from stdin.")
    if "-" in sources and hasattr(sys.stdin, "reconfigure"):
        sys.stdin.reconfigure(encoding="utf-8")
    tasks = [
        parse_task_json(_read_wire_source(source, MAX_TASK_BYTES))
        for source in sources
    ]
    validate_batch_submission(args.batch_id, tasks)
    return tasks


async def dispatch(args, dispatcher: Dispatcher, tasks: list[Task] | None = None):
    if tasks is None:
        tasks = load_dispatch_tasks(args)
    return await dispatcher.batch_send(args.batch_id, args.worker, tasks, channel=args.channel)


def error_json(code: str) -> str:
    return json.dumps({"error": {"code": code, "retryable": False}})


class Parser(argparse.ArgumentParser):
    def error(self, message):
        if "--json-errors" in sys.argv[1:]:
            self.exit(2, error_json("INVALID_ARGUMENTS") + "\n")
        super().error(message)


def main():
    parser = Parser(description="MCP task bridge and doorbell for read-only code reviews and design checks")
    parser.add_argument(
        "--config", default=None, metavar="PATH",
        help="Config file path (defaults to BABOJUBUS_CONFIG or the platform's per-user config path)",
    )
    parser.add_argument(
        "--profiles-file", default=None, metavar="PATH",
        help="Profiles catalog path (defaults to profiles.json beside the selected config)",
    )
    parser.add_argument("--json-errors", action="store_true", help="Emit structured CLI errors on stderr")
    commands = parser.add_subparsers(dest="command", required=True)
    doctor = commands.add_parser("doctor", help="Inspect local configuration without opening the queue")
    doctor.add_argument("--json", action="store_true", help="Print machine-readable checks")
    doctor.add_argument("--profiles", action="store_true", help="Also validate the profiles catalog without exposing values")
    models = commands.add_parser("models", help="List bundled Codex model/effort catalog without opening the queue")
    models.add_argument("--json", action="store_true", help="Print machine-readable catalog")
    models.add_argument("--include-hidden", action="store_true", help="Include hidden Codex models")
    commands.add_parser("dispatcher", help="Serve the local dispatcher tools on MCP stdio")
    worker = commands.add_parser("worker", help="Serve the worker tools over Streamable HTTP (loopback by default)")
    worker.add_argument("--port", type=int, default=8731)
    worker.add_argument(
        "--host", default="127.0.0.1",
        help="Bind address (default 127.0.0.1); bare IP or ASCII hostname. Non-loopback addresses require --oauth; put a TLS proxy in front.",
    )
    worker.add_argument("--oauth", action="store_true", help="Use the configured OAuth issuer instead of static tokens")
    submit = commands.add_parser("dispatch", help="Register task JSON and request a worker notification.")
    submit.add_argument("batch_id", help="Unique batch ID; reuse it if retrying the same submission")
    submit.add_argument("--worker", required=True)
    submit.add_argument("--task", action="append", metavar="FILE", help="Task JSON file, or - for stdin (default)")
    submit.add_argument(
        "--channel", choices=get_args(Channel), default="auto",
        help="Notification channel: auto (default), smtp, events, or none",
    )
    status_help = (
        "Read a batch's delivery state, progress, and review results "
        "(also expires stale claims globally and clears their progress)"
    )
    status = commands.add_parser("status", help=status_help, description=status_help)
    status.add_argument("batch_id")
    status.add_argument("--wait", type=int, default=0, metavar="SECONDS", help="Wait up to this long for task results")
    prepare = commands.add_parser("prepare", help="Prepare one or more local review tasks from selected committed Git files")
    prepare.add_argument("--output-workspace", action="store_true", help="Save private POSIX task files and print their paths as JSON")
    prepare.add_argument("--repo", type=Path, required=True)
    prepare.add_argument("--tasks-file", type=Path, help="Ordered JSON task specs; requires --output-workspace")
    prepare.add_argument("--project")
    prepare.add_argument("--profile", help="Named profile from profiles.json or a built-in profile")
    prepare.add_argument("--model", help="Listed Codex model ID; uses that model's catalog default effort unless --effort is given")
    prepare.add_argument("--effort", help="Reasoning effort ID validated against the selected model's Codex catalog entry; requires --model")
    prepare.add_argument("--instruction-file", type=Path)
    prepare.add_argument("--at", metavar="REF", help="Pin one existing commit as both base and head; excludes --base/--head")
    prepare.add_argument("--base", help="Base commit-ish for a comparison (required unless --at is used)")
    prepare.add_argument("--head", help="Head commit-ish for a comparison; defaults to HEAD with --base")
    prepare.add_argument("--include", action="append", metavar="FILE")
    prepare.add_argument(
        "--artifact", action="append", metavar="ARTIFACT_PATH=LOCAL_FILE",
        help="Attach an explicitly selected UTF-8 file, including an uncommitted review document",
    )
    manifest_cmd = commands.add_parser("manifest", help="Record approved bindings and task SHA-256 digests in a work manifest")
    manifest_cmd.add_argument("--work", type=Path, required=True)
    manifest_cmd.add_argument("--cli", required=True)
    manifest_cmd.add_argument("--batch-id", required=True)
    manifest_cmd.add_argument("--worker", required=True)
    manifest_cmd.add_argument("--channel", choices=get_args(Channel), default="auto")
    manifest_cmd.add_argument("--task", action="append", required=True, type=Path, metavar="FILE")
    submit = commands.add_parser("submit", help="Validate an approved manifest and dispatch its ordered tasks")
    submit.add_argument("batch_id")
    submit.add_argument("--worker", required=True)
    submit.add_argument("--channel", choices=get_args(Channel), default="auto")
    submit.add_argument("--cli", required=True)
    submit.add_argument("--work", type=Path, required=True)
    submit.add_argument("--approved-sha256", required=True)
    submit.add_argument("--dry-run", action="store_true", help="Validate the approved manifest and task payloads without dispatching")
    args = parser.parse_args()
    try:
        if args.command in ("doctor", "models", "prepare", "dispatch", "status", "manifest", "submit") and hasattr(sys.stdout, "reconfigure"):
            sys.stdout.reconfigure(encoding="utf-8")
        if args.command == "doctor":
            report = diagnose(args.config, include_profiles=args.profiles, profiles_file=args.profiles_file)
            if args.json:
                print(json.dumps(report, indent=2))
            else:
                print(render_text(report))
            if not report["ok"]:
                parser.exit(1)
            return
        if args.command == "models":
            catalog = load_bundled_catalog()
            entries = []
            for model in visible_models(catalog, include_hidden=args.include_hidden):
                entry = {
                    "id": model.id,
                    "visibility": model.visibility,
                    "default_effort": model.default_effort,
                    "supported_efforts": list(model.supported_efforts),
                }
                if model.priority is not None:
                    entry["priority"] = model.priority
                entries.append(entry)
            if args.json:
                print(json.dumps({
                    "schema_version": catalog.schema_version,
                    "source": catalog.source.model_dump(),
                    "models": entries,
                }, ensure_ascii=False, indent=2))
            else:
                print(f"Catalog: {catalog.describe()} (schema {catalog.schema_version})")
                for entry in entries:
                    line = (
                        f"{entry['id']}\t{entry['visibility']}\tdefault={entry['default_effort']}\t"
                        f"efforts={','.join(entry['supported_efforts'])}"
                    )
                    if "priority" in entry:
                        line += f"\tpriority={entry['priority']}"
                    print(line)
            return
        if args.command == "prepare":
            required = ("project", "instruction_file", "include")
            if args.tasks_file is not None:
                if any(getattr(args, name) is not None for name in (*required, "model", "effort", "profile", "artifact")):
                    prepare.error("--tasks-file cannot be combined with single-task options.")
                if not args.output_workspace:
                    prepare.error("--tasks-file requires --output-workspace.")
            else:
                if args.profile is not None and (args.model is not None or args.effort is not None):
                    prepare.error("--profile cannot be combined with --model or --effort.")
                if args.profile is None and args.model is None:
                    if args.effort is not None:
                        prepare.error("--effort requires --model NAME.")
                    prepare.error("Choose --profile NAME or --model NAME.")
                missing = ["--" + name.replace("_", "-") for name in required if getattr(args, name) is None]
                if missing:
                    prepare.error("the following arguments are required: " + ", ".join(missing))
            if args.at is not None and (args.base is not None or args.head is not None):
                prepare.error("--at cannot be combined with --base or --head.")
            if args.at is None and args.base is None:
                if args.head is not None:
                    prepare.error("--head requires --base.")
                prepare.error("Choose --at REF or --base REF.")
            if args.at is not None:
                source = GitSource(args.repo, args.at, args.at, single_commit=True)
            else:
                source = GitSource(args.repo, args.base, "HEAD" if args.head is None else args.head)
            if args.output_workspace:
                require_private_workspace()
            if args.tasks_file is not None:
                tasks = prepare_tasks(
                    source, load_task_specs(args.tasks_file),
                    profiles_file=args.profiles_file, config=args.config,
                )
            else:
                tasks = (prepare_task(
                    args.repo, args.project, args.instruction_file, args.include,
                    profile=args.profile, model=args.model, effort=args.effort,
                    base=args.base, head=args.head, at=args.at,
                    attachments=args.artifact, profiles_file=args.profiles_file, config=args.config,
                ),)
            if args.output_workspace:
                files = save_workspace(tasks)
                work = str(files[0].parent)
                paths = {"tasks": [str(path) for path in files]} if args.tasks_file is not None else {"task": str(files[0])}
                print(json.dumps({"work": work, **paths}))
            else:
                print(tasks[0].model_dump_json(indent=2))
            return
        if args.command == "manifest":
            if args.config is None:
                raise ValueError("Pass --config PATH before manifest.")
            result = create_manifest(
                args.work, cli=args.cli, config=args.config, batch_id=args.batch_id,
                worker=args.worker, channel=args.channel, tasks=args.task,
            )
            print(json.dumps(result, ensure_ascii=False, indent=2))
            return
        if args.command == "submit":
            if args.config is None:
                raise ValueError("Pass --config PATH before submit.")
            approved = load_approved_manifest(
                args.work, args.approved_sha256, cli=args.cli, config=args.config,
                batch_id=args.batch_id, worker=args.worker, channel=args.channel,
            )
            send_args = approved.send_args()
            if args.dry_run:
                payloads = [task.model_dump(mode="json") for task in send_args["tasks"]]
                print(json.dumps(
                    {"verified": True, "tasks": payloads, "send_args": {**send_args, "tasks": payloads}},
                    ensure_ascii=False, indent=2,
                ))
                return
            config_path = Path(approved.bindings.config)
        else:
            config_path = Path(resolve_config_path(args.config))
        config = Config.load(config_path)
        clock = time.time
        dispatch_tasks = load_dispatch_tasks(args) if args.command == "dispatch" else None
        store = _Store(config.database)
        queue = Queue(store, config.lease_seconds, clock=clock)
        events = EventSubscriptions(store, clock=clock)
        if args.command == "worker":
            if not 1 <= args.port <= 65535:
                raise ValueError("Port must be between 1 and 65535.")
            worker_server(queue, config, args.port, events=events, oauth=args.oauth, host=args.host).run(transport="streamable-http")
        else:
            bell = Doorbell(store, config, clock=clock, events=events)
            dispatcher = Dispatcher(queue, config, doorbell=bell)
            if args.command == "dispatcher":
                dispatcher_server(dispatcher).run(transport="stdio")
            elif args.command == "dispatch":
                print(json.dumps(
                    asyncio.run(dispatch(args, dispatcher, dispatch_tasks)),
                    ensure_ascii=False, indent=2,
                ))
            elif args.command == "submit":
                print(json.dumps(
                    asyncio.run(dispatcher.batch_send(**send_args)),
                    ensure_ascii=False, indent=2,
                ))
            else:
                status = dispatcher.batch_status(args.batch_id, wait=args.wait)
                print(json.dumps(status, ensure_ascii=False, indent=2))
    except (OSError, ValueError, sqlite3.Error, subprocess.TimeoutExpired) as error:
        if args.json_errors:
            if isinstance(error, BridgeError):
                code = error.code
            elif isinstance(error, sqlite3.Error):
                code = "DATABASE_ERROR"
            elif isinstance(error, subprocess.TimeoutExpired):
                code = "GIT_TIMEOUT"
            elif isinstance(error, OSError):
                code = "IO_ERROR"
            elif args.command in ("manifest", "submit"):
                code = "INVALID_SUBMISSION"
            else:
                code = "INVALID_INPUT"
            parser.exit(2, error_json(code) + "\n")
        parser.exit(2, f"{error}\n")


if __name__ == "__main__":
    main()
