import argparse
import asyncio
import json
import sqlite3
import subprocess
import sys
from pathlib import Path
from typing import get_args

from .hub import _hub_nodes, _hub_operator
from .hub._hub_workers import HubWorkers
from . import approved_submit
from .dispatch import remote as remote_client
from . import runtime
from .core import _expiry
from .core._batch_admission import (
    AdmittedBatch,
    TaskAdmissionError,
    admit_batch,
    admit_task_documents,
    validate_batch_identity,
)
from .core._delivery import Channel
from .dispatch._dispatch_target import cli_expected_destination, list_workers, resolve_worker
from .dispatch._dispatcher_contract import DispatcherOperations, WorkerDirectory
from .core._encoding import MAX_TASK_BYTES
from .core._incident_review import DEFAULT_PAGE_LIMIT
from .configuration.settings import Config, resolve_config_path
from .doctor import diagnose, render_text
from .core.errors import BridgeError, RemoteOutcomeUnknown
from .prepare.manifest import create_manifest
from .prepare.model_catalog import load_bundled_catalog, visible_models
from .prepare.prepare import prepare_tasks, require_private_workspace, save_workspace
from .prepare.prepare_inputs import git_source, load_task_specs, selector_fields, single_spec
from .dispatch.profiles import resolve_profiles
from .hub.dispatcher_mcp import dispatcher_server
from .core.task_snapshot import Task, parse_task_json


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


def _dispatch_sources(args) -> list[str]:
    sources = args.task or ["-"]
    validate_batch_identity(args.batch_id, len(sources))
    if sources.count("-") > 1:
        raise ValueError("Read at most one task from stdin.")
    if "-" in sources and hasattr(sys.stdin, "reconfigure"):
        sys.stdin.reconfigure(encoding="utf-8")
    return list(sources)


def _dispatch_task_documents(sources):
    for source in sources:
        yield _read_wire_source(source, MAX_TASK_BYTES)


def _read_dispatch_tasks(args) -> list[Task]:
    sources = _dispatch_sources(args)
    return [
        parse_task_json(document)
        for document in _dispatch_task_documents(sources)
    ]


def _load_dispatch_batch(args) -> AdmittedBatch:
    sources = _dispatch_sources(args)
    try:
        return admit_task_documents(args.batch_id, _dispatch_task_documents(sources))
    except TaskAdmissionError as failure:
        raise failure.cause from failure


def load_dispatch_tasks(args) -> list[Task]:
    tasks = _read_dispatch_tasks(args)
    admit_batch(args.batch_id, tasks)
    return tasks


async def dispatch(args, dispatcher: DispatcherOperations, tasks: list[Task] | None = None):
    if tasks is None:
        batch = _load_dispatch_batch(args)
        return await dispatcher.send_admitted(batch, args.worker, channel=args.channel)
    return await dispatcher.batch_send(args.batch_id, args.worker, tasks, channel=args.channel)


def _render_workers(directory: WorkerDirectory) -> str:
    default = directory["default_worker"] or "(none)"
    if directory["default_missing"]:
        default += " (not registered; fix the configuration or pass an explicit ID)"
    lines = [f"Configured default: {default}"]
    for worker in directory["workers"]:
        state = "suspended, unavailable" if worker["suspended"] else "registered, not suspended"
        lines.append(f"{worker['worker_id']} [{state}]" + (" [default]" if worker["is_default"] else ""))
        # A label gets its own quoted line, so right-to-left text cannot move the ID or its state.
        label = worker["display_name"]
        lines.append("  Display name: " + ("(none)" if label is None else json.dumps(label, ensure_ascii=False)))
    return "\n".join(lines)


# These leave no requested write to reconcile, so the same command may simply run again.
_RETRYABLE_CODES = frozenset({"HUB_LOCK_BUSY", "REMOTE_UNAVAILABLE"})


def error_json(code: str, **details: str) -> str:
    return json.dumps({"error": {"code": code, "retryable": code in _RETRYABLE_CODES, **details}})


_DIAGNOSTIC_TEXT = {
    "OK": "OK.",
    "NODE_DUE": "Node credential is nearing expiry. Bring the private path online and run remote maintain.",
    "NODE_LEGACY": "Automatic expiry is not verified. Upgrade both the Hub and this Dispatcher; then run remote maintain.",
    "RENEWAL_PENDING": "Renewal was interrupted. Keep the credential files; restore the original private path and run remote maintain.",
    "NODE_AUTH_REQUIRED": (
        "Node access was rejected. Check hub nodes with the operator. If active, issue a same-node replacement "
        "with hub rotate NODE_ID --output FILE and use remote connect. If revoked, stop."
    ),
    "NODE_EXPIRED": "The recorded expiry has passed; confirm with the operator.",
    "GENERATION_CONFLICT": (
        "The recorded node generation changed unexpectedly. Stop and verify it with the operator; "
        "revoke the node and tunnel if compromise is suspected."
    ),
    "TLS_EXPIRING": (
        "The checked certificate expires in {days} days. Renew it at its terminator, reload it, "
        "and repeat the verified check."
    ),
    "TLS_UNVERIFIED": (
        "The certificate or hostname could not be verified. Check the original hostname, CA, clock and tunnel. "
        "Do not disable verification."
    ),
    "CERT_NOT_CHECKED": (
        "No verified certificate date is available. Check the configured terminator certificate "
        "before relying on this report."
    ),
    "DESTINATION_CHANGED": "The Hub or node is not the approved destination. Restore the original binding; no work was sent.",
    "NODE_REVOKED": "The node is revoked.",
    "NODE_CREDENTIAL_MISSING": "No local node credential is available. Restore the approved private binding.",
    "NODE_STATE_UNVERIFIED": (
        "Local credential files or their lock could not be verified. "
        "Keep them; check owner, mode and directory, then repeat."
    ),
    "HUB_UNREACHABLE": (
        "The Hub could not be reached over verified HTTPS. Check the private path, tunnel and Hub, then retry."
    ),
    "HUB_BUSY": "The credential lock or Hub is busy. Retry later.",
    "HUB_RESPONSE_INVALID": "The Hub returned an invalid response. Check the Hub and tunnel, then retry.",
    "HUB_STORAGE_UNVERIFIED": (
        "The Hub storage inventory could not be verified. Check the database, key and WAL state without changing them."
    ),
}

# A later check may succeed without any change here.
_HEALTH_RETRY_CODES = frozenset({"HUB_UNREACHABLE", "HUB_BUSY"})

_STATUS_WARNINGS = {
    "REMOTE_AUTH_REJECTED": "NODE_AUTH_REQUIRED",
    "REMOTE_TLS_UNVERIFIED": "TLS_UNVERIFIED",
    "REMOTE_TLS_CONFIG": "TLS_UNVERIFIED",
    "REMOTE_UNREACHABLE": "HUB_UNREACHABLE",
    "REMOTE_HUB_ERROR": "HUB_RESPONSE_INVALID",
    "REMOTE_REDIRECTED": "HUB_RESPONSE_INVALID",
    "REMOTE_IDENTITY_MISMATCH": "DESTINATION_CHANGED",
    "REMOTE_CREDENTIAL_INVALID": "NODE_CREDENTIAL_MISSING",
    "REMOTE_DISCONNECTED": "NODE_CREDENTIAL_MISSING",
}


def _status_warning(report: dict) -> str | None:
    """Return one fixed redacted warning for a known status error, if any."""
    code = _STATUS_WARNINGS.get(report.get("error"))
    return None if code is None else _DIAGNOSTIC_TEXT[code]


def _health_exit_code(report: dict) -> int:
    outcome = report["outcome"]
    if outcome == "ok":
        return 0
    if outcome == "failed":
        return 1
    if outcome == "warning":
        return 3
    if any(check["code"] in _HEALTH_RETRY_CODES for check in report["checks"]):
        return 5
    return 4


def _guidance_lines(report: dict) -> list[str]:
    lines: list[str] = []
    seen: set[str] = set()
    for check in report["checks"]:
        code = check["code"]
        if code == "OK":
            continue
        template = _DIAGNOSTIC_TEXT[code]
        if code == "TLS_EXPIRING":
            days = check["days_left"] if check["days_left"] is not None else 0
            template = template.format(days=days)
        if template in seen:
            continue
        seen.add(template)
        lines.append(template)
    return lines


def _health_summary(report: dict) -> dict:
    grouped: dict[str, dict] = {}
    for check in report["checks"]:
        code = check["code"]
        entry = grouped.get(code)
        if entry is None:
            grouped[code] = {
                "code": code,
                "severity": check["severity"],
                "days_left": check["days_left"],
                "count": 1,
            }
            continue
        entry["count"] += 1
        if _expiry.SEVERITY_RANK[check["severity"]] > _expiry.SEVERITY_RANK[entry["severity"]]:
            entry["severity"] = check["severity"]
        if check["days_left"] is not None and (
            entry["days_left"] is None or check["days_left"] < entry["days_left"]
        ):
            entry["days_left"] = check["days_left"]
    return {
        "version": _expiry.REPORT_VERSION,
        "role": report["role"],
        "outcome": report["outcome"],
        "checks": [grouped[code] for code in sorted(grouped)],
    }


def _print_diagnostic(
    report: dict, *, summary: bool, renewed_generation: int | None = None,
) -> int:
    """Print a health report and return the command's exit status."""
    rendered = _health_summary(report) if summary else report
    print(json.dumps(rendered, ensure_ascii=False, indent=2))
    if not summary:
        for line in _guidance_lines(report):
            print(line, file=sys.stderr)
    if renewed_generation is not None:
        print(f"RENEWED generation={renewed_generation}", file=sys.stderr)
    return _health_exit_code(report)


class Parser(argparse.ArgumentParser):
    # New commands set this, so a mistyped private value is not repeated on the terminal or in a log.
    fixed_error: str | None = None

    def parse_args(self, args=None, namespace=None):
        parsed, unrecognized = self.parse_known_args(args, namespace)
        if unrecognized:
            # argparse reports these through the main parser, whichever command they followed.
            if parsed.command == "results" or parsed.command == "hub" and parsed.hub_command == "audit":
                self.fixed_error = "Unrecognized arguments."
            self.error("unrecognized arguments: " + " ".join(unrecognized))
        return parsed

    def error(self, message):
        message = self.fixed_error or message
        if "--json-errors" in sys.argv[1:]:
            self.exit(2, error_json("INVALID_ARGUMENTS") + "\n")
        super().error(message)


def _add_window_arguments(parser: argparse.ArgumentParser) -> None:
    parser.add_argument("--worker", required=True, metavar="ID", help="Exact Worker ID, including one since removed")
    parser.add_argument(
        "--from", dest="start", required=True, metavar="UTC", help="First second, as YYYY-MM-DDTHH:MM:SSZ",
    )
    parser.add_argument("--until", required=True, metavar="UTC", help="Exclusive end, no later than now")
    parser.add_argument(
        "--limit", type=int, default=DEFAULT_PAGE_LIMIT, metavar="N", help="Rows per page, 1 to 100 (default 50)",
    )
    parser.add_argument("--cursor", metavar="TOKEN", help="next_cursor from the previous page of the same window")


def main():
    parser = Parser(description="Delegate tasks to ChatGPT Dot, track progress, and retrieve results.")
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
    profiles = commands.add_parser("profiles", help="Inspect effective request profiles")
    listing = profiles.add_subparsers(dest="profiles_command", required=True).add_parser("list")
    listing.add_argument("--json", action="store_true", help="Print machine-readable profiles")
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
    hub = commands.add_parser("hub", help="Run or administer a self-hosted Hub (requires a Hub mode config)")
    hub_commands = hub.add_subparsers(dest="hub_command", required=True)
    hub_commands.add_parser("init-key", help="Create the private storage key for a new Hub")
    hub_commands.add_parser("start", help="Start the Hub HTTPS service and protected Worker endpoint")
    hub_commands.add_parser("status", help="Inspect local Hub configured/reachable/ready status without opening storage")
    hub_backup = hub_commands.add_parser("backup", help="Create a consistent authenticated Hub backup bundle")
    hub_backup.add_argument("--out", type=Path, required=True, metavar="NEW", help="New backup bundle path")
    hub_backup.add_argument(
        "--config-out", dest="config_out", type=Path, metavar="NEW",
        help="Optional separate protected copy of the matching Hub configuration",
    )
    hub_backup.add_argument(
        "--stopped",
        dest="stopped", action="store_true",
        help="Confirm all Hub writers and notification senders are stopped",
    )
    hub_restore = hub_commands.add_parser(
        "restore", help="Validate a backup and stage an isolated restored Hub without overwriting anything",
    )
    hub_restore.add_argument("--from", dest="source", type=Path, required=True, metavar="SNAPSHOT")
    hub_restore.add_argument("--stage", type=Path, required=True, metavar="NEW")
    hub_restore.add_argument("--check-only", action="store_true", help="Validate and inventory without staging")
    hub_restore.add_argument(
        "--expected-hub-id", dest="expected_hub_id",
    )
    hub_restore.add_argument(
        "--expected-origin", dest="expected_origin",
    )
    hub_restore.add_argument(
        "--revoke-node", action="append", default=[], metavar="NODE_ID",
        help="Apply a known later credential revocation to the staged copy before activation",
    )
    hub_restore.add_argument(
        "--suspend-worker", action="append", default=[], metavar="WORKER_ID",
        help="Suspend a Worker on the staged copy before activation, whatever the backup recorded",
    )
    hub_restore.add_argument(
        "--apply-retention", action="store_true",
        help="Apply normal completion retention expiry to the staged copy only",
    )
    hub_migrate = hub_commands.add_parser(
        "migrate-standalone", help="Stage stopped standalone work into a clone of an authenticated Hub",
    )
    hub_migrate.add_argument("--source-config", type=Path, required=True, metavar="OLD")
    hub_migrate.add_argument("--owners", required=True, metavar="MAP", help="JSON file mapping every legacy batch to an active node ID")
    hub_migrate.add_argument("--stage", type=Path, required=True, metavar="NEW")
    hub_migrate.add_argument("--check-only", action="store_true", help="Validate and inventory without staging")
    hub_migrate.add_argument(
        "--stopped",
        dest="stopped", action="store_true",
        help="Confirm all standalone and Hub writers and senders are stopped",
    )
    hub_migrate.add_argument(
        "--missing-timestamp-policy", dest="missing_timestamp_policy",
        default="block", metavar="POLICY",
        help="How terminal tasks with no completion timestamp are handled: block (default) or expire",
    )
    hub_migrate.add_argument(
        "--completed-at", type=Path, metavar="FILE",
        help="Optional protected JSON map of terminal standalone task IDs to trustworthy completion timestamps",
    )
    hub_invite = hub_commands.add_parser("invite", help="Issue one expiring single-use node invitation")
    hub_invite.add_argument("--ttl", type=int, default=3600, metavar="SECONDS", help="Invitation lifetime in seconds")
    hub_invite.add_argument(
        "--output", type=Path, required=True, metavar="FILE",
        help="Required new owner-only private file receiving the raw one-time invitation line",
    )
    hub_commands.add_parser("nodes", help="List enrolled nodes without secrets")
    hub_workers = hub_commands.add_parser("workers", help="Inspect, suspend or resume Worker access")
    workers_commands = hub_workers.add_subparsers(dest="workers_command", required=True)
    workers_commands.add_parser("list", help="List configured and suspended Workers without changing anything")
    workers_suspend = workers_commands.add_parser(
        "suspend", help="Stop one Worker's access and invalidate its claims, subscriptions and notices",
    )
    workers_suspend.add_argument("worker_id", metavar="WORKER_ID")
    workers_resume = workers_commands.add_parser(
        "resume", help="Allow a suspended Worker again after its credentials are secured",
    )
    workers_resume.add_argument("worker_id", metavar="WORKER_ID")
    hub_audit = hub_commands.add_parser(
        "audit", help="Read one Worker's recorded grants, subscriptions and suspensions in a closed window",
    )
    hub_audit.fixed_error = "Invalid arguments."
    _add_window_arguments(hub_audit)
    hub_health = hub_commands.add_parser(
        "credential-health", help="Check node expiry and public certificates locally as the Hub operator",
    )
    hub_health.add_argument(
        "--public-cert", type=Path, metavar="FILE",
        help="Public certificate copy for the external ingress terminator",
    )
    hub_health.add_argument("--summary", action="store_true", help="Print only redacted codes, counts, days and role")
    hub_rotate = hub_commands.add_parser("rotate", help="Issue a replacement invitation for an existing node")
    hub_rotate.add_argument("node_id")
    hub_rotate.add_argument("--ttl", type=int, default=3600, metavar="SECONDS", help="Invitation lifetime in seconds")
    hub_rotate.add_argument(
        "--output", type=Path, required=True, metavar="FILE",
        help="Required new owner-only private file receiving the raw one-time invitation line",
    )
    hub_revoke = hub_commands.add_parser("revoke", help="Immediately revoke a node and its outstanding invitations")
    hub_revoke.add_argument("node_id")
    remote = commands.add_parser("remote", help="Connect a Dispatcher node to a Hub over verified HTTPS")
    remote_commands = remote.add_subparsers(dest="remote_command", required=True)
    remote_connect = remote_commands.add_parser(
        "connect", help="Redeem an invitation from hidden input and save a protected credential",
    )
    remote_connect.add_argument(
        "--restore-node", metavar="NODE_ID",
        help="Confirmed operator recovery of this existing node ID on a fenced Hub stage",
    )
    remote_connect.add_argument(
        "--expect-hub-id", metavar="HUB_ID",
        help="Independent Hub ID required with --restore-node",
    )
    remote_maintain = remote_commands.add_parser(
        "maintain", help="Reconcile or renew this node credential once and report a fixed result",
    )
    remote_maintain.add_argument(
        "--summary", action="store_true", help="Print only redacted codes, counts, days and role",
    )
    remote_health = remote_commands.add_parser(
        "credential-health", help="Report node credential and verified peer certificate expiry without renewal",
    )
    remote_health.add_argument(
        "--summary", action="store_true", help="Print only redacted codes, counts, days and role",
    )
    remote_commands.add_parser("status", help="Show local remote settings and fresh server-confirmed node identity")
    remote_commands.add_parser("disconnect", help="Remove local remote connection credentials only")
    workers = commands.add_parser("workers", help="List Workers or select one for new work")
    workers_commands = workers.add_subparsers(dest="workers_command", required=True)
    workers_list = workers_commands.add_parser(
        "list", help="List the Workers registered at this destination and mark the configured default",
    )
    workers_list.add_argument("--json", action="store_true", help="Print machine-readable Workers")
    workers_commands.add_parser(
        "resolve", help="Print the Worker a submission without --worker would use, and why, without sending anything",
    )
    worker_help = "Destination Worker ID; omit to use the configured default or the only registered Worker"
    submit = commands.add_parser("dispatch", help="Register task JSON and request a worker notification.")
    submit.add_argument("batch_id", help="Unique batch ID; reuse it if retrying the same submission")
    submit.add_argument("--worker", metavar="ID", help=worker_help)
    submit.add_argument("--task", action="append", metavar="FILE", help="Task JSON file, or - for stdin (default)")
    submit.add_argument(
        "--channel", choices=get_args(Channel), default="auto",
        help="Notification channel: auto (default), smtp, events, or none",
    )
    status_help = (
        "Read a batch's delivery state, progress, and task results "
        "(also expires stale claims globally and clears their progress)"
    )
    status = commands.add_parser("status", help=status_help, description=status_help)
    status.add_argument("batch_id")
    status.add_argument("--wait", type=int, default=0, metavar="SECONDS", help="Wait up to this long for task results")
    results = commands.add_parser("results", help="Find or set aside results that a suspect Worker submitted")
    results_commands = results.add_subparsers(dest="results_command", required=True)
    results_find = results_commands.add_parser(
        "find", help="List your retained results that one Worker submitted in a closed UTC window",
    )
    _add_window_arguments(results_find)
    results_flag = results_commands.add_parser("flag", help="Set one result aside without changing it")
    results_clear = results_commands.add_parser("clear", help="Remove the mark; this verifies nothing")
    for review in (results_flag, results_clear):
        review.add_argument("task_id")
        review.add_argument(
            "--expected-generation", type=int, required=True, metavar="N", help="review.generation as last read",
        )
        review.add_argument("--expected-epoch", required=True, metavar="EPOCH", help="review.epoch as last read")
    for private in (results, results_find, results_flag, results_clear):
        private.fixed_error = "Invalid arguments."
    prepare = commands.add_parser("prepare", help="Prepare one or more local tasks from selected committed Git files")
    prepare.add_argument("--output-workspace", action="store_true", help="Save private POSIX task files and print their paths as JSON")
    prepare.add_argument("--indexed", action="store_true", help="Force indexed artifact reads even when artifacts fit 512 KiB; larger prepared snapshots index automatically within the 2 MiB serialized task limit")
    prepare.add_argument("--repo", type=Path, required=True)
    prepare.add_argument("--tasks-file", type=Path, help="Ordered JSON task specs; requires --output-workspace")
    prepare.add_argument("--project")
    prepare.add_argument("--profile", help="Named profile from local, Hub shared or built-in presets")
    prepare.add_argument("--model", help="Listed Codex model ID; uses that model's catalog default effort unless --effort is given")
    prepare.add_argument("--effort", help="Reasoning effort ID validated against the selected model's Codex catalog entry; requires --model")
    prepare.add_argument("--instruction-file", type=Path)
    prepare.add_argument("--at", metavar="REF", help="Pin one existing commit as both base and head; excludes --base/--head")
    prepare.add_argument("--base", help="Base commit-ish for a comparison (required unless --at is used)")
    prepare.add_argument("--head", help="Head commit-ish for a comparison; defaults to HEAD with --base")
    prepare.add_argument("--include", action="append", metavar="FILE")
    prepare.add_argument(
        "--artifact", action="append", metavar="ARTIFACT_PATH=LOCAL_FILE",
        help="Attach an explicitly selected UTF-8 file, including an uncommitted draft",
    )
    manifest_cmd = commands.add_parser("manifest", help="Record approved bindings and task SHA-256 digests in a work manifest")
    manifest_cmd.add_argument("--work", type=Path, required=True)
    manifest_cmd.add_argument("--cli", required=True)
    manifest_cmd.add_argument("--batch-id", required=True)
    manifest_cmd.add_argument("--worker", metavar="ID", help=worker_help)
    manifest_cmd.add_argument("--channel", choices=get_args(Channel), default="auto")
    manifest_cmd.add_argument("--task", action="append", required=True, type=Path, metavar="FILE")
    submit = commands.add_parser("submit", help="Validate an approved manifest and dispatch its ordered tasks")
    submit.add_argument("batch_id")
    submit.add_argument("--worker", metavar="ID", help="Approved Worker ID; omit to use the one in the manifest")
    submit.add_argument("--channel", choices=get_args(Channel), default="auto")
    submit.add_argument("--cli", required=True)
    submit.add_argument("--work", type=Path, required=True)
    submit.add_argument("--approved-sha256", required=True)
    submit.add_argument("--dry-run", action="store_true", help="Validate the approved manifest and task payloads without dispatching")
    args = parser.parse_args()
    try:
        if args.command in (
            "doctor", "models", "prepare", "dispatch", "status", "results", "manifest", "submit", "hub", "remote",
            "workers",
        ) and hasattr(sys.stdout, "reconfigure"):
            sys.stdout.reconfigure(encoding="utf-8")
        if args.command == "hub":
            config_path = Path(resolve_config_path(args.config))
            if args.hub_command in ("backup", "restore", "migrate-standalone"):
                from .maintenance import hub_maintenance
                if args.hub_command == "backup":
                    report = hub_maintenance.backup(
                        config_path, args.out, config_out=args.config_out, stopped=args.stopped,
                    )
                elif args.hub_command == "restore":
                    report = hub_maintenance.stage_restore(
                        config_path, args.source, args.stage, check_only=args.check_only,
                        expected_hub_id=args.expected_hub_id, expected_origin=args.expected_origin,
                        revoke_nodes=args.revoke_node, suspend_workers=args.suspend_worker,
                        apply_retention=args.apply_retention,
                    )
                else:
                    report = hub_maintenance.stage_migration(
                        config_path, args.source_config, args.owners, args.stage,
                        check_only=args.check_only,
                        missing_timestamp_policy=args.missing_timestamp_policy,
                        completed_at=args.completed_at, stopped=args.stopped,
                    )
                print(json.dumps(report, ensure_ascii=False, indent=2))
                return
            config = Config.load(config_path)
            if config.mode != "hub":
                raise BridgeError("HUB_MODE_REQUIRED", "Hub mode configuration is required for hub commands.")
            if args.hub_command == "init-key":
                _hub_operator.initialize_hub_key(config)
                print(json.dumps({"status": "created"}))
                return
            if args.hub_command == "status":
                print(json.dumps(runtime.hub_status(config), ensure_ascii=False, indent=2))
                return
            _hub_operator.require_hub_operator(config)
            if args.hub_command == "credential-health":
                report = _hub_nodes.hub_credential_health(
                    config, public_cert=args.public_cert,
                )
                status = _print_diagnostic(report, summary=args.summary)
                if status:
                    parser.exit(status)
                return
            if args.hub_command == "start":
                runtime.start_hub(config)
                return
            if args.hub_command == "workers":
                workers = HubWorkers(config)
                if args.workers_command == "list":
                    report = workers.list_workers()
                elif args.workers_command == "suspend":
                    report = workers.suspend(args.worker_id)
                else:
                    report = workers.resume(args.worker_id)
                print(json.dumps(report, ensure_ascii=False, indent=2))
                return
            if args.hub_command == "audit":
                report = HubWorkers(config).audit(
                    args.worker, args.start, args.until, limit=args.limit, cursor=args.cursor,
                )
                print(json.dumps(report, ensure_ascii=False, indent=2))
                return
            nodes = runtime.open_hub_nodes(config)
            if args.hub_command in ("invite", "rotate"):
                published: dict = {}

                def publish(invitation):
                    published["path"] = _hub_operator.write_protected_output(
                        args.output, (invitation.invitation + "\n").encode("utf-8"),
                    )

                if args.hub_command == "invite":
                    invitation = nodes.issue_invite(None, args.ttl, publish=publish)
                    extra: dict = {}
                else:
                    invitation = nodes.rotate(args.node_id, args.ttl, publish=publish)
                    extra = {"status": "rotation_pending", "completed": False}
                record = {"version": 1, "kind": "hub-node-invitation", **invitation.public(), **extra}
                metadata = {key: value for key, value in record.items() if key not in ("invitation", "version", "kind")}
                metadata["invitation_file"] = published["path"]
                metadata["invitation_written"] = True
                print(json.dumps(metadata, ensure_ascii=False, indent=2))
                return
            if args.hub_command == "nodes":
                print(json.dumps(nodes.list_nodes(), ensure_ascii=False, indent=2))
                return
            if args.hub_command == "revoke":
                print(json.dumps(nodes.revoke(args.node_id), ensure_ascii=False, indent=2))
                return
        if args.command == "remote":
            config_path = Path(resolve_config_path(args.config))
            config = Config.load(config_path)
            if config.mode != "remote":
                raise BridgeError("REMOTE_MODE_REQUIRED", "Remote mode configuration is required for remote commands.")
            if args.remote_command == "connect":
                if (args.restore_node is None) != (args.expect_hub_id is None):
                    parser.error("--restore-node and --expect-hub-id must be used together.")
                print(remote_client.trust_notice(config.remote.origin), file=sys.stderr, flush=True)
                invitation = remote_client.read_invitation(sys.stdin)
                result = remote_client.connect(
                    config, config_path, invitation,
                    restore_node=args.restore_node, expect_hub_id=args.expect_hub_id,
                )
                print(json.dumps(result, ensure_ascii=False, indent=2))
                return
            if args.remote_command == "maintain":
                report, renewed_generation = remote_client.maintain_report(
                    config, config_path,
                )
                status = _print_diagnostic(
                    report, summary=args.summary, renewed_generation=renewed_generation,
                )
                if status:
                    parser.exit(status)
                return
            if args.remote_command == "credential-health":
                report = remote_client.credential_health(config, config_path)
                status = _print_diagnostic(report, summary=args.summary)
                if status:
                    parser.exit(status)
                return
            if args.remote_command == "status":
                report = remote_client.status(config, config_path)
                print(json.dumps(report, ensure_ascii=False, indent=2))
                warning = _status_warning(report)
                if warning is not None:
                    print(warning, file=sys.stderr)
                if not report["server_confirmed"]:
                    parser.exit(1)
                return
            if args.remote_command == "disconnect":
                print(json.dumps(
                    remote_client.disconnect(config, config_path), ensure_ascii=False, indent=2,
                ))
                return
        if args.command == "doctor":
            report = diagnose(args.config, include_profiles=args.profiles, profiles_file=args.profiles_file)
            if args.json:
                print(json.dumps(report, indent=2))
            else:
                print(render_text(report))
            if not report["ok"]:
                parser.exit(1)
            return
        if args.command == "profiles":
            effective = resolve_profiles(None, config=args.config, profiles_file=args.profiles_file)
            if args.json:
                print(json.dumps({"profiles": [
                    {"id": p.profile_id, "model": p.model, "effort": p.effort, "source": p.source}
                    for p in effective.values()
                ]}, indent=2))
            else:
                print("ID\tMODEL\tEFFORT\tSOURCE")
                for p in effective.values():
                    print(p.profile_id, p.model, p.effort, p.source, sep="\t")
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
                if args.indexed:
                    prepare.error("--tasks-file cannot be combined with single-task options.")
                if any(getattr(args, name) is not None for name in (*required, "model", "effort", "profile", "artifact")):
                    prepare.error("--tasks-file cannot be combined with single-task options.")
                if not args.output_workspace:
                    prepare.error("--tasks-file requires --output-workspace.")
            else:
                try:
                    selectors = selector_fields(args.profile, args.model, args.effort)
                except ValueError as error:
                    prepare.error(str(error))
                missing = ["--" + name.replace("_", "-") for name in required if getattr(args, name) is None]
                if missing:
                    prepare.error("the following arguments are required: " + ", ".join(missing))
            try:
                source = git_source(args.repo, at=args.at, base=args.base, head=args.head)
            except ValueError as error:
                prepare.error(str(error))
            if args.output_workspace:
                require_private_workspace()
            if args.tasks_file is not None:
                specs = load_task_specs(args.tasks_file)
            else:
                specs = (single_spec(
                    args.project, args.instruction_file, args.include, args.artifact, selectors,
                    indexed=args.indexed,
                ),)
            tasks = prepare_tasks(source, specs, profiles_file=args.profiles_file, config=args.config)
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
            verified = approved_submit.verify(
                args.work, args.approved_sha256, cli=args.cli, config=args.config,
                batch_id=args.batch_id, worker=args.worker, channel=args.channel,
            )
            result = verified.preview() if args.dry_run else asyncio.run(verified.send())
            print(json.dumps(result, ensure_ascii=False, indent=2))
            return
        config_path = Path(resolve_config_path(args.config))
        if args.command != "worker":
            config = Config.load_verified(config_path)
        else:
            config = Config.load(config_path)
        if args.command == "worker":
            runtime.build_worker_server(config, args.port, oauth=args.oauth, host=args.host).run(transport="streamable-http")
            return
        expected_destination = cli_expected_destination(config, config_path, None)
        if args.command == "workers" and args.workers_command == "list":
            directory = list_workers(config, config_path, expected_destination)
            print(json.dumps(directory, ensure_ascii=False, indent=2) if args.json else _render_workers(directory))
            return
        if args.command == "workers":
            print(json.dumps(resolve_worker(config, config_path, expected_destination), indent=2))
            return
        dispatch_batch = None
        if args.command == "dispatch":
            selected_worker = resolve_worker(config, config_path, expected_destination, args.worker)["worker"]
            dispatch_batch = _load_dispatch_batch(args)
        dispatcher = runtime.select_dispatcher(
            config, config_path=config_path, expected_destination=expected_destination,
        )
        if args.command == "dispatcher":
            connection_health = None
            if config.mode == "remote":
                def connection_health():
                    return remote_client.credential_health(config, config_path)
            dispatcher_server(dispatcher, connection_health=connection_health).run(transport="stdio")
        elif dispatch_batch is not None:
            print(json.dumps(
                asyncio.run(dispatcher.send_admitted(dispatch_batch, selected_worker, channel=args.channel)),
                ensure_ascii=False, indent=2,
            ))
        elif args.command == "results":
            if args.results_command == "find":
                report = dispatcher.find_results(
                    args.worker, args.start, args.until, limit=args.limit, cursor=args.cursor,
                )
            else:
                report = dispatcher.set_result_review(
                    args.task_id, flagged=args.results_command == "flag",
                    expected_generation=args.expected_generation, expected_epoch=args.expected_epoch,
                )
            print(json.dumps(report, ensure_ascii=False, indent=2))
        else:
            status = dispatcher.batch_status(args.batch_id, wait=args.wait)
            print(json.dumps(status, ensure_ascii=False, indent=2))
    except (OSError, ValueError, sqlite3.Error, subprocess.TimeoutExpired) as error:
        if args.json_errors or getattr(args, "summary", False):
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
            sent_to = error.worker if isinstance(error, RemoteOutcomeUnknown) else None
            parser.exit(2, error_json(code, **({"worker": sent_to} if sent_to else {})) + "\n")
        parser.exit(2, f"{error}\n")


if __name__ == "__main__":
    main()
