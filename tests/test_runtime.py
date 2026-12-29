import asyncio
import io
import json
import os
import sys
import tempfile
import unittest
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path
from unittest.mock import Mock, patch

from mcp import Client, StdioServerParameters

from babojubus import runtime
from babojubus.__main__ import main
from babojubus.storage._storage import _Store
from babojubus.configuration.settings import Config
from babojubus.dispatch._dispatcher_contract import BatchSubmission, ChangeDelivery
from babojubus.core._delivery import Channel, DeliveryReceipt
from babojubus.core.errors import BridgeError, BridgeRejection
from babojubus.prepare.manifest import create_manifest
from babojubus.dispatch._dispatch_target import standalone_destination
from babojubus.core._batch_admission import AdmittedBatch, admit_batch
from babojubus.hub._hub_operator import write_protected_output
from babojubus.core._hub_status import BatchStatus
from babojubus.core._incident_review import ResultPage, ReviewReceipt
from babojubus.core._task_outcome import Instruction
from babojubus.core.task_snapshot import Task


@unittest.skipUnless(os.name == "posix", "Protected outputs require POSIX permissions")
class ProtectedOutputTests(unittest.TestCase):
    def test_directory_replaced_before_creation(self):
        root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        parent = root / "private"
        parent.mkdir(mode=0o700)
        moved = root / "moved"
        original_open = os.open

        def swap(path, flags, *args, **kwargs):
            if flags & os.O_CREAT:
                parent.rename(moved)
                parent.mkdir(mode=0o700)
            return original_open(path, flags, *args, **kwargs)

        with patch.object(os, "open", swap), self.assertRaises(BridgeError):
            write_protected_output(parent / "invite", b"fixture")
        self.assertEqual(list(parent.iterdir()), [])
        self.assertEqual(list(moved.iterdir()), [])

    def test_failure_preserves_replacement_file(self):
        root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        target = root / "invite"

        def replace(_):
            target.unlink()
            target.write_bytes(b"unrelated")
            raise OSError("simulated sync failure")

        with patch.object(os, "fsync", replace), self.assertRaises(BridgeError):
            write_protected_output(target, b"fixture")
        self.assertEqual(target.read_bytes(), b"unrelated")


TASK_ONE = Task(
    task_version=2, project="Example", instruction="Review the first artifact.",
    model="gpt-6.3-astra", effort="high", allowed_paths=["main.py"], artifacts={"main.py": "pass\n"},
)
TASK_TWO = Task(
    task_version=2, project="Second", instruction="Review the second artifact.",
    model="gpt-6.3-astra", effort="high", allowed_paths=["other.py"], artifacts={"other.py": "value = 1\n"},
)


class RecordingBackend:
    def __init__(self, log_path=None):
        self.calls = []
        self.log_path = log_path

    def record(self, operation, **values):
        entry = {"op": operation, **values}
        self.calls.append(entry)
        if self.log_path is not None:
            with self.log_path.open("a", encoding="utf-8") as handle:
                handle.write(json.dumps(entry) + "\n")

    async def batch_send(
        self, batch_id: str, worker: str, tasks: list[Task], *, channel: Channel, destination=None,
    ) -> BatchSubmission:
        self.record(
            "batch_send", batch_id=batch_id, worker=worker,
            tasks=[task.model_dump(mode="json") for task in tasks], channel=channel,
        )
        if batch_id == "reject":
            raise BridgeRejection("Backend rejected submission.")
        return {
            "batch_id": batch_id,
            "notification": {"id": "custom-notice", "state": "accepted", "detail": "substitute"},
        }

    async def send_admitted(
        self, batch: AdmittedBatch, worker: str, *, channel: Channel,
    ) -> BatchSubmission:
        self.record(
            "send_admitted", batch_id=batch.batch_id, payloads=list(batch.payloads),
            worker=worker, channel=channel,
        )
        return {
            "batch_id": batch.batch_id,
            "notification": {"id": "custom-admitted", "state": "accepted", "detail": "substitute"},
        }

    async def ring_doorbell(
        self, batch_id: str, worker: str, request_id: str, *, channel: Channel,
    ) -> DeliveryReceipt:
        self.record(
            "ring_doorbell", batch_id=batch_id, worker=worker, request_id=request_id, channel=channel,
        )
        return {"id": "custom-ring", "state": "accepted", "detail": "substitute"}

    async def add_instruction(
        self, task_id: str, request_id: str, instruction: Instruction,
    ) -> ChangeDelivery:
        self.record("add_instruction", task_id=task_id, request_id=request_id, instruction=instruction)
        return {"notifications": [{"id": "custom-update", "state": "accepted", "detail": "substitute"}]}

    async def reassign_task(self, task_id: str, request_id: str, worker: str) -> ChangeDelivery:
        self.record("reassign_task", task_id=task_id, request_id=request_id, worker=worker)
        return {"notifications": [{"id": "custom-reassign", "state": "accepted", "detail": "substitute"}]}

    def batch_status(self, batch_id: str, *, wait: int = 0) -> BatchStatus:
        self.record("batch_status", batch_id=batch_id, wait=wait)
        if batch_id == "reject":
            raise BridgeRejection("Backend rejected status.")
        return {"batch_id": batch_id, "tasks": [], "notifications": [], "review_support": "available"}

    def find_results(
        self, worker: str, start: str, until: str, *, limit: int = 50, cursor: str | None = None,
    ) -> ResultPage:
        raise AssertionError("not used")

    def set_result_review(
        self, task_id: str, *, flagged: bool, expected_generation: int, expected_epoch: str,
    ) -> ReviewReceipt:
        raise AssertionError("not used")


def serve_stdio(log_path, config_path):
    backend = RecordingBackend(Path(log_path))

    def select(config, *, config_path=None, expected_destination=None):
        backend.record("select", database=config.database)
        return backend

    with patch.object(runtime, "select_dispatcher", side_effect=select), \
         patch.object(runtime, "_Store", side_effect=AssertionError("opened SQLite")), \
         patch.object(runtime, "Doorbell", side_effect=AssertionError("constructed doorbell")):
        sys.argv = ["babojubus", "--config", config_path, "dispatcher"]
        main()


class RuntimeFixture:
    def setUp(self):
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.config = self.root / "config.json"
        self.database = self.root / "state.sqlite3"
        self.config.write_text(json.dumps({
            "database": str(self.database), "workers": {"dot": {}, "other": {}},
        }), encoding="utf-8")

    def run_cli(self, *args, stdin=""):
        out, err = io.StringIO(), io.StringIO()
        with patch.object(sys, "argv", ["babojubus", "--config", str(self.config), *args]), \
             patch.object(sys, "stdin", io.StringIO(stdin)), \
             redirect_stdout(out), redirect_stderr(err):
            code = 0
            try:
                main()
            except SystemExit as error:
                code = error.code
        return code, out.getvalue(), err.getvalue()


class RuntimeSelectionTests(RuntimeFixture, unittest.TestCase):
    def test_cli_dispatch_and_status_use_selected_backend(self):
        backend = RecordingBackend()
        with patch.object(runtime, "select_dispatcher", return_value=backend) as selector, \
                patch.object(runtime, "_Store", side_effect=AssertionError("opened SQLite")), \
                patch.object(runtime, "Doorbell", side_effect=AssertionError("constructed doorbell")):
            code, out, err = self.run_cli(
                "dispatch", "batch-1", "--worker", "other", "--channel", "events",
                stdin=TASK_ONE.model_dump_json(),
            )
            self.assertEqual((code, err), (0, ""))
            self.assertEqual(json.loads(out), {
                "batch_id": "batch-1",
                "notification": {"id": "custom-admitted", "state": "accepted", "detail": "substitute"},
            })
            self.assertEqual(backend.calls[-1], {
                "op": "send_admitted", "batch_id": "batch-1",
                "payloads": list(admit_batch("batch-1", [TASK_ONE]).payloads),
                "worker": "other", "channel": "events",
            })

            code, out, err = self.run_cli("status", "batch-1", "--wait", "7")
            self.assertEqual((code, err), (0, ""))
            self.assertEqual(json.loads(out), {
                "batch_id": "batch-1", "tasks": [], "notifications": [], "review_support": "available",
            })
            self.assertEqual(backend.calls[-1], {"op": "batch_status", "batch_id": "batch-1", "wait": 7})

            code, out, err = self.run_cli("status", "reject")
            self.assertEqual((code, out, err), (2, "", "Backend rejected status.\n"))
            self.assertEqual(selector.call_count, 3)
            self.assertEqual(selector.call_args.args[0].database, str(self.database))
        self.assertFalse(self.database.exists())

    @unittest.skipUnless(os.name == "posix", "POSIX private workspace verification")
    def test_approved_submit_uses_manifest_and_skips_selector_when_not_submitting(self):
        work = self.root / "work"
        work.mkdir(mode=0o700)
        os.chmod(work, 0o700)
        task_paths = []
        for index, task in enumerate((TASK_ONE, TASK_TWO), start=1):
            path = work / f"task-{index}.json"
            path.write_text(task.model_dump_json(), encoding="utf-8")
            task_paths.append(path)
        created = create_manifest(
            work, cli=sys.executable, config=str(self.config), batch_id="batch-1",
            worker="other", channel="events", tasks=task_paths,
        )
        common = (
            "submit", "batch-1", "--worker", "other", "--channel", "events",
            "--cli", sys.executable, "--work", str(work), "--approved-sha256", created["sha256"],
        )
        backend = RecordingBackend()
        with patch.object(runtime, "select_dispatcher", return_value=backend) as selector, \
                patch.object(runtime, "_Store", side_effect=AssertionError("opened SQLite")), \
                patch.object(runtime, "Doorbell", side_effect=AssertionError("constructed doorbell")):
            code, out, err = self.run_cli(*common)
            self.assertEqual((code, err), (0, ""))
            self.assertEqual(json.loads(out), {
                "batch_id": "batch-1",
                "notification": {"id": "custom-notice", "state": "accepted", "detail": "substitute"},
            })
            self.assertEqual(backend.calls, [{
                "op": "batch_send", "batch_id": "batch-1", "worker": "other",
                "tasks": [TASK_ONE.model_dump(mode="json"), TASK_TWO.model_dump(mode="json")],
                "channel": "events",
            }])
            self.assertEqual(selector.call_count, 1)
        self.assertFalse(self.database.exists())

        with patch.object(runtime, "select_dispatcher", side_effect=AssertionError("selected on dry run")), \
                patch.object(runtime, "_Store", side_effect=AssertionError("opened SQLite on dry run")), \
                patch.object(runtime, "Doorbell", side_effect=AssertionError("constructed doorbell on dry run")):
            code, out, err = self.run_cli(*common, "--dry-run")
            self.assertEqual((code, err), (0, ""))
            self.assertEqual(json.loads(out)["tasks"], [
                TASK_ONE.model_dump(mode="json"), TASK_TWO.model_dump(mode="json"),
            ])
            code, out, err = self.run_cli(
                "submit", "batch-1", "--worker", "other", "--channel", "events",
                "--cli", sys.executable, "--work", str(work), "--approved-sha256", "0" * 64,
            )
            self.assertEqual((code, out), (2, ""))
        self.assertFalse(self.database.exists())

    @unittest.skipUnless(os.name == "posix", "POSIX symlink alias")
    def test_standalone_selection_keeps_resolved_queue_after_alias_retarget(self):
        queue_a = self.root / "queue-a"
        queue_b = self.root / "queue-b"
        for directory in (queue_a, queue_b):
            directory.mkdir(mode=0o700)
            os.chmod(directory, 0o700)
        alias = self.root / "queue-current"
        alias.symlink_to(queue_a, target_is_directory=True)
        config_path = self.root / "alias-config.json"
        config_path.write_text(json.dumps({
            "database": str(alias / "state.sqlite3"),
            "workers": {"dot": {}},
        }), encoding="utf-8")
        config = Config.load(config_path)
        expected = standalone_destination(str(config_path), config)
        with patch(
            "babojubus.dispatch.dispatcher.standalone_destination",
            side_effect=AssertionError("re-resolved standalone destination"),
        ):
            dispatcher = runtime.select_dispatcher(
                config, config_path=config_path, expected_destination=expected,
            )

        # Another valid standalone queue already exists at the new alias target.
        _Store(str(queue_b / "state.sqlite3"))
        replacement = self.root / "queue-next"
        replacement.symlink_to(queue_b, target_is_directory=True)
        os.replace(replacement, alias)
        self.assertNotEqual(standalone_destination(str(config_path), config), expected)

        sent = asyncio.run(dispatcher.batch_send(
            "batch-after-retarget", "dot", [TASK_ONE], channel="none", destination=expected,
        ))
        self.assertEqual(sent["batch_id"], "batch-after-retarget")
        self.assertEqual(
            dispatcher.batch_status("batch-after-retarget")["batch_id"], "batch-after-retarget",
        )
        for directory, expected_count in ((queue_a, 1), (queue_b, 0)):
            with _Store(str(directory / "state.sqlite3")).transaction(read_only=True) as db:
                count = db.execute("SELECT COUNT(*) FROM batches").fetchone()[0]
            self.assertEqual(count, expected_count, directory.name)

    def test_worker_builds_locally_without_selector_or_doorbell(self):
        server = Mock()
        with patch.object(runtime, "select_dispatcher", side_effect=AssertionError("selected dispatcher")), \
                patch.object(runtime, "Doorbell", side_effect=AssertionError("constructed doorbell")), \
                patch.object(runtime, "worker_server", return_value=server) as worker_server:
            code, out, err = self.run_cli("worker", "--port", "9123", "--host", "127.0.0.1")
            self.assertEqual((code, out, err), (0, "", ""))
            worker_server.assert_called_once()
            args, kwargs = worker_server.call_args
            self.assertEqual(
                (args[1].database, args[2], kwargs["oauth"], kwargs["host"]),
                (str(self.database), 9123, False, "127.0.0.1"),
            )
            server.run.assert_called_once_with(transport="streamable-http")

            code, out, err = self.run_cli("worker", "--port", "0")
            self.assertEqual((code, out), (2, ""))
            self.assertIn("Port must be between 1 and 65535.", err)
            worker_server.assert_called_once()
        self.assertTrue(self.database.exists())


class McpRuntimeTests(RuntimeFixture, unittest.IsolatedAsyncioTestCase):
    async def test_stdio_mcp_tools_use_selected_backend_without_local_storage(self):
        log = self.root / "calls.jsonl"
        tests_dir = Path(__file__).resolve().parent
        script = (
            "import sys\n"
            "sys.path.insert(0, sys.argv[1])\n"
            "import test_runtime\n"
            "test_runtime.serve_stdio(sys.argv[2], sys.argv[3])\n"
        )
        parameters = StdioServerParameters(
            command=sys.executable, args=["-c", script, str(tests_dir), str(log), str(self.config)],
            cwd=os.getcwd(), env=os.environ.copy(),
        )
        task_payload = TASK_ONE.model_dump(mode="json")
        async with Client(parameters, mode="legacy") as client:
            sent = await client.call_tool("bridge_batch_send", {
                "batch_id": "stdio-batch", "worker": "dot", "tasks": [task_payload], "channel": "events",
            })
            self.assertFalse(sent.is_error)
            self.assertEqual(sent.structured_content, {
                "batch_id": "stdio-batch",
                "notification": {"id": "custom-notice", "state": "accepted", "detail": "substitute"},
            })
            ring = await client.call_tool("bridge_ring_doorbell", {
                "batch_id": "stdio-batch", "worker": "dot", "request_id": "ring-1", "channel": "none",
            })
            self.assertFalse(ring.is_error)
            self.assertEqual(ring.structured_content["id"], "custom-ring")
            instruction = await client.call_tool("bridge_add_instruction", {
                "task_id": "stdio-batch:1", "request_id": "update-1", "instruction": "Check the edge case.",
            })
            self.assertFalse(instruction.is_error)
            self.assertEqual(instruction.structured_content["notifications"][0]["id"], "custom-update")
            reassigned = await client.call_tool("bridge_reassign_task", {
                "task_id": "stdio-batch:1", "request_id": "move-1", "worker": "other",
            })
            self.assertFalse(reassigned.is_error)
            self.assertEqual(reassigned.structured_content["notifications"][0]["id"], "custom-reassign")
            status = await client.call_tool("bridge_batch_status", {"batch_id": "stdio-batch"})
            self.assertFalse(status.is_error)
            self.assertEqual(status.structured_content, {
                "batch_id": "stdio-batch", "tasks": [], "notifications": [], "review_support": "available",
            })
            rejected = await client.call_tool("bridge_batch_send", {
                "batch_id": "reject", "worker": "dot", "tasks": [task_payload],
            })
            self.assertTrue(rejected.is_error)
            self.assertIn("Backend rejected submission.", rejected.content[0].text)

        calls = [json.loads(line) for line in log.read_text(encoding="utf-8").splitlines()]
        self.assertEqual(calls, [
            {"op": "select", "database": str(self.database)},
            {"op": "batch_send", "batch_id": "stdio-batch", "worker": "dot",
             "tasks": [task_payload], "channel": "events"},
            {"op": "ring_doorbell", "batch_id": "stdio-batch", "worker": "dot",
             "request_id": "ring-1", "channel": "none"},
            {"op": "add_instruction", "task_id": "stdio-batch:1",
             "request_id": "update-1", "instruction": "Check the edge case."},
            {"op": "reassign_task", "task_id": "stdio-batch:1", "request_id": "move-1", "worker": "other"},
            {"op": "batch_status", "batch_id": "stdio-batch", "wait": 0},
            {"op": "batch_send", "batch_id": "reject", "worker": "dot",
             "tasks": [task_payload], "channel": "auto"},
        ])
        self.assertFalse(self.database.exists())
