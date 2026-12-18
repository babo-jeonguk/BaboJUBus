"""The CLI and the stdio MCP Dispatcher work through a substitutable Dispatcher backend (HUB-01)."""
import asyncio
import io
import json
import os
import sys
import tempfile
import time
import unittest
from contextlib import ExitStack, redirect_stderr, redirect_stdout
from pathlib import Path
from unittest.mock import patch

from mcp import Client

from test_bridge import sdk_http_client

import babojubus.__main__ as cli
from babojubus._storage import _Store
from babojubus._subscriptions import EventSubscriptions
from babojubus.config import Config
from babojubus.dispatcher import Dispatcher, DispatcherBackend, open_dispatcher
from babojubus.queue import Queue
from babojubus.errors import PublicBridgeError
from babojubus.server import dispatcher_server, worker_server
from test_doorbell import TASK

RECEIPT = {"id": "n-1", "state": "disabled", "detail": "Notification suppressed by channel=none."}


def status(batch_id: str, state: str = "completed") -> dict:
    result = {"outcome": "unverified", "body": "No findings."} if state == "completed" else None
    return {
        "batch_id": batch_id,
        "tasks": [{"task_id": f"{batch_id}:1", "worker": "dot", "state": state, "revision": 1, "claimed_at": None,
                   "lease_until": None, "progress": None, "result": result}],
        "notifications": [],
    }


class FakeBackend:
    """Records calls; never touches SQLite or notification delivery."""

    def __init__(self):
        self.calls: list[tuple] = []
        self.batches: dict[str, list] = {}

    async def batch_send(self, batch_id, worker, tasks, *, channel):
        self.calls.append(("batch_send", batch_id, worker, len(tasks), channel))
        self.batches[batch_id] = tasks
        return {"batch_id": batch_id, "notification": RECEIPT}

    async def send_admitted(self, batch, worker, *, channel):
        self.calls.append(("send_admitted", batch.batch_id, worker, channel))
        self.batches[batch.batch_id] = list(batch.payloads)
        return {"batch_id": batch.batch_id, "notification": RECEIPT}

    async def ring_doorbell(self, batch_id, worker, request_id, *, channel):
        self.calls.append(("ring_doorbell", batch_id, worker, request_id, channel))
        return RECEIPT

    async def add_instruction(self, task_id, request_id, instruction):
        self.calls.append(("add_instruction", task_id, request_id, instruction))
        return {"notifications": [RECEIPT]}

    async def reassign_task(self, task_id, request_id, worker):
        self.calls.append(("reassign_task", task_id, request_id, worker))
        return {"notifications": [RECEIPT]}

    def batch_status(self, batch_id, *, wait=0):
        self.calls.append(("batch_status", batch_id, wait))
        if batch_id not in self.batches:
            raise PublicBridgeError("UNKNOWN_BATCH", "Unknown batch.")
        return status(batch_id)


def no_local_infrastructure(stack: ExitStack) -> None:
    for target in ("babojubus.__main__._Store", "babojubus.dispatcher._Store",
                   "babojubus.dispatcher.EventSubscriptions", "babojubus.dispatcher.Doorbell"):
        stack.enter_context(patch(target, side_effect=AssertionError(f"{target} was initialized")))


class BackendTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        self.config = self.root / "config.json"
        self.config.write_text(json.dumps({"workers": {"dot": {}}, "database": "state.sqlite3"}), encoding="utf-8")
        self.config.chmod(0o600)

    def cli(self, *args, exit_code=0, stdin=""):
        argv = ["babojubus", "--json-errors", "--config", str(self.config), *map(str, args)]
        out, err = io.StringIO(), io.StringIO()
        with patch.object(sys, "argv", argv), patch.object(sys, "stdin", io.StringIO(stdin)), \
                redirect_stdout(out), redirect_stderr(err):
            code = 0
            try:
                cli.main()
            except SystemExit as exit:
                code = exit.code
        self.assertEqual(code, exit_code, err.getvalue() + out.getvalue())
        return json.loads(err.getvalue() if code else out.getvalue())

    def test_existing_config_selects_standalone(self):
        backend = open_dispatcher(Config.load(self.config))
        self.assertIsInstance(backend, Dispatcher)
        self.assertIsInstance(backend, DispatcherBackend)
        self.assertIsInstance(FakeBackend(), DispatcherBackend)
        self.assertTrue((self.root / "state.sqlite3").exists())

    def write_task(self):
        task = self.root / "task.json"
        task.write_text(TASK.model_dump_json(), encoding="utf-8")
        return task

    def test_standalone_cli_and_mcp_through_worker_completion(self):
        """Public CLI and stdio MCP Dispatcher (default backend) -> Worker claim/submit -> results."""
        token = "w" * 40
        self.config.write_text(json.dumps({"workers": {"dot": {"token_env": "BACKEND_TEST_TOKEN"}}, "database": "state.sqlite3"}),
                               encoding="utf-8")
        sent = self.cli("dispatch", "std-1", "--worker", "dot", "--channel", "none", "--task", self.write_task())
        self.assertEqual(sent["notification"]["state"], "disabled")

        async def mcp_send():
            async with Client(dispatcher_server(open_dispatcher(Config.load(self.config)))) as local:
                reply = await local.call_tool("bridge_batch_send", {
                    "batch_id": "std-2", "worker": "dot", "tasks": [TASK.model_dump(mode="json")], "channel": "none",
                })
                self.assertFalse(reply.is_error)

        asyncio.run(mcp_send())
        config = Config.load(self.config)
        store = _Store(config.database)
        with patch.dict(os.environ, {"BACKEND_TEST_TOKEN": token}):
            app = worker_server(Queue(store, config.lease_seconds), config, 8731,
                                events=EventSubscriptions(store, clock=time.time)).streamable_http_app()

        async def work():
            async with app.router.lifespan_context(app), sdk_http_client(
                app, "http://localhost:8731/mcp", headers={"Authorization": f"Bearer {token}"},
            ) as worker:
                for batch in ("std-1", "std-2"):
                    claim = (await worker.call_tool("bridge_claim_tasks", {"batch_id": batch})).structured_content["tasks"][0]
                    submitted = await worker.call_tool("bridge_submit_result", {
                        "task_id": claim["task_id"], "claim_token": claim["claim_token"], "revision": claim["revision"],
                        "result": {"outcome": "unverified", "body": f"Answer for {batch}."},
                    })
                    self.assertFalse(submitted.is_error, submitted)

        asyncio.run(work())
        done = self.cli("status", "std-1", "--wait", "5")
        self.assertEqual((done["tasks"][0]["state"], done["tasks"][0]["result"]["body"]), ("unverified", "Answer for std-1."))

        async def mcp_status():
            async with Client(dispatcher_server(open_dispatcher(Config.load(self.config)))) as local:
                return (await local.call_tool("bridge_batch_status", {"batch_id": "std-2"})).structured_content

        self.assertEqual(asyncio.run(mcp_status())["tasks"][0]["result"]["body"], "Answer for std-2.")

    def test_standalone_notification_failure_keeps_accepted_batch(self):
        self.config.write_text(json.dumps({
            "database": "state.sqlite3",
            "smtp": {"host": "smtp.invalid", "password_env_by_sender": {"owner@example.com": "BACKEND_MISSING_PASSWORD"}},
            "workers": {"dot": {"dot_email": "dot@team.dotmail.com", "owner_email": "owner@example.com"}},
        }), encoding="utf-8")
        with patch("socket.socket.connect", side_effect=AssertionError("Unexpected network connection")):
            sent = self.cli("dispatch", "fail-1", "--worker", "dot", "--channel", "smtp", "--task", self.write_task())
        self.assertEqual(sent["notification"]["state"], "failed")
        self.assertEqual(self.cli("status", "fail-1")["tasks"][0]["state"], "queued")

    def test_cli_submits_and_queries_through_substitute_backend(self):
        backend = FakeBackend()
        task = self.write_task()
        with ExitStack() as stack:
            no_local_infrastructure(stack)
            stack.enter_context(patch.object(cli, "open_dispatcher", return_value=backend))
            sent = self.cli("dispatch", "fake-1", "--worker", "dot", "--channel", "none", "--task", task)
            self.assertEqual(sent, {"batch_id": "fake-1", "notification": RECEIPT})
            self.assertEqual(self.cli("status", "fake-1", "--wait", "5"), status("fake-1"))
            self.assertEqual(self.cli("status", "missing", exit_code=2)["error"]["code"], "UNKNOWN_BATCH")
        self.assertEqual([call[0] for call in backend.calls], ["send_admitted", "batch_status", "batch_status"])
        self.assertEqual(backend.calls[1], ("batch_status", "fake-1", 5))
        self.assertFalse((self.root / "state.sqlite3").exists())

    def test_stdio_dispatcher_tools_through_substitute_backend(self):
        backend = FakeBackend()

        async def run():
            with ExitStack() as stack:
                no_local_infrastructure(stack)
                async with Client(dispatcher_server(backend)) as local:
                    sent = await local.call_tool("bridge_batch_send", {
                        "batch_id": "fake-2", "worker": "dot", "tasks": [TASK.model_dump(mode="json")], "channel": "none",
                    })
                    self.assertEqual(sent.structured_content, {"batch_id": "fake-2", "notification": RECEIPT})
                    checked = await local.call_tool("bridge_batch_status", {"batch_id": "fake-2"})
                    self.assertEqual(checked.structured_content, status("fake-2"))
                    await local.call_tool("bridge_ring_doorbell", {"batch_id": "fake-2", "worker": "dot", "request_id": "r-1"})
                    await local.call_tool("bridge_add_instruction", {"task_id": "fake-2:1", "request_id": "r-2", "instruction": "Also check X."})
                    await local.call_tool("bridge_reassign_task", {"task_id": "fake-2:1", "request_id": "r-3", "worker": "dot"})
                    missing = await local.call_tool("bridge_batch_status", {"batch_id": "missing"})
                    self.assertTrue(missing.is_error)

        asyncio.run(run())
        self.assertEqual([call[0] for call in backend.calls], [
            "batch_send", "batch_status", "ring_doorbell", "add_instruction", "reassign_task", "batch_status",
        ])

    def test_tool_surface_is_backend_independent(self):
        standalone = open_dispatcher(Config.load(self.config))

        async def tools(server):
            async with Client(server) as local:
                listed = await local.list_tools()
                return [(tool.name, tool.input_schema, tool.annotations) for tool in listed.tools]

        self.assertEqual(asyncio.run(tools(dispatcher_server(FakeBackend()))), asyncio.run(tools(dispatcher_server(standalone))))


if __name__ == "__main__":
    unittest.main()
