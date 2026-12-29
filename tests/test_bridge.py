import asyncio
import json
import os
import subprocess
import sys
import tempfile
import time
import unittest
from contextlib import asynccontextmanager
from pathlib import Path
from unittest.mock import patch

import httpx
import httpx2
import jwt
from cryptography.hazmat.primitives.asymmetric import rsa
from mcp import Client, StdioServerParameters
from mcp.client.streamable_http import streamable_http_client
from mcp.server.auth.provider import AccessToken
from mcp.types import ToolAnnotations
from mcp.types.version import LATEST_MODERN_VERSION

from babojubus.prepare import bounded_capture
from babojubus.hub import server as server_module
from babojubus.core._encoding import encoded
from babojubus.storage._storage import _Store
from babojubus.core.config import Config
from babojubus.dispatch.dispatcher import Dispatcher
from babojubus.notify.doorbell import Doorbell
from babojubus.hub.mcp_events import EVENT, EventSubscriptions
from babojubus.prepare.prepare import DIFF_ARTIFACT, prepare_task, prepare_tasks
from babojubus.prepare.prepare_inputs import TaskSpec, git_source
from babojubus.queue.queue import Queue
from babojubus.core._task_outcome import Result
from babojubus.core.task_snapshot import Task, task_wire_payload
from babojubus.hub.server import OAuthVerifier, _classify_bind_host, worker_server
from test_mcp_events import KEY, ScriptedCallback, during_reserved_write, params

TOKEN = "a" * 40
OTHER = "b" * 40
SAMPLE = Task(
    task_version=2, project="Example", instruction="Review the change.",
    model="gpt-6.3-astra", effort="high", allowed_paths=["main.py"], artifacts={"main.py": "pass\n"},
)


@asynccontextmanager
async def sdk_http_transport(app, url, *, base_url="http://localhost:8731", headers=None):
    async with httpx2.AsyncClient(
        transport=httpx2.ASGITransport(app=app),
        base_url=base_url,
        headers=headers,
        timeout=httpx2.Timeout(30, read=300),
    ) as http:
        async with streamable_http_client(url, http_client=http) as streams:
            yield streams


def sdk_http_client(app, url, *, base_url="http://localhost:8731", headers=None):
    return Client(
        sdk_http_transport(app, url, base_url=base_url, headers=headers),
        mode="legacy",
    )

LOCAL_MUTATION = ToolAnnotations(readOnlyHint=False, destructiveHint=True, idempotentHint=False, openWorldHint=False)
NOTIFICATION = ToolAnnotations(readOnlyHint=False, destructiveHint=False, idempotentHint=True, openWorldHint=True)
CHANNEL_SCHEMA = {"type": "string", "default": "auto", "enum": ["auto", "events", "smtp", "none"]}

# Each tool's annotations, required arguments and optional arguments, as its server advertises them.
DISPATCHER_TOOLS = {
    "bridge_resolve_worker": (ToolAnnotations(readOnlyHint=True, openWorldHint=True), set(), set()),
    "bridge_list_workers": (ToolAnnotations(readOnlyHint=True, openWorldHint=True), set(), set()),
    "bridge_batch_send": (NOTIFICATION, {"batch_id", "tasks"}, {"worker", "channel", "destination"}),
    "bridge_ring_doorbell": (NOTIFICATION, {"batch_id", "worker", "request_id"}, {"channel"}),
    "bridge_add_instruction": (NOTIFICATION, {"task_id", "request_id", "instruction"}, set()),
    "bridge_reassign_task": (
        ToolAnnotations(readOnlyHint=False, destructiveHint=True, idempotentHint=True, openWorldHint=True),
        {"task_id", "request_id", "worker"}, set(),
    ),
    "bridge_batch_status": (LOCAL_MUTATION, {"batch_id"}, set()),
    "bridge_find_results": (
        ToolAnnotations(readOnlyHint=True, openWorldHint=False),
        {"worker", "from_utc", "until_utc"}, {"limit", "cursor"},
    ),
    "bridge_set_result_review": (
        ToolAnnotations(readOnlyHint=False, destructiveHint=False, idempotentHint=True, openWorldHint=False),
        {"task_id", "flagged", "expected_generation", "expected_epoch"}, set(),
    ),
}
WORKER_TOOLS = {
    "bridge_claim_tasks": (LOCAL_MUTATION, set(), {"limit", "batch_id"}),
    "bridge_get_task": (
        ToolAnnotations(readOnlyHint=True, openWorldHint=False), {"task_id", "claim_token"}, set(),
    ),
    "bridge_read_artifact": (
        ToolAnnotations(readOnlyHint=True, openWorldHint=False),
        {"task_id", "claim_token", "revision", "path", "offset", "limit"}, set(),
    ),
    "bridge_report_progress": (LOCAL_MUTATION, {"task_id", "claim_token", "progress"}, set()),
    "bridge_submit_result": (
        ToolAnnotations(readOnlyHint=False, destructiveHint=False, idempotentHint=True, openWorldHint=False),
        {"task_id", "claim_token", "revision", "result"}, set(),
    ),
}


class BridgeTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        self.config = Config(
            database=str(self.root / "state.sqlite3"),
            workers={
                "dot": {"token_env": "DOT_TEST_TOKEN", "oauth_subject": "test-dot"},
                "other": {"token_env": "OTHER_TEST_TOKEN"},
            },
        )
        self.store = _Store(self.config.database)
        self.queue = Queue(self.store, 1800)
        self.events = EventSubscriptions(self.store, clock=time.time)

    async def assert_tool_metadata(self, session, expected, *, scope=None):
        self.assertTrue(session.instructions and session.instructions.strip())
        tools = (await session.list_tools()).tools
        self.assertCountEqual([tool.name for tool in tools], expected.keys())
        schemas = {}
        for tool in tools:
            with self.subTest(tool=tool.name):
                annotations, required, optional = expected[tool.name]
                wire_tool = tool.model_dump(by_alias=True, exclude_unset=True)
                self.assertEqual(wire_tool["annotations"], annotations.model_dump(by_alias=True, exclude_unset=True))
                schema = tool.input_schema
                self.assertEqual(set(schema.get("required", [])), required)
                self.assertEqual(set(schema["properties"]), required | optional)
                if scope is None:
                    self.assertNotIn("securitySchemes", wire_tool.get("_meta") or {})
                else:
                    self.assertEqual(wire_tool["_meta"]["securitySchemes"], [{"type": "oauth2", "scopes": [scope]}])
                schemas[tool.name] = schema
        return schemas

    def assert_model_fields(self, schema, reference, model, *, required, optional):
        self.assertEqual(reference, f"#/$defs/{model}")
        definition = schema["$defs"][model]
        self.assertEqual(set(definition.get("required", [])), required)
        self.assertEqual(set(definition["properties"]), required | optional)
        return definition["properties"]

    def assert_instruction_schema(self, prop):
        self.assertEqual((prop["type"], prop["minLength"], prop["maxLength"]), ("string", 1, 16000))

    async def assert_dispatcher_contract(self, session):
        schemas = await self.assert_tool_metadata(session, DISPATCHER_TOOLS)
        for name in ("bridge_batch_send", "bridge_ring_doorbell"):
            channel = schemas[name]["properties"]["channel"]
            self.assertEqual({key: channel[key] for key in CHANNEL_SCHEMA}, CHANNEL_SCHEMA)
        self.assert_instruction_schema(schemas["bridge_add_instruction"]["properties"]["instruction"])
        send = schemas["bridge_batch_send"]
        task = self.assert_model_fields(
            send, send["properties"]["tasks"]["items"]["$ref"], "Task",
            required={"task_version", "project", "instruction", "model", "effort", "allowed_paths", "artifacts"},
            optional={"committed_paths", "profile_id", "indexed"},
        )
        self.assertEqual(task["task_version"]["const"], 2)
        self.assertEqual(task["model"]["pattern"], r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$")
        self.assertEqual(task["effort"]["pattern"], r"^[a-z][a-z0-9_-]{0,31}$")

    async def assert_worker_contract(self, session, *, scope=None):
        schemas = await self.assert_tool_metadata(session, WORKER_TOOLS, scope=scope)
        claim = schemas["bridge_claim_tasks"]
        limit = claim["properties"]["limit"]
        self.assertEqual((limit["type"], limit["default"]), ("integer", 6))
        batch_id = claim["properties"]["batch_id"]
        self.assertEqual(batch_id["anyOf"], [{"type": "string"}, {"type": "null"}])
        self.assertIsNone(batch_id["default"])
        self.assert_instruction_schema(schemas["bridge_report_progress"]["properties"]["progress"])
        submit = schemas["bridge_submit_result"]
        self.assertEqual(submit["properties"]["revision"]["type"], "integer")
        result = self.assert_model_fields(
            submit, submit["properties"]["result"]["$ref"], "Result",
            required={"outcome", "body"}, optional={"model", "effort", "run_reference"},
        )
        self.assertEqual(result["outcome"]["enum"], ["completed", "unverified", "blocked"])

    def stdio_dispatcher(self):
        config_path = self.root / "config.json"
        config_path.write_text(self.config.model_dump_json(), encoding="utf-8")
        return StdioServerParameters(
            command=sys.executable, args=["-m", "babojubus", "--config", str(config_path), "dispatcher"],
            cwd=os.getcwd(), env=os.environ.copy(),
        )

    async def test_dispatcher_contract_over_stdio(self):
        async with Client(self.stdio_dispatcher(), mode="legacy") as local:
            await self.assert_dispatcher_contract(local)

    async def test_bearer_worker_contract_over_http(self):
        with patch.dict(os.environ, {"DOT_TEST_TOKEN": TOKEN, "OTHER_TEST_TOKEN": OTHER}):
            app = worker_server(self.queue, self.config, 8731, events=self.events).streamable_http_app()
        headers = {"Authorization": f"Bearer {TOKEN}"}
        async with app.router.lifespan_context(app), sdk_http_client(
            app, "http://localhost:8731/mcp", headers=headers,
        ) as worker:
            await self.assert_worker_contract(worker)

    async def test_v2_default_protocol_negotiation(self):
        async with Client(self.stdio_dispatcher()) as local:
            self.assertEqual(local.protocol_version, LATEST_MODERN_VERSION)
            await self.assert_dispatcher_contract(local)
        with patch.dict(os.environ, {"DOT_TEST_TOKEN": TOKEN, "OTHER_TEST_TOKEN": OTHER}):
            app = worker_server(self.queue, self.config, 8731, events=self.events).streamable_http_app()
        headers = {"Authorization": f"Bearer {TOKEN}"}
        async with app.router.lifespan_context(app), Client(
            sdk_http_transport(app, "http://localhost:8731/mcp", headers=headers),
        ) as worker:
            self.assertEqual(worker.protocol_version, LATEST_MODERN_VERSION)
            await self.assert_worker_contract(worker)
            claim = await worker.call_tool("bridge_claim_tasks", {})
            self.assertEqual(claim.structured_content, {"tasks": []})

    async def test_mcp_dispatch_claim_and_submit(self):
        results = [
            {"outcome": "completed", "body": "No findings in the selected file.",
             "model": "gpt-6.3-astra", "effort": "high", "run_reference": "test-run"},
            {"outcome": "unverified", "body": "No findings in the selected file. Run reference unavailable."},
            {"outcome": "blocked", "body": "Required diff unavailable. Partial finding: the snapshot parses."},
        ]
        async with Client(self.stdio_dispatcher(), mode="legacy") as local:
            await self.assert_dispatcher_contract(local)
            submitted = await local.call_tool("bridge_batch_send", {
                "batch_id": "batch1", "worker": "dot", "tasks": [SAMPLE.model_dump()] * len(results), "channel": "none",
            })
            self.assertFalse(submitted.is_error)
            self.assertEqual(submitted.structured_content["notification"]["state"], "disabled")
            self.assertEqual(submitted.structured_content["notification"]["detail"],
                             "Notification suppressed by channel=none.")
            with patch.dict(os.environ, {"DOT_TEST_TOKEN": TOKEN, "OTHER_TEST_TOKEN": OTHER}):
                app = worker_server(self.queue, self.config, 8731, events=self.events, oauth=False).streamable_http_app()
            async with app.router.lifespan_context(app):
                async with httpx.AsyncClient(transport=httpx.ASGITransport(app), base_url="http://localhost:8731") as http:
                    denied = await http.post("/mcp", json={})
                    self.assertEqual(denied.status_code, 401)
                other_headers = {"Authorization": f"Bearer {OTHER}"}
                async with sdk_http_client(app, "http://localhost:8731/mcp", headers=other_headers) as worker:
                    empty = await worker.call_tool("bridge_claim_tasks", {"batch_id": "batch1"})
                    self.assertEqual(empty.structured_content, {"tasks": []})
                token_headers = {"Authorization": f"Bearer {TOKEN}"}
                async with sdk_http_client(app, "http://localhost:8731/mcp", headers=token_headers) as worker:
                    async def call_with_lock(name, arguments, *, writes=True):
                        return await during_reserved_write(
                            self.config.database, lambda: worker.call_tool(name, arguments), writes=writes,
                        )

                    claimed = await call_with_lock("bridge_claim_tasks", {"batch_id": "batch1"})
                    claims = claimed.structured_content["tasks"]
                    self.assertEqual(len(claims), len(results))
                    claim = claims[0]
                    keys = {key: claim[key] for key in ("task_id", "claim_token")}
                    task = await call_with_lock("bridge_get_task", keys, writes=False)
                    self.assertEqual(task.structured_content["artifacts"], SAMPLE.artifacts)
                    self.assertEqual(task.structured_content["committed_paths"], SAMPLE.committed_paths)
                    report = await call_with_lock("bridge_report_progress", {**keys, "progress": "Reviewing"})
                    self.assertEqual(report.structured_content["revision"], 1)
                    arguments = [
                        {**{key: claim[key] for key in ("task_id", "claim_token", "revision")}, "result": result}
                        for claim, result in zip(claims, results)
                    ]
                    contradictory = {
                        **arguments[1], "result": {**results[0], "outcome": "unverified"},
                    }
                    rejected = await worker.call_tool("bridge_submit_result", contradictory)
                    self.assertTrue(rejected.is_error)
                    self.assertIn(
                        "Unverified reviews cannot include complete matching execution evidence. "
                        "Report completed if verified, or omit unverifiable fields.", rejected.content[0].text,
                    )
                    before = await local.call_tool("bridge_batch_status", {"batch_id": "batch1"})
                    pending = before.structured_content["tasks"][1]
                    self.assertEqual((pending["state"], pending["result"]), ("claimed", None))

                    for argument in arguments:
                        accepted = await call_with_lock("bridge_submit_result", argument)
                        self.assertFalse(accepted.is_error)
                        self.assertEqual(accepted.structured_content, {
                            "task_id": argument["task_id"], "state": argument["result"]["outcome"],
                        })
                        replay = await worker.call_tool("bridge_submit_result", argument)
                        self.assertFalse(replay.is_error)
                        self.assertEqual(replay.structured_content, accepted.structured_content)
                    conflict = await worker.call_tool("bridge_submit_result", contradictory)
                    self.assertTrue(conflict.is_error)
                    self.assertIn("A different result was already submitted.", conflict.content[0].text)
            status = await local.call_tool("bridge_batch_status", {"batch_id": "batch1"})
            self.assertEqual(
                [(task["state"], task["result"]["body"]) for task in status.structured_content["tasks"]],
                [(result["outcome"], result["body"]) for result in results],
            )

    async def test_mcp_dispatch_claim_and_submit_for_profiled_custom_model(self):
        profiled = Task(
            task_version=2, project="Example", instruction="Analyze the change.", model="example-model-v2",
            effort="medium", profile_id="paper-compare", allowed_paths=["main.py"], artifacts={"main.py": "pass\n"},
        )
        async with Client(self.stdio_dispatcher(), mode="legacy") as local:
            submitted = await local.call_tool("bridge_batch_send", {
                "batch_id": "profile-batch", "worker": "dot", "tasks": [profiled.model_dump()], "channel": "none",
            })
            self.assertFalse(submitted.is_error)
            with patch.dict(os.environ, {"DOT_TEST_TOKEN": TOKEN, "OTHER_TEST_TOKEN": OTHER}):
                app = worker_server(self.queue, self.config, 8731, events=self.events).streamable_http_app()
            headers = {"Authorization": f"Bearer {TOKEN}"}
            async with app.router.lifespan_context(app), sdk_http_client(
                app, "http://localhost:8731/mcp", headers=headers,
            ) as worker:
                claimed = await worker.call_tool("bridge_claim_tasks", {"batch_id": "profile-batch"})
                claim, = claimed.structured_content["tasks"]
                self.assertEqual(
                    (claim["task_version"], claim["model"], claim["effort"], claim["profile_id"]),
                    (2, "example-model-v2", "medium", "paper-compare"),
                )
                self.assertNotIn("role", claim)
                keys = {key: claim[key] for key in ("task_id", "claim_token")}
                task = await worker.call_tool("bridge_get_task", keys)
                self.assertEqual(task.structured_content["task_version"], 2)
                self.assertNotIn("role", task.structured_content)
                self.assertEqual(task.structured_content["model"], "example-model-v2")
                self.assertEqual(task.structured_content["effort"], "medium")
                self.assertEqual(task.structured_content["profile_id"], "paper-compare")
                result = {
                    "outcome": "completed", "body": "Analysis complete.",
                    "model": "example-model-v2", "effort": "medium", "run_reference": "run-profile",
                }
                accepted = await worker.call_tool("bridge_submit_result", {
                    **keys, "revision": claim["revision"], "result": result,
                })
                self.assertFalse(accepted.is_error)
                self.assertEqual(accepted.structured_content, {
                    "task_id": claim["task_id"], "state": "completed",
                })
            status = await local.call_tool("bridge_batch_status", {"batch_id": "profile-batch"})
            stored, = status.structured_content["tasks"]
            self.assertEqual(stored["state"], "completed")
            self.assertEqual((stored["result"]["model"], stored["result"]["effort"]), ("example-model-v2", "medium"))

    async def test_omitted_worker_needs_a_single_registration_in_cli_and_mcp(self):
        profiled = SAMPLE.model_copy(update={
            "model": "example-model-v2", "effort": "medium", "profile_id": "paper-compare",
        })
        task_file = self.root / "task.json"
        task_file.write_text(profiled.model_dump_json(), encoding="utf-8")
        both = self.config

        async def cli(*arguments):
            return await asyncio.to_thread(
                subprocess.run,
                [sys.executable, "-m", "babojubus", "--json-errors", "--config", str(self.root / "config.json"), *arguments],
                text=True, capture_output=True, timeout=60,
            )

        async def dispatch(batch_id, *worker):
            return await cli("dispatch", batch_id, *worker, "--channel", "none", "--task", str(task_file))

        async def send(session, batch_id, **worker):
            return await session.call_tool("bridge_batch_send", {
                "batch_id": batch_id, "tasks": [profiled.model_dump()], "channel": "none", **worker,
            })

        selection = {"worker": "dot", "reason": "sole_registered"}
        self.config = both.model_copy(update={"workers": {"dot": both.workers["dot"]}})
        async with Client(self.stdio_dispatcher(), mode="legacy") as local:
            named = await local.call_tool("bridge_resolve_worker", {})
            self.assertEqual(named.structured_content, selection)
            self.assertEqual(json.loads((await cli("workers", "resolve")).stdout), selection)
            receipts = {"mcp-sole": (await send(local, "mcp-sole")).structured_content}
            dispatched = await dispatch("cli-sole")
            self.assertEqual(dispatched.returncode, 0, dispatched.stderr)
            receipts["cli-sole"] = json.loads(dispatched.stdout)

        both = both.model_copy(update={"workers": {
            worker: both.workers[worker].model_copy(update={"display_name": "업무"}) for worker in ("other", "dot")
        }})
        self.config = both
        async with Client(self.stdio_dispatcher(), mode="legacy") as local:
            for code, worker in (("WORKER_REQUIRED", None), ("UNKNOWN_WORKER", "ghost")):
                rejected = [
                    await send(local, "rejected", **({"worker": worker} if worker else {})),
                    await dispatch("rejected", *(("--worker", worker) if worker else ())),
                ]
                with self.subTest(code=code):
                    self.assertTrue(rejected[0].is_error)
                    self.assertIn(f"{code}: ", rejected[0].content[0].text)
                    self.assertEqual(rejected[1].returncode, 2)
                    self.assertEqual(json.loads(rejected[1].stderr)["error"]["code"], code)
            for refused in (await local.call_tool("bridge_resolve_worker", {}), await send(local, "mcp-sole")):
                self.assertIn("WORKER_REQUIRED: ", refused.content[0].text)
            listed = (await local.call_tool("bridge_list_workers", {})).structured_content
            self.assertEqual(listed, {
                "workers": [
                    {"worker_id": worker, "display_name": "업무", "suspended": False, "is_default": False}
                    for worker in ("dot", "other")
                ],
                "default_worker": None, "default_missing": False,
            })
            self.assertEqual(json.loads((await cli("workers", "list", "--json")).stdout), listed)
            # A caller that lists and then stops has queued nothing.
            unknown = await local.call_tool("bridge_batch_status", {"batch_id": "rejected"})
            self.assertTrue(unknown.is_error)
            # The caller's exact ID recovers the first receipt after the registry stopped being unambiguous.
            retried = await send(local, "mcp-sole", worker="dot")
            self.assertEqual(retried.structured_content, receipts["mcp-sole"])
            retried = await dispatch("cli-sole", "--worker", "dot")
            self.assertEqual(json.loads(retried.stdout), receipts["cli-sole"])
            self.assertFalse((await send(local, "chosen", worker="other")).is_error)

        self.assertEqual([task["batch_id"] for task in self.queue.claim("other", 6, None)], ["chosen"])
        claimed = self.queue.claim("dot", 6, None)
        self.assertCountEqual([task["batch_id"] for task in claimed], ["mcp-sole", "cli-sole"])
        self.assertEqual(
            {(task["model"], task["effort"], task["profile_id"]) for task in claimed},
            {("example-model-v2", "medium", "paper-compare")},
        )

    async def test_registry_and_default_edits_reach_a_local_dispatcher_when_it_restarts(self):
        config_path = self.root / "config.json"
        registry = self.config.workers

        async def listed(session):
            directory = (await session.call_tool("bridge_list_workers", {})).structured_content
            return (
                [worker["worker_id"] for worker in directory["workers"]],
                directory["default_worker"], directory["default_missing"],
            )

        async def send(session, batch_id, **worker):
            return await session.call_tool("bridge_batch_send", {
                "batch_id": batch_id, "tasks": [SAMPLE.model_dump()], "channel": "none", **worker,
            })

        async def cli(*arguments):
            ran = await asyncio.to_thread(
                subprocess.run, [sys.executable, "-m", "babojubus", "--config", str(config_path), *arguments],
                text=True, capture_output=True, timeout=60,
            )
            return json.loads(ran.stdout)

        self.config = self.config.model_copy(update={"default_worker": "dot"})
        async with Client(self.stdio_dispatcher(), mode="legacy") as running:
            saved = config_path.read_bytes()
            for batch_id, worker, expected in (
                ("default", {}, "dot"), ("override", {"worker": "other"}, "other"), ("again", {}, "dot"),
            ):
                receipt = (await send(running, batch_id, **worker)).structured_content
                self.assertEqual((receipt["worker"], config_path.read_bytes()), (expected, saved))

            # The running process keeps one registry for listing, admission and notices. A new one reads the edit.
            self.config = self.config.model_copy(update={"workers": {"other": registry["other"]}})
            async with Client(self.stdio_dispatcher(), mode="legacy") as restarted:
                self.assertEqual(await listed(running), (["dot", "other"], "dot", False))
                self.assertEqual(await listed(restarted), (["other"], "dot", True))
                self.assertEqual(await cli("workers", "resolve"), {"worker": "dot", "reason": "standalone_default"})
                refused = await send(restarted, "removed")
                self.assertIn("UNKNOWN_WORKER: ", refused.content[0].text)
                # The first receipt survives the removal, and a valid ID overrides the stale default.
                replay = await send(restarted, "override", worker="other")
                self.assertFalse((await send(restarted, "repaired", worker="other")).is_error)
                self.assertFalse(replay.is_error, replay.content)

        self.config = self.config.model_copy(update={"default_worker": None})
        async with Client(self.stdio_dispatcher(), mode="legacy") as cleared:
            self.assertEqual(await listed(cleared), (["other"], None, False))
            self.assertEqual((await send(cleared, "sole")).structured_content["worker"], "other")

    async def test_failed_notification_then_worker_completion_and_fresh_cli_status(self):
        detail = "No SMTP credential is configured for this Dot's ChatGPT owner address."
        config_path = self.root / "config.json"
        config_path.write_text(json.dumps({
            "database": self.config.database,
            "workers": {
                "dot": {
                    "token_env": "DOT_TEST_TOKEN", "oauth_subject": "test-dot",
                    "dot_email": "receiver@workspace.dotmail.com", "owner_email": "owner@example.com",
                },
                "other": {"token_env": "OTHER_TEST_TOKEN"},
            },
            "smtp": {"host": "smtp.example.com", "password_env_by_sender": {}},
        }), encoding="utf-8")
        task_file = self.root / "task.json"
        task_file.write_text(SAMPLE.model_dump_json(), encoding="utf-8")
        cli = [sys.executable, "-m", "babojubus", "--config", str(config_path)]
        dispatched = await asyncio.to_thread(
            subprocess.run,
            [*cli, "dispatch", "notify-fail", "--worker", "dot", "--channel", "auto", "--task", str(task_file)],
            text=True, capture_output=True, timeout=120,
        )
        self.assertEqual(dispatched.returncode, 0, dispatched.stderr)
        receipt = json.loads(dispatched.stdout)
        self.assertEqual(receipt["batch_id"], "notify-fail")
        self.assertEqual(receipt["notification"]["state"], "failed")
        self.assertEqual(receipt["notification"]["detail"], detail)

        result = {
            "outcome": "completed", "body": "No defects found.",
            "model": SAMPLE.model, "effort": SAMPLE.effort, "run_reference": "run-bridge-1",
        }
        with patch.dict(os.environ, {"DOT_TEST_TOKEN": TOKEN, "OTHER_TEST_TOKEN": OTHER}):
            app = worker_server(self.queue, self.config, 8731, events=self.events).streamable_http_app()
        headers = {"Authorization": f"Bearer {TOKEN}"}
        async with app.router.lifespan_context(app), sdk_http_client(
            app, "http://localhost:8731/mcp", headers=headers,
        ) as worker:
            claimed = await worker.call_tool("bridge_claim_tasks", {"batch_id": "notify-fail"})
            self.assertFalse(claimed.is_error)
            claim, = claimed.structured_content["tasks"]
            keys = {name: claim[name] for name in ("task_id", "claim_token")}
            fetched = await worker.call_tool("bridge_get_task", keys)
            self.assertFalse(fetched.is_error)
            self.assertEqual(fetched.structured_content["instruction"], SAMPLE.instruction)
            accepted = await worker.call_tool("bridge_submit_result", {
                **keys, "revision": claim["revision"], "result": result,
            })
            self.assertFalse(accepted.is_error)
            self.assertEqual(accepted.structured_content, {"task_id": claim["task_id"], "state": "completed"})

        status = await asyncio.to_thread(
            subprocess.run, [*cli, "status", "notify-fail", "--wait", "1"],
            text=True, capture_output=True, timeout=120,
        )
        self.assertEqual(status.returncode, 0, status.stderr)
        snapshot = json.loads(status.stdout)
        task, = snapshot["tasks"]
        self.assertEqual(
            (task["task_id"], task["worker"], task["state"], task["result"]),
            (claim["task_id"], "dot", "completed", result),
        )
        notification, = snapshot["notifications"]
        self.assertEqual(
            (notification["id"], notification["state"], notification["detail"]),
            (receipt["notification"]["id"], "failed", detail),
        )

    async def test_worker_subscribes_and_dispatcher_sends_mcp_event(self):
        callback = ScriptedCallback()
        events = EventSubscriptions(self.store, clock=time.time, callback=callback)
        with patch.dict(os.environ, {"DOT_TEST_TOKEN": TOKEN, "OTHER_TEST_TOKEN": OTHER}):
            app = worker_server(self.queue, self.config, 8731, events=events).streamable_http_app()
        async with app.router.lifespan_context(app), httpx.AsyncClient(
            transport=httpx.ASGITransport(app), base_url="http://localhost:8731",
            headers={"Accept": "application/json", "Authorization": f"Bearer {TOKEN}"},
        ) as http:
            async def request(method, arguments):
                response = await http.post("/mcp", json={
                    "jsonrpc": "2.0", "id": 1, "method": method, "params": arguments,
                })
                return response.json()["result"]

            subscription = await request("events/subscribe", params())
            reopened = _Store(self.config.database)
            queue = Queue(reopened, 1800)
            events = EventSubscriptions(reopened, clock=time.time, callback=callback)
            bell = Doorbell(reopened, self.config, clock=time.time, events=events)
            dispatcher = Dispatcher(queue, self.config, doorbell=bell)
            sent = await dispatcher.batch_send("event-batch", "dot", [SAMPLE], channel="auto")
            self.assertEqual(sent["notification"]["state"], "accepted")
            _, subscription_id, event_id, event, keys, read_challenge = callback.calls[-1]
            self.assertEqual((subscription_id, keys, read_challenge), (subscription["id"], (KEY,), False))
            self.assertEqual((event["eventId"], event["name"], event["data"]), (
                event_id, EVENT, {"batch_id": "event-batch", "kind": "new"},
            ))
            self.assertEqual(await request("events/unsubscribe", params(None)), {})
            after = await dispatcher.batch_send("after-stop", "dot", [SAMPLE], channel="events")
            self.assertEqual(after["notification"]["state"], "disabled")

    def test_local_cli_dispatch_and_read_results_from_another_directory(self):
        config_path = self.root / "config.json"
        config_path.write_text(self.config.model_dump_json(), encoding="utf-8")
        artifact = self.root / "task.json"
        artifact.write_text(SAMPLE.model_dump_json(), encoding="utf-8")
        cli = [sys.executable, "-m", "babojubus", "--config", str(config_path)]

        def invoke(*arguments, stdin=None, check=True):
            return subprocess.run(
                [*cli, *arguments], cwd=self.root, input=stdin, text=True,
                capture_output=True, timeout=120, check=check,
            )

        dispatched = json.loads(invoke(
            "dispatch", "cli-test", "--worker", "dot", "--channel", "none",
            "--task", "-", "--task", str(artifact), stdin=SAMPLE.model_dump_json(),
        ).stdout)
        self.assertEqual(dispatched["notification"]["state"], "disabled")
        self.assertEqual(dispatched["notification"]["detail"], "Notification suppressed by channel=none.")
        current, blocked = self.queue.claim("dot", 2, "cli-test")
        unverified_body = "No defects found. Execution metadata unavailable."
        self.queue.submit(
            "dot", current["task_id"], current["claim_token"], current["revision"],
            Result(outcome="unverified", body=unverified_body),
        )
        blocked_body = "The required snapshot is missing."
        self.queue.submit(
            "dot", blocked["task_id"], blocked["claim_token"], blocked["revision"],
            Result(outcome="blocked", body=blocked_body),
        )
        queried = json.loads(invoke("status", "cli-test", "--wait", "600").stdout)
        self.assertEqual([(task["state"], task["result"]["body"]) for task in queried["tasks"]],
                         [("unverified", unverified_body), ("blocked", blocked_body)])
        bad_wait = invoke("status", "cli-test", "--wait", "-1", check=False)
        self.assertEqual(bad_wait.returncode, 2)
        self.assertIn("--wait must be zero or a positive number of seconds.", bad_wait.stderr)

    async def test_oauth_discovery_and_token_scope(self):
        self.config.oauth = Config.model_validate({
            "workers": {"dot": {"oauth_subject": "test-dot"}},
            "oauth": {"issuer": "https://login.example.com", "jwks_url": "https://login.example.com/jwks",
                      "resource_url": "https://review.example.com/mcp"},
        }).oauth
        verifier = OAuthVerifier(self.config)
        key = await asyncio.to_thread(rsa.generate_private_key, public_exponent=65537, key_size=2048)
        public = jwt.PyJWK.from_json(jwt.algorithms.RSAAlgorithm.to_jwk(key.public_key()))
        claims = {"iss": self.config.oauth.issuer, "aud": self.config.oauth.resource_url, "sub": "test-dot",
                  "exp": 4102444800, "scope": "bridge:worker"}
        with patch.object(verifier.jwks, "get_signing_key_from_jwt", return_value=public):
            valid = jwt.encode(claims, key, algorithm="RS256")
            self.assertEqual((await verifier.verify_token(valid)).subject, "dot")
            for change in ({"aud": "https://another.example/mcp"}, {"sub": "another-user"}, {"scope": ""}, {"exp": 0}):
                self.assertIsNone(await verifier.verify_token(jwt.encode({**claims, **change}, key, algorithm="RS256")))
            app = worker_server(self.queue, self.config, 8731, events=self.events, oauth=True).streamable_http_app()
            async with app.router.lifespan_context(app):
                async with httpx.AsyncClient(
                    transport=httpx.ASGITransport(app), base_url="https://review.example.com",
                ) as http:
                    discovery = await http.get("/.well-known/oauth-protected-resource/mcp")
                    self.assertEqual(discovery.json()["resource"], self.config.oauth.resource_url)
                    denied = await http.post("/mcp", json={})
                    self.assertEqual(denied.status_code, 401)
                    self.assertIn("/.well-known/oauth-protected-resource/mcp", denied.headers["www-authenticate"])
                with patch.object(jwt.PyJWKClient, "get_signing_key_from_jwt", return_value=public):
                    headers = {"Authorization": f"Bearer {valid}"}
                    async with sdk_http_client(
                        app, self.config.oauth.resource_url,
                        base_url="https://review.example.com", headers=headers,
                    ) as dot:
                        await self.assert_worker_contract(dot, scope=self.config.oauth.scope)
                        claim = await dot.call_tool("bridge_claim_tasks", {})
                        self.assertEqual(claim.structured_content, {"tasks": []})

    def test_worker_host_classification(self):
        for value, host, requires_oauth, authority in (
            ("127.0.0.1", "127.0.0.1", False, "127.0.0.1:8731"),
            ("localhost", "localhost", False, "localhost:8731"),
            ("LOCALHOST", "localhost", False, "localhost:8731"),
            ("::1", "::1", False, "[::1]:8731"),
            ("0:0:0:0:0:0:0:1", "::1", False, "[::1]:8731"),
            ("0.0.0.0", "0.0.0.0", True, None),
            ("::", "::", True, None),
            ("0:0:0:0:0:0:0:0", "::", True, None),
            ("192.0.2.10", "192.0.2.10", True, "192.0.2.10:8731"),
            ("127.0.0.2", "127.0.0.2", True, "127.0.0.2:8731"),
            ("2001:0db8::1", "2001:db8::1", True, "[2001:db8::1]:8731"),
            ("Worker.Example.COM", "worker.example.com", True, "worker.example.com:8731"),
        ):
            with self.subTest(host=value):
                bind = _classify_bind_host(value, 8731)
                self.assertEqual((bind.host, bind.requires_oauth, bind.authority), (host, requires_oauth, authority))
        for value in (
            "", " ", " a", "a b", "local\thost",
            "-bad.example", "bad-.example", "bad..example", "bad.example.", "bad_label.example", "ex\u00e4mple.com",
            "a" * 64 + ".example",
            "http://example.com", "https://localhost", "localhost:8731", "[::1]", "[::1]:8731",
            "fe80::1%eth0", "::ffff:127.0.0.1", "::ffff:7f00:1",
            "127.1", "127.0.0.01", "0177.0.0.1", "0x7f000001", "2130706433", "1.2.3.4.5",
        ):
            with self.subTest(invalid=value):
                with self.assertRaisesRegex(ValueError, "bare IP address or ASCII hostname"):
                    _classify_bind_host(value, 8731)

    async def test_worker_host_binding(self):
        real_events_server = server_module.EventsMCPServer
        captured = []

        def capture_server(*args, **kwargs):
            captured.append(kwargs)
            return real_events_server(*args, **kwargs)

        with patch.dict(os.environ, {"DOT_TEST_TOKEN": TOKEN, "OTHER_TEST_TOKEN": OTHER}):
            with patch.object(server_module, "EventsMCPServer", side_effect=capture_server):
                worker_server(self.queue, self.config, 8731, events=self.events)
                self.assertEqual(captured[-1]["host"], "127.0.0.1")
                security = captured[-1]["transport_security"]
                self.assertEqual(security.allowed_hosts, ["127.0.0.1:8731", "localhost:8731"])
                self.assertTrue(security.enable_dns_rebinding_protection)
                self.assertEqual(security.allowed_origins, [])
                for host in ("0.0.0.0", "::", "192.0.2.10", "127.0.0.2", "worker.example.com"):
                    with self.subTest(bearer_rejected=host):
                        with self.assertRaisesRegex(ValueError, "only in OAuth mode"):
                            worker_server(self.queue, self.config, 8731, events=self.events, host=host)
                for value, expected_host, expected_hosts in (
                    ("127.0.0.1", "127.0.0.1", ["127.0.0.1:8731", "localhost:8731"]),
                    ("localhost", "localhost", ["127.0.0.1:8731", "localhost:8731"]),
                    ("LOCALHOST", "localhost", ["127.0.0.1:8731", "localhost:8731"]),
                    ("::1", "::1", ["127.0.0.1:8731", "localhost:8731", "[::1]:8731"]),
                    ("0:0:0:0:0:0:0:1", "::1", ["127.0.0.1:8731", "localhost:8731", "[::1]:8731"]),
                ):
                    with self.subTest(bearer_host=value):
                        worker_server(self.queue, self.config, 8731, events=self.events, host=value)
                        self.assertEqual(captured[-1]["host"], expected_host)
                        self.assertEqual(captured[-1]["transport_security"].allowed_hosts, expected_hosts)
                for value in ("", " ", "a b", "[::1]", "localhost:8731"):
                    with self.subTest(invalid=value):
                        with self.assertRaisesRegex(ValueError, "bare IP address or ASCII hostname"):
                            worker_server(self.queue, self.config, 8731, events=self.events, host=value)
                with self.assertRaisesRegex(ValueError, "Configure the OAuth issuer"):
                    worker_server(self.queue, self.config, 8731, events=self.events, oauth=True, host="0.0.0.0")
        self.config.oauth = Config.model_validate({
            "workers": {"dot": {"oauth_subject": "test-dot"}},
            "oauth": {"issuer": "https://login.example.com", "jwks_url": "https://login.example.com/jwks",
                      "resource_url": "https://review.example.com:9443/mcp"},
        }).oauth
        expected_wildcard = ["127.0.0.1:8731", "localhost:8731", "review.example.com:9443"]
        with patch.object(server_module, "EventsMCPServer", side_effect=capture_server):
            for value, expected_host, expected_hosts in (
                ("0.0.0.0", "0.0.0.0", expected_wildcard),
                ("::", "::", expected_wildcard),
                ("0:0:0:0:0:0:0:0", "::", expected_wildcard),
                ("127.0.0.1", "127.0.0.1", expected_wildcard),
                ("localhost", "localhost", expected_wildcard),
                ("::1", "::1", ["127.0.0.1:8731", "localhost:8731", "[::1]:8731", "review.example.com:9443"]),
                ("192.0.2.10", "192.0.2.10",
                 ["127.0.0.1:8731", "localhost:8731", "192.0.2.10:8731", "review.example.com:9443"]),
                ("2001:0db8::1", "2001:db8::1",
                 ["127.0.0.1:8731", "localhost:8731", "[2001:db8::1]:8731", "review.example.com:9443"]),
                ("Worker.Example.COM", "worker.example.com",
                 ["127.0.0.1:8731", "localhost:8731", "worker.example.com:8731", "review.example.com:9443"]),
            ):
                with self.subTest(oauth_host=value):
                    worker_server(self.queue, self.config, 8731, events=self.events, oauth=True, host=value)
                    self.assertEqual(captured[-1]["host"], expected_host)
                    self.assertEqual(captured[-1]["transport_security"].allowed_hosts, expected_hosts)
        self.config.oauth = Config.model_validate({
            "workers": {"dot": {"oauth_subject": "test-dot"}},
            "oauth": {"issuer": "https://login.example.com", "jwks_url": "https://login.example.com/jwks",
                      "resource_url": "https://localhost:8731/mcp"},
        }).oauth
        with patch.object(server_module, "EventsMCPServer", side_effect=capture_server):
            worker_server(self.queue, self.config, 8731, events=self.events, oauth=True)
            self.assertEqual(captured[-1]["transport_security"].allowed_hosts, ["127.0.0.1:8731", "localhost:8731"])

    async def test_worker_host_asgi_authorities(self):
        headers = {"Authorization": f"Bearer {TOKEN}"}
        with patch.dict(os.environ, {"DOT_TEST_TOKEN": TOKEN, "OTHER_TEST_TOKEN": OTHER}):
            app = worker_server(self.queue, self.config, 8731, events=self.events, host="::1").streamable_http_app()
            async with app.router.lifespan_context(app):
                for authority in ("127.0.0.1:8731", "localhost:8731", "[::1]:8731"):
                    with self.subTest(bearer_authority=authority):
                        async with sdk_http_client(
                            app, f"http://{authority}/mcp", base_url=f"http://{authority}", headers=headers,
                        ) as worker:
                            claim = await worker.call_tool("bridge_claim_tasks", {})
                            self.assertEqual(claim.structured_content, {"tasks": []})
                for base in (
                    "http://0.0.0.0:8731", "http://[::]:8731",
                    "http://192.0.2.10:8731", "http://[2001:db8::1]:8731",
                    "http://attacker.example",
                ):
                    with self.subTest(rejected_bearer=base):
                        async with httpx.AsyncClient(transport=httpx.ASGITransport(app), base_url=base) as http:
                            response = await http.post("/mcp", json={}, headers=headers)
                            self.assertEqual(response.status_code, 421)
        self.config.oauth = Config.model_validate({
            "workers": {"dot": {"oauth_subject": "test-dot"}},
            "oauth": {"issuer": "https://login.example.com", "jwks_url": "https://login.example.com/jwks",
                      "resource_url": "https://review.example.com:9443/mcp"},
        }).oauth
        granted = AccessToken(token="t", client_id="dot", subject="dot", scopes=["bridge:worker"],
                              expires_at=4102444800, resource="https://review.example.com:9443/mcp")
        oauth_headers = {"Authorization": "Bearer t"}
        with patch.object(OAuthVerifier, "verify_token", return_value=granted):
            app = worker_server(self.queue, self.config, 8731, events=self.events, oauth=True, host="0.0.0.0").streamable_http_app()
            async with app.router.lifespan_context(app):
                async with sdk_http_client(
                    app, "https://review.example.com:9443/mcp",
                    base_url="https://review.example.com:9443", headers=oauth_headers,
                ) as worker:
                    claim = await worker.call_tool("bridge_claim_tasks", {})
                    self.assertEqual(claim.structured_content, {"tasks": []})
                for base in (
                    "http://0.0.0.0:8731", "http://[::]:8731",
                    "http://192.0.2.10:8731", "http://[2001:db8::1]:8731",
                    "http://[::1]:8731", "http://attacker.example",
                ):
                    with self.subTest(rejected_oauth=base):
                        async with httpx.AsyncClient(transport=httpx.ASGITransport(app), base_url=base) as http:
                            response = await http.post("/mcp", json={}, headers=oauth_headers)
                            self.assertEqual(response.status_code, 421)

    async def test_mcp_indexed_task_returns_index_and_parent_reads_artifact_ranges(self):
        task = Task(
            task_version=2, project="Example", instruction="Review.", model="gpt-6.3-astra",
            effort="high", allowed_paths=["a.txt"], artifacts={"a.txt": "hé😀"}, indexed=True,
        )
        self.queue.enqueue("indexed", "dot", [task], "none")
        with patch.dict(os.environ, {"DOT_TEST_TOKEN": TOKEN, "OTHER_TEST_TOKEN": OTHER}):
            app = worker_server(self.queue, self.config, 8731, events=self.events).streamable_http_app()
            headers = {"Authorization": f"Bearer {TOKEN}"}
            async with app.router.lifespan_context(app), sdk_http_client(
                app, "http://localhost:8731/mcp", headers=headers,
            ) as worker:
                claimed = await worker.call_tool("bridge_claim_tasks", {"batch_id": "indexed"})
                claim = claimed.structured_content["tasks"][0]
                keys = {key: claim[key] for key in ("task_id", "claim_token")}
                view = await worker.call_tool("bridge_get_task", keys)
                self.assertEqual(view.structured_content["artifacts"], {})
                self.assertIs(view.structured_content["indexed"], True)
                self.assertEqual(view.structured_content["artifact_index"], [{"path": "a.txt", "bytes": 7}])
                read = await worker.call_tool("bridge_read_artifact", {
                    **keys, "revision": 1, "path": "a.txt", "offset": 0, "limit": 2,
                })
                self.assertEqual(read.structured_content, {
                    "path": "a.txt", "offset": 0, "next_offset": 1, "eof": False, "content": "h",
                })
                for invalid in (
                    {"revision": 1, "path": "a.txt", "offset": True, "limit": 1},
                    {"revision": True, "path": "a.txt", "offset": 0, "limit": 1},
                    {"revision": 1, "path": "a.txt", "offset": 0, "limit": 16385},
                ):
                    rejected = await worker.call_tool("bridge_read_artifact", {**keys, **invalid})
                    self.assertTrue(rejected.is_error)

    def test_prepare_auto_indexes_large_artifact_and_roundtrips_reads(self):
        self.init_repo()
        (self.root / "main.py").write_text("pass\n")
        self.git("add", "main.py")
        self.git("commit", "-qm", "snapshot")
        request = self.root / "request.md"
        request.write_text("Review.", encoding="utf-8")
        attachment = self.root / "large-note.txt"
        attachment.write_bytes(b"x" * 1_700_000)
        arguments = (
            self.root, "Example", request, ["main.py"],
        )
        indexed = prepare_task(
            *arguments, model="gpt-6.3-astra", base="HEAD", head="HEAD",
            attachments=[f"notes.txt={attachment}"],
        )
        self.assertIs(indexed.indexed, True)
        self.assertEqual(len(indexed.artifacts["notes.txt"].encode("utf-8")), 1_700_000)
        self.assertLessEqual(len(indexed.model_dump_json().encode("utf-8")), 2 * 1024 * 1024)
        cli = [sys.executable, "-m", "babojubus"]
        prepared = subprocess.run(
            [*cli, "prepare", "--repo", str(self.root), "--project", "Example",
             "--model", "gpt-6.3-astra", "--instruction-file", str(request),
             "--at", "HEAD", "--include", "main.py", "--artifact", f"notes.txt={attachment}"],
            capture_output=True, text=True, check=True, timeout=120,
        )
        self.assertIs(json.loads(prepared.stdout)["indexed"], True)
        self.queue.enqueue("auto-indexed", "dot", [indexed], "none")
        claim, = self.queue.claim("dot", 1, "auto-indexed")
        task_id, token = claim["task_id"], claim["claim_token"]
        view = self.queue.get_task("dot", task_id, token)
        self.assertEqual(view["artifacts"], {})
        index = {entry["path"]: entry["bytes"] for entry in view["artifact_index"]}
        self.assertEqual(index["notes.txt"], 1_700_000)
        chunk = self.queue.read_artifact("dot", task_id, token, 1, "notes.txt", 0, 16)
        self.assertEqual(chunk["content"], "x" * 16)
        self.assertFalse(chunk["eof"])

    def test_prepare_threshold_counts_actual_diff(self):
        self.init_repo()
        (self.root / "main.py").write_text("old\n", encoding="utf-8")
        self.git("add", "main.py")
        self.git("commit", "-qm", "base")
        (self.root / "main.py").write_text("new\n", encoding="utf-8")
        self.git("add", "main.py")
        self.git("commit", "-qm", "head")
        request = self.root / "request.md"
        request.write_text("Review.", encoding="utf-8")
        task = prepare_task(
            self.root, "Example", request, ["main.py"], model="gpt-6.3-astra",
            base="HEAD~1", head="HEAD",
        )
        total = sum(len(value.encode("utf-8")) for value in task.artifacts.values())
        self.assertGreater(len(task.artifacts[DIFF_ARTIFACT].encode("utf-8")), 80)
        with patch("babojubus.core.task_snapshot.MAX_ARTIFACT_BYTES", total):
            exact = prepare_task(
                self.root, "Example", request, ["main.py"], model="gpt-6.3-astra",
                base="HEAD~1", head="HEAD",
            )
        self.assertIsNone(exact.indexed)
        with patch("babojubus.core.task_snapshot.MAX_ARTIFACT_BYTES", total - 1):
            over = prepare_task(
                self.root, "Example", request, ["main.py"], model="gpt-6.3-astra",
                base="HEAD~1", head="HEAD",
            )
        self.assertIs(over.indexed, True)

    def test_prepare_counts_cached_duplicate_blobs_per_path_without_rereading(self):
        self.init_repo()
        for name in ("a.txt", "b.txt"):
            (self.root / name).write_text("same content\n", encoding="utf-8")
        self.git("add", "a.txt", "b.txt")
        self.git("commit", "-qm", "snapshot")
        request = self.root / "request.md"
        request.write_text("Review.", encoding="utf-8")
        calls = []
        real_run = bounded_capture.run

        def record_run(command, **kwargs):
            calls.append(list(command))
            return real_run(command, **kwargs)

        with patch("babojubus.prepare.prepare.bounded_capture.run", side_effect=record_run):
            task = prepare_task(
                self.root, "Example", request, ["a.txt", "b.txt"],
                model="gpt-6.3-astra", base="HEAD", head="HEAD",
            )
        total = sum(len(value.encode("utf-8")) for value in task.artifacts.values())
        blob_calls = [call for call in calls if "cat-file" in call]
        self.assertEqual(len(blob_calls), 1)
        self.assertEqual(set(task.artifacts), {"a.txt", "b.txt", DIFF_ARTIFACT})
        with patch("babojubus.core.task_snapshot.MAX_ARTIFACT_BYTES", total - 1):
            prepared = prepare_task(
                self.root, "Example", request, ["a.txt", "b.txt"],
                model="gpt-6.3-astra", base="HEAD", head="HEAD",
            )
        self.assertIs(prepared.indexed, True)

    def test_prepare_mixed_batch_omitted_false_true_and_forced_modes(self):
        self.init_repo()
        (self.root / "main.py").write_text("pass\n", encoding="utf-8")
        self.git("add", "main.py")
        self.git("commit", "-qm", "snapshot")
        request = self.root / "request.md"
        request.write_text("Review.", encoding="utf-8")
        base = {
            "project": "Example", "model": "gpt-6.3-astra",
            "instruction_file": request, "include": ["main.py"],
        }
        attachment = self.root / "extra.txt"
        attachment.write_bytes(b"xx")
        baseline = prepare_tasks(
            git_source(self.root, at="HEAD", base=None, head=None),
            (TaskSpec.model_validate(base),),
        )[0]
        baseline_bytes = sum(len(value.encode("utf-8")) for value in baseline.artifacts.values())
        specs = (
            TaskSpec.model_validate(base),
            TaskSpec.model_validate({**base, "indexed": False}),
            TaskSpec.model_validate({**base, "indexed": True}),
            TaskSpec.model_validate({
                **base, "artifacts": [{"path": "extra.txt", "file": attachment}],
            }),
            TaskSpec.model_validate({
                **base, "indexed": False,
                "artifacts": [{"path": "extra.txt", "file": attachment}],
            }),
        )
        with patch("babojubus.core.task_snapshot.MAX_ARTIFACT_BYTES", baseline_bytes + 1):
            tasks = prepare_tasks(
                git_source(self.root, at="HEAD", base=None, head=None), specs,
            )
        self.assertIsNone(tasks[0].indexed)
        self.assertNotIn("indexed", task_wire_payload(tasks[0]))
        self.assertIsNone(tasks[1].indexed)
        self.assertNotIn("indexed", task_wire_payload(tasks[1]))
        self.assertIs(tasks[2].indexed, True)
        self.assertIs(task_wire_payload(tasks[2])["indexed"], True)
        self.assertIs(tasks[3].indexed, True)
        self.assertIs(task_wire_payload(tasks[3])["indexed"], True)
        self.assertIs(tasks[4].indexed, True)
        self.assertIs(task_wire_payload(tasks[4])["indexed"], True)

    def test_prepare_canonical_cap_exact_and_plus_one_with_escaping(self):
        self.init_repo()
        (self.root / "main.py").write_text("pass\n", encoding="utf-8")
        self.git("add", "main.py")
        self.git("commit", "-qm", "snapshot")
        request = self.root / "request.md"
        request.write_text("Review.", encoding="utf-8")
        attachment = self.root / "note.txt"
        attachment.write_bytes(b"a" * 200)
        cap = 8000
        arguments = (self.root, "Example", request, ["main.py"])
        options = {
            "model": "gpt-6.3-astra", "base": "HEAD", "head": "HEAD",
            "attachments": [f"notes.txt={attachment}"],
        }
        with patch("babojubus.core.task_snapshot.MAX_TASK_BYTES", cap), \
                patch("babojubus.core.task_snapshot.MAX_ARTIFACT_BYTES", 100):
            baseline = prepare_task(*arguments, **options)
            baseline_size = len(encoded(task_wire_payload(baseline)).encode("utf-8"))
            room = cap - baseline_size
            attachment.write_bytes(b"a" * (200 + room))
            exact = prepare_task(*arguments, **options)
            self.assertEqual(len(encoded(task_wire_payload(exact)).encode("utf-8")), cap)
            self.assertIs(exact.indexed, True)
            attachment.write_bytes(b"a" * (201 + room))
            with self.assertRaisesRegex(ValueError, "2 MiB serialized"):
                prepare_task(*arguments, **options)
            attachment.write_bytes(b"a" * 200)
            baseline = prepare_task(*arguments, **options)
            baseline_size = len(encoded(task_wire_payload(baseline)).encode("utf-8"))
            room = cap - baseline_size
            escaped, remainder = divmod(room, 6)
            attachment.write_bytes(b"a" * 200 + b"\0" * escaped + b"a" * remainder)
            escaped_exact = prepare_task(*arguments, **options)
            self.assertEqual(len(encoded(task_wire_payload(escaped_exact)).encode("utf-8")), cap)
            self.assertIs(escaped_exact.indexed, True)
            attachment.write_bytes(b"a" * 200 + b"\0" * escaped + b"a" * (remainder + 1))
            with self.assertRaisesRegex(ValueError, "2 MiB serialized"):
                prepare_task(*arguments, **options)

    def git(self, *args):
        return subprocess.check_output(["git", "-C", str(self.root), *args], text=True).strip()

    def init_repo(self):
        self.git("init", "-q")
        self.git("config", "user.email", "test@example.com")
        self.git("config", "user.name", "Test")
        self.git("config", "core.filemode", "true")

    def prepare_args(self, request, *paths):
        return [
            sys.executable, "-m", "babojubus", "prepare", "--repo", str(self.root),
            "--project", "Example", "--model", "gpt-6.3-astra", "--instruction-file", str(request),
            "--base", "HEAD~1", *(argument for path in paths for argument in ("--include", path)),
        ]

    def test_raw_task_allows_missing_diff_and_artifact_subset(self):
        raw = {
            "task_version": 2,
            "project": "Example",
            "instruction": "Review the supplied materials.",
            "model": "gpt-6.3-astra",
            "effort": "high",
            "allowed_paths": ["a.py", "b.py", DIFF_ARTIFACT],
            "artifacts": {"a.py": "pass\n"},
        }
        task = Task.model_validate_json(json.dumps(raw))
        self.assertEqual(task.allowed_paths, ["a.py", "b.py", DIFF_ARTIFACT])
        self.assertEqual(task.artifacts, {"a.py": "pass\n"})
        self.assertEqual(task.committed_paths, [])
        self.assertNotIn(DIFF_ARTIFACT, task.artifacts)
        round_trip = Task.model_validate_json(task.model_dump_json())
        self.assertEqual(round_trip.allowed_paths, task.allowed_paths)
        self.assertEqual(round_trip.artifacts, task.artifacts)
        self.assertEqual(round_trip.committed_paths, task.committed_paths)
        with self.assertRaisesRegex(ValueError, "exact list of allowed_paths"):
            Task.model_validate({**raw, "artifacts": {"c.py": "pass\n"}})
        with self.assertRaisesRegex(ValueError, "duplicates"):
            Task.model_validate({**raw, "allowed_paths": ["a.py", "a.py"]})
        with self.assertRaisesRegex(ValueError, "Every committed path must be within allowed_paths"):
            Task.model_validate({**raw, "committed_paths": ["c.py"]})
        with self.assertRaisesRegex(ValueError, "committed_paths contains duplicates"):
            Task.model_validate({**raw, "committed_paths": ["a.py", "a.py"]})
        with self.assertRaisesRegex(ValueError, "allowed_paths must contain normalized"):
            Task.model_validate({**raw, "committed_paths": ["../a.py"]})
        diff_preamble = f"Base commit {'a' * 40}\nHead commit {'b' * 40}\n"
        with_diff = {**raw, "artifacts": {**raw["artifacts"], DIFF_ARTIFACT: diff_preamble}}
        verified = Task.model_validate({**with_diff, "committed_paths": ["a.py", "b.py"]})
        self.assertEqual(verified.committed_paths, ["a.py", "b.py"])
        with self.assertRaisesRegex(ValueError, "prepared diff preamble"):
            Task.model_validate({**raw, "committed_paths": ["a.py"]})
        with self.assertRaisesRegex(ValueError, "generated diff path"):
            Task.model_validate({**with_diff, "committed_paths": [DIFF_ARTIFACT]})
        valid_64 = {**raw, "artifacts": {**raw["artifacts"], DIFF_ARTIFACT: f"Base commit {'a' * 64}\nHead commit {'b' * 64}\n"}}
        self.assertEqual(Task.model_validate({**valid_64, "committed_paths": ["a.py"]}).committed_paths, ["a.py"])
        for bad_preamble in (
            f"Base commit {'a' * 41}\nHead commit {'b' * 41}\n",
            f"Base commit {'a' * 63}\nHead commit {'b' * 63}\n",
            f"Base commit {'a' * 40}\nHead commit {'b' * 64}\n",
        ):
            with self.subTest(bad_preamble=bad_preamble):
                with self.assertRaisesRegex(ValueError, "valid prepared diff preamble"):
                    Task.model_validate({**raw, "artifacts": {**raw["artifacts"], DIFF_ARTIFACT: bad_preamble}, "committed_paths": ["a.py"]})

    def test_prepare_limits_diff_to_requested_paths(self):
        self.init_repo()
        added = "새 file [*]?.py"
        paths = ("main.py", "deleted", added, "stable", "executable")
        for file in ("main.py", "private", "deleted", "stable", "executable"):
            (self.root / file).write_text("before\n")
        self.git("add", "--", "main.py", "private", "deleted", "stable", "executable")
        self.git("commit", "-qm", "base")
        (self.root / "main.py").write_text("after\n")
        (self.root / "private").write_text("secret\n")
        (self.root / "deleted").unlink()
        (self.root / added).write_text("added\n")
        (self.root / "executable").chmod(0o755)
        self.git("--literal-pathspecs", "add", "--", added)
        self.git("commit", "-qam", "head")
        (self.root / "main.py").write_text("WORKTREE_ONLY_SENTINEL\n")
        (self.root / "untracked").write_text("UNTRACKED_ONLY_SENTINEL\n")
        base = self.git("rev-parse", "HEAD~1")
        head = self.git("rev-parse", "HEAD")
        self.git("replace", head, base)
        self.git("config", "diff.noprefix", "true")
        request = self.root / "request.md"
        request.write_text("Review the selected paths.")
        design = self.root / "draft design.md"
        body = "Uncommitted design text.\n" * 1000
        design.write_text(body, encoding="utf-8")
        args = self.prepare_args(request, *paths)
        prepared = subprocess.check_output(
            [*args, "--artifact", f".dot-bridge/request/design.md={design}"], text=True,
        )
        task = Task.model_validate_json(prepared)
        diff = task.artifacts[DIFF_ARTIFACT]
        self.assertTrue(diff.startswith(f"Base commit {base}\nHead commit {head}\n\ndiff --git "))
        self.assertIn("diff --git a/main.py b/main.py", diff)
        self.assertIn("+after", diff)
        self.assertIn("+added", diff)
        self.assertIn("deleted file", diff)
        self.assertIn("old mode 100644\nnew mode 100755", diff)
        self.assertNotIn("secret", diff)
        self.assertNotIn("stable", diff)
        self.assertNotIn("WORKTREE_ONLY_SENTINEL", diff)
        self.assertNotIn("UNTRACKED_ONLY_SENTINEL", diff)
        self.assertNotIn("\0", diff)
        self.assertEqual(task.allowed_paths, [*paths, DIFF_ARTIFACT, ".dot-bridge/request/design.md"])
        self.assertEqual(task.committed_paths, list(paths))
        self.assertNotIn("deleted", task.artifacts)
        self.assertNotIn("untracked", task.artifacts)
        self.assertEqual(task.artifacts["main.py"], "after\n")
        self.assertEqual(task.artifacts[added], "added\n")
        self.assertEqual(task.artifacts["stable"], "before\n")
        self.assertEqual(task.artifacts[".dot-bridge/request/design.md"], body)
        self.assertEqual(task.instruction, "Review the selected paths.")

        # An attachment shadowing a real committed repository path stays out of committed_paths.
        shadowed = subprocess.check_output(
            [*args, "--artifact", f"private={design}"], text=True,
        )
        shadow_task = Task.model_validate_json(shadowed)
        self.assertEqual(shadow_task.committed_paths, list(paths))
        self.assertNotIn("private", shadow_task.committed_paths)
        self.assertIn("private", shadow_task.allowed_paths)
        self.assertEqual(shadow_task.artifacts["private"], body)

        collision = subprocess.run(
            [*args, "--artifact", f"main.py={design}"], capture_output=True, text=True, check=False,
        )
        self.assertEqual(collision.returncode, 2)
        self.assertIn("Provide distinct file paths", collision.stderr)

    def test_prepare_rejects_nonregular_entries_on_either_side(self):
        self.init_repo()
        (self.root / "valid").write_text("valid\n")
        self.git("add", "valid")
        self.git("commit", "-qm", "seed")
        for side in ("old", "new"):
            for kind in ("tree", "symlink", "gitlink"):
                (self.root / f"{side}-{kind}").write_text("regular\n")
        self.git("add", "new-tree", "new-symlink", "new-gitlink")

        def stage_nonregular(side):
            tree = self.root / f"{side}-tree"
            tree.unlink()
            tree.mkdir()
            (tree / "child").write_text("nested\n")
            link = self.root / f"{side}-symlink"
            link.unlink()
            link.symlink_to("valid")
            self.git("add", f"{side}-tree", f"{side}-symlink")
            (self.root / f"{side}-gitlink").unlink()
            self.git("update-index", "--add", "--cacheinfo", f"160000,{self.git('rev-parse', 'HEAD')},{side}-gitlink")

        stage_nonregular("old")
        self.git("commit", "-qm", "base")
        for name in ("old-tree", "old-symlink"):
            self.git("rm", "-qr", name)
        for kind in ("tree", "symlink", "gitlink"):
            (self.root / f"old-{kind}").write_text("regular\n")
        self.git("add", "old-tree", "old-symlink", "old-gitlink")
        stage_nonregular("new")
        self.git("commit", "-qm", "head")
        request = self.root / "request.md"
        request.write_text("Review.")
        for path in ("old-tree", "new-tree", "old-symlink", "new-symlink", "old-gitlink", "new-gitlink", "absent"):
            with self.subTest(path=path):
                result = subprocess.run(
                    self.prepare_args(request, "valid", path), capture_output=True, check=False,
                )
                self.assertEqual((result.returncode, result.stdout), (2, b""))
                self.assertIn(b"Expected", result.stderr)
        with self.assertRaisesRegex(ValueError, "Include at least one"):
            prepare_task(self.root, "Example", request, [], model="gpt-6.3-astra", base="HEAD", head="HEAD")

    def test_prepare_validates_trimmed_raw_instruction_and_artifact_budget(self):
        self.init_repo()
        (self.root / "main.py").write_text("pass\n")
        self.git("add", "main.py")
        self.git("commit", "-qm", "snapshot")
        request = self.root / "request.md"
        arguments = (self.root, "Example", request, ["main.py"])
        for value in (" ", "\n\t", "é" * 16001):
            with self.subTest(length=len(value)):
                request.write_text(value, encoding="utf-8")
                with self.assertRaises(ValueError):
                    prepare_task(*arguments, model="gpt-6.3-astra", base="HEAD", head="HEAD")
        for value in ("é", "界" * 16000):
            request.write_text(f" \n{value}\t ", encoding="utf-8")
            task = prepare_task(*arguments, model="gpt-6.3-astra", base="HEAD", head="HEAD")
            self.assertEqual(Task.model_validate_json(task.model_dump_json()).instruction, value)
        sha = self.git("rev-parse", "HEAD")
        self.assertEqual(task.artifacts[DIFF_ARTIFACT], f"Base commit {sha}\nHead commit {sha}\n")
        attachment = self.root / "large"
        available = 512 * 1024 - sum(len(value.encode()) for value in task.artifacts.values())
        attachment.write_bytes(b"x" * (available - 2) + "é".encode("utf-8"))
        exact = prepare_task(*arguments, model="gpt-6.3-astra", base="HEAD", head="HEAD", attachments=[f"large={attachment}"])
        self.assertIsNone(exact.indexed)
        self.assertNotIn("indexed", json.loads(exact.model_dump_json()))
        attachment.write_bytes(b"x" * (available - 1) + "é".encode("utf-8"))
        over = prepare_task(*arguments, model="gpt-6.3-astra", base="HEAD", head="HEAD", attachments=[f"large={attachment}"])
        self.assertIs(over.indexed, True)

    def test_prepare_rejects_raw_records_that_disagree_with_selected_files(self):
        self.init_repo()
        source = self.root / "selected"
        source.write_text("old\n")
        self.git("add", "selected")
        self.git("commit", "-qm", "base")
        source.write_text("new\n")
        self.git("commit", "-qam", "head")
        request = self.root / "request.md"
        request.write_text("Review.")
        from babojubus.prepare import bounded_capture

        run_git = bounded_capture.run
        for corruption in ("prefix", "mode", "id", "status", "duplicate", "missing", "framing"):
            with self.subTest(corruption=corruption):
                def run(args, **kwargs):
                    code, stdout, stderr = run_git(args, **kwargs)
                    if "--patch-with-raw" in args:
                        metadata, path, boundary, patch = stdout.split(b"\0", 3)
                        fields = metadata.split(b" ")
                        if corruption == "prefix":
                            path += b"/outside"
                        elif corruption == "mode":
                            fields[1] = b"100755"
                        elif corruption == "id":
                            fields[2] = fields[3]
                        elif corruption == "status":
                            fields[4] = b"T"
                        elif corruption == "framing":
                            boundary = b":"
                        record = b" ".join(fields) + b"\0" + path + b"\0"
                        if corruption == "duplicate":
                            record += record
                        stdout = b"" if corruption == "missing" else record + boundary + b"\0" + patch
                    return code, stdout, stderr

                with patch("babojubus.prepare.bounded_capture.run", side_effect=run):
                    with self.assertRaisesRegex(ValueError, "^Git diff did not match the selected regular files\\.$"):
                        prepare_task(
                            self.root, "Example", request, ["selected"], model="gpt-6.3-astra",
                            base="HEAD~1", head="HEAD",
                        )


if __name__ == "__main__":
    unittest.main()
