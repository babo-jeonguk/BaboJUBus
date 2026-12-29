import asyncio
import hashlib
import io
import json
import os
import re
import socket
import sqlite3
import ssl
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from contextlib import asynccontextmanager, redirect_stderr, redirect_stdout
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

import httpx2
from mcp import Client, StdioServerParameters
from mcp.client.streamable_http import streamable_http_client

from babojubus.__main__ import main as cli_main
from babojubus.notify import _notifications
from babojubus.dispatch import _node_credential, _remote_identity, _renewal_state, remote
from babojubus import runtime
from babojubus.core._encoding import MAX_WORK_RESPONSE_BYTES, bounded_utf8, load_unique_json
from babojubus.hub._hub_nodes import HubNodes
from babojubus.core._node_protocol import PROTOCOL_VERSION
from babojubus.storage._hub_storage import generate_hub_key
from babojubus.dispatch._remote_dispatcher import RemoteDispatcher
from babojubus.storage._storage import open_hub
from babojubus.configuration.settings import Config
from babojubus.dispatch.dispatcher import Dispatcher
from babojubus.notify.doorbell import Doorbell
from babojubus.core.errors import BridgeError, BridgeRejection, PublicBridgeError, RemoteOutcomeUnknown
from babojubus.notify.hub_delivery import HubDelivery, _NotificationLane
from babojubus.prepare.manifest import MANIFEST_NAME, create_manifest, load_approved_manifest
from babojubus.dispatch._destination import Remote
from babojubus.hub.mcp_events import EventSubscriptions
from babojubus.queue.queue import HubQueue, Queue
from babojubus.core._batch_admission import admit_batch
from babojubus.core._hub_status import status_without_review
from babojubus.core._incident_review import (
    INCIDENT_ERRORS, MAX_GENERATION, encode_cursor, incident_error, parse_window,
)
from babojubus.core._task_outcome import Result
from babojubus.core.task_snapshot import Task
from babojubus.notify.residual_reminder import RESIDUAL_REMINDER_IDLE_SECONDS

from batch_poll_clock import PollClock
from hub_delivery_waits import wait_for_receipt, wait_until
from test_hub_nodes import (
    ROOT, WORKER_TOKEN, _LocalTlsHub, _certificates, _credential, _free_port,
    _invoke_cli, _run_cli, _write_config, _write_private,
)
from test_mcp_events import URL, ScriptedCallback, signing_secret


OTHER_WORKER_TOKEN = "other-worker-token-marker-2b8d4f6a0c1e3b5d7f9a"


def make_task(marker: str) -> Task:
    return Task(
        task_version=2, project="Hub remote",
        instruction=f"Review the supplied file for {marker}.",
        model="gpt-6.3-astra", effort="high", allowed_paths=["main.py"],
        artifacts={"main.py": f"value = {marker!r}\n"},
    )


def make_result(marker: str) -> Result:
    return Result(
        outcome="completed", body=f"Findings: {marker}.",
        model="gpt-6.3-astra", effort="high", run_reference=f"run-{marker}",
    )


class ScriptedWorkCall:
    """Answer one kind of work call with decoded Hub replies, in order."""

    def __init__(self, operation: str, *replies: dict):
        self.operation = operation
        self.replies = list(replies)

    def __call__(self, operation: str, body: dict) -> dict:
        if operation != self.operation or not self.replies:
            raise AssertionError(f"Unexpected {operation} call: {body}")
        return self.replies.pop(0)


def make_work(root: Path, name: str, task: Task):
    work = root / name
    work.mkdir(mode=0o700)
    os.chmod(work, 0o700)
    path = work / "task-1.json"
    _write_private(path, task.model_dump_json())
    return work, path


def _attempt_count(store, notification_id):
    with store.transaction(read_only=True) as db:
        return db.execute(
            "SELECT COUNT(*) FROM deliveries WHERE notification = ?",
            (notification_id,),
        ).fetchone()[0]


@asynccontextmanager
async def observe_recovery_passes(*, lanes=("ordinary",), timeout=30.0):
    """Observe completed real recovery passes for selected HubDelivery lanes."""
    completed = {name: asyncio.Queue() for name in lanes}
    real_recover = _NotificationLane.recover

    async def observed_recover(lane, limit):
        receipts = await real_recover(lane, limit)
        queue = completed.get("automatic" if lane._automatic else "ordinary")
        if queue is not None:
            queue.put_nowait(None)
        return receipts

    with patch.object(_NotificationLane, "recover", new=observed_recover):
        async def wait_for_passes(*, fresh=False):
            if fresh:
                for queue in completed.values():
                    while not queue.empty():
                        queue.get_nowait()
            await asyncio.wait_for(
                asyncio.gather(*(completed[name].get() for name in lanes)),
                timeout,
            )

        yield wait_for_passes


@unittest.skipUnless(os.name == "posix", "POSIX private workspace verification")
class RemoteManifestTests(unittest.TestCase):
    def setUp(self):
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory())).resolve()
        os.chmod(self.root, 0o700)
        self.config_path = self.root / "remote.json"
        _write_config(self.config_path, {
            "mode": "remote",
            "remote": {
                "origin": "https://hub.example.test",
                "credential_file": "credential.json",
            },
        })
        self.config = Config.load(self.config_path)
        _node_credential.persist_credential(
            self.config, self.config_path, origin="https://hub.example.test",
            hub_id="hub_one", node_id="node_one", credential=_credential("A"),
            replacing=False,
        )
        self.work, self.task_path = make_work(self.root, "work", make_task("one"))

    def test_manifest_binds_enrolled_destination_offline_and_rejects_changes(self):
        created = create_manifest(
            self.work, cli=sys.executable, config=str(self.config_path),
            batch_id="batch", worker="dot", channel="none", tasks=[self.task_path],
        )
        manifest = json.loads((self.work / MANIFEST_NAME).read_text(encoding="utf-8"))
        self.assertEqual(manifest["version"], 3)
        self.assertEqual(manifest["destination"], {
            "kind": "remote", "origin": "https://hub.example.test",
            "hub_id": "hub_one", "node_id": "node_one",
            "protocol_version": PROTOCOL_VERSION,
        })
        self.assertNotIn(_credential("A"), (self.work / MANIFEST_NAME).read_text(encoding="utf-8"))

        # Dry-run verification is offline: no network work calls and no source reopen after load.
        with patch.object(remote, "work_call", side_effect=AssertionError("network during verification")):
            approved = load_approved_manifest(
                self.work, created["sha256"], cli=sys.executable, config=str(self.config_path),
                batch_id="batch", worker="dot", channel="none",
            )
        self.assertEqual(approved.bindings.destination, Remote(
            "https://hub.example.test", "hub_one", "node_one", PROTOCOL_VERSION,
        ))
        self.assertEqual(approved.tasks, (make_task("one"),))
        self.assertEqual(len(approved.tasks), 1)

        # Rotation for the same Hub/node changes only the bearer, not the destination.
        _node_credential.persist_credential(
            self.config, self.config_path, origin="https://hub.example.test",
            hub_id="hub_one", node_id="node_one", credential=_credential("B"),
            replacing=True,
        )
        self.assertEqual(load_approved_manifest(
            self.work, created["sha256"], cli=sys.executable, config=str(self.config_path),
            batch_id="batch", worker="dot", channel="none",
        ).bindings.destination, approved.bindings.destination)

        # Reenrollment under another node ID at the same path changes the destination.
        _node_credential.persist_credential(
            self.config, self.config_path, origin="https://hub.example.test",
            hub_id="hub_one", node_id="node_two", credential=_credential("C"),
            replacing=True,
        )
        with self.assertRaisesRegex(ValueError, "does not match the currently enrolled"):
            load_approved_manifest(
                self.work, created["sha256"], cli=sys.executable, config=str(self.config_path),
                batch_id="batch", worker="dot", channel="none",
            )
        with self.assertRaisesRegex(BridgeError, "does not match the expected destination"):
            runtime.select_dispatcher(
                self.config, config_path=self.config_path,
                expected_destination=approved.bindings.destination,
            )

        # Legacy v2 manifests stay valid only for standalone configurations.
        legacy = manifest.copy()
        legacy["version"] = 2
        legacy.pop("destination")
        raw = (json.dumps(legacy, ensure_ascii=False, indent=2, sort_keys=True) + "\n").encode()
        (self.work / MANIFEST_NAME).write_bytes(raw)
        digest = hashlib.sha256(raw).hexdigest()
        with self.assertRaisesRegex(ValueError, "fresh destination-bound manifest"):
            load_approved_manifest(
                self.work, digest, cli=sys.executable, config=str(self.config_path),
                batch_id="batch", worker="dot", channel="none",
            )

    def test_cli_remote_dry_run_is_offline_and_stops_on_changed_destination(self):
        created = create_manifest(
            self.work, cli=sys.executable, config=str(self.config_path),
            batch_id="batch", worker="dot", channel="none", tasks=[self.task_path],
        )
        argv = (
            "submit", "batch", "--worker", "dot", "--channel", "none",
            "--cli", sys.executable, "--work", str(self.work),
            "--approved-sha256", created["sha256"], "--dry-run",
        )
        dry = _run_cli(self.config_path, *argv)
        self.assertEqual(dry.returncode, 0, dry.stderr)
        dry_output = json.loads(dry.stdout)
        self.assertEqual(dry_output["tasks"], [make_task("one").model_dump()])
        self.assertEqual(dry_output["send_args"]["destination"], {
            "kind": "remote", "origin": "https://hub.example.test",
            "hub_id": "hub_one", "node_id": "node_one",
            "protocol_version": PROTOCOL_VERSION,
        })
        self.assertFalse((self.root / "state.sqlite3").exists())
        bad = _run_cli(
            self.config_path, "submit", "batch", "--worker", "dot", "--channel", "none",
            "--cli", sys.executable, "--work", str(self.work),
            "--approved-sha256", "0" * 64, "--dry-run",
        )
        self.assertEqual(bad.returncode, 2)
        self.assertIn("Approved manifest SHA-256 does not match", bad.stderr)

        _node_credential.persist_credential(
            self.config, self.config_path, origin="https://hub.example.test",
            hub_id="hub_one", node_id="node_two", credential=_credential("D"),
            replacing=True,
        )
        changed = _run_cli(self.config_path, *argv)
        self.assertEqual(changed.returncode, 2)
        self.assertIn("does not match the currently enrolled", changed.stderr)
        self.assertFalse((self.root / "state.sqlite3").exists())


class HubWorkRequestTests(unittest.TestCase):
    origin = "https://hub.example.test"
    destination = {
        "kind": "remote", "origin": origin, "hub_id": "hub_one",
        "node_id": "node_one", "protocol_version": PROTOCOL_VERSION,
    }

    class Nodes:
        def __init__(self):
            self.origin = HubWorkRequestTests.origin
            self.hub_id = "hub_one"
            self.writes = []

        def authenticate(self, token):
            from types import SimpleNamespace
            if token != "node-token":
                raise ValueError("invalid")
            return SimpleNamespace(node_id="node_one", protocol_version=PROTOCOL_VERSION)

        def queue_for(self, principal, *, clock):
            writes = self.writes

            class Queue:
                def enqueue_admitted(self, *args, **kwargs):
                    writes.append(("enqueue_admitted", args, kwargs))
                    return "notification"

                def ring(self, *args, **kwargs):
                    writes.append(("ring", args, kwargs))
                    return "notification"

                def change(self, *args, **kwargs):
                    writes.append(("change", args, kwargs))
                    return ["notification"]

                def status(self, *args, **kwargs):
                    writes.append(("status", args, kwargs))
                    return {}

            return Queue()

    @staticmethod
    def _request(operation, document):
        from starlette.requests import Request
        path = remote.WORK_PATHS[operation]
        body = json.dumps(document, ensure_ascii=True).encode("ascii")
        delivered = False

        async def receive():
            nonlocal delivered
            if delivered:
                return {"type": "http.disconnect"}
            delivered = True
            return {"type": "http.request", "body": body, "more_body": False}

        return Request({
            "type": "http", "http_version": "1.1", "method": "POST", "scheme": "https",
            "path": path, "raw_path": path.encode(), "query_string": b"", "root_path": "",
            "headers": [
                (b"host", b"hub.example.test"),
                (b"authorization", b"Bearer node-token"),
            ],
            "client": ("127.0.0.1", 1234), "server": ("127.0.0.1", 8743),
        }, receive)

    def _routes(self, nodes, workers=("dot",), **overrides):
        from babojubus.hub.server import hub_work_routes

        def unexpected_receipt(notification_id):
            raise AssertionError("A rejected request must not read a receipt.")

        def unexpected_suspensions():
            raise AssertionError("A rejected request must not read suspensions.")

        if not isinstance(workers, dict):
            workers = {worker: {} for worker in workers}
        return {
            route.path: route.endpoint for route in hub_work_routes(
                nodes, Config(workers=workers), clock=time.time,
                **{"read_receipt": unexpected_receipt, "read_suspended": unexpected_suspensions, **overrides},
            )
        }

    def test_lookups_require_auth_destination_and_no_other_input(self):
        nodes = self.Nodes()
        for operation in ("profiles", "resolve_worker", "list_workers"):
            route = self._routes(nodes)[remote.WORK_PATHS[operation]]
            request = self._request(operation, {"destination": self.destination})
            request.scope["headers"].pop()
            self.assertEqual(asyncio.run(route(request)).status_code, 401)
            for body, status in (
                ({"destination": dict(self.destination, node_id="other")}, 409),
                ({"destination": self.destination, "path": "profiles.json"}, 400),
                ({"destination": self.destination, "worker": "dot"}, 400),
            ):
                with self.subTest(operation=operation, status=status):
                    self.assertEqual(asyncio.run(route(self._request(operation, body))).status_code, status)
        self.assertFalse(nodes.writes)

    def test_worker_lookup_names_the_only_registration_and_never_the_directory(self):
        nodes = self.Nodes()
        nodes.queue_for = None  # The lookup must answer before any queue is opened.
        for workers, status, expected in (
            (("dot",), 200, {"worker": "dot", "reason": "sole_registered"}),
            (("dot", "private-other"), 409, "WORKER_REQUIRED"),
        ):
            with self.subTest(workers=workers):
                route = self._routes(nodes, workers)[remote.WORK_PATHS["resolve_worker"]]
                reply = asyncio.run(route(self._request("resolve_worker", {"destination": self.destination})))
                self.assertEqual((reply.status_code, reply.headers["cache-control"]), (status, "no-store"))
                document = json.loads(reply.body)
                self.assertEqual(document if status == 200 else document["error"]["code"], expected)
                self.assertNotIn(b"private-other", reply.body)

    def test_worker_directory_holds_only_selection_data_of_current_registrations(self):
        nodes = self.Nodes()
        nodes.queue_for = None  # The lookup must answer before any queue is opened.
        reads = []

        def read_suspended():
            reads.append(None)
            return {"dot", "private-removed"}

        route = self._routes(nodes, {
            "work": {"display_name": "업무"},
            "dot": {
                "display_name": "업무", "token_env": "PRIVATE_TOKEN", "oauth_subject": "private-subject",
                "dot_email": "private@example.dotmail.com", "owner_email": "private@example.com",
            },
            "bare": {},
        }, read_suspended=read_suspended)[remote.WORK_PATHS["list_workers"]]
        reply = asyncio.run(route(self._request("list_workers", {"destination": self.destination})))
        self.assertEqual((reply.status_code, reply.headers["cache-control"]), (200, "no-store"))
        self.assertEqual(json.loads(reply.body), {"workers": [
            {"worker_id": "bare", "display_name": None, "suspended": False},
            {"worker_id": "dot", "display_name": "업무", "suspended": True},
            {"worker_id": "work", "display_name": "업무", "suspended": False},
        ]})
        # One read gives every row the same moment, whatever the number of registrations.
        self.assertEqual(len(reads), 1)

    def test_deeply_nested_malformed_work_request_is_rejected_before_queue(self):
        nodes = self.Nodes()
        route = self._routes(nodes)[remote.WORK_PATHS["submit"]]
        body = b'{"batch_id":"b","nested":' + b"[" * 20000 + b"]" * 20000 + b"}"
        delivered = False

        async def receive():
            nonlocal delivered
            if delivered:
                return {"type": "http.disconnect"}
            delivered = True
            return {"type": "http.request", "body": body, "more_body": False}

        from starlette.requests import Request
        request = Request({
            "type": "http", "http_version": "1.1", "method": "POST", "scheme": "https",
            "path": remote.WORK_PATHS["submit"], "raw_path": remote.WORK_PATHS["submit"].encode(),
            "query_string": b"", "root_path": "",
            "headers": [
                (b"host", b"hub.example.test"),
                (b"authorization", b"Bearer node-token"),
            ],
            "client": ("127.0.0.1", 1234), "server": ("127.0.0.1", 8743),
        }, receive)
        response = asyncio.run(route(request))
        self.assertEqual(response.status_code, 400)
        self.assertEqual(json.loads(response.body)["error"]["code"], "INVALID_REQUEST")
        self.assertEqual(nodes.writes, [])

    def test_malformed_task_strings_are_rejected_as_invalid_tasks(self):
        task_document = json.loads(make_task("one").model_dump_json())
        task_document["project"] = "\ud800"
        malformed_tasks = (
            json.dumps(task_document, ensure_ascii=False),
            "[" * 20000 + "]" * 20000,
        )
        nodes = self.Nodes()
        endpoint = self._routes(nodes)[remote.WORK_PATHS["submit"]]

        async def exercise():
            for raw_task in malformed_tasks:
                response = await endpoint(self._request("submit", {
                    "destination": self.destination, "batch_id": "b",
                    "worker": "dot", "channel": "none", "tasks": [raw_task],
                }))
                self.assertEqual(response.status_code, 400)
                self.assertEqual(json.loads(response.body)["error"]["code"], "INVALID_TASK")

        asyncio.run(exercise())
        self.assertEqual(nodes.writes, [])

    def test_malformed_request_field_strings_are_rejected_before_writes(self):
        valid_task = make_task("one").model_dump_json()
        malformed = "bad\ud800"
        base = {
            "submit": {
                "batch_id": "b", "worker": "dot", "channel": "none", "tasks": [valid_task],
            },
            "status": {"batch_id": "b"},
            "ring": {
                "batch_id": "b", "worker": "dot", "request_id": "r", "channel": "none",
            },
            "instruction": {"task_id": "t", "request_id": "r", "instruction": "hi"},
            "reassign": {"task_id": "t", "request_id": "r", "worker": "dot"},
        }
        text_fields = {
            "submit": ("batch_id", "worker", "channel"),
            "status": ("batch_id",),
            "ring": ("batch_id", "worker", "request_id", "channel"),
            "instruction": ("task_id", "request_id", "instruction"),
            "reassign": ("task_id", "request_id", "worker"),
        }
        cases = [
            (operation, {**base[operation], field: malformed})
            for operation, fields in text_fields.items()
            for field in fields
        ]
        cases.extend(
            ("status", {"batch_id": "b", "destination": {
                **self.destination, field: malformed,
            }})
            for field in ("kind", "origin", "hub_id", "node_id")
        )
        nodes = self.Nodes()
        routes = self._routes(nodes)

        async def exercise():
            for operation, document in cases:
                with self.subTest(operation=operation, document_keys=tuple(document)):
                    body = {"destination": self.destination, **document}
                    response = await routes[remote.WORK_PATHS[operation]](
                        self._request(operation, body),
                    )
                    self.assertEqual(response.status_code, 400)
                    self.assertEqual(
                        json.loads(response.body)["error"]["code"], "INVALID_REQUEST",
                    )

        asyncio.run(exercise())
        self.assertEqual(nodes.writes, [])


class WorkProtocolFixtureTests(unittest.TestCase):
    origin = "https://hub.example.test"
    destination = {
        "kind": "remote", "origin": origin, "hub_id": "hub_one",
        "node_id": "node_one", "protocol_version": 1,
    }
    paths = {
        "/hub/v1/work/profiles", "/hub/v1/work/resolve-worker", "/hub/v1/work/list-workers",
        "/hub/v1/work/submit", "/hub/v1/work/status",
        "/hub/v1/work/ring", "/hub/v1/work/instruction", "/hub/v1/work/reassign",
        "/hub/v1/work/find-results", "/hub/v1/work/set-result-review",
    }
    receipts = {
        "submit-notice": {"id": "submit-notice", "state": "pending", "detail": None},
        "ring-notice": {"id": "ring-notice", "state": "pending", "detail": None},
        "instruction-notice": {"id": "instruction-notice", "state": "pending", "detail": None},
        "move-one": {"id": "move-one", "state": "pending", "detail": None},
        "move-two": {"id": "move-two", "state": "pending", "detail": None},
    }
    status_document = {
        "batch_id": "b",
        "tasks": [{
            "task_id": "b:1", "worker": "dot", "state": "queued", "revision": 1,
            "claimed_at": None, "lease_until": None, "progress": None, "result": None,
        }],
        "notifications": [],
    }

    review = {"flagged": False, "generation": 2, "epoch": "a" * 32}
    find_request = {
        "worker": "dot", "from_utc": "2026-01-02T03:04:05Z", "until_utc": "2026-01-02T04:04:05Z",
        "limit": 50, "cursor": None,
    }
    result_page = {
        "worker": "dot", "from_utc": "2026-01-02T03:04:05Z", "until_utc": "2026-01-02T04:04:05Z",
        "results": [{
            "batch_id": "b", "task_id": "b:1", "worker": "dot", "state": "blocked",
            "submitted_at": "2026-01-02T03:04:05Z", "review": review,
        }],
        "coverage": {"complete": False, "reasons": ["result_expired"], "completed_retention_seconds": 2592000},
        "next_cursor": None,
    }
    review_request = {
        "task_id": "b:1", "flagged": True, "expected_generation": 2, "expected_epoch": "a" * 32,
    }
    review_receipt = {"task_id": "b:1", "review": {"flagged": True, "generation": 3, "epoch": "a" * 32}}

    @staticmethod
    def modern_status(*tasks):
        """Return review-aware status with one task per (state, review) pair."""
        legacy = WorkProtocolFixtureTests.status_document["tasks"][0]
        answer = Result(outcome="blocked", body="No answer.").model_dump(mode="json")
        return {
            "batch_id": "b", "notifications": [], "review_support": "available",
            "tasks": [
                {
                    **legacy, "task_id": f"b:{index}", "state": state, "review": review,
                    "result": answer if state == "blocked" else None,
                }
                for index, (state, review) in enumerate(tasks, 1)
            ],
        }

    class Queue:
        def __init__(self):
            self.calls = []
            self.current = WorkProtocolFixtureTests.modern_status(("queued", None))

        def enqueue_admitted(self, batch, worker, channel, *, validate_worker=None):
            self.calls.append(("submit", batch, worker, channel, validate_worker))
            return "submit-notice"

        def ring(self, batch, worker, request_id, channel, *, validate_worker=None):
            self.calls.append(("ring", batch, worker, request_id, channel, validate_worker))
            return "ring-notice"

        def change(self, task_id, request_id, operation, value, *, validate_worker=None):
            self.calls.append(("change", task_id, request_id, operation, value, validate_worker))
            return ["instruction-notice"] if operation == "instruction" else ["move-one", "move-two"]

        def status(self, batch):
            self.calls.append(("status", batch))
            return self.current

        def find_results(self, worker, start, until, *, limit, cursor):
            self.calls.append(("find", worker, start, until, limit, cursor))
            return self.answer(WorkProtocolFixtureTests.result_page)

        def set_result_review(self, task_id, *, flagged, expected_generation, expected_epoch):
            self.calls.append(("review", task_id, flagged, expected_generation, expected_epoch))
            return self.answer(WorkProtocolFixtureTests.review_receipt)

        rejection = None

        def answer(self, value):
            if self.rejection is not None:
                raise self.rejection
            return value

    class Nodes:
        origin = "https://hub.example.test"
        hub_id = "hub_one"

        def __init__(self, queue):
            self.queue = queue

        def authenticate(self, token):
            if token != "node-token":
                raise ValueError("invalid")
            return SimpleNamespace(node_id="node_one", protocol_version=1)

        def queue_for(self, principal, *, clock):
            return self.queue

    def _build(self, *, with_workspace=True):
        from babojubus.hub.server import hub_work_routes

        queue = self.Queue()
        nodes = self.Nodes(queue)
        wake_calls = []
        config = Config(
            mode="hub", workers={"dot": {}, "other": {}},
            hub={
                "origin": self.origin, "key_file": "hub.key",
                "listen": {"mode": "ingress", "trusted_upstream": True},
            },
        ) if with_workspace else Config(workers={"dot": {}, "other": {}})
        route_objects = hub_work_routes(
            nodes, config,
            read_receipt=lambda notification_id: dict(self.receipts[notification_id]),
            read_suspended=set, clock=time.time, wake=lambda: wake_calls.append(None),
        )
        routes = {route.path: route.endpoint for route in route_objects}
        return queue, routes, wake_calls, route_objects

    @staticmethod
    def _request(path: str, body: bytes, *, content_length: int | None = None, extra=()):
        from starlette.requests import Request

        delivered = False

        async def receive():
            nonlocal delivered
            if delivered:
                return {"type": "http.disconnect"}
            delivered = True
            return {"type": "http.request", "body": body, "more_body": False}

        headers = [
            (b"host", b"hub.example.test"),
            (b"authorization", b"Bearer node-token"),
            *extra,
        ]
        if content_length is not None:
            headers.append((b"content-length", str(content_length).encode()))
        return Request({
            "type": "http", "http_version": "1.1", "method": "POST", "scheme": "https",
            "path": path, "raw_path": path.encode(), "query_string": b"", "root_path": "",
            "headers": headers, "client": ("127.0.0.1", 1234), "server": ("127.0.0.1", 8743),
        }, receive)

    @staticmethod
    def _json(response):
        return load_unique_json(response.body.decode("utf-8"), document="fixture response")

    def test_handcrafted_raw_requests_round_trip_all_operations(self):
        queue, routes, wake_calls, route_objects = self._build()
        self.assertEqual(set(routes), self.paths)
        self.assertEqual({route.path for route in route_objects}, self.paths)
        for route in route_objects:
            self.assertEqual(route.methods, {"POST"})
        raw_task = (
            r'{ "task_version": 2, "project": "Example", "instruction": "Review.", '
            r'"model": "m", "effort": "high", "allowed_paths": ["a.txt"], '
            r'"artifacts": {"a.txt": "h\u00e9"} }'
        )
        canonical_task = (
            '{"allowed_paths":["a.txt"],"artifacts":{"a.txt":"hé"},'
            '"effort":"high","instruction":"Review.","model":"m","project":"Example","task_version":2}'
        )
        destination = self.destination
        cases = (
            (
                "/hub/v1/work/submit",
                {
                    "destination": destination, "batch_id": "b", "worker": "dot",
                    "channel": "none", "tasks": [raw_task],
                },
                {
                    "batch_id": "b",
                    "notification": self.receipts["submit-notice"],
                },
            ),
            (
                "/hub/v1/work/ring",
                {
                    "destination": destination, "batch_id": "b", "worker": "dot",
                    "request_id": "ring-1", "channel": "none",
                },
                self.receipts["ring-notice"],
            ),
            (
                "/hub/v1/work/instruction",
                {
                    "destination": destination, "task_id": "b:1",
                    "request_id": "instr-1", "instruction": "Check.",
                },
                {"notifications": [self.receipts["instruction-notice"]]},
            ),
            (
                "/hub/v1/work/reassign",
                {
                    "destination": destination, "task_id": "b:1",
                    "request_id": "move-1", "worker": "other",
                },
                {"notifications": [
                    self.receipts["move-one"], self.receipts["move-two"],
                ]},
            ),
            (
                "/hub/v1/work/status",
                {"destination": destination, "batch_id": "b"},
                self.status_document,
            ),
            (
                "/hub/v1/work/profiles",
                {"destination": destination},
                {"version": 2, "profiles": {}},
            ),
            (
                "/hub/v1/work/find-results",
                {"destination": destination, **self.find_request},
                self.result_page,
            ),
            (
                "/hub/v1/work/set-result-review",
                {"destination": destination, **self.review_request},
                self.review_receipt,
            ),
        )

        async def exercise():
            for path, document, expected in cases:
                with self.subTest(path=path):
                    body = json.dumps(document, ensure_ascii=False).encode("utf-8")
                    response = await routes[path](self._request(path, body))
                    self.assertEqual(response.status_code, 200, response.body)
                    self.assertEqual(self._json(response), expected)
                    self.assertEqual(response.headers["cache-control"], "no-store")
                    self.assertEqual(response.headers["pragma"], "no-cache")

        asyncio.run(exercise())
        submit = queue.calls[0]
        self.assertEqual(submit[0], "submit")
        self.assertEqual(submit[2:4], ("dot", "none"))
        admitted = submit[1]
        self.assertEqual(admitted.batch_id, "b")
        self.assertEqual(admitted.payloads, (canonical_task,))
        self.assertIsNotNone(submit[4])
        self.assertEqual(queue.calls[1][:5], ("ring", "b", "dot", "ring-1", "none"))
        self.assertIsNotNone(queue.calls[1][5])
        self.assertEqual(
            queue.calls[2][:5],
            ("change", "b:1", "instr-1", "instruction", "Check."),
        )
        self.assertIsNone(queue.calls[2][5])
        self.assertEqual(
            queue.calls[3][:5],
            ("change", "b:1", "move-1", "reassign", "other"),
        )
        self.assertIsNotNone(queue.calls[3][5])
        self.assertEqual(queue.calls[4], ("status", "b"))
        self.assertEqual(queue.calls[5], ("find", *self.find_request.values()))
        self.assertEqual(queue.calls[6], ("review", *self.review_request.values()))
        self.assertEqual(len(queue.calls), 7)
        # Neither lookup nor mark sends a notice, so neither wakes delivery.
        self.assertEqual(len(wake_calls), 4)

    def test_status_answers_older_nodes_exactly_and_hides_no_mark(self):
        queue, routes, _, _ = self._build()
        path = "/hub/v1/work/status"
        body = json.dumps({"destination": self.destination, "batch_id": "b"}).encode()
        name = b"bb-result-review"

        def status(*values):
            return asyncio.run(routes[path](self._request(path, body, extra=[(name, value) for value in values])))

        flagged = {"flagged": True, "generation": 3, "epoch": "a" * 32}
        queue.current = self.modern_status(("blocked", self.review), ("queued", None))
        older = status()
        self.assertEqual(older.status_code, 200)
        self.assertNotIn("bb-result-review", older.headers)
        self.assertEqual(
            older.body,
            b'{"batch_id":"b","notifications":[],"tasks":['
            b'{"task_id":"b:1","worker":"dot","state":"blocked","revision":1,"claimed_at":null,'
            b'"lease_until":null,"progress":null,"result":{"outcome":"blocked","body":"No answer.",'
            b'"model":null,"effort":null,"run_reference":null}},'
            b'{"task_id":"b:2","worker":"dot","state":"queued","revision":1,"claimed_at":null,'
            b'"lease_until":null,"progress":null,"result":null}]}',
        )
        newer = status(b"1")
        self.assertEqual(newer.headers.getlist("bb-result-review"), ["1"])
        self.assertEqual(self._json(newer), queue.current)

        queue.current = self.modern_status(("blocked", self.review), ("blocked", flagged))
        refused = status()
        self.assertEqual(refused.status_code, 409)
        self.assertEqual(self._json(refused), {"error": {
            "code": "REVIEW_CLIENT_REQUIRED", "message": "Use a review-capable Dispatcher to read this batch.",
        }})
        self.assertEqual(self._json(status(b"1")), queue.current)
        for values in ((b"2",), (b"",), (b"1", b"1"), (b"1, 1",)):
            with self.subTest(values=values):
                queue.calls.clear()
                response = status(*values)
                self.assertEqual((response.status_code, self._json(response)), (400, {
                    "error": {"code": "INVALID_REQUEST", "message": "Invalid request headers."},
                }))
                self.assertEqual(queue.calls, [])
        queue.current = self.modern_status(("blocked", None))
        for values in ((), (b"1",)):
            self.assertEqual(status(*values).status_code, 500)

    def test_result_routes_refuse_malformed_fields_and_name_fixed_errors(self):
        queue, routes, _, _ = self._build()

        def post(path, document):
            body = json.dumps({"destination": self.destination, **document}).encode()
            return asyncio.run(routes[path](self._request(path, body)))

        find, review = "/hub/v1/work/find-results", "/hub/v1/work/set-result-review"
        for path, document in (
            (find, {**self.find_request, "owner": "node_two"}), (review, {**self.review_request, "owner": "node_two"}),
            (find, {key: value for key, value in self.find_request.items() if key != "cursor"}),
            (find, {**self.find_request, "worker": "not a worker"}), (find, {**self.find_request, "worker": 7}),
        ):
            with self.subTest(document=document):
                self.assertEqual(post(path, document).status_code, 400)
        self.assertEqual(queue.calls, [])
        for code, (status, message) in INCIDENT_ERRORS.items():
            with self.subTest(code=code):
                queue.rejection = incident_error(code)
                response = post(review, self.review_request)
                self.assertEqual(response.status_code, status)
                self.assertEqual(self._json(response), {"error": {"code": code, "message": message}})

    def test_hub_publishes_the_refusal_code_whatever_the_wording(self):
        queue, routes, wake_calls, _ = self._build()

        def post(path, document):
            body = json.dumps({"destination": self.destination, **document}).encode()
            return asyncio.run(routes[path](self._request(path, body)))

        def review(refusal):
            queue.rejection = refusal
            return post("/hub/v1/work/set-result-review", self.review_request)

        def submit(refusal):
            with patch("babojubus.core._batch_admission.freeze_task", side_effect=refusal):
                return post("/hub/v1/work/submit", {
                    "batch_id": "b", "worker": "dot", "channel": "none", "tasks": [make_task("one").model_dump_json()],
                })

        for refusal, code in (
            (PublicBridgeError("REQUEST_CONFLICT", "Choose another ID."), "REQUEST_CONFLICT"),
            (BridgeRejection("This path was already used and has expired."), "REQUEST_REJECTED"),
        ):
            for send in (review, submit):
                with self.subTest(code=code, send=send.__name__):
                    response = send(refusal)
                    self.assertEqual(response.status_code, 400)
                    self.assertEqual(self._json(response), {"error": {"code": code, "message": str(refusal)}})
        self.assertEqual([call[0] for call in queue.calls], ["review", "review"])
        self.assertEqual(wake_calls, [])

    def test_rejects_missing_extra_and_duplicate_keys_before_queue(self):
        queue, routes, wake_calls, _ = self._build()
        path = "/hub/v1/work/submit"
        raw_task = (
            '{"task_version":2,"project":"Example","instruction":"Review.",'
            '"model":"m","effort":"high","allowed_paths":["a.txt"],'
            '"artifacts":{"a.txt":"x"}}'
        )
        document = {
            "destination": self.destination, "batch_id": "b", "worker": "dot",
            "channel": "none", "tasks": [raw_task],
        }
        encoded_document = json.dumps(document, ensure_ascii=False, separators=(",", ":"))
        duplicate_task = raw_task.replace(
            '"project":"Example"', '"project":"Example","project":"Changed"',
        )
        cases = (
            (
                "missing-destination",
                json.dumps({k: v for k, v in document.items() if k != "destination"}).encode(),
                "INVALID_REQUEST",
            ),
            (
                "extra-field",
                json.dumps({**document, "owner": "node_two"}).encode(),
                "INVALID_REQUEST",
            ),
            (
                "duplicate-top-level",
                encoded_document.replace(
                    '"batch_id":"b"', '"batch_id":"b","batch_id":"b"',
                ).encode(),
                "INVALID_REQUEST",
            ),
            (
                "duplicate-nested-destination",
                encoded_document.replace(
                    '"kind":"remote"', '"kind":"remote","kind":"remote"',
                ).encode(),
                "INVALID_REQUEST",
            ),
            (
                "duplicate-nested-task",
                json.dumps({**document, "tasks": [duplicate_task]}).encode(),
                "INVALID_TASK",
            ),
        )

        async def exercise():
            for name, body, code in cases:
                with self.subTest(name=name):
                    response = await routes[path](self._request(path, body))
                    self.assertEqual(response.status_code, 400, response.body)
                    self.assertEqual(self._json(response)["error"]["code"], code)

        asyncio.run(exercise())
        self.assertEqual(queue.calls, [])
        self.assertEqual(wake_calls, [])

    def test_request_and_task_byte_caps_are_exact_and_lazy_before_queue(self):
        queue, routes, wake_calls, _ = self._build()
        path = "/hub/v1/work/submit"
        raw_task = (
            '{"task_version":2,"project":"Example","instruction":"Review é.",'
            '"model":"m","effort":"high","allowed_paths":["a.txt"],'
            '"artifacts":{"a.txt":"hé"}}'
        )
        document = {
            "destination": self.destination, "batch_id": "b", "worker": "dot",
            "channel": "none", "tasks": [raw_task],
        }
        body = json.dumps(document, ensure_ascii=False).encode("utf-8")

        async def post(raw):
            return await routes[path](self._request(path, raw))

        with patch("babojubus.hub.server.MAX_WORK_REQUEST_BYTES", len(body)):
            response = asyncio.run(post(body))
            self.assertEqual(response.status_code, 200, response.body)
        with patch("babojubus.hub.server.MAX_WORK_REQUEST_BYTES", len(body) - 1):
            response = asyncio.run(post(body))
            self.assertEqual(response.status_code, 413)
            self.assertEqual(self._json(response)["error"]["code"], "REQUEST_TOO_LARGE")
        with patch("babojubus.hub.server.MAX_WORK_REQUEST_BYTES", len(body)):
            response = asyncio.run(routes[path](
                self._request(path, body, content_length=len(body) + 1),
            ))
            self.assertEqual(response.status_code, 413)
            self.assertEqual(self._json(response)["error"]["code"], "REQUEST_TOO_LARGE")

        raw_task_bytes = raw_task.encode("utf-8")
        queue.calls.clear()
        with patch("babojubus.hub.server.MAX_TASK_BYTES", len(raw_task_bytes)):
            response = asyncio.run(post(body))
            self.assertEqual(response.status_code, 200, response.body)
        with patch("babojubus.hub.server.MAX_TASK_BYTES", len(raw_task_bytes) - 1):
            response = asyncio.run(post(body))
            self.assertEqual(response.status_code, 400)
            self.assertEqual(self._json(response)["error"]["code"], "INVALID_TASK")
        self.assertEqual(len(queue.calls), 1)

        # The first task parse failure is reported before a later invalid element is capped.
        lazy_document = {
            **document,
            "tasks": ["{invalid", "x" * 100000],
        }
        lazy_body = json.dumps(lazy_document).encode("utf-8")
        checked_tasks = []

        def observe_task_bound(value, *, max_bytes=None):
            if max_bytes == 32:
                checked_tasks.append(value)
            return bounded_utf8(value, max_bytes=max_bytes)

        with patch("babojubus.hub.server.MAX_TASK_BYTES", 32), patch(
            "babojubus.hub.server.bounded_utf8", side_effect=observe_task_bound,
        ):
            response = asyncio.run(post(lazy_body))
            self.assertEqual(response.status_code, 400)
            self.assertEqual(self._json(response)["error"]["code"], "INVALID_TASK")
        self.assertEqual(checked_tasks, [lazy_document["tasks"][0]])
        self.assertEqual(len(queue.calls), 1)


class RemoteHubIntegrationTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory())).resolve()
        os.chmod(self.root, 0o700)
        generate_hub_key(self.root / "hub.key")
        self.ca_cert, self.cert_pem, self.key_pem = _certificates(self.root)
        self.port = _free_port()
        self.origin = f"https://127.0.0.1:{self.port}"
        self.hub_config_path = self.root / "hub.json"
        _write_config(self.hub_config_path, {
            "mode": "hub", "database": "hub.sqlite3",
            "workers": {
                "dot": {"token_env": "HUB_TEST_DOT_TOKEN"}, "other": {"token_env": "HUB_TEST_OTHER_TOKEN"},
            },
            "hub": {
                "origin": self.origin, "key_file": "hub.key",
                "listen": {
                    "mode": "direct-tls", "host": "127.0.0.1", "port": self.port,
                    "tls": {"cert_file": "tls.crt", "key_file": "tls.key"},
                },
            },
        })
        self.env = os.environ.copy()
        self.env["HUB_TEST_DOT_TOKEN"] = WORKER_TOKEN
        self.env["HUB_TEST_OTHER_TOKEN"] = OTHER_WORKER_TOKEN
        self.process = None

    def tearDown(self):
        self._stop_hub()

    def _start_hub(self, *, without: str | None = None):
        """Start the Hub, optionally as an earlier release that lacks one work operation."""
        program = ["-m", "babojubus"] if without is None else ["-c", (
            "from babojubus.core._work_protocol import WORK_PATHS\n"
            f"del WORK_PATHS[{without!r}]\n"
            "from babojubus.__main__ import main\n"
            "main()\n"
        )]
        self.process = subprocess.Popen(
            [sys.executable, *program, "--config", str(self.hub_config_path), "hub", "start"],
            cwd=ROOT, env=self.env, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
        )
        deadline = time.monotonic() + 60
        while time.monotonic() < deadline:
            if self.process.poll() is not None:
                out, err = self.process.communicate()
                self.fail(f"Hub exited early: {out}\n{err}")
            try:
                with __import__("socket").create_connection(("127.0.0.1", self.port), timeout=0.2):
                    break
            except OSError:
                time.sleep(0.05)
        else:
            self.fail("Hub did not start listening")
        deadline = time.monotonic() + 60
        while time.monotonic() < deadline:
            result = _run_cli(self.hub_config_path, "hub", "status")
            if result.returncode == 0 and json.loads(result.stdout)["ready"]:
                return
            time.sleep(0.05)
        self.fail("Hub did not publish ready status")

    def _stop_hub(self):
        if self.process is None:
            return
        process, self.process = self.process, None
        if process.poll() is None:
            process.terminate()
            try:
                process.communicate(timeout=8)
            except subprocess.TimeoutExpired:
                process.kill()
                process.communicate()
        else:
            process.communicate()

    def _register_workers(self, *workers: str, label: str | None = None, **start):
        """Restart the Hub with exactly these registrations."""
        self._stop_hub()
        hub = json.loads(self.hub_config_path.read_text(encoding="utf-8"))
        hub["workers"] = {
            worker: {"token_env": f"HUB_TEST_{worker.upper()}_TOKEN", "display_name": label} for worker in workers
        }
        _write_config(self.hub_config_path, hub)
        self._start_hub(**start)

    def _set_default_worker(self, config: Path, worker: str | None):
        document = json.loads(config.read_text(encoding="utf-8"))
        document["remote"]["default_worker"] = worker
        _write_config(config, document)

    def _remote_config(self, name: str):
        directory = self.root / name
        directory.mkdir(mode=0o700)
        os.chmod(directory, 0o700)
        config = directory / "config.json"
        _write_config(config, {"mode": "remote", "remote": {
            "origin": self.origin, "ca_file": "../ca.crt", "credential_file": "credential.json",
        }})
        return config, directory / "credential.json"

    def _invite(self, name: str) -> str:
        output = self.root / name
        result = _run_cli(self.hub_config_path, "hub", "invite", "--ttl", "3600", "--output", str(output))
        self.assertEqual(result.returncode, 0, result.stderr)
        return output.read_text(encoding="utf-8").strip()

    def _connect(self, config: Path, invitation: str):
        result = _run_cli(config, "remote", "connect", stdin=invitation + "\n")
        self.assertEqual(result.returncode, 0, result.stderr)
        return json.loads(result.stdout)

    @asynccontextmanager
    async def worker_client(self, token=WORKER_TOKEN):
        ssl_context = ssl.create_default_context(cafile=str(self.root / "ca.crt"))

        @asynccontextmanager
        async def transport():
            async with httpx2.AsyncClient(
                base_url=self.origin, verify=ssl_context, trust_env=False, follow_redirects=False,
                headers={"Authorization": f"Bearer {token}"}, timeout=15,
            ) as http:
                async with streamable_http_client(self.origin + "/mcp", http_client=http) as streams:
                    yield streams

        async with Client(transport(), mode="legacy") as worker:
            yield worker

    def _stdio_params(self, config: Path):
        env = os.environ.copy()
        env["PYTHONPATH"] = str(ROOT) + os.pathsep + env.get("PYTHONPATH", "")
        return StdioServerParameters(
            command=sys.executable,
            args=["-m", "babojubus", "--config", str(config), "dispatcher"],
            cwd=str(ROOT), env=env,
        )

    def test_shared_profiles_and_node_overrides_over_tls(self):
        from babojubus.dispatch.profiles import resolve_profile

        hub = json.loads(self.hub_config_path.read_text())
        hub["hub"]["shared_profiles_file"] = "shared.json"
        _write_config(self.hub_config_path, hub)
        shared = self.root / "shared.json"
        _write_config(shared, {"version": 2, "profiles": {
            "reviewer": {"model": "gpt-6.2-astra", "effort": "medium"},
        }})
        _write_config(self.root / "profiles.json", {"version": 2, "profiles": {
            "private": {"model": "private-model"},
        }})
        self._start_hub()
        a, _ = self._remote_config("a")
        b, _ = self._remote_config("b")
        self._connect(a, self._invite("invite-a"))
        self._connect(b, self._invite("invite-b"))
        _write_config(a.with_name("profiles.json"), {"version": 2, "profiles": {
            "reviewer": {"model": "custom-local"},
        }})
        for node, source, model, effort in (
            (a, "local", "custom-local", "high"), (b, "shared", "gpt-6.2-astra", "medium"),
        ):
            listing = _run_cli(node, "profiles", "list", "--json")
            self.assertEqual(listing.returncode, 0, listing.stderr)
            entries = json.loads(listing.stdout)["profiles"]
            self.assertEqual([e["id"] for e in entries], ["analyst", "design-checker", "reviewer"])
            self.assertEqual(entries[-1], dict(id="reviewer", source=source, model=model, effort=effort))
            self.assertEqual(resolve_profile("reviewer", config=node).model, model)
        _write_config(shared, {"version": 2, "profiles": {}})
        self.assertEqual(resolve_profile("reviewer", config=b).source, "builtin")
        _write_private(shared, "private-invalid-data")
        listing = _run_cli(b, "profiles", "list", "--json")
        self.assertNotEqual(listing.returncode, 0)
        self.assertFalse(listing.stdout)
        self.assertNotIn("private-invalid-data", listing.stderr)
        self.assertNotIn(str(shared), listing.stderr)
        with self.assertRaisesRegex(BridgeError, "shared profiles"):
            resolve_profile("reviewer", config=b)
        self._stop_hub()
        self.assertEqual(resolve_profile("reviewer", config=a).source, "local")
        with self.assertRaises(BridgeError):
            resolve_profile("reviewer", config=b)

    async def test_two_clients_same_batch_worker_offline_and_owner_results(self):
        self._start_hub()
        connected_a = self._connect(self._remote_config("node-a")[0], self._invite("invite-a.txt"))
        config_b, _ = self._remote_config("node-b")
        connected_b = self._connect(config_b, self._invite("invite-b.txt"))
        config_a = self.root / "node-a" / "config.json"

        task_a, task_b = make_task("A-mark"), make_task("B-mark")
        work_a, path_a = make_work(self.root, "work-a", task_a)
        work_b, path_b = make_work(self.root, "work-b", task_b)

        # Client A approves a destination-bound manifest and submits via CLI.
        manifest_a = json.loads(_run_cli(
            config_a, "manifest", "--work", str(work_a), "--cli", sys.executable,
            "--batch-id", "shared", "--worker", "dot", "--channel", "none",
            "--task", str(path_a),
        ).stdout)
        submitted_a = _run_cli(
            config_a, "submit", "shared", "--worker", "dot", "--channel", "none",
            "--cli", sys.executable, "--work", str(work_a),
            "--approved-sha256", manifest_a["sha256"],
        )
        self.assertEqual(submitted_a.returncode, 0, submitted_a.stderr)
        sent_a = json.loads(submitted_a.stdout)
        self.assertEqual(sent_a["batch_id"], "shared")
        self.assertIn(sent_a["notification"]["state"], {"pending", "disabled", "sending"})

        # Client B submits with the same local batch ID over stdio MCP, then goes offline.
        async with Client(self._stdio_params(config_b), mode="legacy") as client_b:
            sent_b = await client_b.call_tool("bridge_batch_send", {
                "batch_id": "shared", "worker": "dot",
                "tasks": [task_b.model_dump(mode="json")], "channel": "none",
            })
            self.assertFalse(sent_b.is_error)
            self.assertEqual(sent_b.structured_content["batch_id"], "shared")
            self.assertNotEqual(
                sent_b.structured_content["notification"]["id"], sent_a["notification"]["id"],
            )

        # Distinct Hub-owned task IDs remain hidden behind each client's local ID.
        status_a = json.loads(_run_cli(config_a, "status", "shared").stdout)
        task_id_a = status_a["tasks"][0]["task_id"]
        status_b = json.loads(_run_cli(config_b, "status", "shared").stdout)
        task_id_b = status_b["tasks"][0]["task_id"]
        self.assertNotEqual(task_id_a, task_id_b)
        self.assertEqual(status_a["batch_id"], "shared")
        self.assertEqual(status_b["batch_id"], "shared")
        self.assertNotEqual(status_a["notifications"][0]["id"], status_b["notifications"][0]["id"])

        # Cross-node and unknown identifiers are indistinguishable for reads.
        foreign = _run_cli_error(config_b, "status", task_id_a.rsplit(":", 1)[0])
        unknown = _run_cli_error(config_b, "status", "missing-batch")
        self.assertEqual(foreign, unknown)
        self.assertEqual(foreign["error"]["code"], "UNKNOWN_BATCH")
        self.assertEqual(
            _run_cli_error(config_a, "status", task_id_b.rsplit(":", 1)[0]),
            _run_cli_error(config_a, "status", "missing-batch"),
        )

        # Forged owner fields and destination mismatches have no effects.
        ssl_context = ssl.create_default_context(cafile=str(self.root / "ca.crt"))
        credential_a = _node_credential.read_credential(Config.load(config_a), config_a).credential
        destination_a = _node_credential.bound_destination(Config.load(config_a), config_a)
        forged_task = make_task("forged")
        forged_body = {
            "destination": destination_a.public(), "batch_id": "forged",
            "worker": "dot", "channel": "none",
            "tasks": list(admit_batch("forged", [forged_task]).payloads),
        }
        async with httpx2.AsyncClient(
            verify=ssl_context, trust_env=False, follow_redirects=False, timeout=15,
        ) as http:
            headers = {"Authorization": f"Bearer {credential_a}", "Content-Type": "application/json"}
            rejected = await http.post(
                self.origin + remote.WORK_PATHS["submit"], headers=headers,
                json={**forged_body, "owner": connected_b["node_id"]},
            )
            self.assertEqual(rejected.status_code, 400)
            mismatch = await http.post(
                self.origin + remote.WORK_PATHS["submit"], headers=headers,
                json={**forged_body, "destination": {
                    **destination_a.public(), "node_id": connected_b["node_id"],
                }},
            )
            self.assertEqual(mismatch.status_code, 409)
            wrong_hub = await http.post(
                self.origin + remote.WORK_PATHS["submit"], headers=headers,
                json={**forged_body, "destination": {
                    **destination_a.public(), "hub_id": "hub_other",
                }},
            )
            self.assertEqual(wrong_hub.status_code, 409)
        self.assertEqual(
            _run_cli_error(config_a, "status", "forged")["error"]["code"], "UNKNOWN_BATCH",
        )

        # Worker completes both while clients retain only local projections.
        async with self.worker_client() as worker:
            claimed = await worker.call_tool("bridge_claim_tasks", {"limit": 2})
            self.assertFalse(claimed.is_error)
            claims = claimed.structured_content["tasks"]
            self.assertEqual(len(claims), 2)
            by_instruction = {}
            for claim in claims:
                read = await worker.call_tool("bridge_get_task", {
                    "task_id": claim["task_id"], "claim_token": claim["claim_token"],
                })
                self.assertFalse(read.is_error)
                by_instruction[read.structured_content["instruction"]] = claim
            claim_a = next(value for key, value in by_instruction.items() if "A-mark" in key)
            claim_b = next(value for key, value in by_instruction.items() if "B-mark" in key)
            for claim, marker in ((claim_a, "res-a"), (claim_b, "res-b")):
                progress = await worker.call_tool("bridge_report_progress", {
                    "task_id": claim["task_id"], "claim_token": claim["claim_token"],
                    "progress": f"working {marker}",
                })
                self.assertFalse(progress.is_error)
                submitted = await worker.call_tool("bridge_submit_result", {
                    "task_id": claim["task_id"], "claim_token": claim["claim_token"],
                    "revision": claim["revision"],
                    "result": make_result(marker).model_dump(mode="json"),
                })
                self.assertFalse(submitted.is_error)
                self.assertEqual(submitted.structured_content["state"], "completed")

        final_a = json.loads(_run_cli(config_a, "status", "shared").stdout)
        final_b = json.loads(_run_cli(config_b, "status", "shared").stdout)
        self.assertEqual(final_a["tasks"][0]["result"]["body"], "Findings: res-a.")
        self.assertEqual(final_b["tasks"][0]["result"]["body"], "Findings: res-b.")
        self.assertEqual((final_a["tasks"][0]["state"], final_b["tasks"][0]["state"]),
                         ("completed", "completed"))

        # Follow-ups remain owner-scoped with reused request IDs and replay after offline retry.
        second_a, second_b = make_task("A-two"), make_task("B-two")
        self.assertEqual(_run_cli(
            config_a, "dispatch", "follow", "--worker", "dot", "--channel", "none",
            stdin=second_a.model_dump_json(),
        ).returncode, 0)
        self.assertEqual(_run_cli(
            config_b, "dispatch", "follow", "--worker", "dot", "--channel", "none",
            stdin=second_b.model_dump_json(),
        ).returncode, 0)
        follow_a = json.loads(_run_cli(config_a, "status", "follow").stdout)
        follow_b = json.loads(_run_cli(config_b, "status", "follow").stdout)
        id_a, id_b = follow_a["tasks"][0]["task_id"], follow_b["tasks"][0]["task_id"]
        self.assertNotEqual(id_a, id_b)
        # Both clients use the same request_id for their own tasks; foreign targeting is rejected.
        ring_a = json.loads(_run_cli(
            config_a, "dispatch", "follow", "--worker", "dot", "--channel", "none",
            stdin=second_a.model_dump_json(),
        ).stdout)
        self.assertEqual(ring_a["batch_id"], "follow")
        # Instruction and reassignment through stdio MCP stay owner-scoped.
        async with Client(self._stdio_params(config_a), mode="legacy") as client_a:
            reminder_a = await client_a.call_tool("bridge_ring_doorbell", {
                "batch_id": "follow", "worker": "dot", "request_id": "remind-a", "channel": "none",
            })
            self.assertFalse(reminder_a.is_error)
            reminder_replay = await client_a.call_tool("bridge_ring_doorbell", {
                "batch_id": "follow", "worker": "dot", "request_id": "remind-a", "channel": "none",
            })
            self.assertFalse(reminder_replay.is_error)
            self.assertEqual(
                reminder_replay.structured_content["id"], reminder_a.structured_content["id"],
            )
            updated_a = await client_a.call_tool("bridge_add_instruction", {
                "task_id": id_a, "request_id": "same-change", "instruction": "A guidance.",
            })
            self.assertFalse(updated_a.is_error)
            replay_a = await client_a.call_tool("bridge_add_instruction", {
                "task_id": id_a, "request_id": "same-change", "instruction": "A guidance.",
            })
            self.assertFalse(replay_a.is_error)
            self.assertEqual(
                replay_a.structured_content["notifications"][0]["id"],
                updated_a.structured_content["notifications"][0]["id"],
            )
            foreign_change = await client_a.call_tool("bridge_add_instruction", {
                "task_id": id_b, "request_id": "same-change", "instruction": "A guidance.",
            })
            self.assertTrue(foreign_change.is_error)
            moved_a = await client_a.call_tool("bridge_reassign_task", {
                "task_id": id_a, "request_id": "move-one", "worker": "dot",
            })
            self.assertTrue(moved_a.is_error)  # same worker rejected
        updated_b = _run_cli_data(config_b, "status", "follow")
        self.assertEqual(updated_b["tasks"][0]["revision"], 1)
        # The same change request ID remains available in the other owner's namespace.
        async with Client(self._stdio_params(config_b), mode="legacy") as client_b:
            updated_b_call = await client_b.call_tool("bridge_add_instruction", {
                "task_id": id_b, "request_id": "same-change", "instruction": "B guidance.",
            })
            self.assertFalse(updated_b_call.is_error)
        self.assertNotEqual(
            updated_b_call.structured_content["notifications"][0]["id"],
            updated_a.structured_content["notifications"][0]["id"],
        )
        updated_b = _run_cli_data(config_b, "status", "follow")
        self.assertEqual(updated_b["tasks"][0]["revision"], 2)

        # Restart preserves identity, work ownership and results.
        self._stop_hub()
        self._start_hub()
        restarted_a = _run_cli_data(config_a, "status", "follow")
        restarted_b = _run_cli_data(config_b, "status", "follow")
        self.assertEqual(restarted_a["tasks"][0]["revision"], 2)
        self.assertEqual(restarted_b["tasks"][0]["revision"], 2)
        self.assertEqual(_run_cli(config_b, "remote", "status").returncode, 0)

    async def test_two_owners_set_aside_a_suspect_workers_answers(self):
        self._start_hub()
        config_a, _ = self._remote_config("node-a")
        config_b, _ = self._remote_config("node-b")
        self._connect(config_a, self._invite("invite-a.txt"))
        self._connect(config_b, self._invite("invite-b.txt"))
        started = int(time.time())

        def cli(config, *args):
            code, out, err = _invoke_cli(config, *args)
            self.assertEqual(code, 0, err)
            return json.loads(out)

        def refusal(config, *args):
            code, out, err = _invoke_cli(config, "--json-errors", *args)
            self.assertEqual((code, out), (2, ""))
            return json.loads(err)["error"]

        # Both owners use the same local batch ID, and the suspect Worker "dot" answers for both.
        async with Client(self._stdio_params(config_a), mode="legacy") as client:
            sent = await client.call_tool("bridge_batch_send", {
                "batch_id": "shared", "worker": "dot", "channel": "none",
                "tasks": [make_task(f"a-{name}-mark").model_dump(mode="json") for name in ("kept", "moved", "blocked")],
            })
            self.assertFalse(sent.is_error, sent)
        work, path = make_work(self.root, "work-b", make_task("b-kept-mark"))
        _run_cli_data(config_b, "dispatch", "shared", "--worker", "dot", "--channel", "none", "--task", str(path))

        secrets = [WORKER_TOKEN, OTHER_WORKER_TOKEN]
        async with self.worker_client() as suspect, self.worker_client(OTHER_WORKER_TOKEN) as other:
            for worker in (suspect, other):
                names = {tool.name for tool in (await worker.list_tools()).tools}
                self.assertFalse({name for name in names if "find" in name or "review" in name or "audit" in name})

            async def claim(worker, limit):
                claims = (await worker.call_tool("bridge_claim_tasks", {"limit": limit})).structured_content["tasks"]
                read = {}
                for item in claims:
                    secrets.append(item["claim_token"])
                    keys = {"task_id": item["task_id"], "claim_token": item["claim_token"]}
                    task = (await worker.call_tool("bridge_get_task", keys)).structured_content
                    marker, = re.findall(r"[ab]-[a-z]+-mark", task["instruction"])
                    read[marker] = {**keys, "revision": item["revision"]}
                return read

            async def answer(worker, keys, result):
                reply = await worker.call_tool("bridge_submit_result", {**keys, "result": result.model_dump(mode="json")})
                return reply.is_error

            held = await claim(suspect, 4)
            self.assertEqual(set(held), {"a-kept-mark", "a-moved-mark", "a-blocked-mark", "b-kept-mark"})
            moved_id = held["a-moved-mark"]["task_id"]
            async with Client(self._stdio_params(config_a), mode="legacy") as client:
                moved = await client.call_tool("bridge_reassign_task", {
                    "task_id": moved_id, "request_id": "move", "worker": "other",
                })
                self.assertFalse(moved.is_error, moved)
            self.assertTrue(await answer(suspect, held["a-moved-mark"], make_result("stale")))
            self.assertFalse(await answer(suspect, held["a-kept-mark"], make_result("a-kept-answer")))
            self.assertFalse(await answer(
                suspect, held["a-blocked-mark"], Result(outcome="blocked", body="a-blocked-answer"),
            ))
            self.assertFalse(await answer(suspect, held["b-kept-mark"], make_result("b-kept-answer")))
            retaken = await claim(other, 1)
            self.assertEqual(retaken["a-moved-mark"]["task_id"], moved_id)
            self.assertFalse(await answer(other, retaken["a-moved-mark"], make_result("a-moved-answer")))

        def format_second(second):
            return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(second))

        # The window ends before the current second, which could still receive an answer.
        closed = int(time.time()) + 1
        while time.time() < closed:
            await asyncio.sleep(0.05)
        window = ("--from", format_second(started), "--until", format_second(closed))
        original_a = _run_cli_data(config_a, "status", "shared")
        original_b = _run_cli_data(config_b, "status", "shared")
        kept_a, _, blocked_a = (task["task_id"] for task in original_a["tasks"])
        kept_b = original_b["tasks"][0]["task_id"]
        self.assertEqual(
            [task["result"]["body"] for task in original_a["tasks"]],
            ["Findings: a-kept-answer.", "Findings: a-moved-answer.", "a-blocked-answer"],
        )

        found = _run_cli_data(config_a, "results", "find", "--worker", "dot", *window)
        self.assertEqual({row["task_id"] for row in found["results"]}, {kept_a, blocked_a})
        self.assertEqual({row["batch_id"] for row in found["results"]}, {"shared"})
        self.assertTrue(found["coverage"]["complete"], found["coverage"])
        self.assertEqual(
            [row["task_id"] for row in cli(config_a, "results", "find", "--worker", "other", *window)["results"]],
            [moved_id],
        )
        epoch = found["results"][0]["review"]["epoch"]

        # Each owner sets its own answer aside: one over stdio, the other from the CLI after a lost reply.
        async with Client(self._stdio_params(config_b), mode="legacy") as client:
            page = (await client.call_tool("bridge_find_results", {
                "worker": "dot", "from_utc": window[1], "until_utc": window[3],
            })).structured_content
            self.assertEqual([row["task_id"] for row in page["results"]], [kept_b])
            flags = {}
            for label, task_id in (("foreign", kept_a), ("invented", "invented:1")):
                for flagged in (True, False):
                    reply = await client.call_tool("bridge_set_result_review", {
                        "task_id": task_id, "flagged": flagged, "expected_generation": 0, "expected_epoch": epoch,
                    })
                    self.assertTrue(reply.is_error)
                    flags.setdefault(label, []).append(reply.content[0].text)
            self.assertEqual(flags["foreign"], flags["invented"])
            self.assertIn("UNKNOWN_RESULT: Unknown task.", flags["foreign"][0])
            flagged_b = await client.call_tool("bridge_set_result_review", {
                "task_id": kept_b, "flagged": True, "expected_generation": 0, "expected_epoch": epoch,
            })
            self.assertFalse(flagged_b.is_error, flagged_b)
        marked = {"flagged": True, "generation": 1, "epoch": epoch}
        flag_b = _run_cli_data(config_b, "status", "shared")
        self.assertEqual(flag_b["tasks"][0]["review"], marked)
        self.assertEqual(_run_cli_data(config_a, "status", "shared"), original_a)

        credential = _node_credential.read_credential(Config.load(config_a), config_a).credential
        secrets.append(credential)
        destination = _node_credential.bound_destination(Config.load(config_a), config_a).public()
        flag_body = {
            "destination": destination, "task_id": kept_a, "flagged": True,
            "expected_generation": 0, "expected_epoch": epoch,
        }
        find_body = {
            "destination": destination, "worker": "dot", "from_utc": window[1], "until_utc": window[3],
            "limit": 50, "cursor": None,
        }
        async with httpx2.AsyncClient(
            verify=ssl.create_default_context(cafile=str(self.root / "ca.crt")),
            trust_env=False, follow_redirects=False, timeout=15,
        ) as http:
            async def post(path, body, token=credential):
                return await http.post(
                    self.origin + path, json=body, headers={"Authorization": f"Bearer {token}"},
                )

            for path, body in (
                (remote.WORK_PATHS["find_results"], find_body), (remote.WORK_PATHS["set_result_review"], flag_body),
            ):
                self.assertEqual((await post(path, body, WORKER_TOKEN)).status_code, 401)
            self.assertEqual((await post("/hub/v1/work/audit", find_body)).status_code, 404)
            # A node without review support still reads a batch until an answer in it is set aside.
            status_body = {"destination": destination, "batch_id": "shared"}
            self.assertEqual((await post(remote.WORK_PATHS["status"], status_body)).status_code, 200)
            self.assertEqual((await post(remote.WORK_PATHS["set_result_review"], flag_body)).status_code, 200)
            refused = await post(remote.WORK_PATHS["status"], status_body)
            self.assertEqual((refused.status_code, refused.json()["error"]["code"]), (409, "REVIEW_CLIENT_REQUIRED"))
            self.assertNotIn("a-kept-answer", refused.text)
        expected = ("--expected-generation", "0", "--expected-epoch", epoch)
        self.assertEqual(
            _run_cli_data(config_a, "results", "flag", kept_a, *expected), {"task_id": kept_a, "review": marked},
        )
        self.assertEqual(refusal(config_a, "results", "clear", kept_a, *expected)["code"], "REVIEW_CONFLICT")

        flagged_a = {**original_a, "tasks": [{**original_a["tasks"][0], "review": marked}, *original_a["tasks"][1:]]}
        audit = _run_cli(self.hub_config_path, "hub", "audit", "--worker", "dot", *window)
        self.assertEqual(audit.returncode, 0, audit.stderr)
        events = json.loads(audit.stdout)["events"]
        self.assertEqual(
            sorted((event["kind"], event["subject"]) for event in events),
            sorted(("claim_granted", keys["task_id"]) for keys in held.values()),
        )
        for private in (*secrets, "-mark", "-answer", "shared"):
            self.assertNotIn(private, audit.stdout + audit.stderr)

        # Neither a new Hub process nor a new Dispatcher process forgets the mark or changes the answer.
        self._stop_hub()
        self._start_hub()
        async with Client(self._stdio_params(config_a), mode="legacy") as client:
            status = await client.call_tool("bridge_batch_status", {"batch_id": "shared"})
            self.assertEqual(status.structured_content, flagged_a)
        self.assertEqual(_run_cli_data(config_b, "status", "shared"), flag_b)
        self.assertEqual(
            _run_cli_data(self.hub_config_path, "hub", "audit", "--worker", "dot", *window)["events"], events,
        )
        again = ("--expected-generation", "1", "--expected-epoch", epoch)
        self.assertEqual(
            refusal(config_b, "results", "clear", kept_a, *again),
            refusal(config_b, "results", "clear", "invented:1", *again),
        )
        cleared = cli(config_a, "results", "clear", kept_a, *again)
        self.assertEqual(cleared["review"], {"flagged": False, "generation": 2, "epoch": epoch})
        self.assertEqual(cli(config_a, "status", "shared"), {
            **original_a, "tasks": [{**original_a["tasks"][0], "review": cleared["review"]}, *original_a["tasks"][1:]],
        })
        self.assertEqual(cli(config_b, "status", "shared"), flag_b)

    async def test_omitted_worker_follows_the_registry_and_an_approval_never_moves(self):
        self._register_workers("dot")
        config_a, _ = self._remote_config("node-a")
        config_b, _ = self._remote_config("node-b")
        self._connect(config_a, self._invite("invite-a.txt"))
        self._connect(config_b, self._invite("invite-b.txt"))
        profiled = {"model": "example-model-v2", "effort": "medium", "profile_id": "paper-compare"}
        task_a, task_b, approved, stale, chosen = (
            make_task(marker).model_copy(update=profiled) for marker in ("A", "B", "approved", "stale", "chosen")
        )
        task_b = make_task("B")

        async def send(client, batch, task, **worker):
            return await client.call_tool("bridge_batch_send", {
                "batch_id": batch, "tasks": [task.model_dump(mode="json")], "channel": "none", **worker,
            })

        def manifest(batch, work, path, *worker):
            return _run_cli_data(
                config_a, "manifest", "--work", str(work), "--cli", sys.executable, "--batch-id", batch,
                *worker, "--channel", "none", "--task", str(path),
            )["sha256"]

        def submit(batch, work, sha256, *extra):
            return (
                "submit", batch, "--channel", "none", "--cli", sys.executable,
                "--work", str(work), "--approved-sha256", sha256, *extra,
            )

        def dispatch(config, batch, task, *worker):
            path = self.root / f"{batch}.json"
            _write_private(path, task.model_dump_json())
            return "dispatch", batch, *worker, "--channel", "none", "--task", str(path)

        async def assert_refused(code, client, config, *worker):
            """Neither interface may leave a batch behind."""
            reply = await send(client, "refused", chosen, **({"worker": worker[0]} if worker else {}))
            self.assertTrue(reply.is_error)
            self.assertIn(f"{code}: ", reply.content[0].text)
            arguments = dispatch(config, "refused", chosen, *(("--worker", worker[0]) if worker else ()))
            self.assertEqual(_run_cli_error(config, *arguments)["error"]["code"], code)
            self.assertEqual(_run_cli_error(config, "status", "refused")["error"]["code"], "UNKNOWN_BATCH")

        sole = {"worker": "dot", "reason": "sole_registered"}
        async with Client(self._stdio_params(config_b), mode="legacy") as client_b:
            # Both nodes reuse one batch ID and name no Worker.
            self.assertEqual(_run_cli_data(config_a, "workers", "resolve"), sole)
            self.assertEqual((await client_b.call_tool("bridge_resolve_worker", {})).structured_content, sole)
            _run_cli_data(config_a, *dispatch(config_a, "shared", task_a))
            sent_b = await send(client_b, "shared", task_b)
            self.assertFalse(sent_b.is_error, sent_b.content)
            work, path = make_work(self.root, "approved", approved)
            sha256 = manifest("approved", work, path)
            document = json.loads((work / MANIFEST_NAME).read_text(encoding="utf-8"))
            self.assertEqual((document["worker"], document["destination"]["kind"]), ("dot", "remote"))

            self._stop_hub()
            stale_work, stale_path = make_work(self.root, "stale", stale)
            stale_sha256 = manifest("stale", stale_work, stale_path, "--worker", "dot")
            dry = _run_cli_data(config_a, *submit("approved", work, sha256, "--dry-run"))
            self.assertEqual(dry["send_args"]["worker"], "dot")

            # A second registration ends the automatic choice but not the approved or repeated one.
            self._register_workers("dot", "other", label="Renamed")
            await assert_refused("WORKER_REQUIRED", client_b, config_b)
            replay = await send(client_b, "shared", task_b, worker="dot")
            self.assertEqual(
                replay.structured_content["notification"]["id"], sent_b.structured_content["notification"]["id"],
            )
            self._set_default_worker(config_a, "other")
            _run_cli_data(config_a, *submit("approved", work, sha256))
            # The session started before this edit and must still honor it.
            self._set_default_worker(config_b, "other")
            selected = {"worker": "other", "reason": "remote_default"}
            self.assertEqual((await client_b.call_tool("bridge_resolve_worker", {})).structured_content, selected)
            self.assertEqual(_run_cli_data(config_b, "workers", "resolve"), selected)
            self.assertFalse((await send(client_b, "chosen", chosen)).is_error)
            # A retry keeps its Worker. Leaving it out would now name another one, which conflicts.
            retried = await send(client_b, "shared", task_b, worker="dot")
            self.assertEqual(
                retried.structured_content["notification"]["id"], sent_b.structured_content["notification"]["id"],
            )
            moved = await send(client_b, "shared", task_b)
            self.assertIn("BATCH_CONFLICT: ", moved.content[0].text)

            received = {}
            async with self.worker_client() as dot, self.worker_client(OTHER_WORKER_TOKEN) as other:
                for worker, expected in ((dot, (task_a, task_b, approved)), (other, (chosen,))):
                    claims = (await worker.call_tool("bridge_claim_tasks", {})).structured_content["tasks"]
                    fetched = {
                        claim["task_id"]: (await worker.call_tool("bridge_get_task", {
                            key: claim[key] for key in ("task_id", "claim_token")
                        })).structured_content
                        for claim in claims
                    }
                    self.assertCountEqual(
                        [(task["instruction"], *(task.get(key) for key in profiled)) for task in fetched.values()],
                        [(task.instruction, *(getattr(task, key) for key in profiled)) for task in expected],
                    )
                    received.update(fetched)
            for config, sent in ((config_a, task_a), (config_b, task_b)):
                task, = _run_cli_data(config, "status", "shared")["tasks"]
                self.assertEqual(received[task["task_id"]]["instruction"], sent.instruction)

            # Admission rechecks the approved and the default Worker without substituting the one left.
            self._register_workers("other")
            self._set_default_worker(config_b, "dot")
            await assert_refused("UNKNOWN_WORKER", client_b, config_b)
            self.assertEqual(
                _run_cli_error(config_a, *submit("stale", stale_work, stale_sha256))["error"]["code"],
                "UNKNOWN_WORKER",
            )
            self.assertEqual(_run_cli_error(config_a, "status", "stale")["error"]["code"], "UNKNOWN_BATCH")

            # Suspension does not hide the only registration, and admission still refuses it.
            _run_cli_data(self.hub_config_path, "hub", "workers", "suspend", "other")
            self._set_default_worker(config_b, None)
            self.assertEqual(
                _run_cli_data(config_b, "workers", "resolve"), {"worker": "other", "reason": "sole_registered"},
            )
            await assert_refused("WORKER_SUSPENDED", client_b, config_b)

    async def test_hub_without_worker_lookup_still_accepts_an_explicit_or_default_worker(self):
        self._register_workers("dot", without="resolve_worker")
        config, _ = self._remote_config("node")
        self._connect(config, self._invite("invite.txt"))
        work, path = make_work(self.root, "work", make_task("older"))
        arguments = ("dispatch", "older", "--channel", "none", "--task", str(path))
        tasks = [make_task("older").model_dump(mode="json")]
        async with Client(self._stdio_params(config), mode="legacy") as client:
            for command in (
                ("workers", "resolve"), arguments,
                ("manifest", "--work", str(work), "--cli", sys.executable, "--batch-id", "older", "--task", str(path)),
            ):
                self.assertEqual(
                    _run_cli_error(config, *command)["error"]["code"], "WORKER_RESOLUTION_UNSUPPORTED",
                )
            for tool, body in (
                ("bridge_resolve_worker", {}),
                ("bridge_batch_send", {"batch_id": "older", "tasks": tasks, "channel": "none"}),
            ):
                reply = await client.call_tool(tool, body)
                self.assertTrue(reply.is_error)
                self.assertIn("WORKER_RESOLUTION_UNSUPPORTED: ", reply.content[0].text)
            self.assertEqual(_run_cli_error(config, "status", "older")["error"]["code"], "UNKNOWN_BATCH")

            sent = await client.call_tool("bridge_batch_send", {
                "batch_id": "older", "tasks": tasks, "channel": "none", "worker": "dot",
            })
            self.assertFalse(sent.is_error, sent.content)
            replay = _run_cli_data(config, *arguments, "--worker", "dot")
            self.assertEqual(replay["notification"]["id"], sent.structured_content["notification"]["id"])
            ring = await client.call_tool("bridge_ring_doorbell", {
                "batch_id": "older", "worker": "dot", "request_id": "ring", "channel": "none",
            })
            self.assertFalse(ring.is_error, ring.content)
        self._set_default_worker(config, "dot")
        _run_cli_data(config, "dispatch", "defaulted", *arguments[2:])
        task, = _run_cli_data(config, "status", "defaulted")["tasks"]
        self.assertEqual(task["worker"], "dot")

    async def test_worker_directory_follows_the_registry_and_each_node_marks_its_own_default(self):
        self._register_workers("other", "dot", label="업무")
        config_a, _ = self._remote_config("node-a")
        config_b, _ = self._remote_config("node-b")
        self._connect(config_a, self._invite("invite-a.txt"))
        self._connect(config_b, self._invite("invite-b.txt"))
        _, path = make_work(self.root, "work", make_task("listed"))

        async def call(config, *arguments, exit_code=0):
            """Return the document that a command prints, or the code of its refusal."""
            options = ("--json-errors",) if exit_code else ()
            code, out, err = await asyncio.to_thread(_invoke_cli, config, *options, *arguments)
            self.assertEqual(code, exit_code, out + err)
            return json.loads(err)["error"]["code"] if exit_code else json.loads(out)

        def dispatch(batch, *worker):
            return "dispatch", batch, *worker, "--channel", "none", "--task", str(path)

        async def kept():
            # A notice may settle meanwhile, so compare which ones exist, not their state.
            statuses = [await call(config, "status", "kept") for config in (config_a, config_b)]
            return [(status["tasks"], [notice["id"] for notice in status["notifications"]]) for status in statuses]

        def directory(default, **suspended):
            return {
                "workers": [
                    {"worker_id": worker, "display_name": "업무", "suspended": held, "is_default": worker == default}
                    for worker, held in suspended.items()
                ],
                "default_worker": default,
                "default_missing": default is not None and default not in suspended,
            }

        async with Client(self._stdio_params(config_b), mode="legacy") as client_b:
            async def assert_listed(default_a, default_b, **suspended):
                """Node A asks through the CLI and node B through MCP. Listing leaves accepted work alone."""
                before = await kept()
                self.assertEqual(
                    await call(config_a, "workers", "list", "--json"), directory(default_a, **suspended),
                )
                reply = await client_b.call_tool("bridge_list_workers", {})
                self.assertEqual(reply.structured_content, directory(default_b, **suspended))
                self.assertEqual(await kept(), before)

            for config in (config_a, config_b):
                await call(config, *dispatch("kept", "--worker", "dot"))
            self._set_default_worker(config_a, "dot")
            await assert_listed("dot", None, dot=False, other=False)
            # The override reaches the other Worker and leaves the saved default in place.
            saved = config_a.read_bytes()
            receipts = [
                (await call(config_a, *dispatch(batch, *worker)))["worker"]
                for batch, worker in (("default", ()), ("override", ("--worker", "other")), ("again", ()))
            ]
            self.assertEqual((receipts, config_a.read_bytes()), (["dot", "other", "dot"], saved))
            async with self.worker_client(OTHER_WORKER_TOKEN) as other:
                claims = (await other.call_tool("bridge_claim_tasks", {})).structured_content["tasks"]
            task, = (await call(config_a, "status", "override"))["tasks"]
            self.assertEqual([claim["task_id"] for claim in claims], [task["task_id"]])
            self.assertEqual(await call(config_b, "status", "override", exit_code=2), "UNKNOWN_BATCH")

            # A hold shows at once. A suspended or removed default never falls back to the Worker left.
            await call(self.hub_config_path, "hub", "workers", "suspend", "dot")
            await assert_listed("dot", None, dot=True, other=False)
            self.assertEqual(await call(config_a, *dispatch("late"), exit_code=2), "WORKER_SUSPENDED")
            self._register_workers("other", label="업무")
            await assert_listed("dot", None, other=False)
            self.assertEqual(await call(config_a, *dispatch("late"), exit_code=2), "UNKNOWN_WORKER")
            # The operator's own list keeps the removed Worker, and only that list does.
            operator = await call(self.hub_config_path, "hub", "workers", "list")
            self.assertEqual([entry["worker_id"] for entry in operator], ["dot", "other"])

    async def test_hub_without_worker_directory_still_resolves_and_accepts_work(self):
        self._register_workers("dot", without="list_workers")
        config, _ = self._remote_config("node")
        self._connect(config, self._invite("invite.txt"))
        self.assertEqual(
            _run_cli_error(config, "workers", "list", "--json")["error"]["code"], "WORKER_DISCOVERY_UNSUPPORTED",
        )
        async with Client(self._stdio_params(config), mode="legacy") as client:
            reply = await client.call_tool("bridge_list_workers", {})
            self.assertTrue(reply.is_error)
            self.assertIn("WORKER_DISCOVERY_UNSUPPORTED: ", reply.content[0].text)
            tasks = [make_task("older").model_dump(mode="json")]
            for batch, worker in (("sole", {}), ("explicit", {"worker": "dot"})):
                sent = [
                    (await client.call_tool("bridge_batch_send", {
                        "batch_id": batch, "tasks": tasks, "channel": "none", **worker,
                    })).structured_content
                    for _ in range(2)
                ]
                self.assertEqual([receipt["worker"] for receipt in sent], ["dot", "dot"])
                self.assertEqual(sent[1]["notification"]["id"], sent[0]["notification"]["id"])
        self._set_default_worker(config, "dot")
        self.assertEqual(_run_cli_data(config, "workers", "resolve"), {"worker": "dot", "reason": "remote_default"})

    async def test_worker_suspend_cli_mcp_two_owners_restart_resume(self):
        self._start_hub()
        config_a, _ = self._remote_config("node-a")
        config_b, _ = self._remote_config("node-b")
        self._connect(config_a, self._invite("invite-a.txt"))
        self._connect(config_b, self._invite("invite-b.txt"))
        denied_text = "Worker access is suspended."

        def in_process(config, *args):
            code, out, err = _invoke_cli(config, *args)
            self.assertEqual(code, 0, err)
            return json.loads(out)

        def operator(*args):
            """Change the hold from a separate process, as an operator would."""
            return _run_cli_data(self.hub_config_path, "hub", "workers", *args)

        def listed():
            return in_process(self.hub_config_path, "hub", "workers", "list")

        def entry(worker, state, **extra):
            return {"worker_id": worker, "configured": True, "state": state, **extra}

        def tasks(config, batch):
            return in_process(config, "status", batch)["tasks"]

        async def call(client, tool, **arguments):
            reply = await client.call_tool(tool, arguments)
            self.assertFalse(reply.is_error, reply.content)
            return reply.structured_content

        async def claim_batch(worker, config, batch):
            claim, = (await call(
                worker, "bridge_claim_tasks", limit=1,
                batch_id=tasks(config, batch)[0]["task_id"].rsplit(":", 1)[0],
            ))["tasks"]
            return {key: claim[key] for key in ("task_id", "claim_token")}

        async def refused(worker, held, finished, message, *, tools=None):
            """Repeat every operation that was valid for this Worker before the suspension."""
            calls = {
                "bridge_claim_tasks": {"limit": 1},
                "bridge_get_task": held,
                "bridge_read_artifact": {**held, "revision": 1, "path": "main.py", "offset": 0, "limit": 5},
                "bridge_report_progress": {**held, "progress": "Late report."},
                "bridge_submit_result": {
                    **held, "revision": 1, "result": make_result("late").model_dump(mode="json"),
                },
            }
            replay = {**finished, "revision": 1, "result": make_result("earlier").model_dump(mode="json")}
            for tool, arguments in (*calls.items(), ("bridge_submit_result", replay)):
                if tools is None or tool in tools:
                    with self.subTest(tool=tool, message=message):
                        reply = await worker.call_tool(tool, arguments)
                        self.assertTrue(reply.is_error)
                        self.assertIn(message, reply.content[0].text)

        async def events(token, method, params):
            async with httpx2.AsyncClient(
                verify=ssl.create_default_context(cafile=str(self.root / "ca.crt")),
                trust_env=False, follow_redirects=False, timeout=15,
            ) as http:
                return (await http.post(self.origin + "/mcp", headers={
                    "Authorization": f"Bearer {token}", "Accept": "application/json",
                }, json={"jsonrpc": "2.0", "id": 1, "method": method, "params": params})).json()

        # Owner A approves an indexed task for one Worker; owner B sends its own to the other over MCP.
        task_a = make_task("A-mark").model_copy(update={"indexed": True})
        work_a, path_a = make_work(self.root, "work-a", task_a)
        manifest_a = _run_cli_data(
            config_a, "manifest", "--work", str(work_a), "--cli", sys.executable, "--batch-id", "shared",
            "--worker", "dot", "--channel", "none", "--task", str(path_a),
        )
        _run_cli_data(
            config_a, "submit", "shared", "--worker", "dot", "--channel", "none", "--cli", sys.executable,
            "--work", str(work_a), "--approved-sha256", manifest_a["sha256"],
        )
        async with Client(self._stdio_params(config_b), mode="legacy") as client_b:
            for batch in ("shared", "moving"):
                await call(
                    client_b, "bridge_batch_send", batch_id=batch, worker="other", channel="none",
                    tasks=[make_task("B-mark").model_dump(mode="json")],
                )
        earlier = _run_cli(
            config_a, "dispatch", "earlier", "--worker", "dot", "--channel", "none",
            stdin=make_task("earlier").model_dump_json(),
        )
        self.assertEqual(earlier.returncode, 0, earlier.stderr)

        async with self.worker_client() as dot, self.worker_client(OTHER_WORKER_TOKEN) as other:
            finished = await claim_batch(dot, config_a, "earlier")
            await call(
                dot, "bridge_submit_result", **finished, revision=1,
                result=make_result("earlier").model_dump(mode="json"),
            )
            held = await claim_batch(dot, config_a, "shared")
            unaffected = await claim_batch(other, config_b, "shared")
            moving = await claim_batch(other, config_b, "moving")
            await call(other, "bridge_report_progress", **moving, progress="Half done.")
            chunk = await call(
                dot, "bridge_read_artifact", **held, revision=1, path="main.py", offset=0, limit=5,
            )
            self.assertEqual(chunk["content"], "value")
            await call(dot, "bridge_report_progress", **held, progress="Half done.")
            before_a, before_b = tasks(config_a, "earlier"), tasks(config_b, "shared")

            self.assertEqual(listed(), [entry("dot", "active"), entry("other", "active")])
            self.assertEqual(operator("suspend", "dot"), entry("dot", "suspended", changed=True))
            # Both connections were authenticated before the suspension and stay open.
            await refused(dot, held, finished, denied_text)
            delivery = {"name": "bridge.work_available", "delivery": {
                "mode": "webhook", "url": URL, "secret": signing_secret(),
            }}
            for method, params in (
                ("events/list", {}), ("events/subscribe", delivery), ("events/unsubscribe", delivery),
            ):
                self.assertEqual((await events(WORKER_TOKEN, method, params))["error"]["message"], denied_text)
            self.assertIn("result", await events(OTHER_WORKER_TOKEN, "events/list", {}))
            read = await call(other, "bridge_get_task", **unaffected)
            self.assertIn("B-mark", read["instruction"])

            # No Worker or node credential can see or lift the hold.
            for client in (dot, other):
                names = {tool.name for tool in (await client.list_tools()).tools}
                self.assertFalse([name for name in names if "suspend" in name or "resume" in name])
                self.assertTrue((await client.call_tool("bridge_resume_worker", {"worker_id": "dot"})).is_error)
            credential = _node_credential.read_credential(Config.load(config_a), config_a).credential
            async with httpx2.AsyncClient(
                verify=ssl.create_default_context(cafile=str(self.root / "ca.crt")),
                trust_env=False, follow_redirects=False, timeout=15,
            ) as http:
                for token in (credential, WORKER_TOKEN, OTHER_WORKER_TOKEN):
                    for path in ("/hub/v1/workers", "/hub/v1/workers/resume", "/hub/v1/work/resume"):
                        attempt = await http.post(
                            self.origin + path, headers={"Authorization": f"Bearer {token}"},
                            json={"worker_id": "dot"},
                        )
                        self.assertIn(attempt.status_code, (401, 404))
            suspended = [entry("dot", "suspended"), entry("other", "active")]
            self.assertEqual(listed(), suspended)

            # Each owner still sees exactly its own work, with the last report but no lease.
            task, = tasks(config_a, "shared")
            self.assertEqual(
                (task["task_id"], task["worker"], task["state"], task["progress"], task["lease_until"]),
                (held["task_id"], "dot", "queued", "Half done.", None),
            )
            self.assertEqual(tasks(config_a, "earlier"), before_a)
            self.assertEqual(tasks(config_b, "shared"), before_b)
            self.assertEqual(_run_cli_error(config_b, "status", "earlier")["error"]["code"], "UNKNOWN_BATCH")
            # New work for the held Worker is refused even though another Worker is active.
            later = self.root / "later.json"
            _write_private(later, make_task("later").model_dump_json())
            self._set_default_worker(config_b, "dot")
            for config, worker in ((config_a, ("--worker", "dot")), (config_b, ())):
                attempt = _run_cli_error(
                    config, "dispatch", "later", *worker, "--channel", "events", "--task", str(later),
                )
                self.assertEqual(attempt["error"]["code"], "WORKER_SUSPENDED")
            async with Client(self._stdio_params(config_b), mode="legacy") as client_b:
                reply = await client_b.call_tool("bridge_batch_send", {
                    "batch_id": "later", "tasks": [make_task("later").model_dump(mode="json")], "channel": "events",
                })
                self.assertTrue(reply.is_error)
                self.assertIn("WORKER_SUSPENDED: ", reply.content[0].text)
                # A refused reassignment leaves the task, its live claim and its notices alone.
                move = {"task_id": moving["task_id"], "request_id": "move", "worker": "dot"}
                before_move = in_process(config_b, "status", "moving")
                reply = await client_b.call_tool("bridge_reassign_task", move)
                self.assertTrue(reply.is_error)
                self.assertIn("WORKER_SUSPENDED: ", reply.content[0].text)
                self.assertEqual(in_process(config_b, "status", "moving"), before_move)
                await call(other, "bridge_get_task", **moving)
            for config in (config_a, config_b):
                self.assertEqual(_run_cli_error(config, "status", "later")["error"]["code"], "UNKNOWN_BATCH")
            # A repeated submission still returns the receipt of the batch it created.
            replay = _run_cli(
                config_a, "dispatch", "earlier", "--worker", "dot", "--channel", "none",
                stdin=make_task("earlier").model_dump_json(),
            )
            self.assertEqual(replay.returncode, 0, replay.stderr)
            self.assertEqual(
                json.loads(replay.stdout)["notification"]["id"], json.loads(earlier.stdout)["notification"]["id"],
            )

        # The hold needs no running service and survives a restart with unchanged credentials.
        self._stop_hub()
        self.assertEqual(operator("suspend", "dot"), entry("dot", "suspended", changed=False))
        self.assertEqual(listed(), suspended)
        self._start_hub()
        async with self.worker_client() as dot, self.worker_client(OTHER_WORKER_TOKEN) as other:
            await refused(dot, held, finished, denied_text)
            await call(other, "bridge_report_progress", **unaffected, progress="Still working.")

            self.assertEqual(operator("resume", "dot"), entry("dot", "active", changed=True))
            await refused(dot, held, finished, "claim is invalid", tools={
                "bridge_get_task", "bridge_read_artifact", "bridge_report_progress", "bridge_submit_result",
            })
            async with Client(self._stdio_params(config_b), mode="legacy") as client_b:
                await call(client_b, "bridge_reassign_task", **move)
            task, = tasks(config_b, "moving")
            self.assertEqual((task["worker"], task["state"], task["revision"]), ("dot", "queued", 2))
            fresh = await claim_batch(dot, config_a, "shared")
            self.assertEqual(fresh["task_id"], held["task_id"])
            self.assertNotEqual(fresh["claim_token"], held["claim_token"])
            self.assertEqual((await call(dot, "bridge_get_task", **fresh))["revision"], 1)
            chunk = await call(
                dot, "bridge_read_artifact", **fresh, revision=1, path="main.py", offset=0, limit=100,
            )
            self.assertEqual(chunk["content"], task_a.artifacts["main.py"])
            report = {**fresh, "revision": 1, "result": make_result("res-a").model_dump(mode="json")}
            receipt = await call(dot, "bridge_submit_result", **report)
            self.assertEqual(await call(dot, "bridge_submit_result", **report), receipt)
            await call(
                other, "bridge_submit_result", **unaffected, revision=1,
                result=make_result("res-b").model_dump(mode="json"),
            )

        final_a, final_b = tasks(config_a, "shared"), tasks(config_b, "shared")
        self.assertEqual([task["result"]["body"] for task in final_a], ["Findings: res-a."])
        self.assertEqual([task["result"]["body"] for task in final_b], ["Findings: res-b."])
        self.assertEqual(tasks(config_a, "earlier"), before_a)
        self.assertEqual(_run_cli_data(
            config_a, "dispatch", "later", "--worker", "dot", "--channel", "none", "--task", str(later),
        )["batch_id"], "later")

    async def test_cli_migrate_standalone_cutover_ownership_and_worker_completion(self):
        self._start_hub()
        config_a, _ = self._remote_config("node-a")
        config_b, _ = self._remote_config("node-b")
        node_a = self._connect(config_a, self._invite("invite-a.txt"))
        node_b = self._connect(config_b, self._invite("invite-b.txt"))
        self._stop_hub()

        source_config = self.root / "standalone.json"
        _write_config(source_config, {
            "mode": "standalone", "database": "standalone.sqlite3",
            "workers": {"dot": {"token_env": "HUB_TEST_DOT_TOKEN"}},
        })
        dispatched = _run_cli(
            source_config, "dispatch", "legacy", "--worker", "dot", "--channel", "none",
            stdin=make_task("MIGRATED-MARK").model_dump_json(), env=self.env,
        )
        self.assertEqual(dispatched.returncode, 0, dispatched.stderr)
        self.assertEqual(json.loads(dispatched.stdout)["notification"]["state"], "disabled")

        owners = self.root / "owners.json"
        _write_config(owners, {"legacy": node_a["node_id"]})
        stage = self.root / "migrated-stage"
        migrated = _run_cli(
            self.hub_config_path, "hub", "migrate-standalone",
            "--source-config", str(source_config), "--owners", str(owners),
            "--stage", str(stage), "--stopped",
        )
        self.assertEqual(migrated.returncode, 0, migrated.stderr)
        report = json.loads(migrated.stdout)
        self.assertEqual((report["status"], report["pending_notifications"]), ("staged", 0))
        self.assertEqual(
            {item["node_id"] for item in report["nodes"]},
            {node_a["node_id"], node_b["node_id"]},
        )
        os.replace(stage / "hub.sqlite3", self.root / "hub.sqlite3")
        self._start_hub()

        remote_status = _run_cli(config_a, "remote", "status")
        self.assertEqual(remote_status.returncode, 0, remote_status.stderr)
        self.assertEqual(json.loads(remote_status.stdout)["node_id"], node_a["node_id"])
        owner_status = _run_cli_data(config_a, "status", "legacy")
        self.assertEqual(owner_status["tasks"][0]["state"], "queued")
        self.assertEqual([item["state"] for item in owner_status["notifications"]], ["disabled"])

        credential_b = _node_credential.read_credential(Config.load(config_b), config_b).credential
        destination_b = _node_credential.bound_destination(Config.load(config_b), config_b).public()
        async with httpx2.AsyncClient(
            verify=ssl.create_default_context(cafile=str(self.root / "ca.crt")),
            trust_env=False, follow_redirects=False, timeout=15,
        ) as http:
            denied = await http.post(
                self.origin + remote.WORK_PATHS["status"],
                headers={
                    "Authorization": f"Bearer {credential_b}",
                    "Content-Type": "application/json",
                },
                json={"destination": destination_b, "batch_id": "legacy"},
            )
        self.assertEqual(denied.status_code, 400)
        self.assertEqual(denied.json()["error"]["code"], "UNKNOWN_BATCH")

        async with self.worker_client() as worker:
            claimed = await worker.call_tool("bridge_claim_tasks", {"limit": 1})
            self.assertFalse(claimed.is_error)
            claim, = claimed.structured_content["tasks"]
            read = await worker.call_tool("bridge_get_task", {
                "task_id": claim["task_id"], "claim_token": claim["claim_token"],
            })
            self.assertFalse(read.is_error)
            self.assertIn("MIGRATED-MARK", read.structured_content["instruction"])
            submitted = await worker.call_tool("bridge_submit_result", {
                "task_id": claim["task_id"], "claim_token": claim["claim_token"],
                "revision": claim["revision"],
                "result": make_result("migrated-done").model_dump(mode="json"),
            })
            self.assertFalse(submitted.is_error)
            self.assertEqual(submitted.structured_content["state"], "completed")

        final_status = _run_cli_data(config_a, "status", "legacy")
        self.assertEqual(final_status["tasks"][0]["state"], "completed")
        self.assertEqual(final_status["tasks"][0]["result"]["body"], "Findings: migrated-done.")
        self.assertEqual([item["state"] for item in final_status["notifications"]], ["disabled"])


def _run_cli_data(config: Path, *args: str):
    result = _run_cli(config, *args)
    if result.returncode != 0:
        raise AssertionError(result.stderr)
    return json.loads(result.stdout)


def _run_cli_error(config: Path, *args: str):
    result = subprocess.run(
        [sys.executable, "-m", "babojubus", "--json-errors", "--config", str(config), *args],
        cwd=ROOT, capture_output=True, text=True, timeout=120,
    )
    if result.returncode != 2:
        raise AssertionError(result.stdout + result.stderr)
    return json.loads(result.stderr)


class _WorkFakeHandler(BaseHTTPRequestHandler):
    def log_message(self, format, *args):
        return

    def _respond(self, status, payload=None, *, content_type="application/json", extra=()):
        body = json.dumps(payload).encode() if payload is not None else b""
        try:
            self.send_response(status)
            for name, value in extra:
                self.send_header(name, value)
            self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
        except OSError:
            pass

    def do_GET(self):
        self.server.requests.append(("GET", self.path, dict(self.headers), b""))
        mode = self.server.mode
        if mode == "auth_reject":
            self._respond(401, {"error": {"code": "NODE_AUTH_REQUIRED", "message": "no"}})
            return
        if mode == "get_redirect":
            try:
                self.send_response(302)
                self.send_header("Location", self.server.redirect_to)
                self.send_header("Content-Length", "0")
                self.end_headers()
            except OSError:
                pass
            return
        if mode == "hub_mismatch":
            self._respond(200, {
                "hub_id": "hub_other", "origin": self.server.origin,
                "node_id": self.server.node_id, "protocol_version": PROTOCOL_VERSION,
            })
            return
        if mode == "node_mismatch":
            self._respond(200, {
                "hub_id": self.server.hub_id, "origin": self.server.origin,
                "node_id": "node_other", "protocol_version": PROTOCOL_VERSION,
            })
            return
        self._respond(200, {
            "hub_id": "hub_one", "origin": self.server.origin,
            "node_id": "node_one", "protocol_version": PROTOCOL_VERSION,
        })

    def do_POST(self):
        length = int(self.headers.get("Content-Length", "0"))
        body = self.rfile.read(length)
        self.server.requests.append(("POST", self.path, dict(self.headers), body))
        mode = self.server.mode
        if mode == "redirect":
            self.send_response(302)
            self.send_header("Location", self.server.origin + "/hub/v1/work/submit")
            self.send_header("Content-Length", "0")
            self.end_headers()
            return
        if mode == "scripted":
            status, payload, extra = self.server.reply
            self._respond(status, payload, extra=extra)
            return
        if mode == "reject":
            self._respond(409, {"error": {
                "code": "BATCH_CONFLICT", "message": "response-secret-marker",
            }})
            return
        if mode == "misplaced_catalog_error":
            self._respond(400, {"error": {"code": "PROFILES_UNAVAILABLE"}})
            return
        if mode == "proxy_maintenance":
            self._respond(503, {"error": {"code": "SERVICE_UNAVAILABLE"}})
            return
        if mode == "server_error":
            self._respond(500, {"error": {
                "code": "HUB_ERROR", "message": "response-secret-marker",
            }})
            return
        if mode in ("invalid_json", "oversized_profiles", "array", "null"):
            raw = {
                "invalid_json": b'{"batch_id": "b",',
                "oversized_profiles": b'{"version":2,"profiles":{}}' + b" " * 65536,
                "array": b"[]",
                "null": b"null",
            }[mode]
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(raw)))
            self.end_headers()
            self.wfile.write(raw)
            return
        if mode == "deep_json":
            raw = b'{"batch_id": "b", "nested": ' + b"[" * 20000 + b"]" * 20000 + b"}"
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(raw)))
            self.end_headers()
            self.wfile.write(raw)
            return
        if mode == "invalid_schema":
            self._respond(200, {"batch_id": "b"})
            return
        if mode == "empty_status":
            self._respond(200, {"batch_id": "b", "tasks": [], "notifications": []})
            return
        if mode == "oversized_body":
            self._respond(200, {
                "batch_id": "b",
                "notification": {"id": "notice-1", "state": "pending", "detail": None},
                "padding": "x" * 256,
            })
            return
        if mode == "oversized_error":
            self._respond(409, {"error": {"code": "BATCH_CONFLICT", "message": "x" * 256}})
            return
        if mode == "v1_ok":
            self._respond(200, {
                "/hub/v1/work/submit": {
                    "batch_id": "b",
                    "notification": {"id": "submit-notice", "state": "pending", "detail": None},
                },
                "/hub/v1/work/ring": {
                    "id": "ring-notice", "state": "pending", "detail": None,
                },
                "/hub/v1/work/instruction": {
                    "notifications": [
                        {"id": "instruction-notice", "state": "pending", "detail": None},
                    ],
                },
                "/hub/v1/work/reassign": {
                    "notifications": [
                        {"id": "move-one", "state": "pending", "detail": None},
                        {"id": "move-two", "state": "pending", "detail": None},
                    ],
                },
                "/hub/v1/work/status": {
                    "batch_id": "b",
                    "tasks": [{
                        "task_id": "b:1", "worker": "dot", "state": "queued", "revision": 1,
                        "claimed_at": None, "lease_until": None, "progress": None, "result": None,
                    }],
                    "notifications": [],
                },
                "/hub/v1/work/profiles": {"version": 2, "profiles": {}},
                "/hub/v1/work/find-results": WorkProtocolFixtureTests.result_page,
                "/hub/v1/work/set-result-review": WorkProtocolFixtureTests.review_receipt,
            }[self.path])
            return
        if mode == "drop":
            self.close_connection = True
            return
        self._respond(200, {
            "batch_id": "b",
            "notification": {"id": "notice-1", "state": "pending", "detail": None},
        })


class RemoteWorkClientTests(unittest.TestCase):
    def setUp(self):
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory())).resolve()
        os.chmod(self.root, 0o700)
        _certificates(self.root)
        self.server = ThreadingHTTPServer(("127.0.0.1", 0), _WorkFakeHandler)
        self.server.origin = f"https://127.0.0.1:{self.server.server_address[1]}"
        self.server.mode = "ok"
        self.server.requests = []
        context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        context.minimum_version = ssl.TLSVersion.TLSv1_2
        context.load_cert_chain(str(self.root / "tls.crt"), str(self.root / "tls.key"))
        self.server.socket = context.wrap_socket(self.server.socket, server_side=True)
        thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        thread.start()

        def stop():
            self.server.shutdown()
            self.server.server_close()
            thread.join(timeout=5)

        self.addCleanup(stop)
        self.config_path = self.root / "remote.json"
        self._write_remote_config("ca.crt")
        self.config = Config.load(self.config_path)
        _node_credential.persist_credential(
            self.config, self.config_path, origin=self.server.origin,
            hub_id="hub_one", node_id="node_one", credential=_credential("W"),
            replacing=False,
        )
        self.destination = _node_credential.bound_destination(self.config, self.config_path)
        self.batch = admit_batch("b", [make_task("client")])
        self.body = {
            "batch_id": "b", "worker": "dot", "channel": "none",
            "tasks": list(self.batch.payloads),
        }

    def _answering(self, operation: str, *replies: dict) -> RemoteDispatcher:
        """Build a Dispatcher whose Hub replies are given; the test must consume them all."""
        script = ScriptedWorkCall(operation, *replies)
        self.addCleanup(lambda: self.assertEqual(script.replies, []))
        return RemoteDispatcher(
            self.config, self.config_path, self.destination, work_call=script,
        )

    def _write_remote_config(self, ca: str, credential_file: str = "credential.json"):
        _write_config(self.config_path, {"mode": "remote", "remote": {
            "origin": self.server.origin, "ca_file": ca, "credential_file": credential_file,
        }})

    def _start_recording_endpoint(self, *, tls: bool, mode: str = "ok"):
        server = ThreadingHTTPServer(("127.0.0.1", 0), _WorkFakeHandler)
        port = server.server_address[1]
        scheme = "https" if tls else "http"
        server.origin = f"{scheme}://127.0.0.1:{port}"
        server.mode = mode
        server.requests = []
        server.redirect_to = server.origin + "/hub/v1/work/submit"
        if tls:
            context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
            context.minimum_version = ssl.TLSVersion.TLSv1_2
            context.load_cert_chain(
                str(self.root / "tls.crt"), str(self.root / "tls.key"),
            )
            server.socket = context.wrap_socket(server.socket, server_side=True)
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()

        def stop():
            server.shutdown()
            server.server_close()
            thread.join(timeout=5)

        self.addCleanup(stop)
        return server

    def test_profile_lookup_failures_never_report_an_uncertain_write(self):
        from babojubus.dispatch.profiles import resolve_profile

        for mode in ("drop", "invalid_json", "oversized_profiles", "server_error"):
            with self.subTest(mode=mode):
                self.server.mode = mode
                with self.assertRaises(PublicBridgeError) as caught:
                    resolve_profile("reviewer", config=self.config_path)
                self.assertEqual(caught.exception.code, "REMOTE_UNAVAILABLE")
                self.assertNotIn("response-secret-marker", str(caught.exception))

    def test_profile_errors_are_scoped_to_lookup_and_expected_status(self):
        for mode in ("invalid_schema", "array", "null"):
            with self.subTest(mode=mode):
                self.server.mode = mode
                result = _run_cli_error(self.config_path, "profiles", "list", "--json")
                self.assertEqual(result["error"]["code"], "REMOTE_HUB_ERROR")

        self.server.mode = "misplaced_catalog_error"
        for operation, body in (("submit", self.body), ("profiles", {})):
            with self.subTest(operation=operation), self.assertRaises(PublicBridgeError) as caught:
                remote.work_call(self.config, self.config_path, self.destination, operation, body)
            self.assertEqual(caught.exception.code, "REMOTE_REJECTED")
            self.assertNotIn("catalog", str(caught.exception))

    def test_profile_lookup_distinguishes_proxy_maintenance_from_catalog_failure(self):
        self.server.mode = "proxy_maintenance"
        with self.assertRaises(PublicBridgeError) as caught:
            remote.work_call(self.config, self.config_path, self.destination, "profiles", {})
        self.assertEqual(caught.exception.code, "REMOTE_UNAVAILABLE")
        self.assertNotIn("catalog", str(caught.exception))

    def test_work_call_confirms_live_identity_encodes_bounded_fields_and_classifies_outcomes(self):
        payload = remote.work_call(
            self.config, self.config_path, self.destination, "submit", self.body,
        )
        self.assertEqual(payload["batch_id"], "b")
        self.assertEqual([request[0] for request in self.server.requests], ["GET", "POST"])
        _, path, headers, raw = self.server.requests[-1]
        self.assertEqual(path, remote.WORK_PATHS["submit"])
        self.assertEqual(headers["Authorization"], f"Bearer {_credential('W')}")
        document = load_unique_json(raw.decode("utf-8"), document="body")
        self.assertEqual(set(document), {"destination", "batch_id", "worker", "channel", "tasks"})
        self.assertNotIn(_credential("W"), raw.decode("utf-8"))
        self.assertNotIn(str(self.root / "work"), raw.decode("utf-8"))

        # The local binding and body bounds are checked before any network request.
        self.server.requests.clear()
        with self.assertRaises(PublicBridgeError) as caught:
            remote.work_call(
                self.config, self.config_path,
                Remote(self.server.origin, "hub_one", "node_two", PROTOCOL_VERSION),
                "submit", self.body,
            )
        self.assertEqual(caught.exception.code, "REMOTE_DESTINATION_MISMATCH")
        self.assertEqual(self.server.requests, [])

        with self.assertRaises(PublicBridgeError) as caught:
            remote.work_call(
                self.config, self.config_path, self.destination, "submit",
                {**self.body, "artifact_marker": "secret"},
            )
        self.assertEqual(caught.exception.code, "REMOTE_BODY_INVALID")
        with self.assertRaises(PublicBridgeError) as caught:
            remote.work_call(
                self.config, self.config_path, self.destination, "submit",
                {**self.body, "tasks": ["contains " + _credential("W")]},
            )
        self.assertEqual(caught.exception.code, "REMOTE_BODY_INVALID")
        self.assertEqual(self.server.requests, [])

        # Invalid/missing/truncated committed responses are outcome unknown, not rejection.
        for mode in ("invalid_json", "deep_json", "server_error", "drop", "array", "null"):
            with self.subTest(mode=mode):
                self.server.requests.clear()
                self.server.mode = mode
                with self.assertRaises(RemoteOutcomeUnknown) as caught:
                    remote.work_call(
                        self.config, self.config_path, self.destination, "submit", self.body,
                    )
                self.assertEqual(caught.exception.code, "REMOTE_OUTCOME_UNKNOWN")
                self.assertIn("batch b to Worker dot:", str(caught.exception))
                self.assertIn("same batch ID and this explicit Worker ID", str(caught.exception))
                self.assertNotIn("response-secret-marker", str(caught.exception))
                self.assertEqual([request[0] for request in self.server.requests], ["GET", "POST"])

        self.server.mode = "invalid_schema"
        dispatcher = RemoteDispatcher(self.config, self.config_path, self.destination)
        with self.assertRaises(RemoteOutcomeUnknown) as caught:
            asyncio.run(dispatcher.batch_send("b", "dot", [make_task("client")], channel="none"))
        self.assertEqual(caught.exception.code, "REMOTE_OUTCOME_UNKNOWN")

        # Authoritative rejection is distinct and never echoes response text.
        self.server.mode = "reject"
        with self.assertRaises(PublicBridgeError) as caught:
            remote.work_call(
                self.config, self.config_path, self.destination, "submit", self.body,
            )
        self.assertEqual(caught.exception.code, "BATCH_CONFLICT")
        self.assertNotIn("response-secret-marker", str(caught.exception))
        self.assertNotIsInstance(caught.exception, RemoteOutcomeUnknown)

        # Redirects are refused without following or resending.
        self.server.requests.clear()
        self.server.mode = "redirect"
        with self.assertRaises(PublicBridgeError) as caught:
            remote.work_call(
                self.config, self.config_path, self.destination, "submit", self.body,
            )
        self.assertEqual(caught.exception.code, "REMOTE_REDIRECTED")
        self.assertEqual(len(self.server.requests), 2)

    def test_handcrafted_v1_fixture_round_trips_all_operations(self):
        dispatcher = RemoteDispatcher(self.config, self.config_path, self.destination)
        task = Task(
            task_version=2, project="Example", instruction="Review.", model="m", effort="high",
            allowed_paths=["a.txt"], artifacts={"a.txt": "x"},
        )
        literal_task = (
            '{"allowed_paths":["a.txt"],"artifacts":{"a.txt":"x"},'
            '"effort":"high","instruction":"Review.","model":"m","project":"Example","task_version":2}'
        )
        destination = {
            "kind": "remote", "origin": self.server.origin, "hub_id": "hub_one",
            "node_id": "node_one", "protocol_version": 1,
        }
        cases = (
            (
                "/hub/v1/work/submit",
                {"batch_id": "b", "worker": "dot", "channel": "none", "tasks": [literal_task]},
                lambda: asyncio.run(dispatcher.batch_send(
                    "b", "dot", [task], channel="none",
                )),
                {"batch_id": "b", "worker": "dot", "notification": {
                    "id": "submit-notice", "state": "pending", "detail": None,
                }},
            ),
            (
                "/hub/v1/work/ring",
                {"batch_id": "b", "worker": "dot", "request_id": "ring-1", "channel": "none"},
                lambda: asyncio.run(dispatcher.ring_doorbell(
                    "b", "dot", "ring-1", channel="none",
                )),
                {"id": "ring-notice", "state": "pending", "detail": None},
            ),
            (
                "/hub/v1/work/instruction",
                {"task_id": "b:1", "request_id": "instr-1", "instruction": "Check."},
                lambda: asyncio.run(dispatcher.add_instruction(
                    "b:1", "instr-1", "Check.",
                )),
                {"notifications": [{
                    "id": "instruction-notice", "state": "pending", "detail": None,
                }]},
            ),
            (
                "/hub/v1/work/reassign",
                {"task_id": "b:1", "request_id": "move-1", "worker": "other"},
                lambda: asyncio.run(dispatcher.reassign_task(
                    "b:1", "move-1", "other",
                )),
                {"notifications": [
                    {"id": "move-one", "state": "pending", "detail": None},
                    {"id": "move-two", "state": "pending", "detail": None},
                ]},
            ),
            (
                "/hub/v1/work/status",
                {"batch_id": "b"},
                lambda: dispatcher.batch_status("b"),
                {
                    "batch_id": "b",
                    "tasks": [{
                        "task_id": "b:1", "worker": "dot", "state": "queued", "revision": 1,
                        "claimed_at": None, "lease_until": None, "progress": None, "result": None,
                        "review": None,
                    }],
                    "notifications": [], "review_support": "unavailable",
                },
            ),
            (
                "/hub/v1/work/find-results",
                WorkProtocolFixtureTests.find_request,
                lambda: dispatcher.find_results("dot", "2026-01-02T03:04:05Z", "2026-01-02T04:04:05Z"),
                WorkProtocolFixtureTests.result_page,
            ),
            (
                "/hub/v1/work/set-result-review",
                WorkProtocolFixtureTests.review_request,
                lambda: dispatcher.set_result_review(
                    "b:1", flagged=True, expected_generation=2, expected_epoch="a" * 32,
                ),
                WorkProtocolFixtureTests.review_receipt,
            ),
            (
                "/hub/v1/work/profiles",
                {},
                lambda: remote.work_call(
                    self.config, self.config_path, self.destination, "profiles", {},
                ),
                {"version": 2, "profiles": {}},
            ),
        )
        self.server.mode = "v1_ok"
        for path, body, call, expected in cases:
            with self.subTest(path=path):
                self.server.requests.clear()
                self.assertEqual(call(), expected)
                self.assertEqual(
                    [request[0] for request in self.server.requests], ["GET", "POST"],
                )
                _, actual_path, headers, raw = self.server.requests[-1]
                self.assertEqual(actual_path, path)
                self.assertEqual(headers["Authorization"], f"Bearer {_credential('W')}")
                self.assertEqual(headers.get("BB-Result-Review"), "1" if path.endswith("/status") else None)
                expected_document = {"destination": destination, **body}
                self.assertEqual(
                    load_unique_json(raw.decode("utf-8"), document="fixture request"),
                    expected_document,
                )
                expected_raw = json.dumps(
                    expected_document, ensure_ascii=False, sort_keys=True, separators=(",", ":"),
                ).encode("utf-8")
                self.assertEqual(raw, expected_raw)

    def test_client_rejects_body_destination_and_caps_success_and_error_bodies(self):
        self.server.mode = "v1_ok"
        for operation, body in (
            ("profiles", {}),
            ("submit", self.body),
            ("status", {"batch_id": "b"}),
            ("ring", {
                "batch_id": "b", "worker": "dot", "request_id": "ring-1", "channel": "none",
            }),
            ("instruction", {
                "task_id": "b:1", "request_id": "instr-1", "instruction": "Check.",
            }),
            ("reassign", {
                "task_id": "b:1", "request_id": "move-1", "worker": "other",
            }),
        ):
            with self.subTest(operation=operation):
                self.server.requests.clear()
                with self.assertRaises(PublicBridgeError) as caught:
                    remote.work_call(
                        self.config, self.config_path, self.destination, operation,
                        {**body, "destination": self.destination.public()},
                    )
                self.assertEqual(caught.exception.code, "REMOTE_BODY_INVALID")
                self.assertEqual(self.server.requests, [])

        self.server.mode = "oversized_body"
        with patch("babojubus.core._work_protocol.MAX_WORK_RESPONSE_BYTES", 64):
            with self.assertRaises(RemoteOutcomeUnknown) as caught:
                remote.work_call(
                    self.config, self.config_path, self.destination, "submit", self.body,
                )
        self.assertEqual(caught.exception.code, "REMOTE_OUTCOME_UNKNOWN")
        with patch("babojubus.core._work_protocol.MAX_PROFILES_BYTES", 64):
            self.server.mode = "oversized_body"
            with self.assertRaises(PublicBridgeError) as caught:
                remote.work_call(
                    self.config, self.config_path, self.destination, "profiles", {},
                )
        self.assertEqual(caught.exception.code, "REMOTE_UNAVAILABLE")

        self.server.mode = "oversized_error"
        with patch("babojubus.core._work_protocol.MAX_WORK_ERROR_BYTES", 64):
            with self.assertRaises(PublicBridgeError) as caught:
                remote.work_call(
                    self.config, self.config_path, self.destination, "submit", self.body,
                )
        self.assertEqual(caught.exception.code, "REMOTE_REJECTED")
        self.assertNotIn("x" * 16, str(caught.exception))

    def test_status_error_categories_stay_distinct(self):
        dispatcher = RemoteDispatcher(self.config, self.config_path, self.destination)
        for mode in ("drop", "invalid_json", "array", "null", "server_error"):
            with self.subTest(mode=mode):
                self.server.mode = mode
                with self.assertRaises(PublicBridgeError) as caught:
                    dispatcher.batch_status("b")
                self.assertNotIsInstance(caught.exception, RemoteOutcomeUnknown)
                self.assertEqual(caught.exception.code, "REMOTE_UNAVAILABLE")
                self.assertEqual(
                    str(caught.exception), "Could not read the batch status from the Hub. Retry the same lookup.",
                )
        # A lost answer ends the wait at once instead of being polled again.
        self.server.mode = "invalid_json"
        self.server.requests.clear()
        failure = _run_cli_error(self.config_path, "status", "b", "--wait", "5")
        self.assertEqual(failure, {"error": {"code": "REMOTE_UNAVAILABLE", "retryable": True}})
        self.assertEqual(
            [request[1] for request in self.server.requests if request[0] == "POST"], [remote.WORK_PATHS["status"]],
        )
        self.server.mode = "invalid_schema"
        with self.assertRaises(PublicBridgeError) as caught:
            dispatcher.batch_status("b")
        self.assertNotIsInstance(caught.exception, RemoteOutcomeUnknown)
        self.assertEqual(caught.exception.code, "REMOTE_HUB_ERROR")
        self.assertIn("invalid status response", str(caught.exception))

    def _review_calls(self, dispatcher):
        find, review = WorkProtocolFixtureTests.find_request, WorkProtocolFixtureTests.review_request
        return (
            ("find_results", lambda **changes: dispatcher.find_results(*(
                {**find, **changes}[key] for key in ("worker", "from_utc", "until_utc")
            ), limit=changes.get("limit", 50), cursor=changes.get("cursor"))),
            ("set_result_review", lambda **changes: dispatcher.set_result_review(**{**review, **changes})),
        )

    def test_status_review_support_is_announced_and_never_guessed(self):
        dispatcher = RemoteDispatcher(self.config, self.config_path, self.destination)
        self.server.mode = "scripted"
        header = ("BB-Result-Review", "1")
        review = WorkProtocolFixtureTests.review
        modern = WorkProtocolFixtureTests.modern_status(("blocked", review), ("queued", None))
        self.server.reply = 200, modern, [header]
        self.assertEqual(dispatcher.batch_status("b"), modern)
        # A Hub without review leaves every mark unknown, even after waiting for the answer.
        blocked = modern["tasks"][0]
        legacy = {
            "batch_id": "b", "notifications": [],
            "tasks": [{key: value for key, value in blocked.items() if key != "review"}],
        }
        self.server.reply = 200, legacy, []
        self.assertEqual(dispatcher.batch_status("b", wait=5), {
            **legacy, "review_support": "unavailable", "tasks": [{**blocked, "review": None}],
        })

        def changed(**fields):
            return {**modern, "tasks": [{**blocked, **fields}]}

        other_epoch = {**review, "epoch": "b" * 32}
        for label, document, extra in (
            ("unannounced", modern, []), ("announced only", legacy, [header]), ("twice", modern, [header, header]),
            ("version", modern, [("BB-Result-Review", "2")]),
            ("unavailable", {**modern, "review_support": "unavailable"}, [header]),
            ("mixed", {**modern, "tasks": legacy["tasks"]}, [header]), ("unknown mark", changed(review=None), [header]),
            ("legacy with mark", {**legacy, "tasks": [blocked]}, []),
            ("parity", changed(review={**review, "flagged": True}), [header]),
            ("bool", changed(review={**review, "generation": False}), [header]),
            ("extra", changed(review={**review, "by": "x"}), [header]),
            ("open", changed(state="queued", result=None), [header]),
            ("epochs", WorkProtocolFixtureTests.modern_status(("blocked", review), ("blocked", other_epoch)), [header]),
        ):
            with self.subTest(label=label):
                self.server.reply = 200, document, extra
                with self.assertRaises(PublicBridgeError) as caught:
                    dispatcher.batch_status("b")
                self.assertEqual(caught.exception.code, "REMOTE_HUB_ERROR")
        self.server.reply = 409, {"error": {"code": "REVIEW_CLIENT_REQUIRED", "message": "peer-marker"}}, []
        with self.assertRaisesRegex(PublicBridgeError, "^Use a review-capable Dispatcher to read this batch.$"):
            dispatcher.batch_status("b")

    def test_scripted_status_reply_requires_no_http_metadata(self):
        answer = {"outcome": "blocked", "body": "No answer available."}
        task = {
            "task_id": "b:1", "worker": "dot", "state": "blocked", "revision": 1,
            "claimed_at": None, "lease_until": None, "progress": None, "result": answer,
        }
        local = {
            "batch_id": "b", "notifications": [], "review_support": "unavailable",
            "tasks": [{**task, "review": None}],
        }
        dispatcher = self._answering("status", {"batch_id": "b", "notifications": [], "tasks": [task]}, local)
        self.assertEqual(dispatcher.batch_status("b"), local)
        # Only a node calls review unavailable, so a peer that sends this result is not trusted.
        with self.assertRaisesRegex(PublicBridgeError, r"^Hub returned an invalid status response\.$") as caught:
            dispatcher.batch_status("b")
        self.assertEqual(caught.exception.code, "REMOTE_HUB_ERROR")

    def test_review_calls_check_input_locally_and_classify_refusals(self):
        dispatcher = RemoteDispatcher(self.config, self.config_path, self.destination)
        (_, find), (_, mark) = self._review_calls(dispatcher)
        for call, changes in (
            (find, {"worker": "not a worker"}), (find, {"from_utc": "2026-01-02 03:04:05"}),
            (find, {"until_utc": "2026-01-02T03:04:05Z"}), (find, {"limit": True}), (find, {"cursor": ""}),
            (mark, {"task_id": ""}), (mark, {"flagged": 1}), (mark, {"expected_generation": True}),
            (mark, {"expected_epoch": "A" * 32}),
        ):
            with self.subTest(changes=changes), self.assertRaises(BridgeRejection):
                call(**changes)
        self.assertEqual(self.server.requests, [])

        self.server.mode = "scripted"
        for operation, call in self._review_calls(dispatcher):
            for status, code, expected in (
                (404, None, "REVIEW_UNAVAILABLE"), (405, "METHOD_NOT_ALLOWED", "REVIEW_UNAVAILABLE"),
                (404, "UNKNOWN_RESULT", "UNKNOWN_RESULT"), (409, "REVIEW_CONFLICT", "REVIEW_CONFLICT"),
                (410, "RESULT_EXPIRED", "RESULT_EXPIRED"), (400, None, "REMOTE_REJECTED"),
                (401, "UNKNOWN_RESULT", "REMOTE_AUTH_REJECTED"), (403, None, "REMOTE_AUTH_REJECTED"),
            ):
                with self.subTest(operation=operation, status=status, code=code):
                    self.server.requests.clear()
                    self.server.reply = status, {"error": {"code": code, "message": "peer-marker"}}, []
                    with self.assertRaises(PublicBridgeError) as caught:
                        call()
                    self.assertEqual(caught.exception.code, expected)
                    self.assertNotIn("peer-marker", str(caught.exception))
                    self.assertEqual([request[0] for request in self.server.requests], ["GET", "POST"])
        # Other operations keep their generic refusal when a proxy hides a route.
        self.server.reply = 404, None, []
        with self.assertRaises(PublicBridgeError) as caught:
            dispatcher.batch_status("b")
        self.assertEqual(caught.exception.code, "REMOTE_REJECTED")

    def test_only_a_lost_mark_is_an_unknown_outcome(self):
        dispatcher = RemoteDispatcher(self.config, self.config_path, self.destination)
        (_, find), (_, mark) = self._review_calls(dispatcher)
        for mode in ("drop", "invalid_json", "array", "server_error"):
            with self.subTest(mode=mode):
                self.server.mode = mode
                with self.assertRaises(PublicBridgeError) as caught:
                    find()
                self.assertNotIsInstance(caught.exception, RemoteOutcomeUnknown)
                self.assertEqual(caught.exception.code, "REMOTE_UNAVAILABLE")
                self.server.requests.clear()
                with self.assertRaises(RemoteOutcomeUnknown) as caught:
                    mark()
                self.assertIn(
                    "Read status at the same destination. "
                    "Retry only the same task, desired state, epoch and generation.", str(caught.exception),
                )
                self.assertNotIn("response-secret-marker", str(caught.exception))
                self.assertEqual([request[0] for request in self.server.requests], ["GET", "POST"])

        self.server.mode = "scripted"
        page = WorkProtocolFixtureTests.result_page
        row, = page["results"]
        lo, hi = parse_window(page["from_utc"], page["until_utc"])
        requested = encode_cursor(1, row["review"]["epoch"], "dot", lo, hi, lo, "b:1")
        repeated = {**page, "results": [row, {**row, "submitted_at": "2026-01-02T03:04:06Z"}]}
        for document, cursor in (({**page, "worker": "other"}, None), (repeated, None), (page, requested)):
            with self.subTest(document=document, cursor=cursor):
                self.server.reply = 200, document, []
                with self.assertRaises(PublicBridgeError) as caught:
                    find(cursor=cursor)
                self.assertEqual(caught.exception.code, "REMOTE_HUB_ERROR")
        # A Hub may keep answers for longer than the largest review generation.
        lasting = {**page, "coverage": {**page["coverage"], "completed_retention_seconds": 2**53}}
        self.server.reply = 200, lasting, []
        self.assertEqual(find(), lasting)
        receipt = WorkProtocolFixtureTests.review_receipt
        for document in (
            {**receipt, "task_id": "b:2"}, {**receipt, "review": WorkProtocolFixtureTests.review},
            {**receipt, "review": {**receipt["review"], "generation": 5}}, {**receipt, "changed": True},
        ):
            with self.subTest(document=document):
                self.server.reply = 200, document, []
                with self.assertRaises(RemoteOutcomeUnknown):
                    mark()

    def test_a_failed_work_connection_is_a_missing_answer_not_an_unreachable_hub(self):
        dispatcher = RemoteDispatcher(self.config, self.config_path, self.destination)
        stream = remote.httpx.Client.stream
        failing = None

        def fail_verification(client, method, url, **kwargs):
            if method == failing:
                raise remote.httpx.ConnectError("peer-marker") from ssl.SSLCertVerificationError("peer-marker")
            return stream(client, method, url, **kwargs)

        lookups = (
            dispatcher.resolve_worker, dispatcher.list_workers, self._review_calls(dispatcher)[0][1],
            lambda: dispatcher.batch_status("b"),
        )
        uncertain = (
            lambda: asyncio.run(dispatcher.batch_send("b", "dot", [make_task("client")], channel="none")),
        )
        with patch.object(remote.httpx.Client, "stream", new=fail_verification):
            for failing, sent, lookup_code, uncertain_code in (
                ("GET", [], "REMOTE_TLS_UNVERIFIED", "REMOTE_TLS_UNVERIFIED"),
                ("POST", ["GET"], "REMOTE_UNAVAILABLE", "REMOTE_OUTCOME_UNKNOWN"),
            ):
                calls = [(call, lookup_code) for call in lookups] + [(call, uncertain_code) for call in uncertain]
                for index, (call, expected) in enumerate(calls):
                    with self.subTest(failing=failing, call=index):
                        self.server.requests.clear()
                        with self.assertRaises(PublicBridgeError) as caught:
                            call()
                        self.assertEqual(caught.exception.code, expected)
                        self.assertNotIn("peer-marker", str(caught.exception))
                        self.assertEqual([request[0] for request in self.server.requests], sent)

    def test_submit_acknowledgment_for_another_batch_is_unknown(self):
        document = {
            "batch_id": "other",
            "notification": {"id": "notice-1", "state": "pending", "detail": None},
        }
        dispatcher = self._answering("submit", document)
        with self.assertRaises(RemoteOutcomeUnknown) as caught:
            asyncio.run(dispatcher.batch_send(
                "b", "other", [make_task("client")], channel="none",
            ))
        self.assertEqual((caught.exception.code, caught.exception.worker), ("REMOTE_OUTCOME_UNKNOWN", "other"))
        self.assertEqual(
            str(caught.exception),
            "Outcome is unknown for batch b to Worker other: the Hub may have accepted it. "
            "Check status for this batch first. To retry, repeat the identical submission with the same batch ID "
            "and this explicit Worker ID; do not create a new batch ID.",
        )

    def test_empty_status_projection_is_rejected(self):
        dispatcher = RemoteDispatcher(self.config, self.config_path, self.destination)
        self.server.mode = "empty_status"
        with self.assertRaises(PublicBridgeError) as caught:
            dispatcher.batch_status("b", wait=1)
        self.assertEqual(caught.exception.code, "REMOTE_HUB_ERROR")
        self.assertIn("invalid status response", str(caught.exception))
        self.assertEqual([request[0] for request in self.server.requests], ["GET", "POST"])

    def test_worker_directory_is_accepted_whole_or_not_at_all(self):
        row = {"worker_id": "dot", "display_name": None, "suspended": False}
        other = {**row, "worker_id": "other"}
        listed = [{**row, "is_default": False}, {**other, "is_default": False}]
        dispatcher = self._answering("list_workers", {"workers": [row, other]})
        self.assertEqual(
            dispatcher.list_workers(), {"workers": listed, "default_worker": None, "default_missing": False},
        )
        for document in (
            {}, {"workers": []}, {"workers": {"dot": row}}, {"workers": ["dot"]},
            {"workers": [row], "default_worker": "dot"}, {"workers": [{**row, "is_default": True}]},
            {"workers": [row, {"worker_id": "other", "suspended": False}]},
            {"workers": [row, row]}, {"workers": [other, row]},
            *({"workers": [row, {**other, **changed}]} for changed in (
                {"worker_id": "peer marker"}, {"worker_id": 7}, {"suspended": 1}, {"suspended": "false"},
                {"display_name": "peer\nmarker"}, {"display_name": "\u202epeer-marker"}, {"display_name": 7},
            )),
        ):
            with self.subTest(document=document), self.assertRaises(PublicBridgeError) as caught:
                self._answering("list_workers", document).list_workers()
            self.assertEqual(
                (caught.exception.code, str(caught.exception)),
                ("REMOTE_HUB_ERROR", "Hub returned an invalid Worker directory."),
            )

    def test_worker_lookup_separates_ambiguity_from_every_other_failure(self):
        dispatcher = RemoteDispatcher(self.config, self.config_path, self.destination)
        selection = {"worker": "dot", "reason": "sole_registered"}
        self.server.mode = "scripted"
        self.server.reply = 200, selection, []
        self.assertEqual(dispatcher.resolve_worker(), selection)
        for status, payload, expected in (
            (409, {"error": {"code": "WORKER_REQUIRED", "message": "peer-marker"}}, "WORKER_REQUIRED"),
            (404, None, "WORKER_RESOLUTION_UNSUPPORTED"), (405, None, "WORKER_RESOLUTION_UNSUPPORTED"),
            # A stable code explains more than the status that also marks a missing route.
            (404, {"error": {"code": "WORKER_REQUIRED"}}, "WORKER_REQUIRED"),
            (404, {"error": {"code": "DESTINATION_MISMATCH"}}, "REMOTE_DESTINATION_MISMATCH"),
            (401, {"error": {"code": "WORKER_REQUIRED"}}, "REMOTE_AUTH_REJECTED"),
            (409, {"error": {"code": "DESTINATION_MISMATCH"}}, "REMOTE_DESTINATION_MISMATCH"),
            (500, {"error": {"code": "WORKER_REQUIRED"}}, "REMOTE_UNAVAILABLE"), (503, None, "REMOTE_UNAVAILABLE"),
            (200, [], "REMOTE_UNAVAILABLE"),
            (200, {**selection, "workers": ["dot", "other"]}, "REMOTE_HUB_ERROR"),
            (200, {**selection, "reason": "explicit"}, "REMOTE_HUB_ERROR"),
            (200, {**selection, "worker": "not a worker"}, "REMOTE_HUB_ERROR"), (200, {}, "REMOTE_HUB_ERROR"),
        ):
            with self.subTest(status=status, payload=payload):
                self.server.reply = status, payload, []
                with self.assertRaises(PublicBridgeError) as caught:
                    dispatcher.resolve_worker()
                self.assertEqual(caught.exception.code, expected)
                self.assertNotIn("peer-marker", str(caught.exception))
        # Only a missing route means that the Hub cannot list. No other refusal suggests asking for an ID.
        for status, code, expected in (
            (404, None, "WORKER_DISCOVERY_UNSUPPORTED"), (405, None, "WORKER_DISCOVERY_UNSUPPORTED"),
            (401, None, "REMOTE_AUTH_REJECTED"), (403, None, "REMOTE_AUTH_REJECTED"),
            (409, "DESTINATION_MISMATCH", "REMOTE_DESTINATION_MISMATCH"), (421, "HOST_MISMATCH", "REMOTE_REJECTED"),
            (500, None, "REMOTE_UNAVAILABLE"), (503, None, "REMOTE_UNAVAILABLE"),
        ):
            with self.subTest(listing=status):
                self.server.reply = status, {"error": {"code": code, "message": "peer-marker"}}, []
                with self.assertRaises(PublicBridgeError) as caught:
                    dispatcher.list_workers()
                self.assertEqual(caught.exception.code, expected)
                self.assertNotIn("peer-marker", str(caught.exception))
        lookups = (dispatcher.resolve_worker, dispatcher.list_workers)
        for mode, expected in (
            ("drop", "REMOTE_UNAVAILABLE"), ("invalid_json", "REMOTE_UNAVAILABLE"),
            ("auth_reject", "REMOTE_AUTH_REJECTED"), ("redirect", "REMOTE_REDIRECTED"),
        ):
            for lookup in lookups:
                with self.subTest(mode=mode, lookup=lookup.__name__):
                    self.server.mode = mode
                    with self.assertRaises(PublicBridgeError) as caught:
                        lookup()
                    self.assertEqual(caught.exception.code, expected)

        # The credential names another node than the one this Dispatcher is pinned to.
        self.server.requests.clear()
        self._write_remote_config("ca.crt")
        for node, default in (("node_two", None), ("node_two", "dot")):
            _node_credential.persist_credential(
                self.config, self.config_path, origin=self.server.origin,
                hub_id="hub_one", node_id=node, credential=_credential("X"), replacing=True,
            )
            _write_config(self.config_path, {"mode": "remote", "remote": {
                "origin": self.server.origin, "ca_file": "ca.crt", "credential_file": "credential.json",
                "default_worker": default,
            }})
            for lookup in lookups:
                with self.subTest(default=default, lookup=lookup.__name__), self.assertRaises(PublicBridgeError) as caught:
                    lookup()
                self.assertEqual(caught.exception.code, "REMOTE_DESTINATION_MISMATCH")
        self.assertEqual(self.server.requests, [])

        _node_credential.persist_credential(
            self.config, self.config_path, origin=self.server.origin,
            hub_id="hub_one", node_id="node_one", credential=_credential("W"), replacing=True,
        )
        for ca, expected in (("other-ca.crt", "REMOTE_TLS_UNVERIFIED"), ("ca.crt", "REMOTE_UNREACHABLE")):
            self._write_remote_config(ca)
            if expected == "REMOTE_UNREACHABLE":
                self.server.shutdown()
                self.server.server_close()
            for lookup in lookups:
                with self.subTest(expected=expected, lookup=lookup.__name__), \
                        self.assertRaises(PublicBridgeError) as caught:
                    lookup()
                self.assertEqual(caught.exception.code, expected)

    def test_raw_dispatch_sends_once_to_the_explicit_or_default_worker(self):
        settings = {"origin": self.server.origin, "ca_file": "ca.crt", "credential_file": "credential.json"}
        _, task_path = make_work(self.root, "raw", make_task("raw"))
        raw = ("--json-errors", "dispatch", "b", "--channel", "none", "--task", str(task_path))

        def run(*args):
            out, err = io.StringIO(), io.StringIO()
            code = 0
            with patch.object(sys, "argv", ["babojubus", "--config", str(self.config_path), *args]), \
                    redirect_stdout(out), redirect_stderr(err):
                try:
                    cli_main()
                except SystemExit as error:
                    code = error.code or 0
            return code, out.getvalue(), err.getvalue()

        for default, worker, expected in ((None, (), None), ("dot", (), "dot"), ("dot", ("--worker", "other"), "other")):
            with self.subTest(default=default, worker=worker):
                _write_config(self.config_path, {"mode": "remote", "remote": {**settings, "default_worker": default}})
                self.server.requests.clear()
                if expected is None:
                    self.server.mode = "scripted"
                    self.server.reply = 409, {"error": {"code": "WORKER_REQUIRED", "message": "peer-marker"}}, []
                code, out, err = run(*raw, *worker)
                self.server.mode = "ok"
                if expected is None:
                    self.assertEqual((code, out), (2, ""))
                    self.assertEqual(json.loads(err)["error"]["code"], "WORKER_REQUIRED")
                    # Only the lookup reached the Hub, and it carried no batch or task.
                    self.assertEqual([request[1] for request in self.server.requests], [
                        "/hub/v1/nodes/whoami", remote.WORK_PATHS["resolve_worker"],
                    ])
                    self.assertEqual(json.loads(self.server.requests[-1][3]), {"destination": self.destination.public()})
                    continue
                self.assertEqual(code, 0, err)
                self.assertEqual([request[0] for request in self.server.requests], ["GET", "POST"])
                body = json.loads(self.server.requests[-1][3])
                self.assertEqual(body["worker"], expected)
                self.assertEqual(set(body), {"destination", "batch_id", "worker", "channel", "tasks"})

        # The default is no part of the credential binding, and disconnecting leaves the config alone.
        self.assertEqual(
            _node_credential.bound_destination(Config.load(self.config_path), self.config_path), self.destination,
        )
        before = self.config_path.read_bytes()
        self.assertEqual(run("remote", "disconnect")[0], 0)
        self.assertEqual(self.config_path.read_bytes(), before)
        self.assertFalse((self.root / "credential.json").exists())

    def test_remote_mcp_batch_send_schema_and_destination_check(self):
        from babojubus.hub.dispatcher_mcp import dispatcher_server

        # Follow-ups stay explicit even when the config names a default worker.
        _write_config(self.config_path, {"mode": "remote", "remote": {
            "origin": self.server.origin, "ca_file": "ca.crt", "credential_file": "credential.json",
            "default_worker": "dot",
        }})
        dispatcher = RemoteDispatcher(Config.load(self.config_path), self.config_path, self.destination)
        task = make_task("client")

        async def exercise():
            async with Client(dispatcher_server(dispatcher), mode="legacy") as client:
                tools = {tool.name: tool for tool in (await client.list_tools()).tools}
                schema = tools["bridge_batch_send"].input_schema
                self.assertIn("destination", schema["properties"])
                self.assertNotIn("worker", schema["required"])
                self.server.requests.clear()
                # An approved handoff that lost its worker must not be resolved again.
                refusal = "Pass the approved worker with its destination, unchanged from dry-run; no work was sent."
                dropped = await client.call_tool("bridge_batch_send", {
                    "batch_id": "b", "tasks": [task.model_dump(mode="json")], "channel": "none",
                    "destination": self.destination.public(),
                })
                self.assertTrue(dropped.is_error)
                self.assertTrue(dropped.content[0].text.endswith(f"INVALID_SUBMISSION: {refusal}"))
                with self.assertRaises(PublicBridgeError) as refused:
                    await dispatcher.batch_send("b", None, [task], channel="none", destination=self.destination)
                self.assertEqual((refused.exception.code, str(refused.exception)), ("INVALID_SUBMISSION", refusal))
                for name, arguments in (
                    ("bridge_ring_doorbell", {"batch_id": "b", "request_id": "r", "channel": "none"}),
                    ("bridge_reassign_task", {"task_id": "b:1", "request_id": "r"}),
                ):
                    self.assertIn("worker", tools[name].input_schema["required"])
                    self.assertTrue((await client.call_tool(name, arguments)).is_error)
                self.assertEqual(self.server.requests, [])
                self.assertNotIn("destination", schema.get("required", []))
                self.server.requests.clear()
                mismatched = await client.call_tool("bridge_batch_send", {
                    "batch_id": "b", "worker": "dot", "tasks": [task.model_dump(mode="json")],
                    "channel": "none",
                    "destination": {**self.destination.public(), "node_id": "node_two"},
                })
                self.assertTrue(mismatched.is_error)
                self.assertIn("pinned remote destination", mismatched.content[0].text)
                self.assertEqual(self.server.requests, [])
                matched = await client.call_tool("bridge_batch_send", {
                    "batch_id": "b", "worker": "dot", "tasks": [task.model_dump(mode="json")],
                    "channel": "none", "destination": self.destination.public(),
                })
                self.assertFalse(matched.is_error)
                self.assertEqual(matched.structured_content["batch_id"], "b")
                self.assertEqual([request[0] for request in self.server.requests], ["GET", "POST"])

        asyncio.run(exercise())

    def test_running_mcp_reports_an_unusable_config_without_its_path(self):
        from babojubus.hub.dispatcher_mcp import dispatcher_server

        dispatcher = RemoteDispatcher(Config.load(self.config_path), self.config_path, self.destination)
        submission = {"batch_id": "b", "tasks": [make_task("client").model_dump(mode="json")], "channel": "none"}
        valid = self.config_path.read_bytes()
        load = Config.load_verified

        async def codes_by_read(client, name, arguments, break_config):
            """Break the config just before each successive read of one call, until a call outruns the break."""
            codes = []
            while True:
                reads = 0

                def load_after_edit(path):
                    nonlocal reads
                    reads += 1
                    if reads == len(codes) + 1:
                        break_config()
                    return load(path)

                self.config_path.write_bytes(valid)
                self.server.requests.clear()
                with patch.object(Config, "load_verified", side_effect=load_after_edit):
                    reply = await client.call_tool(name, arguments)
                if reads <= len(codes):
                    return codes
                text = reply.content[0].text
                self.assertTrue(reply.is_error)
                self.assertNotIn(str(self.root), text)
                self.assertNotIn("POST", [request[0] for request in self.server.requests])
                codes.append(text.removeprefix(f"Error executing tool {name}: ").partition(":")[0])

        async def exercise():
            async with Client(dispatcher_server(dispatcher), mode="legacy") as client:
                for name, arguments in (
                    ("bridge_resolve_worker", {}),
                    ("bridge_list_workers", {}),
                    ("bridge_batch_send", submission),
                    ("bridge_batch_send", {**submission, "worker": "dot"}),
                ):
                    for break_config in (lambda: self.config_path.write_text("{"), self.config_path.unlink):
                        with self.subTest(name=name, worker=arguments.get("worker"), how=break_config):
                            *early, last = await codes_by_read(client, name, arguments, break_config)
                            self.assertEqual(set(early), {"CONFIG_INVALID"})
                            # The final check compares with the config the identity was confirmed for.
                            self.assertEqual(last, "REMOTE_RENEWAL_CONFLICT")

        asyncio.run(exercise())

    def test_standalone_approved_handoff_is_rejected_by_remote_tool_before_transport(self):
        from babojubus.hub.dispatcher_mcp import dispatcher_server

        standalone_dir = self.root / "handoff"
        standalone_dir.mkdir(mode=0o700)
        os.chmod(standalone_dir, 0o700)
        config_path = standalone_dir / "config.json"
        _write_config(config_path, {"workers": {"dot": {}}})
        work, task_path = make_work(standalone_dir, "work", make_task("handoff"))
        created = create_manifest(
            work, cli=sys.executable, config=str(config_path),
            batch_id="b", worker="dot", channel="none", tasks=[task_path],
        )
        dry = _run_cli(
            config_path, "submit", "b", "--worker", "dot", "--channel", "none",
            "--cli", sys.executable, "--work", str(work),
            "--approved-sha256", created["sha256"], "--dry-run",
        )
        self.assertEqual(dry.returncode, 0, dry.stderr)
        handoff = json.loads(dry.stdout)["send_args"]
        self.assertEqual(handoff["destination"]["kind"], "standalone")
        self.assertRegex(handoff["destination"]["identity"], r"^[0-9a-f]{64}$")
        self.assertNotIn(str(standalone_dir), json.dumps(handoff))

        _write_config(config_path, {
            "mode": "remote", "remote": {
                "origin": self.server.origin, "ca_file": str(self.root / "ca.crt"),
                "credential_file": "credential.json",
            },
        })
        remote_config = Config.load(config_path)
        _node_credential.persist_credential(
            remote_config, config_path, origin=self.server.origin,
            hub_id="hub_one", node_id="node_one", credential=_credential("W"),
            replacing=False,
        )
        destination = _node_credential.bound_destination(remote_config, config_path)
        dispatcher = RemoteDispatcher(remote_config, config_path, destination)
        self.server.requests.clear()

        async def exercise():
            async with Client(dispatcher_server(dispatcher), mode="legacy") as client:
                rejected = await client.call_tool("bridge_batch_send", handoff)
                self.assertTrue(rejected.is_error)
                self.assertIn("pinned remote destination", rejected.content[0].text)

        asyncio.run(exercise())
        self.assertEqual(self.server.requests, [])

    def test_follow_up_acknowledgments_require_operation_receipt_counts(self):
        def receipts(count):
            return [
                {"id": f"notice-{index + 1}", "state": "pending", "detail": None}
                for index in range(count)
            ]

        cases = (
            ("instruction", (1,), (0, 2), "update-1"),
            ("reassign", (1, 2), (0, 3), "move-1"),
        )

        async def exercise():
            for operation, valid_counts, invalid_counts, request_id in cases:
                for count in valid_counts:
                    with self.subTest(operation=operation, count=count):
                        document = {"notifications": receipts(count)}
                        dispatcher = self._answering(operation, document)
                        if operation == "instruction":
                            result = await dispatcher.add_instruction(
                                "b:1", request_id, "Check the change.",
                            )
                        else:
                            result = await dispatcher.reassign_task("b:1", request_id, "other")
                        self.assertEqual(result["notifications"], receipts(count))
                for count in invalid_counts:
                    with self.subTest(operation=operation, invalid=count):
                        document = {"notifications": receipts(count)}
                        dispatcher = self._answering(operation, document)
                        with self.assertRaises(RemoteOutcomeUnknown) as caught:
                            if operation == "instruction":
                                await dispatcher.add_instruction(
                                    "b:1", request_id, "Check the change.",
                                )
                            else:
                                await dispatcher.reassign_task("b:1", request_id, "other")
                        self.assertEqual(caught.exception.code, "REMOTE_OUTCOME_UNKNOWN")
                        self.assertIn(request_id, str(caught.exception))

        asyncio.run(exercise())

    def test_reassign_receipts_must_have_distinct_notice_ids(self):
        receipt = {"id": "notice-1", "state": "pending", "detail": None}
        document = {"notifications": [receipt, receipt]}

        async def exercise():
            dispatcher = self._answering("reassign", document)
            with self.assertRaises(RemoteOutcomeUnknown) as caught:
                await dispatcher.reassign_task("b:1", "move-dup", "other")
            self.assertEqual(caught.exception.code, "REMOTE_OUTCOME_UNKNOWN")
            self.assertIn("move-dup", str(caught.exception))

        asyncio.run(exercise())

    def test_unencodable_mutation_acknowledgments_keep_outcome_unknown_id(self):
        bad_receipts = (
            {"id": "\ud800", "state": "pending", "detail": None},
            {"id": "notice-1", "state": "pending", "detail": "bad\ud800"},
        )

        async def exercise():
            for receipt in bad_receipts:
                cases = (
                    (
                        "submit", {"batch_id": "b", "notification": receipt},
                        lambda dispatcher: dispatcher.batch_send("b", "dot", [make_task("client")], channel="none"),
                        "batch b",
                    ),
                    (
                        "ring", receipt,
                        lambda dispatcher: dispatcher.ring_doorbell("b", "dot", "remind-1", channel="none"),
                        "remind-1",
                    ),
                    (
                        "instruction", {"notifications": [receipt]},
                        lambda dispatcher: dispatcher.add_instruction("b:1", "change-1", "Check."),
                        "change-1",
                    ),
                    (
                        "reassign", {"notifications": [receipt]},
                        lambda dispatcher: dispatcher.reassign_task("b:1", "move-1", "other"),
                        "move-1",
                    ),
                )
                for operation, document, call, expected in cases:
                    with self.subTest(expected=expected):
                        dispatcher = self._answering(operation, document)
                        with self.assertRaises(RemoteOutcomeUnknown) as caught:
                            await call(dispatcher)
                        self.assertEqual(caught.exception.code, "REMOTE_OUTCOME_UNKNOWN")
                        self.assertIn(expected, str(caught.exception))

        asyncio.run(exercise())

    def test_notice_detail_contract_matches_receipt_status_and_attempt(self):
        missing = object()
        cases = (
            ("null", None, True),
            ("empty", "", True),
            ("1024 characters", "가" * 1024, True),
            ("1025 characters", "가" * 1025, False),
            ("missing key", missing, False),
        )
        for label, detail, valid in cases:
            fields = {} if detail is missing else {"detail": detail}
            receipt = {"id": "notice-1", "state": "failed", **fields}
            with self.subTest(source="receipt", detail=label):
                dispatcher = self._answering("ring", receipt)
                call = dispatcher.ring_doorbell("b", "dot", "ring-1", channel="none")
                if valid:
                    self.assertEqual(asyncio.run(call), receipt)
                else:
                    with self.assertRaises(RemoteOutcomeUnknown):
                        asyncio.run(call)

            for source in ("notification", "attempt"):
                with self.subTest(source=source, detail=label):
                    notification = {
                        "id": "notice-1", "worker": "dot", "kind": "new", "task": "b:1",
                        "state": "failed", "updated_at": 1, "detail": None,
                        "attempts": [{
                            "transport": "smtp", "state": "failed", "updated_at": 1, "detail": None,
                        }],
                    }
                    record = notification if source == "notification" else notification["attempts"][0]
                    del record["detail"]
                    record.update(fields)
                    document = {
                        "batch_id": "b", "notifications": [notification],
                        "tasks": [{
                            "task_id": "b:1", "worker": "dot", "state": "queued", "revision": 1,
                            "claimed_at": None, "lease_until": None, "progress": None, "result": None,
                        }],
                    }
                    dispatcher = self._answering("status", document)
                    if valid:
                        self.assertEqual(dispatcher.batch_status("b"), status_without_review(document))
                    else:
                        with self.assertRaises(PublicBridgeError) as caught:
                            dispatcher.batch_status("b")
                        self.assertEqual(caught.exception.code, "REMOTE_HUB_ERROR")

    def test_status_projection_validates_projected_text_and_progress_contract(self):
        result = make_result("text").model_dump(mode="json")

        def status_document(
            *, task_id="b:1", state="queued", progress=None, task_result=None, notification=None,
        ):
            return {
                "batch_id": "b",
                "tasks": [{
                    "task_id": task_id, "worker": "dot", "state": state, "revision": 1,
                    "claimed_at": None, "lease_until": None, "progress": progress,
                    "result": task_result,
                }],
                "notifications": [] if notification is None else [notification],
            }

        def notification(ident="notice-1", detail=None, attempt_detail=None):
            return {
                "id": ident, "worker": "dot", "kind": "new", "task": "b:1", "state": "failed",
                "detail": detail, "updated_at": 1,
                "attempts": [{
                    "transport": "mcp-events", "state": "failed",
                    "detail": attempt_detail, "updated_at": 1,
                }],
            }

        multiline = status_document(progress="line one\nline two")
        dispatcher = self._answering("status", multiline)
        self.assertEqual(dispatcher.batch_status("b"), status_without_review(multiline))

        invalid = (
            status_document(progress="bad\ud800"),
            status_document(progress="x" * 16001),
            status_document(task_id="b:1\ud800"),
            status_document(state="completed", task_result={**result, "body": "bad\ud800"}),
            status_document(state="completed", task_result={**result, "run_reference": "run\ud800"}),
            status_document(notification=notification(ident="notice\ud800")),
            status_document(notification=notification(detail="detail\ud800")),
            status_document(notification=notification(attempt_detail="attempt\ud800")),
        )
        for index, document in enumerate(invalid):
            with self.subTest(index=index):
                dispatcher = self._answering("status", document)
                with self.assertRaises(PublicBridgeError) as caught:
                    dispatcher.batch_status("b", wait=1)
                self.assertEqual(caught.exception.code, "REMOTE_HUB_ERROR")

    def test_status_wait_asks_the_same_hub_until_every_task_is_terminal(self):
        def status_document(*tasks):
            return {
                "batch_id": "b",
                "tasks": [{
                    "task_id": f"b:{index}", "worker": "dot", "state": state, "revision": 1,
                    "claimed_at": None, "lease_until": None, "progress": None, "result": result,
                } for index, (state, result) in enumerate(tasks, 1)],
                "notifications": [],
            }

        completed = ("completed", make_result("wait").model_dump(mode="json"))
        finished = status_document(completed, ("expired", None))
        replies = iter((
            status_document(("queued", None), ("queued", None)),
            status_document(completed, ("claimed", None)),
            finished,
        ))

        def answer():
            self.server.reply = 200, next(replies), []

        clock = PollClock(self)
        clock.on_wake = answer
        self.server.mode = "scripted"
        answer()
        # Only the real work call shows that every poll asks the original Hub and node for status.
        dispatcher = RemoteDispatcher(self.config, self.config_path, self.destination)
        self.assertEqual(dispatcher.batch_status("b", wait=60), status_without_review(finished))
        self.assertEqual(clock.wakes, [2, 4])
        self.assertEqual(
            [(path, json.loads(body)) for method, path, _, body in self.server.requests if method == "POST"],
            [("/hub/v1/work/status", {"batch_id": "b", "destination": self.destination.public()})] * 3,
        )

    def test_status_wait_never_follows_a_changed_node_identity(self):
        self.server.mode = "v1_ok"
        dispatcher = RemoteDispatcher(self.config, self.config_path, self.destination)
        clock = PollClock(self)
        clock.on_wake = lambda: _node_credential.persist_credential(
            self.config, self.config_path, origin=self.server.origin,
            hub_id="hub_one", node_id="node_two", credential=_credential("X"),
            replacing=True,
        )
        with self.assertRaises(PublicBridgeError) as caught:
            dispatcher.batch_status("b", wait=5)
        self.assertEqual((caught.exception.code, clock.wakes), ("REMOTE_DESTINATION_MISMATCH", [2]))
        self.assertEqual(
            [request[:2] for request in self.server.requests],
            [("GET", "/hub/v1/nodes/whoami"), ("POST", "/hub/v1/work/status")],
        )

    def test_status_wait_ends_at_the_first_invalid_reply(self):
        queued = WorkProtocolFixtureTests.status_document
        invalid = {**queued, "batch_id": "other"}
        for replies, wakes in (((invalid,), []), ((queued, invalid), [2])):
            with self.subTest(replies=len(replies)):
                clock = PollClock(self)
                with self.assertRaises(PublicBridgeError) as caught:
                    self._answering("status", *replies).batch_status("b", wait=5)
                self.assertEqual((caught.exception.code, clock.wakes), ("REMOTE_HUB_ERROR", wakes))

    def test_status_reads_once_when_the_first_read_leaves_no_time(self):
        queued = WorkProtocolFixtureTests.status_document
        for wait, read_seconds in ((0, 0), (5, 6)):
            with self.subTest(wait=wait):
                clock, script = PollClock(self), ScriptedWorkCall("status", queued)

                def call(operation, body):
                    clock.now += read_seconds
                    return script(operation, body)

                dispatcher = RemoteDispatcher(self.config, self.config_path, self.destination, work_call=call)
                self.assertEqual(dispatcher.batch_status("b", wait=wait), status_without_review(queued))
                self.assertEqual(clock.wakes, [])

    def test_status_checks_wait_before_batch_id_without_asking_the_hub(self):
        dispatcher = self._answering("status")
        for batch_id in (None, "not a batch"):
            for wait in (True, 1.5, -1):
                with self.subTest(batch_id=batch_id, wait=wait):
                    with self.assertRaisesRegex(BridgeRejection, "positive number"):
                        dispatcher.batch_status(batch_id, wait=wait)
            with self.subTest(batch_id=batch_id), self.assertRaises(BridgeRejection):
                dispatcher.batch_status(batch_id, wait=1)

    def test_status_projection_enforces_hub_cardinality_limits(self):
        from babojubus.core._hub_status import HUB_STATUS_ATTEMPT_LIMIT, HUB_STATUS_NOTIFICATION_LIMIT

        def notification(attempts, ident="notice-1"):
            return {
                "id": ident, "worker": "dot", "kind": "new", "task": "b:1",
                "state": "failed", "detail": None, "updated_at": 1,
                "attempts": [{
                    "transport": "mcp-events", "state": "failed", "detail": None, "updated_at": 1,
                }] * attempts,
            }

        def status_document(notifications):
            return {
                "batch_id": "b",
                "tasks": [{
                    "task_id": "b:1", "worker": "dot", "state": "queued", "revision": 1,
                    "claimed_at": None, "lease_until": None, "progress": None, "result": None,
                }],
                "notifications": notifications,
            }

        valid = (
            status_document([
                notification(0, f"notice-{index}")
                for index in range(HUB_STATUS_NOTIFICATION_LIMIT)
            ]),
            status_document([notification(HUB_STATUS_ATTEMPT_LIMIT)]),
        )
        for document in valid:
            with self.subTest(valid=True):
                dispatcher = self._answering("status", document)
                self.assertEqual(dispatcher.batch_status("b"), status_without_review(document))
        invalid = (
            status_document([
                notification(0, f"notice-{index}")
                for index in range(HUB_STATUS_NOTIFICATION_LIMIT + 1)
            ]),
            status_document([notification(HUB_STATUS_ATTEMPT_LIMIT + 1)]),
        )
        for document in invalid:
            with self.subTest(valid=False):
                dispatcher = self._answering("status", document)
                with self.assertRaises(PublicBridgeError) as caught:
                    dispatcher.batch_status("b", wait=1)
                self.assertEqual(caught.exception.code, "REMOTE_HUB_ERROR")

    def test_status_projection_rejects_duplicate_task_ids_before_terminal_state(self):
        task = {
            "task_id": "b:1", "worker": "dot", "state": "completed", "revision": 1,
            "claimed_at": None, "lease_until": None, "progress": None,
            "result": make_result("duplicate").model_dump(mode="json"),
        }
        document = {"batch_id": "b", "tasks": [task, task], "notifications": []}
        dispatcher = self._answering("status", document)
        with self.assertRaises(PublicBridgeError) as caught:
            dispatcher.batch_status("b", wait=1)
        self.assertEqual(caught.exception.code, "REMOTE_HUB_ERROR")

    def test_status_projection_requires_distinct_notice_ids_and_listed_task_references(self):
        def status_document(notifications):
            return {
                "batch_id": "b",
                "tasks": [{
                    "task_id": "b:1", "worker": "dot", "state": "queued", "revision": 1,
                    "claimed_at": None, "lease_until": None, "progress": None, "result": None,
                }],
                "notifications": notifications,
            }

        def notification(ident, task):
            return {
                "id": ident, "worker": "dot", "kind": "new", "task": task,
                "state": "failed", "detail": None, "updated_at": 1, "attempts": [],
            }

        valid = status_document([notification("notice-1", None), notification("notice-2", "b:1")])
        dispatcher = self._answering("status", valid)
        self.assertEqual(dispatcher.batch_status("b"), status_without_review(valid))
        invalid = (
            status_document([notification("notice-1", "b:1"), notification("notice-1", None)]),
            status_document([notification("notice-1", "b:2")]),
        )
        for document in invalid:
            with self.subTest(document=document):
                dispatcher = self._answering("status", document)
                with self.assertRaises(PublicBridgeError) as caught:
                    dispatcher.batch_status("b", wait=1)
                self.assertEqual(caught.exception.code, "REMOTE_HUB_ERROR")

    def test_status_projection_validates_terminal_result_and_outcome(self):
        results = {
            "completed": make_result("status").model_dump(mode="json"),
            "unverified": {"outcome": "unverified", "body": "Answer without evidence."},
            "blocked": {"outcome": "blocked", "body": "No answer available."},
        }

        def status_document(state: str, result):
            return {
                "batch_id": "b",
                "tasks": [{
                    "task_id": "b:1", "worker": "dot", "state": state, "revision": 1,
                    "claimed_at": None, "lease_until": None, "progress": None, "result": result,
                }],
                "notifications": [],
            }

        for state in ("completed", "unverified", "blocked"):
            with self.subTest(valid=state):
                document = status_document(state, results[state])
                dispatcher = self._answering("status", document)
                self.assertEqual(dispatcher.batch_status("b"), status_without_review(document))
        for state in ("queued", "claimed", "expired"):
            with self.subTest(nonterminal_null=state):
                document = status_document(state, None)
                dispatcher = self._answering("status", document)
                self.assertEqual(dispatcher.batch_status("b"), status_without_review(document))
            with self.subTest(nonterminal_result=state):
                document = status_document(state, results["completed"])
                dispatcher = self._answering("status", document)
                with self.assertRaises(PublicBridgeError) as caught:
                    dispatcher.batch_status("b", wait=1)
                self.assertEqual(caught.exception.code, "REMOTE_HUB_ERROR")

        invalid_results = (
            ("completed", None),
            ("completed", {**results["completed"], "outcome": "unverified"}),
            ("unverified", results["completed"]),
            ("blocked", {**results["blocked"], "body": ""}),
            ("completed", {**results["completed"], "unexpected": True}),
            ("completed", {**results["completed"], "body": " " + results["completed"]["body"] + " "}),
            ("completed", {
                **results["completed"],
                "run_reference": " " + results["completed"]["run_reference"] + " ",
            }),
        )
        for state, result in invalid_results:
            with self.subTest(invalid=(state, result)):
                document = status_document(state, result)
                dispatcher = self._answering("status", document)
                with self.assertRaises(PublicBridgeError) as caught:
                    dispatcher.batch_status("b", wait=1)
                self.assertEqual(caught.exception.code, "REMOTE_HUB_ERROR")

    def test_completed_status_projection_requires_execution_evidence(self):
        completed = make_result("evidence").model_dump(mode="json")
        for field in ("model", "effort", "run_reference"):
            with self.subTest(missing=field):
                result = {key: value for key, value in completed.items() if key != field}
                self.assertTrue(result["body"])
                document = {
                    "batch_id": "b",
                    "tasks": [{
                        "task_id": "b:1", "worker": "dot", "state": "completed", "revision": 1,
                        "claimed_at": None, "lease_until": None, "progress": None, "result": result,
                    }],
                    "notifications": [],
                }
                dispatcher = self._answering("status", document)
                with self.assertRaises(PublicBridgeError) as caught:
                    dispatcher.batch_status("b", wait=1)
                self.assertEqual(caught.exception.code, "REMOTE_HUB_ERROR")

    def test_bounded_status_fits_worst_case_valid_projection(self):
        from babojubus.core._hub_status import HUB_STATUS_ATTEMPT_LIMIT, HUB_STATUS_NOTIFICATION_LIMIT

        text = "\U0001f600" * 256
        detail = "\U0001f600" * 1024
        result = {
            "outcome": "completed", "body": "\x00" * 100000,
            "model": "m" * 128, "effort": "e" * 32, "run_reference": "\U0001f600" * 500,
        }
        tasks = [{
            "task_id": text[:-2] + f"{index:02d}", "worker": text, "state": "completed", "revision": 1,
            "claimed_at": 1, "lease_until": 1, "progress": "\x00" * 16000, "result": result,
        } for index in range(6)]
        attempts = [{
            "transport": "mcp-events", "state": "failed", "detail": detail, "updated_at": 1,
        } for _ in range(HUB_STATUS_ATTEMPT_LIMIT)]
        notifications = [{
            "id": text[:-2] + f"{index:02d}", "worker": text, "kind": text,
            "task": tasks[index % len(tasks)]["task_id"], "state": "disabled",
            "detail": detail, "updated_at": 1, "attempts": attempts,
        } for index in range(HUB_STATUS_NOTIFICATION_LIMIT)]
        batch_id = "b" * 80
        document = {"batch_id": batch_id, "tasks": tasks, "notifications": notifications}
        review = {"flagged": True, "generation": MAX_GENERATION, "epoch": "f" * 32}
        document = {
            **document, "review_support": "available", "tasks": [{**task, "review": review} for task in tasks],
        }
        dispatcher = self._answering("status", document)
        self.assertEqual(dispatcher.batch_status(batch_id), document)
        self.assertLess(
            len(json.dumps(document, ensure_ascii=False, separators=(",", ":")).encode("utf-8")),
            MAX_WORK_RESPONSE_BYTES,
        )

    def test_reloaded_config_rejects_ambiguous_keys_before_sending(self):
        dispatcher = runtime.select_dispatcher(
            self.config, config_path=self.config_path, expected_destination=self.destination,
        )
        _write_private(self.config_path, (
            '{"mode":"remote","mode":"remote","remote":' + json.dumps({
                "origin": self.server.origin, "ca_file": "ca.crt",
                "credential_file": "credential.json",
            }) + "}"
        ))
        self.server.requests.clear()
        with self.assertRaises(BridgeError) as caught:
            asyncio.run(dispatcher.batch_send("b", "dot", [make_task("client")], channel="none"))
        self.assertEqual(caught.exception.code, "CONFIG_INVALID")
        self.assertIn("duplicate keys", str(caught.exception.__cause__))
        self.assertEqual(self.server.requests, [])

    def test_reloaded_config_reference_pins_destination_and_mode(self):
        dispatcher = runtime.select_dispatcher(
            self.config, config_path=self.config_path, expected_destination=self.destination,
        )
        self._write_remote_config("ca.crt", "alternate.json")
        alternate = Config.load(self.config_path)
        _node_credential.persist_credential(
            alternate, self.config_path, origin=self.server.origin,
            hub_id="hub_one", node_id="node_two", credential=_credential("X"),
            replacing=False,
        )
        self.server.requests.clear()
        with self.assertRaises(PublicBridgeError) as caught:
            asyncio.run(dispatcher.batch_send("b", "dot", [make_task("client")], channel="none"))
        self.assertEqual(caught.exception.code, "REMOTE_DESTINATION_MISMATCH")
        self.assertEqual(self.server.requests, [])

        _node_credential.persist_credential(
            alternate, self.config_path, origin=self.server.origin,
            hub_id="hub_one", node_id="node_one", credential=_credential("R"),
            replacing=True,
        )
        sent = asyncio.run(dispatcher.batch_send("b", "dot", [make_task("client")], channel="none"))
        self.assertEqual(sent["batch_id"], "b")
        self.assertEqual([request[0] for request in self.server.requests], ["GET", "POST"])
        self.assertEqual(
            self.server.requests[-1][2]["Authorization"], f"Bearer {_credential('R')}",
        )

        self.server.requests.clear()
        _write_config(self.config_path, {"workers": {"dot": {}}})
        with self.assertRaises(BridgeError) as caught:
            asyncio.run(dispatcher.batch_send("b", "dot", [make_task("client")], channel="none"))
        self.assertEqual(caught.exception.code, "REMOTE_MODE_REQUIRED")
        self.assertEqual(self.server.requests, [])

    def test_auth_tls_and_changed_same_path_destination_send_no_work(self):
        self.server.mode = "auth_reject"
        with self.assertRaises(PublicBridgeError) as caught:
            remote.work_call(
                self.config, self.config_path, self.destination, "submit", self.body,
            )
        self.assertEqual(caught.exception.code, "REMOTE_AUTH_REJECTED")
        self.assertEqual([request[0] for request in self.server.requests], ["GET"])

        self.server.mode = "ok"
        self.server.requests.clear()
        self._write_remote_config("other-ca.crt")
        wrong_ca = Config.load(self.config_path)
        with self.assertRaises(PublicBridgeError) as caught:
            remote.work_call(
                wrong_ca, self.config_path, self.destination, "submit", self.body,
            )
        self.assertEqual(caught.exception.code, "REMOTE_TLS_UNVERIFIED")
        self.assertEqual(self.server.requests, [])

        self._write_remote_config("ca.crt")
        good = Config.load(self.config_path)
        _node_credential.persist_credential(
            good, self.config_path, origin=self.server.origin,
            hub_id="hub_one", node_id="node_one", credential=_credential("W"),
            replacing=True,
        )
        dispatcher = runtime.select_dispatcher(
            good, config_path=self.config_path, expected_destination=self.destination,
        )
        # Changing the enrolled identity at the same credential path never redirects work.
        _node_credential.persist_credential(
            good, self.config_path, origin=self.server.origin,
            hub_id="hub_one", node_id="node_two", credential=_credential("X"),
            replacing=True,
        )
        with self.assertRaises(PublicBridgeError) as caught:
            asyncio.run(dispatcher.batch_send("b", "dot", [make_task("client")], channel="none"))
        self.assertEqual(caught.exception.code, "REMOTE_DESTINATION_MISMATCH")
        self.assertEqual(self.server.requests, [])

    def test_renewed_node_rejects_untrusted_redirect_alternate_and_outage_with_zero_work(self):
        hub = _LocalTlsHub(self.root / "renewed-hub").start()
        self.addCleanup(hub.stop)
        node_dir = self.root / "renewed-node"
        node_dir.mkdir(mode=0o700)
        os.chmod(node_dir, 0o700)
        config_path = node_dir / "config.json"
        credential_path = node_dir / "credential.json"
        _write_config(config_path, {"mode": "remote", "remote": {
            "origin": hub.origin, "ca_file": str(hub.ca_cert),
            "credential_file": "credential.json",
        }})
        connected = remote.connect(Config.load(config_path), config_path, hub.invite())
        self.assertTrue(connected["server_confirmed"])
        destination = _node_credential.bound_destination(Config.load(config_path), config_path)
        upgraded = _remote_identity.ensure_remote_identity(config_path, destination, maintain=True)
        self.assertEqual(
            (upgraded.generation, upgraded.lease, upgraded.renewed), (2, "fresh", True),
        )
        managed_secret = _node_credential.read_credential(Config.load(config_path), config_path).credential
        hub.now += 61 * 86400
        renewed = _remote_identity.ensure_remote_identity(config_path, destination, maintain=True)
        self.assertEqual(
            (renewed.generation, renewed.lease, renewed.renewed), (3, "fresh", True),
        )
        renewed_secret = _node_credential.read_credential(Config.load(config_path), config_path).credential
        self.assertNotEqual(renewed_secret, managed_secret)
        ready = _renewal_state.read_renewal_state(
            credential_path, config=_node_credential.bound_config_path(config_path),
            origin=hub.origin,
        )
        self.assertIsInstance(ready, _renewal_state.RenewalReady)
        self.assertEqual(ready.generation, 3)

        hub_id = connected["hub_id"]
        node_id = connected["node_id"]
        recording_tls = self._start_recording_endpoint(tls=True)
        recording_plain = self._start_recording_endpoint(tls=False)
        redirector = self._start_recording_endpoint(tls=True, mode="get_redirect")
        redirector.redirect_to = recording_plain.origin + "/hub/v1/work/submit"
        hub_mismatch = self._start_recording_endpoint(tls=True, mode="hub_mismatch")
        hub_mismatch.node_id = node_id
        node_mismatch = self._start_recording_endpoint(tls=True, mode="node_mismatch")
        node_mismatch.hub_id = hub_id
        endpoints = (
            recording_tls, recording_plain, redirector, hub_mismatch, node_mismatch,
        )
        batch = admit_batch("renewed", [make_task("renewed")])
        body = {
            "batch_id": "renewed", "worker": "dot", "channel": "none",
            "tasks": list(batch.payloads),
        }
        original_config = config_path.read_bytes()

        def reset_recordings():
            for endpoint in endpoints:
                endpoint.requests.clear()

        def assert_no_work_bodies():
            for endpoint in endpoints:
                for method, path, headers, raw in endpoint.requests:
                    self.assertEqual(
                        raw, b"", f"Work body reached {endpoint.origin}{path}",
                    )

        def assert_no_recorded_requests():
            for endpoint in endpoints:
                self.assertEqual(endpoint.requests, [], endpoint.origin)

        variant_dirs = []

        def make_variant(
            name, *, config_origin, credential_origin=None, ca_file=None,
            hub_value=hub_id, node_value=node_id,
        ):
            directory = self.root / f"variant-{name}"
            directory.mkdir(mode=0o700)
            os.chmod(directory, 0o700)
            variant_dirs.append(directory)
            path = directory / "config.json"
            _write_config(path, {"mode": "remote", "remote": {
                "origin": config_origin,
                "ca_file": str(self.root / "ca.crt" if ca_file is None else ca_file),
                "credential_file": "credential.json",
            }})
            config = Config.load(path)
            credential_origin = config_origin if credential_origin is None else credential_origin
            _node_credential.persist_credential(
                config, path, origin=credential_origin, hub_id=hub_value,
                node_id=node_value, credential=renewed_secret, replacing=False,
            )
            expected = Remote(credential_origin, hub_value, node_value, PROTOCOL_VERSION)
            return config, path, expected, directory

        # An untrusted certificate sends nothing to any endpoint.
        reset_recordings()
        config, path, expected, _ = make_variant(
            "untrusted", config_origin=recording_tls.origin,
            ca_file=self.root / "other-ca.crt",
        )
        with self.assertRaises(PublicBridgeError) as caught:
            remote.work_call(config, path, expected, "submit", body)
        self.assertEqual(caught.exception.code, "REMOTE_TLS_UNVERIFIED")
        self.assertIn("no work was sent", str(caught.exception).lower())
        self.assertNotIn(renewed_secret, str(caught.exception))
        assert_no_recorded_requests()

        # A TLS redirect is not followed to another listener or plain HTTP.
        reset_recordings()
        config, path, expected, _ = make_variant("redirect", config_origin=redirector.origin)
        with self.assertRaises(PublicBridgeError) as caught:
            remote.work_call(config, path, expected, "submit", body)
        self.assertEqual(caught.exception.code, "REMOTE_REDIRECTED")
        self.assertIn("no work was sent", str(caught.exception).lower())
        self.assertNotIn(renewed_secret, str(caught.exception))
        assert_no_work_bodies()
        self.assertEqual([request[0] for request in redirector.requests], ["GET"])
        self.assertEqual(recording_plain.requests, [])
        self.assertEqual(recording_tls.requests, [])
        self.assertEqual(hub_mismatch.requests, [])
        self.assertEqual(node_mismatch.requests, [])

        # Another origin, Hub ID or node ID cannot receive work.
        reset_recordings()
        config, path, _, _ = make_variant(
            "other-origin", config_origin=recording_tls.origin,
        )
        with self.assertRaises(PublicBridgeError) as caught:
            remote.work_call(
                config, path, Remote(hub.origin, hub_id, node_id, PROTOCOL_VERSION),
                "submit", body,
            )
        self.assertEqual(caught.exception.code, "REMOTE_DESTINATION_MISMATCH")
        self.assertIn("no work was sent", str(caught.exception).lower())
        self.assertNotIn(renewed_secret, str(caught.exception))
        assert_no_recorded_requests()

        for name, endpoint in (("hub-id", hub_mismatch), ("node-id", node_mismatch)):
            with self.subTest(case=name):
                reset_recordings()
                config, path, expected, _ = make_variant(
                    name, config_origin=endpoint.origin,
                )
                with self.assertRaises(PublicBridgeError) as caught:
                    remote.work_call(config, path, expected, "submit", body)
                self.assertEqual(caught.exception.code, "REMOTE_IDENTITY_MISMATCH")
                self.assertIn("no work was sent", str(caught.exception).lower())
                self.assertNotIn(renewed_secret, str(caught.exception))
                assert_no_work_bodies()
                self.assertEqual(len(endpoint.requests), 1)
                self.assertEqual(endpoint.requests[0][0], "GET")
                for other_endpoint in endpoints:
                    if other_endpoint is not endpoint:
                        self.assertEqual(
                            other_endpoint.requests, [], other_endpoint.origin,
                        )

        # Another mode or credential path cannot fall back to local storage.
        reset_recordings()
        try:
            _write_config(config_path, {
                "mode": "standalone", "database": "created.sqlite3",
                "workers": {"dot": {}},
            })
            with self.assertRaises(BridgeError) as caught:
                remote.work_call(
                    Config.load(config_path), config_path, destination, "submit", body,
                )
            self.assertEqual(caught.exception.code, "REMOTE_MODE_REQUIRED")
            self.assertFalse((node_dir / "created.sqlite3").exists())

            existing_database = node_dir / "existing.sqlite3"
            existing_database.write_bytes(b"standalone-database-sentinel")
            try:
                _write_config(config_path, {
                    "mode": "standalone", "database": "existing.sqlite3",
                    "workers": {"dot": {}},
                })
                with self.assertRaises(BridgeError) as caught:
                    remote.work_call(
                        Config.load(config_path), config_path, destination, "submit", body,
                    )
                self.assertEqual(caught.exception.code, "REMOTE_MODE_REQUIRED")
                self.assertEqual(
                    existing_database.read_bytes(), b"standalone-database-sentinel",
                )
            finally:
                existing_database.unlink()
        finally:
            config_path.write_bytes(original_config)
        assert_no_recorded_requests()

        try:
            _write_config(config_path, {"mode": "remote", "remote": {
                "origin": hub.origin, "ca_file": str(hub.ca_cert),
                "credential_file": "alternate-credential.json",
            }})
            alternate_config = Config.load(config_path)
            _node_credential.persist_credential(
                alternate_config, config_path, origin=hub.origin,
                hub_id=hub_id, node_id="node_other", credential=renewed_secret,
                replacing=False,
            )
            with self.assertRaises(PublicBridgeError) as caught:
                remote.work_call(
                    alternate_config, config_path, destination, "submit", body,
                )
            self.assertEqual(caught.exception.code, "REMOTE_DESTINATION_MISMATCH")
            self.assertIn("no work was sent", str(caught.exception).lower())
            self.assertNotIn(renewed_secret, str(caught.exception))
        finally:
            config_path.write_bytes(original_config)
        assert_no_recorded_requests()
        self.assertFalse((node_dir / "state.sqlite3").exists())

        # A pending candidate is never sent to an unapproved or untrusted endpoint.
        hub.now += 61 * 86400
        with patch.object(_remote_identity, "_resolve_intent_locked", side_effect=RuntimeError("cut after intent")):
            with self.assertRaises(RuntimeError):
                _remote_identity.ensure_remote_identity(config_path, destination, maintain=True)
        intent = _renewal_state.read_renewal_state(
            credential_path, config=_node_credential.bound_config_path(config_path),
            origin=hub.origin,
        )
        self.assertIsInstance(intent, _renewal_state.RenewalIntent)
        candidate = intent.candidate
        self.assertNotEqual(candidate, renewed_secret)
        primary_before = credential_path.read_bytes()

        reset_recordings()
        try:
            _write_config(config_path, {"mode": "remote", "remote": {
                "origin": hub.origin, "ca_file": str(self.root / "other-ca.crt"),
                "credential_file": "credential.json",
            }})
            with self.assertRaises(PublicBridgeError) as caught:
                _remote_identity.ensure_remote_identity(config_path, destination, maintain=True)
            self.assertEqual(caught.exception.code, "REMOTE_RENEWAL_PENDING")
            self.assertIn("no work was sent", str(caught.exception).lower())
            self.assertNotIn(candidate, str(caught.exception))
            self.assertNotIn(renewed_secret, str(caught.exception))
        finally:
            config_path.write_bytes(original_config)
        assert_no_recorded_requests()
        self.assertEqual(credential_path.read_bytes(), primary_before)
        self.assertEqual(
            _renewal_state.read_renewal_state(
                credential_path, config=_node_credential.bound_config_path(config_path),
                origin=hub.origin,
            ).candidate,
            candidate,
        )

        reset_recordings()
        try:
            _write_config(config_path, {"mode": "remote", "remote": {
                "origin": recording_tls.origin, "ca_file": str(hub.ca_cert),
                "credential_file": "credential.json",
            }})
            with self.assertRaises(PublicBridgeError) as caught:
                _remote_identity.ensure_remote_identity(config_path, destination, maintain=True)
            self.assertIn(
                caught.exception.code,
                ("REMOTE_DISPATCH_UNAVAILABLE", "REMOTE_DESTINATION_MISMATCH"),
            )
            self.assertIn("no work was sent", str(caught.exception).lower())
            self.assertNotIn(candidate, str(caught.exception))
            self.assertNotIn(renewed_secret, str(caught.exception))
        finally:
            config_path.write_bytes(original_config)
        assert_no_recorded_requests()
        self.assertEqual(credential_path.read_bytes(), primary_before)

        # An outage falls back to no other listener, plain HTTP or local database.
        outage_config, outage_path, outage_destination, outage_dir = make_variant(
            "outage", config_origin=hub.origin, ca_file=hub.ca_cert,
        )
        hub.stop()
        reset_recordings()
        with self.assertRaises(PublicBridgeError) as caught:
            remote.work_call(outage_config, outage_path, outage_destination, "submit", body)
        self.assertEqual(caught.exception.code, "REMOTE_UNREACHABLE")
        self.assertIn("no work was sent", str(caught.exception).lower())
        self.assertNotIn(renewed_secret, str(caught.exception))
        assert_no_recorded_requests()
        self.assertEqual(list(outage_dir.glob("*.sqlite3")), [])
        self.assertFalse((outage_dir / "state.sqlite3").exists())
        for directory in [node_dir, *variant_dirs]:
            self.assertEqual(list(directory.glob("*.sqlite3")), [], str(directory))
        self.assertEqual(credential_path.read_bytes(), primary_before)


# Failure containment, not a product latency requirement.
_SHUTDOWN_PROBE_LIMIT = 90


class HubDeliveryLifecycleTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory())).resolve()
        os.chmod(self.root, 0o700)
        self.database = str(self.root / "hub.sqlite3")
        self.key = generate_hub_key(self.root / "hub.key")
        self.now = 10_000
        self.clock = lambda: self.now
        self.store = open_hub(self.database, key_source=self.root / "hub.key", clock=self.clock)
        self.config = Config(database=self.database, workers={"dot": {}, "other": {}})
        self.callback = ScriptedCallback()
        self.events = EventSubscriptions(self.store, clock=self.clock, callback=self.callback)
        self.doorbell = self.make_doorbell(self.store, self.events, self.callback)
        self.queue = HubQueue(self.store, "node-a", clock=self.clock)

    def make_doorbell(self, store, events, callback):
        return Doorbell(store, self.config, clock=self.clock, events=events)

    async def subscribe(self):
        await self.events.subscribe("dot", url=URL, secret=signing_secret())
        self.callback.calls.clear()

    def open_reopened(self):
        store = open_hub(self.database, key_source=self.root / "hub.key", clock=self.clock)
        callback = ScriptedCallback()
        events = EventSubscriptions(store, clock=self.clock, callback=callback)
        return store, HubQueue(store, "node-a", clock=self.clock), self.make_doorbell(
            store, events, callback,
        ), callback

    def recovery(self, *, store=None, doorbell=None, config=None, scanner=None):
        return HubDelivery(
            self.store if store is None else store,
            self.doorbell if doorbell is None else doorbell,
            config, clock=self.clock, scanner=scanner,
        )

    def test_wake_immediately_before_shutdown_returns(self):
        # The child fixture creates its own SQLite database inside our temp tree.
        env = dict(os.environ, TMPDIR=str(self.root), TMP=str(self.root),
                   TEMP=str(self.root))
        command = [
            sys.executable, "-B", "-c",
            "import sys, unittest; sys.path.insert(0, 'tests'); "
            "unittest.main(module=None)",
            "test_hub_remote.HubDeliveryLifecycleTests.exercise_wake_then_exit",
        ]
        try:
            child = subprocess.run(
                command, cwd=Path(__file__).resolve().parents[1], env=env,
                stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                timeout=_SHUTDOWN_PROBE_LIMIT,
            )
        except subprocess.TimeoutExpired as error:
            stage = (error.stdout or b"").decode(errors="replace")
            self.fail(f"Hub wake/stop probe did not finish. Child output:\n{stage}")
        output = child.stdout.decode(errors="replace")
        self.assertEqual(child.returncode, 0, output)
        self.assertIn("Hub shutdown returned", output)  # A skipped probe isn't a pass.

    async def exercise_wake_then_exit(self):
        delivery = self.recovery()
        parked = asyncio.Event()
        wait = delivery._wake_event.wait

        async def observed_wait():
            parked.set()
            return await wait()

        # A periodic wake must not create the interleaving we intend to control.
        with patch("babojubus.notify.hub_delivery._HUB_DRAIN_INTERVAL",
                   2 * _SHUTDOWN_PROBE_LIMIT), \
             patch.object(delivery._wake_event, "wait", new=observed_wait):
            async with delivery.running():
                await parked.wait()
                print("Idle wait armed; waking and leaving", flush=True)
                delivery.wake()
            print("Hub shutdown returned", flush=True)

    async def test_removed_worker_cannot_starve_later_notifications(self):
        await self.subscribe()
        self.callback.delivery = lambda *_: (202, b"")
        missing = [self.queue.enqueue(f"missing-{i}", "removed", [make_task("a")], "events")
                   for i in range(3)]
        valid = self.queue.enqueue("valid", "dot", [make_task("b")], "events")
        async with self.recovery().running():
            await wait_until(
                lambda: (
                    all(self.doorbell.notification_receipt(item)["state"] == "failed" for item in missing)
                    and self.doorbell.notification_receipt(valid)["state"] == "accepted"
                ),
                description="all removed-worker notices failed and the valid notice was accepted",
            )
        for item in missing:
            self.assertEqual(self.doorbell.notification_receipt(item)["state"], "failed")
        self.assertEqual(self.doorbell.notification_receipt(valid)["state"], "accepted")
        self.assertEqual(len(self.callback.calls), 1)

    async def test_hub_delivery_delivers_once_and_failed_notice_retries_only_on_fresh_ring(self):
        await self.subscribe()
        admitted = admit_batch("batch", [make_task("delivery")])
        notice = self.queue.enqueue_admitted(admitted, "dot", "events")
        self.assertEqual(self.doorbell.notification_receipt(notice)["state"], "pending")
        delivery = self.recovery()
        async with delivery.running():
            receipt = await wait_for_receipt(self.doorbell, notice, "accepted")
            self.assertEqual(receipt["state"], "accepted")
            self.assertEqual(len(self.callback.calls), 1)
            await asyncio.sleep(0.05)
            self.assertEqual(len(self.callback.calls), 1)

            # Failed delivery leaves the accepted batch available; replay does not resend.
            calls = 0

            def first_fails(*_):
                nonlocal calls
                calls += 1
                return (400, b"") if calls == 1 else (202, b"")

            self.callback.delivery = first_fails
            failed_id = self.queue.enqueue_admitted(admit_batch("failed", [make_task("retry")]), "dot", "events")
            delivery.wake()
            await wait_until(
                lambda: self.doorbell.notification_receipt(failed_id)["state"] in {"failed", "uncertain"},
                description="failed delivery classified as failed or uncertain",
            )
            failed_receipt = self.doorbell.notification_receipt(failed_id)
            self.assertIn(failed_receipt["state"], {"failed", "uncertain"})
            self.assertEqual(self.queue.status("failed")["tasks"][0]["state"], "queued")
            calls_after_failure = len(self.callback.calls)
            self.assertEqual(
                self.queue.enqueue_admitted(
                    admit_batch("failed", [make_task("retry")]), "dot", "events",
                ),
                failed_id,
            )
            delivery.wake()
            await asyncio.sleep(0.05)
            self.assertEqual(len(self.callback.calls), calls_after_failure)
            self.assertEqual(self.doorbell.notification_receipt(failed_id), failed_receipt)

            ring_id = self.queue.ring("failed", "dot", "ring-fresh", "events")
            self.assertNotEqual(ring_id, failed_id)
            delivery.wake()
            await wait_for_receipt(self.doorbell, ring_id, "accepted")
            self.assertEqual(len(self.callback.calls), calls_after_failure + 1)
            # Exact ring replay returns the existing notice and never sends it again.
            self.assertEqual(self.queue.ring("failed", "dot", "ring-fresh", "events"), ring_id)
            delivery.wake()
            await asyncio.sleep(0.05)
            self.assertEqual(len(self.callback.calls), calls_after_failure + 1)
            self.assertEqual(len(self.queue.status("failed")["notifications"]), 2)

    async def test_interrupted_started_attempt_is_never_resent_after_restart(self):
        await self.subscribe()
        admitted = admit_batch("interrupted", [make_task("interrupt")])
        notice = self.queue.enqueue_admitted(admitted, "dot", "events")

        def fail_finalize(_self, *args, **kwargs):
            raise RuntimeError("simulated crash after send")

        with patch.object(_notifications.Delivery, "_finalize", fail_finalize):
            with self.assertRaises(RuntimeError):
                await self.doorbell.deliver(notice)
        self.assertEqual(len(self.callback.calls), 1)
        self.assertEqual(self.doorbell.notification_receipt(notice)["state"], "sending")
        async with observe_recovery_passes(lanes=("ordinary",)) as wait_for_passes:
            async with self.recovery().running():
                await wait_for_passes()
                self.assertEqual(len(self.callback.calls), 1)
                self.assertEqual(
                    self.doorbell.notification_receipt(notice)["state"], "sending",
                )
                self.assertEqual(_attempt_count(self.store, notice), 1)

        reopened_store, reopened_queue, reopened_doorbell, reopened_callback = self.open_reopened()
        async with observe_recovery_passes(lanes=("ordinary",)) as wait_for_passes:
            async with self.recovery(store=reopened_store, doorbell=reopened_doorbell).running():
                await wait_for_passes()
                self.assertEqual(reopened_callback.calls, [])
                self.assertEqual(
                    reopened_doorbell.notification_receipt(notice)["state"], "sending",
                )
                self.assertEqual(_attempt_count(reopened_store, notice), 1)
                self.assertEqual(
                    reopened_queue.status("interrupted")["tasks"][0]["state"], "queued",
                )


class HubDeliveryAcceptanceTests(unittest.IsolatedAsyncioTestCase):
    ORIGIN = "https://hub.example.test"
    CANCELED_DETAIL = "Residual reminder canceled because the batch state changed."

    def setUp(self):
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory())).resolve()
        os.chmod(self.root, 0o700)
        self.key_path = self.root / "hub.key"
        generate_hub_key(self.key_path)
        self.database = str(self.root / "hub.sqlite3")
        self.now = 10_000
        self.clock = lambda: self.now
        environment = patch.dict(os.environ, {"HUB_ACCEPTANCE_DOT_TOKEN": WORKER_TOKEN})
        environment.start()
        self.addCleanup(environment.stop)

    def make_config(self, *, residual: bool = False):
        return Config(
            mode="hub", database=self.database,
            workers={"dot": {"token_env": "HUB_ACCEPTANCE_DOT_TOKEN"}},
            hub={
                "origin": self.ORIGIN, "key_file": str(self.key_path),
                "listen": {
                    "mode": "ingress", "trusted_upstream": True,
                    "host": "127.0.0.1", "port": 8743,
                },
            },
            residual_reminder=residual,
        )

    async def open_parts(self, config, *, callback=None, subscribe=True):
        store = open_hub(self.database, key_source=self.key_path, clock=self.clock)
        callback = ScriptedCallback() if callback is None else callback
        events = EventSubscriptions(store, clock=self.clock, callback=callback)
        if subscribe:
            await events.subscribe("dot", url=URL, secret=signing_secret())
            callback.calls.clear()
        doorbell = Doorbell(store, config, clock=self.clock, events=events)
        queue = Queue(store, config.lease_seconds, clock=self.clock)
        nodes = HubNodes(store, origin=self.ORIGIN, clock=self.clock)
        return runtime.HubParts(store, queue, events, doorbell, nodes, self.clock), callback

    def enroll(self, parts):
        enrollment = parts.nodes.redeem(parts.nodes.issue_invite(ttl=3600).invitation)
        self.credential = enrollment.credential
        self.destination = {
            "kind": "remote", "origin": self.ORIGIN,
            "hub_id": enrollment.hub_id, "node_id": enrollment.node_id,
            "protocol_version": PROTOCOL_VERSION,
        }

    def node_queue(self, parts):
        principal = parts.nodes.authenticate(self.credential)
        return parts.nodes.queue_for(principal, clock=self.clock)

    @asynccontextmanager
    async def running_app(self, app):
        inner = app.app
        async with inner.router.lifespan_context(inner):
            async with httpx2.AsyncClient(
                transport=httpx2.ASGITransport(app=app), base_url=self.ORIGIN,
            ) as client:
                yield client

    async def work(self, client, operation, document):
        response = await client.post(
            remote.WORK_PATHS[operation],
            json={"destination": self.destination, **document},
            headers={"Authorization": f"Bearer {self.credential}"},
        )
        self.assertEqual(response.status_code, 200, response.text)
        return response.json()

    def manual_rows(self, store, batch):
        with store.transaction(read_only=True) as db:
            return db.execute(
                "SELECT id, state, detail FROM notifications WHERE batch = ? AND kind = 'manual'",
                (batch,),
            ).fetchall()

    def attempt_count(self, store, notification_id):
        return _attempt_count(store, notification_id)

    async def make_residual_eligible(self, client, parts, batch):
        submitted = await self.work(client, "submit", {
            "batch_id": batch, "worker": "dot", "channel": "events",
            "tasks": [
                make_task(f"{batch}-a").model_dump_json(),
                make_task(f"{batch}-b").model_dump_json(),
            ],
        })
        await wait_for_receipt(parts.doorbell, submitted["notification"]["id"], "accepted")
        ref = self.node_queue(parts).status(batch)["tasks"][0]["task_id"].rsplit(":", 1)[0]
        worker = Queue(parts.store, 1800, clock=self.clock)
        self.now += 10
        claim, = worker.claim("dot", 1, ref)
        worker.submit(
            "dot", claim["task_id"], claim["claim_token"], claim["revision"],
            Result(
                outcome="completed", body="Done.", model=claim["model"],
                effort=claim["effort"], run_reference=f"run-{batch}",
            ),
        )
        self.now += RESIDUAL_REMINDER_IDLE_SECONDS
        return submitted["notification"]["id"], ref

    async def test_lifespan_route_wake_and_restart_pending_delivery(self):
        config = self.make_config()
        parts, callback = await self.open_parts(config)
        self.enroll(parts)
        started = threading.Event()
        release = threading.Event()
        finished = threading.Event()

        def blocked(*_args, **_kwargs):
            started.set()
            release.wait(30)
            finished.set()
            return 202, b""

        callback.delivery = blocked
        app = runtime.build_hub_app(config, parts=parts, clock=self.clock)
        try:
            with patch("babojubus.notify.hub_delivery._HUB_DRAIN_INTERVAL", 3600.0):
                async with observe_recovery_passes(
                    lanes=("ordinary", "automatic"),
                ) as wait_for_passes:
                    async with self.running_app(app) as client:
                        # Both recovery lanes finish their first empty pass before the write,
                        # so only the route wake can deliver this notice within the wait limit.
                        await wait_for_passes()
                        result = await self.work(client, "submit", {
                            "batch_id": "wake", "worker": "dot", "channel": "events",
                            "tasks": [make_task("wake").model_dump_json()],
                        })
                        notice_id = result["notification"]["id"]
                        self.assertEqual(result["notification"]["state"], "pending")
                        self.assertTrue(await asyncio.to_thread(started.wait, 30))
                        self.assertEqual(parts.doorbell.notification_receipt(notice_id)["state"], "sending")
                        release.set()
                        await wait_for_receipt(parts.doorbell, notice_id, "accepted")
            self.assertTrue(await asyncio.to_thread(finished.wait, 30))
        finally:
            release.set()

        callback.delivery = None
        pending_id = self.node_queue(parts).enqueue(
            "restart-pending", "dot", [make_task("restart")], "events",
        )
        self.assertEqual(parts.doorbell.notification_receipt(pending_id)["state"], "pending")
        reopened, reopened_callback = await self.open_parts(config, subscribe=False)
        reopened_app = runtime.build_hub_app(config, parts=reopened, clock=self.clock)
        async with self.running_app(reopened_app):
            await wait_for_receipt(reopened.doorbell, pending_id, "accepted")
        self.assertEqual(
            len([call for call in reopened_callback.calls if not call[-1]]), 1,
        )

    async def test_lifespan_scanner_and_recovery_compete_for_one_reservation(self):
        config = self.make_config(residual=True)
        parts, callback = await self.open_parts(config)
        self.enroll(parts)
        app = runtime.build_hub_app(config, parts=parts, clock=self.clock)
        real = parts.doorbell.deliver_automatic
        both = asyncio.Event()
        both_returned = asyncio.Event()
        release = asyncio.Event()
        target = [None]
        entered = 0
        returned = 0

        async def barrier(notification_id):
            nonlocal entered, returned
            if target[0] is None:
                target[0] = notification_id
            if notification_id != target[0] or entered >= 2:
                return await real(notification_id)
            entered += 1
            if entered == 2:
                both.set()
            await release.wait()
            receipt = await real(notification_id)
            if receipt is not None:
                returned += 1
                if returned == 2:
                    both_returned.set()
            return receipt

        async with self.running_app(app) as client:
            _, ref = await self.make_residual_eligible(client, parts, "compete")
            with patch.object(parts.doorbell, "deliver_automatic", new=barrier):
                await asyncio.wait_for(both.wait(), 30)
                rows = self.manual_rows(parts.store, ref)
                self.assertEqual(len(rows), 1)
                manual_id = rows[0]["id"]
                self.assertEqual(rows[0]["state"], "pending")
                self.assertEqual(self.attempt_count(parts.store, manual_id), 0)
                release.set()
                await asyncio.wait_for(both_returned.wait(), 30)
                self.assertEqual(target[0], manual_id)
                rows = self.manual_rows(parts.store, ref)
                self.assertEqual(len(rows), 1)
                self.assertEqual(rows[0]["state"], "accepted")
                self.assertEqual(self.attempt_count(parts.store, manual_id), 1)
            self.assertEqual(
                len([call for call in callback.calls if not call[-1]]), 2,
            )

    async def test_lifespan_eligibility_change_before_claim_disables_reminder(self):
        config = self.make_config(residual=True)
        parts, callback = await self.open_parts(config)
        self.enroll(parts)
        app = runtime.build_hub_app(config, parts=parts, clock=self.clock)
        real = parts.doorbell.deliver_automatic
        reserved = asyncio.Event()
        release = asyncio.Event()

        async def hold(notification_id):
            reserved.set()
            await release.wait()
            return await real(notification_id)

        async with self.running_app(app) as client:
            _, ref = await self.make_residual_eligible(client, parts, "eligibility")
            with patch.object(parts.doorbell, "deliver_automatic", new=hold):
                try:
                    await asyncio.wait_for(reserved.wait(), 30)
                    rows = self.manual_rows(parts.store, ref)
                    self.assertEqual(len(rows), 1)
                    self.assertEqual(rows[0]["state"], "pending")
                    Queue(parts.store, 1800, clock=self.clock).claim("dot", 1, ref)
                finally:
                    release.set()
                receipt = await wait_for_receipt(
                    parts.doorbell, rows[0]["id"], "disabled",
                )
                self.assertEqual(receipt["detail"], self.CANCELED_DETAIL)
                self.assertEqual(self.attempt_count(parts.store, rows[0]["id"]), 0)
            self.assertEqual(
                len([call for call in callback.calls if not call[-1]]), 1,
            )

    async def test_lifespan_interrupted_started_attempt_is_not_resent_after_restart(self):
        config = self.make_config()
        parts, callback = await self.open_parts(config)
        self.enroll(parts)
        app = runtime.build_hub_app(config, parts=parts, clock=self.clock)

        def fail_finalize(_self, *args, **kwargs):
            raise RuntimeError("simulated crash after send")

        with patch.object(_notifications.Delivery, "_finalize", fail_finalize):
            async with observe_recovery_passes(lanes=("ordinary",)) as wait_for_passes:
                async with self.running_app(app) as client:
                    result = await self.work(client, "submit", {
                        "batch_id": "interrupted", "worker": "dot", "channel": "events",
                        "tasks": [make_task("interrupted").model_dump_json()],
                    })
                    notice_id = result["notification"]["id"]
                    await wait_until(
                        lambda: (
                            len([call for call in callback.calls if not call[-1]]) == 1
                            and self.attempt_count(parts.store, notice_id) == 1
                            and parts.doorbell.notification_receipt(notice_id)["state"] == "sending"
                        ),
                        description="one non-challenge callback, one attempt, and the interrupted notice still sending",
                    )
                    await wait_for_passes(fresh=True)
                    self.assertEqual(
                        len([call for call in callback.calls if not call[-1]]), 1,
                    )
                    self.assertEqual(self.attempt_count(parts.store, notice_id), 1)
                    self.assertEqual(
                        parts.doorbell.notification_receipt(notice_id)["state"], "sending",
                    )

        reopened, reopened_callback = await self.open_parts(config, subscribe=False)
        reopened_app = runtime.build_hub_app(config, parts=reopened, clock=self.clock)
        async with observe_recovery_passes(lanes=("ordinary",)) as wait_for_passes:
            async with self.running_app(reopened_app) as client:
                await wait_for_passes()
                status = await self.work(client, "status", {"batch_id": "interrupted"})
                self.assertEqual(status["notifications"][0]["state"], "sending")
                self.assertEqual(len(status["notifications"][0]["attempts"]), 1)
                self.assertEqual(reopened_callback.calls, [])
                self.assertEqual(
                    reopened.doorbell.notification_receipt(notice_id)["state"], "sending",
                )
                self.assertEqual(self.attempt_count(reopened.store, notice_id), 1)

    async def test_lifespan_blocked_auto_transport_allows_new_and_manual_delivery(self):
        config = self.make_config(residual=True)
        parts, callback = await self.open_parts(config)
        self.enroll(parts)
        app = runtime.build_hub_app(config, parts=parts, clock=self.clock)
        started = threading.Event()
        release = threading.Event()
        finished = threading.Event()

        auto_ref = [None]

        def blocked(url, subscription_id, event_id, payload, keys, read_challenge=False):
            data = payload.get("data", {})
            if data.get("batch_id") == auto_ref[0] and data.get("kind") == "manual":
                started.set()
                release.wait(3600)  # Beyond the wait limit, so the other notices cannot wait it out.
                finished.set()
            return 202, b""

        callback.delivery = blocked
        async with self.running_app(app) as client:
            # The app waits for its sends when it stops, so release a failed test first.
            try:
                _, auto_ref[0] = await self.make_residual_eligible(client, parts, "auto-block")
                self.assertTrue(await asyncio.to_thread(started.wait, 30))
                manual_initial = await self.work(client, "submit", {
                    "batch_id": "manual-block", "worker": "dot", "channel": "events",
                    "tasks": [
                        make_task("manual-a").model_dump_json(),
                        make_task("manual-b").model_dump_json(),
                    ],
                })
                await wait_for_receipt(
                    parts.doorbell, manual_initial["notification"]["id"], "accepted",
                )
                ring = await self.work(client, "ring", {
                    "batch_id": "manual-block", "worker": "dot",
                    "request_id": "ring-while-auto-blocked", "channel": "events",
                })
                new = await self.work(client, "submit", {
                    "batch_id": "new-block", "worker": "dot", "channel": "events",
                    "tasks": [make_task("new-blocked").model_dump_json()],
                })
                await wait_for_receipt(
                    parts.doorbell, ring["id"], "accepted",
                )
                await wait_for_receipt(
                    parts.doorbell, new["notification"]["id"], "accepted",
                )
                rows = self.manual_rows(parts.store, auto_ref[0])
                self.assertEqual(len(rows), 1)
                self.assertEqual(rows[0]["state"], "sending")
                self.assertFalse(release.is_set())
                self.assertFalse(finished.is_set())
                release.set()
                await wait_for_receipt(parts.doorbell, rows[0]["id"], "accepted")
                self.assertEqual(self.attempt_count(parts.store, rows[0]["id"]), 1)
            finally:
                release.set()


class HubLifespanDrainTests(unittest.IsolatedAsyncioTestCase):
    async def test_hub_lifespan_start_drains_never_started_pending_reservation(self):
        root = Path(self.enterContext(tempfile.TemporaryDirectory())).resolve()
        os.chmod(root, 0o700)
        generate_hub_key(root / "hub.key")
        database = str(root / "hub.sqlite3")
        now = 10_000
        clock = lambda: now
        config_path = root / "hub.json"
        _write_config(config_path, {
            "mode": "hub", "database": "hub.sqlite3",
            "workers": {"dot": {"token_env": "HUB_TEST_DOT_TOKEN"}},
            "hub": {
                "origin": "https://hub.example.test", "key_file": "hub.key",
                "listen": {
                    "mode": "ingress", "trusted_upstream": True,
                    "host": "127.0.0.1", "port": 8743,
                },
            },
        })
        config = Config.load(config_path)
        from babojubus.storage._storage import open_hub as open_hub_store
        store = open_hub_store(database, key_source=root / "hub.key", clock=clock)
        queue = HubQueue(store, "node-a", clock=clock)
        notice = queue.enqueue_admitted(admit_batch("pending", [make_task("startup")]), "dot", "none")
        parts = runtime.hub_parts(config, clock=clock)
        self.assertEqual(parts.doorbell.notification_receipt(notice)["state"], "pending")
        with patch.dict(os.environ, {"HUB_TEST_DOT_TOKEN": WORKER_TOKEN}):
            app = runtime.build_hub_app(config, parts=parts, clock=clock)
        inner = app.app
        async with inner.router.lifespan_context(inner):
            deadline = time.monotonic() + 30
            while (
                time.monotonic() < deadline
                and parts.doorbell.notification_receipt(notice)["state"] != "disabled"
            ):
                await asyncio.sleep(0.01)
            self.assertEqual(parts.doorbell.notification_receipt(notice)["state"], "disabled")

    async def test_hub_lifespan_yields_while_pending_delivery_is_blocked(self):
        from babojubus.storage._storage import open_hub as open_hub_store

        root = Path(self.enterContext(tempfile.TemporaryDirectory())).resolve()
        os.chmod(root, 0o700)
        generate_hub_key(root / "hub.key")
        database = str(root / "hub.sqlite3")
        now = 10_000
        clock = lambda: now
        config_path = root / "hub.json"
        _write_config(config_path, {
            "mode": "hub", "database": "hub.sqlite3",
            "workers": {"dot": {"token_env": "HUB_TEST_DOT_TOKEN"}},
            "hub": {
                "origin": "https://hub.example.test", "key_file": "hub.key",
                "listen": {
                    "mode": "ingress", "trusted_upstream": True,
                    "host": "127.0.0.1", "port": 8743,
                },
            },
        })
        config = Config.load(config_path)
        store = open_hub_store(database, key_source=root / "hub.key", clock=clock)
        callback = ScriptedCallback()
        events = EventSubscriptions(store, clock=clock, callback=callback)
        doorbell = Doorbell(store, config, clock=clock, events=events)
        queue = HubQueue(store, "node-a", clock=clock)
        nodes = HubNodes(store, origin=config.hub.origin, clock=clock)
        parts = runtime.HubParts(store, queue, events, doorbell, nodes, clock)
        await events.subscribe("dot", url=URL, secret=signing_secret())
        notice = queue.enqueue_admitted(admit_batch("pending", [make_task("startup")]), "dot", "events")
        self.assertEqual(doorbell.notification_receipt(notice)["state"], "pending")
        started = threading.Event()
        release = threading.Event()

        def blocked(*_args, **_kwargs):
            started.set()
            release.wait(30)
            return 202, b""

        callback.delivery = blocked
        with patch.dict(os.environ, {"HUB_TEST_DOT_TOKEN": WORKER_TOKEN}):
            app = runtime.build_hub_app(config, parts=parts, clock=clock)
        inner = app.app
        try:
            async with inner.router.lifespan_context(inner):
                self.assertTrue(await asyncio.to_thread(started.wait, 30))
                self.assertEqual(doorbell.notification_receipt(notice)["state"], "sending")
                release.set()
                deadline = time.monotonic() + 30
                while (
                    time.monotonic() < deadline
                    and doorbell.notification_receipt(notice)["state"] != "accepted"
                ):
                    await asyncio.sleep(0.01)
                self.assertEqual(doorbell.notification_receipt(notice)["state"], "accepted")
        finally:
            release.set()


if __name__ == "__main__":
    unittest.main()
