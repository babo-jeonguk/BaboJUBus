import asyncio
import hashlib
import json
import os
import sqlite3
import subprocess
import sys
import tempfile
import threading
import unittest
import warnings
from contextlib import closing
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock, patch

from mcp import Client, StdioServerParameters

from babojubus.notify import _notifications
from babojubus.storage._storage import _Store
from babojubus.core.config import Config
from babojubus.dispatch._destination import Standalone
from babojubus.dispatch.dispatcher import Dispatcher
from babojubus.notify.doorbell import Doorbell
from babojubus.core.errors import BridgeError, BridgeRejection, PublicBridgeError
from babojubus.hub.mcp_events import EventSubscriptions
from babojubus.queue.queue import Queue
from babojubus.core._batch_admission import validate_batch_submission
from babojubus.core._incident_review import format_utc
from babojubus.core._task_outcome import Result
from babojubus.core.task_snapshot import LEGACY_TASK_ERROR, Task
from test_doorbell import INBOX, PASSWORD_ENV, SENDER, TASK, ScriptedSMTPFactory
from babojubus.hub.server import bridge_call, dispatcher_server
from test_mcp_events import URL, ScriptedCallback, during_reserved_write, signing_secret


BLOCKED = Result(outcome="blocked", body="The required snapshot is unavailable.")
UNVERIFIED = Result(outcome="unverified", body="No defects found. Execution settings could not be verified.")
COMPLETED = Result(outcome="completed", body="No defects found.", model=TASK.model, effort=TASK.effort, run_reference="run-1")


class DispatcherTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.config = Config(database=str(self.root / "queue.sqlite"), workers={"dot": {}, "other": {}})
        self.now = 10_000
        self.clock = lambda: self.now
        self.store = _Store(self.config.database)
        self.queue = Queue(self.store, 1800, clock=self.clock)
        self.dispatcher = self.open_dispatcher(self.store, self.queue, self.config)

    def open_dispatcher(self, store, queue, config, *, events=None, **smtp):
        if events is None:
            events = EventSubscriptions(store, clock=self.clock)
        doorbell = Doorbell(store, config, clock=self.clock, events=events, **smtp)
        return Dispatcher(queue, config, doorbell=doorbell)

    async def submit(self, batch="batch", *, worker="dot", channel="none", tasks=None):
        return await self.dispatcher.batch_send(
            batch, worker, [TASK] if tasks is None else tasks, channel=channel,
        )

    async def test_dispatch_operations_yield_under_writer_contention(self):
        await self.submit()
        reserved = self.queue.enqueue("doorbell", "dot", [TASK], "none")
        server = dispatcher_server(self.dispatcher)
        for name, operation in (
            ("dispatch", lambda: self.submit("second")),
            ("ring", lambda: self.dispatcher.ring_doorbell("batch", "dot", "ring", channel="none")),
            ("instruction", lambda: self.dispatcher.add_instruction("batch:1", "update", "Read this.")),
            ("reassignment", lambda: self.dispatcher.reassign_task("batch:1", "move", "other")),
            ("doorbell", lambda: self.dispatcher.doorbell.deliver(reserved)),
            ("status", lambda: server.call_tool("bridge_batch_status", {"batch_id": "batch"})),
        ):
            with self.subTest(name=name):
                await during_reserved_write(self.config.database, operation, writes=True)
        snapshot = self.dispatcher.batch_status("batch")
        self.assertEqual(snapshot["tasks"][0]["revision"], 3)
        self.assertEqual([notice["kind"] for notice in snapshot["notifications"]],
                         ["new", "manual", "update", "new_assignment"])
        self.assertEqual(self.dispatcher.batch_status("doorbell")["notifications"][0]["state"], "disabled")

    async def test_batch_send_preserves_order_shape_and_identity(self):
        second = TASK.model_copy(update={"project": "Second", "instruction": "Second instruction"})
        result = await self.submit(tasks=[TASK, second])
        stored = self.dispatcher.batch_status("batch")
        notice, = stored["notifications"]
        self.assertTrue(notice["id"])
        expected = {
            "batch_id": "batch", "worker": "dot",
            "notification": {"id": notice["id"], "state": "disabled", "detail": notice["detail"]},
        }
        self.assertEqual(result, expected)
        self.assertEqual([task["task_id"] for task in stored["tasks"]], ["batch:1", "batch:2"])

        self.assertEqual(await self.submit(tasks=[TASK, second]), expected)
        self.assertEqual(self.dispatcher.batch_status("batch"), stored)
        claims = self.queue.claim("dot", 2, "batch")
        self.assertEqual([(task["task_id"], task["project"]) for task in claims],
                         [("batch:1", "Example"), ("batch:2", "Second")])

    async def test_submission_fingerprint_conflicts_do_not_mutate(self):
        second = TASK.model_copy(update={"instruction": "Something else."})
        await self.submit(tasks=[TASK, second])
        before = self.dispatcher.batch_status("batch")
        for changes in (
            {"worker": "other"}, {"channel": "auto"}, {"tasks": [second, TASK]}, {"tasks": [TASK, TASK]},
        ):
            with self.subTest(changes=changes), self.assertRaisesRegex(ValueError, "different submission"):
                await self.submit(**({"tasks": [TASK, second]} | changes))
            self.assertEqual(self.dispatcher.batch_status("batch"), before)

    async def test_wire_admission_preserves_first_error_and_prevents_partial_submission(self):
        legacy = TASK.model_copy(update={"task_version": 1})
        mutated = TASK.model_copy(deep=True)
        path = mutated.allowed_paths[0]
        mutated.allowed_paths.append(path)
        with patch.object(self.dispatcher.doorbell, "deliver", new_callable=AsyncMock) as deliver:
            for tasks, error in (
                ([legacy, {}], "Expected Task instances"),
                ([legacy], LEGACY_TASK_ERROR),
            ):
                with self.assertRaisesRegex(ValueError, error):
                    await self.submit("bad id", tasks=tasks)
            with self.assertRaisesRegex(ValueError, "allowed_paths contains duplicates"):
                await self.submit(tasks=[TASK, mutated])
            deliver.assert_not_awaited()
        for batch, tasks, error in (
            ("bad id", [legacy, {}], "80 letters"),
            ("batch", [legacy, {}], "Task wire version must be 2"),
            ("batch", [{}, legacy], LEGACY_TASK_ERROR),
            ("batch", [mutated, legacy], "allowed_paths contains duplicates"),
        ):
            with self.assertRaisesRegex(ValueError, error):
                self.queue.enqueue(batch, "dot", tasks, "none")
        with closing(sqlite3.connect(self.config.database)) as db:
            for table in ("batches", "tasks", "notifications"):
                self.assertEqual(db.execute(f"SELECT COUNT(*) FROM {table}").fetchone(), (0,))

    async def test_canonical_storage_omits_absent_fields_and_preserves_path_order(self):
        task = Task(
            task_version=2, model="m", effort="high", project="Résumé", instruction="Review.",
            allowed_paths=["z", "a"], artifacts={"z": "last", "a": "first"},
        )
        expected = ('{"allowed_paths":["z","a"],"artifacts":{"a":"first","z":"last"},'
                    '"effort":"high","instruction":"Review.","model":"m","project":"Résumé","task_version":2}')
        # The validation facade has historically returned the Python-mode payload.
        with warnings.catch_warnings():
            warnings.filterwarnings("ignore", message="Pydantic serializer warnings", category=UserWarning)
            payload, = validate_batch_submission("batch", [task.model_copy(update={"allowed_paths": ("z", "a")})])
        self.assertEqual(payload["allowed_paths"], ("z", "a"))
        result = await self.submit(tasks=[task])
        self.assertEqual(self.queue.enqueue("batch", "dot", [task], "none"), result["notification"]["id"])
        expected_hash = hashlib.sha256(f'["dot",[{expected}],"none"]'.encode("utf-8")).hexdigest()
        with closing(sqlite3.connect(self.config.database)) as db:
            self.assertEqual(db.execute("SELECT id, payload FROM tasks").fetchall(), [("batch:1", expected)])
            self.assertEqual(db.execute("SELECT submission_hash FROM batches").fetchall(), [(expected_hash,)])

    async def test_invalid_inputs_and_worker_precedence(self):
        for batch, worker, tasks, channel, error in (
            ("bad id", "bad", [], "unsupported", "channel"),
            ("bad id", "bad", [TASK], "auto", "80 letters"),
            ("batch", "bad", [TASK], "auto", "Unknown worker"),
            ("bad id", "dot", [TASK], "auto", "80 letters"),
            ("empty", "dot", [], "auto", "1–6 tasks"),
            ("too-many", "dot", [TASK] * 7, "auto", "1–6 tasks"),
            ("bad-task", "dot", [TASK.model_dump()], "auto", "Task instances"),
        ):
            with self.subTest(error=error), self.assertRaisesRegex(ValueError, error):
                await self.submit(batch, worker=worker, tasks=tasks, channel=channel)
        for request, channel, error in (
            ("bad id", "unsupported", "channel"), ("bad id", "auto", "80 letters"), ("ring", "auto", "Unknown worker"),
        ):
            with self.assertRaisesRegex(ValueError, error):
                await self.dispatcher.ring_doorbell("missing", "bad", request, channel=channel)
        for request, error in (("bad id", "80 letters"), ("move", "Unknown worker")):
            with self.assertRaisesRegex(ValueError, error):
                await self.dispatcher.reassign_task("missing", request, "bad")
        with self.assertRaisesRegex(ValueError, "at least 1 character"):
            await self.dispatcher.add_instruction("missing", "bad id", "  ")
        for batch in ("empty", "too-many", "bad-task"):
            with self.assertRaisesRegex(ValueError, "Unknown batch"):
                self.dispatcher.batch_status(batch)
        with self.assertRaisesRegex(TypeError, "channel"):
            await self.dispatcher.batch_send("batch", "dot", [TASK])
        with self.assertRaisesRegex(TypeError, "channel"):
            await self.dispatcher.ring_doorbell("batch", "dot", "ring")

    async def test_retries_return_the_first_receipt_after_the_worker_is_removed(self):
        callback = ScriptedCallback()
        events = EventSubscriptions(self.store, clock=self.clock, callback=callback)
        await events.subscribe("dot", url=URL, secret=signing_secret())
        dispatcher = self.open_dispatcher(self.store, self.queue, self.config, events=events)
        sent = await dispatcher.batch_send("batch", "dot", [TASK], channel="events")
        rung = await dispatcher.ring_doorbell("batch", "dot", "ring", channel="events")
        await dispatcher.batch_send("moved", "other", [TASK, TASK], channel="none")
        moved = await dispatcher.reassign_task("moved:1", "move", "dot")
        before, calls = [dispatcher.batch_status(batch) for batch in ("batch", "moved")], len(callback.calls)

        remaining = self.config.model_copy(update={"workers": {"other": {}}})
        reopened = self.open_dispatcher(self.store, self.queue, remaining, events=events)
        self.assertEqual(await reopened.batch_send("batch", "dot", [TASK], channel="events"), sent)
        self.assertEqual(await reopened.ring_doorbell("batch", "dot", "ring", channel="events"), rung)
        self.assertEqual(await reopened.reassign_task("moved:1", "move", "dot"), moved)
        for batch, worker, code in (("batch", "other", "BATCH_CONFLICT"), ("fresh", "dot", "UNKNOWN_WORKER")):
            with self.subTest(batch=batch), self.assertRaises(BridgeError) as refused:
                await reopened.batch_send(batch, worker, [TASK], channel="events")
            self.assertEqual(refused.exception.code, code)
        for request, error in (("ring", "already used"), ("fresh-ring", "Unknown worker")):
            with self.subTest(request=request), self.assertRaisesRegex(ValueError, error):
                await reopened.ring_doorbell("batch", "dot", request, channel="none")
        for request, error in (("move", "already used"), ("fresh-move", "Unknown worker")):
            with self.subTest(request=request), self.assertRaisesRegex(ValueError, error):
                await reopened.reassign_task("moved:2", request, "dot")
        self.assertEqual(
            ([reopened.batch_status(batch) for batch in ("batch", "moved")], len(callback.calls)), (before, calls),
        )
        with self.assertRaisesRegex(ValueError, "Unknown batch"):
            reopened.batch_status("fresh")

        # A refused request ID stays free for the same request once the Worker is back.
        ring = await dispatcher.ring_doorbell("batch", "dot", "fresh-ring", channel="none")
        move, = (await dispatcher.reassign_task("moved:2", "fresh-move", "dot"))["notifications"]
        after = [dispatcher.batch_status(batch) for batch in ("batch", "moved")]
        self.assertEqual([status["notifications"][-1]["id"] for status in after], [ring["id"], move["id"]])
        self.assertEqual((after[1]["tasks"][1]["worker"], after[1]["tasks"][1]["revision"]), ("dot", 2))

    async def test_ambiguous_omission_notifies_nobody_and_a_choice_notifies_only_that_worker(self):
        callback = ScriptedCallback()
        events = EventSubscriptions(self.store, clock=self.clock, callback=callback)
        subscriptions = {
            worker: (await events.subscribe(worker, url=URL, secret=signing_secret())).id
            for worker in ("dot", "other")
        }
        callback.calls.clear()
        dispatcher = self.open_dispatcher(self.store, self.queue, self.config, events=events)
        with self.assertRaises(PublicBridgeError) as refused:
            await dispatcher.batch_send("batch", None, [TASK], channel="events")
        self.assertEqual((refused.exception.code, callback.calls), ("WORKER_REQUIRED", []))
        with self.assertRaisesRegex(ValueError, "Unknown batch"):
            dispatcher.batch_status("batch")

        await dispatcher.batch_send("batch", "other", [TASK], channel="events")
        self.assertEqual([call[1] for call in callback.calls], [subscriptions["other"]])

        # One override between two defaults: each batch notifies and reaches only its own Worker.
        callback.calls.clear()
        preferring = self.config.model_copy(update={"default_worker": "dot"})
        dispatcher = self.open_dispatcher(self.store, self.queue, preferring, events=events)
        sent = [
            (await dispatcher.batch_send(batch, worker, [TASK], channel="events"))["worker"]
            for batch, worker in (("default", None), ("override", "other"), ("again", None))
        ]
        self.assertEqual(sent, ["dot", "other", "dot"])
        self.assertEqual([call[1] for call in callback.calls], [subscriptions[worker] for worker in sent])
        for worker, batches in (("dot", ["again", "default"]), ("other", ["batch", "override"])):
            self.assertCountEqual([task["batch_id"] for task in self.queue.claim(worker, 6, None)], batches)

    async def test_approved_destination_without_its_worker_is_refused_before_any_choice(self):
        approved, elsewhere = Standalone("a" * 64), Standalone("b" * 64)
        config = self.config.model_copy(update={"default_worker": "other"})
        dispatcher = Dispatcher(self.queue, config, doorbell=self.dispatcher.doorbell, destination=approved)
        for destination in (approved, elsewhere):
            with self.subTest(destination=destination), self.assertRaises(PublicBridgeError) as refused:
                await dispatcher.batch_send("batch", None, [TASK], channel="none", destination=destination)
            self.assertEqual((refused.exception.code, str(refused.exception)), (
                "INVALID_SUBMISSION",
                "Pass the approved worker with its destination, unchanged from dry-run; no work was sent.",
            ))
        # The destination decides first in both modes, whatever else is wrong with the call.
        with self.assertRaises(PublicBridgeError) as refused:
            await dispatcher.batch_send("batch", "dot", [TASK], channel="unsupported", destination=elsewhere)
        self.assertEqual(refused.exception.code, "STANDALONE_DESTINATION_MISMATCH")
        with self.assertRaisesRegex(ValueError, "Unknown batch"):
            dispatcher.batch_status("batch")
        sent = await dispatcher.batch_send("batch", "dot", [TASK], channel="none", destination=approved)
        self.assertEqual(sent["worker"], "dot")

    async def test_task_and_admitted_submission_reject_destination_before_delivery(self):
        from babojubus.core._batch_admission import admit_batch

        admitted = admit_batch("batch", [TASK])
        with patch.object(self.dispatcher.doorbell, "deliver", new_callable=AsyncMock) as deliver:
            for worker, channel, message in (
                ("missing", "none", "Unknown worker"),
                ("missing", "unsupported", "Expected notification channel"),
            ):
                with self.subTest(worker=worker, channel=channel):
                    with self.assertRaisesRegex(BridgeRejection, message) as ordinary:
                        await self.submit(worker=worker, channel=channel)
                    with self.assertRaises(type(ordinary.exception)) as prepared:
                        await self.dispatcher.send_admitted(admitted, worker, channel=channel)
                    self.assertEqual(str(prepared.exception), str(ordinary.exception))
                    if isinstance(ordinary.exception, BridgeError):
                        self.assertEqual(prepared.exception.code, ordinary.exception.code)
            deliver.assert_not_awaited()
        with closing(sqlite3.connect(self.config.database)) as db:
            for table in ("batches", "tasks", "notifications"):
                self.assertEqual(db.execute(f"SELECT COUNT(*) FROM {table}").fetchone(), (0,))

    async def test_concurrent_task_and_admitted_submissions_reuse_pending_notification(self):
        from babojubus.core._batch_admission import admit_batch

        admitted = admit_batch("batch", [TASK])
        with patch.object(self.dispatcher.doorbell, "deliver", new_callable=AsyncMock) as deliver:
            async def receipt(notification_id):
                return {"id": notification_id, "state": "disabled"}

            deliver.side_effect = receipt
            ordinary, prepared = await asyncio.gather(
                self.submit(), self.dispatcher.send_admitted(admitted, "dot", channel="none"),
            )
            self.assertEqual(ordinary, prepared)
            with closing(sqlite3.connect(self.config.database)) as db:
                self.assertEqual(db.execute("SELECT id FROM batches").fetchall(), [("batch",)])
                self.assertEqual(db.execute("SELECT id FROM tasks").fetchall(), [("batch:1",)])
                (notification_id,), = db.execute("SELECT id FROM notifications").fetchall()
            self.assertEqual([call.args for call in deliver.await_args_list], [(notification_id,)] * 2)

    async def test_ring_replay_before_active_check(self):
        await self.submit()
        ring = await self.dispatcher.ring_doorbell("batch", "dot", "ring", channel="none")
        self.assertEqual(ring["state"], "disabled")
        claim, = self.queue.claim("dot", 1, "batch")
        self.queue.submit("dot", claim["task_id"], claim["claim_token"], 1, BLOCKED)
        self.assertEqual(await self.dispatcher.ring_doorbell("batch", "dot", "ring", channel="none"), ring)
        with self.assertRaisesRegex(ValueError, "already used"):
            await self.dispatcher.ring_doorbell("batch", "dot", "ring", channel="events")
        with self.assertRaisesRegex(ValueError, "No active tasks"):
            await self.dispatcher.ring_doorbell("batch", "dot", "new-ring", channel="none")

    async def test_terminal_guards_and_committed_request_replays(self):
        for result in (COMPLETED, UNVERIFIED, BLOCKED):
            with self.subTest(outcome=result.outcome):
                batch = result.outcome
                await self.submit(batch)
                task = f"{batch}:1"
                instruction = await self.dispatcher.add_instruction(task, f"{batch}-update", "Check the boundary.")
                move = await self.dispatcher.reassign_task(task, f"{batch}-move", "other")
                ring = await self.dispatcher.ring_doorbell(batch, "other", f"{batch}-ring", channel="none")
                claim, = self.queue.claim("other", 1, batch)
                self.queue.submit("other", task, claim["claim_token"], claim["revision"], result)
                snapshot = self.dispatcher.batch_status(batch)
                with self.assertRaisesRegex(ValueError, "No active tasks"):
                    await self.dispatcher.ring_doorbell(batch, "other", f"{batch}-new-ring", channel="none")
                with self.assertRaisesRegex(ValueError, "Expected an active task"):
                    await self.dispatcher.add_instruction(task, f"{batch}-new-update", "Check the next boundary.")
                with self.assertRaisesRegex(ValueError, "Expected an active task"):
                    await self.dispatcher.reassign_task(task, f"{batch}-new-move", "dot")
                self.assertEqual(await self.dispatcher.ring_doorbell(batch, "other", f"{batch}-ring", channel="none"), ring)
                self.assertEqual(await self.dispatcher.add_instruction(task, f"{batch}-update", "Check the boundary."), instruction)
                self.assertEqual(await self.dispatcher.reassign_task(task, f"{batch}-move", "other"), move)
                self.assertEqual(self.dispatcher.batch_status(batch), snapshot)

    async def test_refused_follow_ups_name_a_code_and_leave_the_batch_unchanged(self):
        await self.submit(tasks=[TASK, TASK])
        claim, = self.queue.claim("dot", 1, "batch")
        self.queue.submit("dot", claim["task_id"], claim["claim_token"], 1, BLOCKED)
        await self.dispatcher.ring_doorbell("batch", "dot", "ring", channel="none")
        await self.dispatcher.add_instruction("batch:2", "change", "Check the boundary.")
        before = self.dispatcher.batch_status("batch")
        ring = {"batch_id": "batch", "worker": "dot", "request_id": "ring", "channel": "none"}
        move = {"task_id": "batch:2", "worker": "other", "request_id": "move"}
        async with Client(dispatcher_server(self.dispatcher), mode="legacy") as client:
            for tool, arguments, message in (
                ("bridge_ring_doorbell", {**ring, "channel": "events"},
                 "REQUEST_CONFLICT: This ring request ID was already used."),
                ("bridge_ring_doorbell", {**ring, "worker": "other", "request_id": "idle"},
                 "NO_ACTIVE_TASKS: No active tasks in this batch for the specified worker."),
                ("bridge_reassign_task", {**move, "request_id": "change"},
                 "REQUEST_CONFLICT: This change request ID was already used."),
                ("bridge_reassign_task", {**move, "task_id": "batch:1"},
                 "TASK_UNAVAILABLE: Expected an active task."),
                ("bridge_reassign_task", {**move, "worker": "dot"},
                 "REQUEST_REJECTED: The task is already assigned to that worker."),
                # An argument error decides nothing about queued work and keeps its plain text.
                ("bridge_reassign_task", {**move, "request_id": "bad id"},
                 "Use 1–80 letters, digits, dots, underscores or hyphens for IDs."),
            ):
                with self.subTest(tool=tool, arguments=arguments):
                    refused = await client.call_tool(tool, arguments)
                    self.assertTrue(refused.is_error)
                    self.assertEqual(refused.content[0].text.removeprefix(f"Error executing tool {tool}: "), message)
        self.assertEqual(self.dispatcher.batch_status("batch"), before)

    async def test_ring_allows_active_task_in_mixed_batch(self):
        await self.submit(tasks=[TASK] * 4)
        for claim, result in zip(self.queue.claim("dot", 3, "batch"), (COMPLETED, UNVERIFIED, BLOCKED)):
            self.queue.submit("dot", claim["task_id"], claim["claim_token"], claim["revision"], result)
        before = self.dispatcher.batch_status("batch")
        self.assertEqual([task["state"] for task in before["tasks"]], ["completed", "unverified", "blocked", "queued"])
        ring = await self.dispatcher.ring_doorbell("batch", "dot", "mixed-ring", channel="none")
        after = self.dispatcher.batch_status("batch")
        self.assertEqual(after["tasks"], before["tasks"])
        self.assertEqual(after["notifications"][-1]["id"], ring["id"])

    async def test_instruction_replay_revision_and_claim(self):
        await self.submit()
        claim, = self.queue.claim("dot", 1, "batch")
        task, token = claim["task_id"], claim["claim_token"]
        change = await self.dispatcher.add_instruction(task, "instruction", "  Review the edge case.  ")
        self.assertEqual(set(change), {"notifications"})
        self.assertEqual(len(change["notifications"]), 1)
        self.assertEqual(await self.dispatcher.add_instruction(task, "instruction", "Review the edge case."), change)
        with self.assertRaisesRegex(ValueError, "already used"):
            await self.dispatcher.add_instruction(task, "instruction", "Other instruction.")
        await self.dispatcher.add_instruction(task, "instruction-two", "Review the lease.")
        view = self.queue.get_task("dot", task, token)
        self.assertEqual(view["updates"], [
            {"revision": 2, "instruction": "Review the edge case."},
            {"revision": 3, "instruction": "Review the lease."},
        ])
        self.assertEqual(view["lease_until"], claim["lease_until"])
        self.now += 1
        self.assertEqual(self.queue.progress("dot", task, token, "Reviewing"), {
            "revision": 3, "lease_until": self.now + 1800,
        })
        with self.assertRaisesRegex(ValueError, "revision changed"):
            self.queue.submit("dot", task, token, 1, BLOCKED)
        self.queue.submit("dot", task, token, 3, BLOCKED)
        self.assertEqual(await self.dispatcher.add_instruction(task, "instruction", "Review the edge case."), change)
        with self.assertRaisesRegex(ValueError, "active task"):
            await self.dispatcher.add_instruction(task, "post-result", "Another change")

    async def test_reassign_live_claim_and_replay(self):
        callback = ScriptedCallback()
        events = EventSubscriptions(self.store, clock=self.clock, callback=callback)
        for worker in ("dot", "other"):
            await events.subscribe(worker, url=URL, secret=signing_secret())
        dispatcher = self.open_dispatcher(self.store, self.queue, self.config, events=events)
        await self.submit()
        claim, = self.queue.claim("dot", 1, "batch")
        task, token = claim["task_id"], claim["claim_token"]
        self.queue.progress("dot", task, token, "In progress")
        started = asyncio.Event()
        release = threading.Event()
        loop = asyncio.get_running_loop()
        calls = []

        def blocked(url, sub_id, event_id, payload, keys, read_challenge):
            calls.append(payload["data"])
            if payload["data"]["kind"] == "new_assignment":
                loop.call_soon_threadsafe(started.set)
                if not release.wait(3):
                    raise AssertionError("Assignment was not released")
            return 204, b""

        callback.delivery = blocked
        running = asyncio.create_task(dispatcher.reassign_task(task, "move", "other"))
        try:
            await asyncio.wait_for(started.wait(), 2)
            snapshot = self.dispatcher.batch_status("batch")
            self.assertEqual([(n["kind"], n["state"]) for n in snapshot["notifications"][1:]],
                             [("new_assignment", "sending"), ("revoked", "pending")])
            self.assertEqual((snapshot["tasks"][0]["worker"], snapshot["tasks"][0]["progress"]), ("other", None))
            reserved = snapshot["notifications"][1:]
            self.assertEqual([(n["worker"], n["task"], n["updated_at"]) for n in reserved],
                             [("other", task, self.now), ("dot", task, self.now)])
            self.assertEqual(self.queue.change(task, "move", "reassign", "other"), [n["id"] for n in reserved])
        finally:
            release.set()
            change = await running
        self.assertEqual(calls, [
            {"batch_id": "batch", "task_id": task, "kind": "new_assignment"},
            {"batch_id": "batch", "task_id": task, "kind": "revoked"},
        ])
        self.assertEqual([n["state"] for n in change["notifications"]], ["accepted", "accepted"])
        with self.assertRaisesRegex(ValueError, "claim is invalid"):
            self.queue.get_task("dot", task, token)
        moved, = self.queue.claim("other", 1, "batch")
        self.assertEqual((moved["task_id"], moved["revision"]), (task, 2))
        self.assertEqual([n["id"] for n in change["notifications"]], [n["id"] for n in reserved])
        self.queue.submit("other", task, moved["claim_token"], moved["revision"], BLOCKED)
        self.assertEqual(await dispatcher.reassign_task(task, "move", "other"), change)
        self.assertEqual(len(calls), 2)

    async def test_removed_worker_leaves_committed_change_and_recoverable_notices(self):
        callback = ScriptedCallback()
        events = EventSubscriptions(self.store, clock=self.clock, callback=callback)
        for worker in ("dot", "other"):
            await events.subscribe(worker, url=URL, secret=signing_secret())
        restored = self.open_dispatcher(self.store, self.queue, self.config, events=events)
        reduced = Config(database=self.config.database, workers={"other": {}})
        affected = self.open_dispatcher(self.store, self.queue, reduced, events=events)
        for operation in ("instruction", "reassign"):
            with self.subTest(operation=operation):
                await self.submit(batch=operation)
                claim, = self.queue.claim("dot", 1, operation)
                task = claim["task_id"]
                callback.calls.clear()

                async def change(dispatcher):
                    if operation == "instruction":
                        return await dispatcher.add_instruction(task, operation, "Read the updated guidance.")
                    return await dispatcher.reassign_task(task, operation, "other")

                for _ in range(2):
                    with self.assertRaisesRegex(ValueError, "^Unknown worker\\.$"):
                        await change(affected)
                    status = affected.batch_status(operation)
                    self.assertEqual(status["tasks"][0]["revision"], 2)
                    notices = status["notifications"][1:]
                    self.assertEqual((notices[-1]["worker"], notices[-1]["state"], notices[-1]["attempts"]),
                                     ("dot", "pending", []))
                kinds = ["update"] if operation == "instruction" else ["new_assignment", "revoked"]
                self.assertEqual([notice["kind"] for notice in notices], kinds)
                if operation == "reassign":
                    self.assertEqual(notices[0]["state"], "accepted")
                    self.assertEqual([call[3]["data"]["kind"] for call in callback.calls], ["new_assignment"])
                receipt = await change(restored)
                self.assertEqual([notice["id"] for notice in receipt["notifications"]], [n["id"] for n in notices])
                self.assertTrue(all(notice["state"] == "accepted" for notice in receipt["notifications"]))
                self.assertEqual(await change(affected), receipt)
                self.assertEqual([call[3]["data"]["kind"] for call in callback.calls], kinds)
                self.assertEqual(restored.batch_status(operation)["tasks"][0]["revision"], 2)

    async def test_pending_notice_to_a_removed_target_is_delivered_once_after_its_return(self):
        callback = ScriptedCallback()
        events = EventSubscriptions(self.store, clock=self.clock, callback=callback)
        await events.subscribe("dot", url=URL, secret=signing_secret())
        restored = self.open_dispatcher(self.store, self.queue, self.config, events=events)
        reduced = Config(database=self.config.database, workers={"other": {}})
        affected = self.open_dispatcher(self.store, self.queue, reduced, events=events)

        async def ring(dispatcher):
            return [await dispatcher.ring_doorbell("ring", "dot", "again", channel="events")]

        async def move(dispatcher):
            return (await dispatcher.reassign_task("move:1", "again", "dot"))["notifications"]

        registered = {"validate_worker": self.config.worker}
        for batch, first, revision, replay, commit in (
            ("ring", "dot", 1, ring, lambda: self.queue.ring("ring", "dot", "again", "events", **registered)),
            ("move", "other", 2, move, lambda: self.queue.change("move:1", "again", "reassign", "dot", **registered)),
        ):
            with self.subTest(batch=batch):
                await self.submit(batch, worker=first)
                callback.calls.clear()
                # The Dispatcher stopped after the queue committed the request and before delivery.
                commit()
                before = self.queue.status(batch)
                task, notice = before["tasks"][0], before["notifications"][-1]
                self.assertEqual((task["worker"], task["revision"]), ("dot", revision))
                self.assertEqual((notice["worker"], notice["state"], notice["attempts"]), ("dot", "pending", []))
                for _ in range(2):
                    with self.assertRaises(PublicBridgeError) as refused:
                        await replay(affected)
                    self.assertEqual(refused.exception.code, "UNKNOWN_WORKER")
                    self.assertEqual((self.queue.status(batch), callback.calls), (before, []))
                receipt = await replay(restored)
                self.assertEqual([(sent["id"], sent["state"]) for sent in receipt], [(notice["id"], "accepted")])
                self.assertEqual(await replay(restored), receipt)
                after = self.queue.status(batch)
                self.assertEqual(after["tasks"], before["tasks"])
                self.assertEqual([sent["id"] for sent in after["notifications"]],
                                 [sent["id"] for sent in before["notifications"]])
                self.assertEqual(len(callback.calls), 1)

    async def test_reassign_queued_expired_and_same_worker(self):
        await self.submit(tasks=[TASK, TASK])
        claim, = self.queue.claim("dot", 1, "batch")
        with self.assertRaisesRegex(ValueError, "already assigned"):
            await self.dispatcher.reassign_task(claim["task_id"], "expired", "dot")
        self.now = claim["lease_until"]
        for task, request in ((claim["task_id"], "expired"), ("batch:2", "queued")):
            changed = await self.dispatcher.reassign_task(task, request, "other")
            self.assertEqual(len(changed["notifications"]), 1)
        snapshot = self.dispatcher.batch_status("batch")
        self.assertEqual([(t["worker"], t["state"], t["revision"]) for t in snapshot["tasks"]],
                         [("other", "queued", 2)] * 2)
        self.assertEqual([t["claimed_at"] for t in snapshot["tasks"]], [None, None])
        self.assertEqual([n["kind"] for n in snapshot["notifications"]], ["new", "new_assignment", "new_assignment"])

    async def test_automatic_changes_route_per_worker(self):
        self.enterContext(patch.dict(os.environ, {PASSWORD_ENV: "fixture"}))
        config = Config(
            database=self.config.database,
            workers={"dot": {"dot_email": INBOX, "owner_email": SENDER}, "other": {}},
            smtp={"host": "smtp.example.com", "password_env_by_sender": {SENDER: PASSWORD_ENV}},
        )
        callback = ScriptedCallback()
        events = EventSubscriptions(self.store, clock=self.clock, callback=callback)
        subscriptions = {}
        for worker in ("dot", "other"):
            subscription = await events.subscribe(worker, url=URL, secret=signing_secret())
            subscriptions[worker] = subscription.id
        callback.calls.clear()
        factory = ScriptedSMTPFactory()
        dispatcher = self.open_dispatcher(self.store, self.queue, config, events=events, smtp_factory=factory)
        initial = await dispatcher.batch_send("changes", "dot", [TASK], channel="none")
        self.assertEqual(initial["notification"]["state"], "disabled")
        self.assertEqual((factory.calls, callback.calls), ([], []))
        claim, = self.queue.claim("dot", 1, "changes")
        task = claim["task_id"]
        update_dot = await dispatcher.add_instruction(task, "update-dot", "Inspect the latest revision.")
        move_other = await dispatcher.reassign_task(task, "move-other", "other")
        self.assertEqual(self.queue.claim("other", 1, "changes")[0]["task_id"], task)
        update_other = await dispatcher.add_instruction(task, "update-other", "Check the reassignment.")
        move_dot = await dispatcher.reassign_task(task, "move-dot", "dot")

        snapshot = dispatcher.batch_status("changes")
        notifications = snapshot["notifications"][1:]
        self.assertEqual(
            [(n["kind"], n["worker"], [(a["transport"], a["state"]) for a in n["attempts"]]) for n in notifications],
            [
                ("update", "dot", [("smtp", "accepted")]),
                ("new_assignment", "other", [("mcp-events", "accepted")]),
                ("revoked", "dot", [("smtp", "accepted")]),
                ("update", "other", [("mcp-events", "accepted")]),
                ("new_assignment", "dot", [("smtp", "accepted")]),
                ("revoked", "other", [("mcp-events", "accepted")]),
            ],
        )
        self.assertEqual(
            [(call[1], call[3]["data"]) for call in callback.calls],
            [(subscriptions["other"], {"batch_id": "changes", "task_id": task, "kind": kind})
             for kind in ("new_assignment", "update", "revoked")],
        )
        self.assertEqual([call for call in factory.calls if call[0] == "send_message"],
                         [("send_message", SENDER, [INBOX])] * 3)
        smtp_calls = factory.calls.copy()
        event_calls = callback.calls.copy()
        self.assertEqual(await dispatcher.add_instruction(task, "update-dot", "Inspect the latest revision."), update_dot)
        self.assertEqual(await dispatcher.reassign_task(task, "move-other", "other"), move_other)
        self.assertEqual(await dispatcher.add_instruction(task, "update-other", "Check the reassignment."), update_other)
        self.assertEqual(await dispatcher.reassign_task(task, "move-dot", "dot"), move_dot)
        self.assertEqual(dispatcher.batch_status("changes"), snapshot)
        self.assertEqual(factory.calls, smtp_calls)
        self.assertEqual(callback.calls, event_calls)

    async def test_commit_visible_before_transport_and_duplicate_inflight(self):
        started = asyncio.Event()
        release = threading.Event()
        loop = asyncio.get_running_loop()

        def blocked(*_):
            loop.call_soon_threadsafe(started.set)
            if not release.wait(3):
                raise AssertionError("Delivery was not released")
            return 202, b""

        callback = ScriptedCallback(delivery=blocked)
        events = EventSubscriptions(self.store, clock=self.clock, callback=callback)
        await events.subscribe("dot", url=URL, secret=signing_secret())
        dispatcher = self.open_dispatcher(self.store, self.queue, self.config, events=events)
        store = _Store(self.config.database)
        reopened = Queue(store, 1800, clock=self.clock)
        other = self.open_dispatcher(
            store, reopened, self.config, events=EventSubscriptions(store, clock=self.clock, callback=callback),
        )
        running = asyncio.create_task(dispatcher.batch_send("race", "dot", [TASK], channel="events"))
        try:
            await asyncio.wait_for(started.wait(), 2)
            snapshot = other.batch_status("race")
            self.assertEqual(snapshot["tasks"][0]["state"], "queued")
            self.assertEqual(snapshot["notifications"][0]["attempts"], [{
                "transport": "mcp-events", "state": "sending", "detail": None, "updated_at": self.now,
            }])
            unrelated = await asyncio.wait_for(other.batch_send("unrelated", "dot", [TASK], channel="none"), 2)
            self.assertEqual(unrelated["notification"]["state"], "disabled")
            repeat = await other.batch_send("race", "dot", [TASK], channel="events")
            self.assertEqual(repeat["notification"], {
                "id": snapshot["notifications"][0]["id"], "state": "sending", "detail": None,
            })
        finally:
            release.set()
            result = await running
        self.assertEqual(result["notification"]["state"], "accepted")
        self.assertEqual(result, await other.batch_send("race", "dot", [TASK], channel="events"))
        self.assertEqual(len(callback.calls), 2)

    async def test_delivery_failure_is_not_submission_rollback(self):
        callback = ScriptedCallback(delivery=lambda *_: (400, b""))
        events = EventSubscriptions(self.store, clock=self.clock, callback=callback)
        await events.subscribe("dot", url=URL, secret=signing_secret())
        dispatcher = self.open_dispatcher(self.store, self.queue, self.config, events=events)
        first = await dispatcher.batch_send("batch", "dot", [TASK], channel="events")
        self.assertEqual(first["notification"]["state"], "failed")
        self.assertEqual(await dispatcher.batch_send("batch", "dot", [TASK], channel="events"), first)

        def unexpected(*_):
            raise RuntimeError("transport")

        callback.delivery = unexpected
        with self.assertRaisesRegex(RuntimeError, "transport"):
            await dispatcher.batch_send("exception", "dot", [TASK], channel="events")
        snapshot = dispatcher.batch_status("exception")
        self.assertEqual(snapshot["tasks"][0]["state"], "queued")
        self.assertEqual(snapshot["notifications"][0]["state"], "sending")

        await events.subscribe("other", url=URL, secret=signing_secret())
        claim, = self.queue.claim("dot", 1, "exception")
        task_id = claim["task_id"]

        def fail(*_):
            raise sqlite3.OperationalError("attempt storage unavailable")

        callback.delivery = fail
        with self.assertRaisesRegex(sqlite3.OperationalError, "attempt storage unavailable"):
            await dispatcher.reassign_task(task_id, "move", "other")
        reopened = Queue(self.config.database, 1800, clock=self.clock)
        snapshot = reopened.status("exception")
        task, = snapshot["tasks"]
        self.assertEqual((task["worker"], task["revision"], task["state"]), ("other", 2, "queued"))
        notifications = snapshot["notifications"][1:]
        self.assertEqual([(row["kind"], row["state"]) for row in notifications],
                         [("new_assignment", "sending"), ("revoked", "pending")])
        self.assertEqual(reopened.change(task_id, "move", "reassign", "other"), [row["id"] for row in notifications])
        self.assertEqual(reopened.status("exception"), snapshot)
        with self.assertRaisesRegex(ValueError, "claim is invalid"):
            reopened.get_task("dot", task_id, claim["claim_token"])

    async def test_reserve_failure_rolls_back_every_mutation_before_delivery(self):
        await self.submit("seed")
        claim, = self.queue.claim("dot", 1, "seed")
        before = self.dispatcher.batch_status("seed")
        operations = (
            ("fresh", lambda: self.dispatcher.batch_send(
                "fresh", "dot", [TASK], channel="none",
            )),
            ("seed", lambda: self.dispatcher.ring_doorbell(
                "seed", "dot", "ring-fail", channel="none",
            )),
            ("seed", lambda: self.dispatcher.add_instruction(
                claim["task_id"], "instr-fail", "More guidance.",
            )),
            ("seed", lambda: self.dispatcher.reassign_task(
                claim["task_id"], "move-fail", "other",
            )),
        )
        with patch.object(self.dispatcher.doorbell, "deliver", new_callable=AsyncMock) as deliver:
            for batch, operation in operations:
                with self.subTest(operation=batch), patch.object(
                    _notifications, "reserve",
                    side_effect=sqlite3.OperationalError("reserve failed"),
                ):
                    with self.assertRaisesRegex(sqlite3.OperationalError, "reserve failed"):
                        await operation()
                if batch == "fresh":
                    with self.assertRaisesRegex(ValueError, "Unknown batch"):
                        self.dispatcher.batch_status("fresh")
                else:
                    self.assertEqual(self.dispatcher.batch_status("seed"), before)
            deliver.assert_not_awaited()
        self.assertEqual(
            self.queue.get_task("dot", claim["task_id"], claim["claim_token"])["revision"], 1,
        )

    async def test_failed_delivery_replay_on_reopened_store_keeps_notice_and_attempt_count(self):
        callback = ScriptedCallback(delivery=lambda *_: (400, b""))
        events = EventSubscriptions(self.store, clock=self.clock, callback=callback)
        await events.subscribe("dot", url=URL, secret=signing_secret())
        dispatcher = self.open_dispatcher(self.store, self.queue, self.config, events=events)
        second = TASK.model_copy(update={"project": "Second"})
        first = await dispatcher.batch_send(
            "committed", "dot", [TASK, second], channel="events",
        )
        self.assertEqual(first["notification"]["state"], "failed")

        reopened_store = _Store(self.config.database)
        reopened_events = EventSubscriptions(reopened_store, clock=self.clock, callback=callback)
        reopened = self.open_dispatcher(
            reopened_store, Queue(reopened_store, 1800, clock=self.clock), self.config,
            events=reopened_events,
        )
        with patch.object(_notifications, "reserve", side_effect=AssertionError("new reservation")):
            replay = await reopened.batch_send(
                "committed", "dot", [TASK, second], channel="events",
            )
        self.assertEqual(replay, first)
        snapshot = reopened.batch_status("committed")
        self.assertEqual(
            [task["task_id"] for task in snapshot["tasks"]],
            ["committed:1", "committed:2"],
        )
        self.assertEqual(len(snapshot["notifications"]), 1)
        self.assertEqual(len(snapshot["notifications"][0]["attempts"]), 1)
        self.assertEqual(len([call for call in callback.calls if not call[-1]]), 1)

    async def test_status_snapshot_and_wait(self):
        await self.submit()
        now = 0
        sleeps = []

        def sleep(seconds):
            nonlocal now
            sleeps.append(seconds)
            now += seconds

        fake_time = SimpleNamespace(monotonic=lambda: now, sleep=Mock(side_effect=sleep))
        with patch("babojubus.dispatch.dispatcher.time", fake_time):
            queued = self.dispatcher.batch_status("batch")
            fake_time.sleep.assert_not_called()
            self.assertEqual(self.dispatcher.batch_status("batch", wait=5), queued)
            self.assertEqual(sleeps, [2, 2, 1])
            with self.assertRaisesRegex(ValueError, "positive number"):
                self.dispatcher.batch_status("missing", wait=-1)
            with self.assertRaisesRegex(ValueError, "Unknown batch"):
                self.dispatcher.batch_status("missing", wait=10)

            def finish(seconds):
                sleep(seconds)
                claim, = self.queue.claim("dot", 1, "batch")
                self.queue.submit("dot", claim["task_id"], claim["claim_token"], claim["revision"], UNVERIFIED)

            fake_time.sleep.side_effect = finish
            status = self.dispatcher.batch_status("batch", wait=10)
            self.assertEqual((status["tasks"][0]["state"], status["tasks"][0]["result"]),
                             ("unverified", UNVERIFIED.model_dump()))
            self.assertEqual(sleeps, [2, 2, 1, 2])
            self.assertEqual(self.dispatcher.batch_status("batch", wait=10), status)
            self.assertEqual(sleeps, [2, 2, 1, 2])

    async def test_status_wait_for_last_task_in_mixed_terminal_batch(self):
        await self.submit(tasks=[TASK] * 3)
        claims = self.queue.claim("dot", 3, "batch")
        for claim, result in zip(claims[:2], (COMPLETED, UNVERIFIED)):
            self.queue.submit("dot", claim["task_id"], claim["claim_token"], claim["revision"], result)

        def finish(seconds):
            claim = claims[2]
            self.queue.submit("dot", claim["task_id"], claim["claim_token"], claim["revision"], BLOCKED)

        fake_time = SimpleNamespace(monotonic=Mock(side_effect=[0, 0, 2]), sleep=Mock(side_effect=finish))
        with patch("babojubus.dispatch.dispatcher.time", fake_time):
            status = self.dispatcher.batch_status("batch", wait=10)
            fake_time.sleep.assert_called_once_with(2)
            self.assertEqual([task["state"] for task in status["tasks"]], ["completed", "unverified", "blocked"])
            self.assertEqual(status["tasks"][2]["result"], BLOCKED.model_dump())
            fake_time.sleep.reset_mock()
            self.assertEqual(self.dispatcher.batch_status("batch", wait=10), status)
            fake_time.sleep.assert_not_called()

    async def test_status_preserves_projection(self):
        submission = await self.submit()
        claim, = self.queue.claim("dot", 1, "batch")
        task_id = claim["task_id"]
        self.queue.progress("dot", task_id, claim["claim_token"], "In progress")
        self.assertEqual(self.dispatcher.batch_status("batch"), {
            "batch_id": "batch",
            "tasks": [{
                "task_id": task_id, "worker": "dot", "state": "claimed", "revision": 1,
                "claimed_at": self.now, "lease_until": claim["lease_until"], "progress": "In progress", "result": None,
                "review": None,
            }],
            "notifications": [{
                **submission["notification"], "worker": "dot", "kind": "new", "task": None,
                "updated_at": self.now, "attempts": [],
            }],
            "review_support": "available",
        })

    async def test_review_tools_are_strict_and_name_only_fixed_errors(self):
        await self.submit()
        claim, = self.queue.claim("dot", 1, "batch")
        self.queue.submit("dot", claim["task_id"], claim["claim_token"], 1, BLOCKED)
        self.now += 60
        window = {"worker": "dot", "from_utc": format_utc(self.now - 60), "until_utc": format_utc(self.now)}
        marker = "sensitive-argument-marker"
        async with Client(dispatcher_server(self.dispatcher), mode="legacy") as client:
            tools = {tool.name: tool for tool in (await client.list_tools()).tools}
            self.assertTrue(tools["bridge_find_results"].annotations.read_only_hint)
            self.assertFalse(tools["bridge_set_result_review"].annotations.read_only_hint)
            self.assertTrue(tools["bridge_set_result_review"].annotations.idempotent_hint)
            page = (await client.call_tool("bridge_find_results", window)).structured_content
            self.assertEqual(page, self.dispatcher.find_results("dot", window["from_utc"], window["until_utc"]))
            row, = page["results"]
            self.assertNotIn(BLOCKED.body, repr(page))
            request = {
                "task_id": row["task_id"], "flagged": True,
                "expected_generation": 0, "expected_epoch": row["review"]["epoch"],
            }
            for tool, arguments in (
                ("bridge_find_results", {**window, "limit": "50"}),
                ("bridge_find_results", {**window, "limit": True}),
                ("bridge_find_results", {**window, "worker": [marker]}),
                ("bridge_find_results", {**window, "cursor": {"value": marker}}),
                ("bridge_find_results", {**window, "from_utc": marker}),
                ("bridge_set_result_review", {**request, "flagged": "true"}),
                ("bridge_set_result_review", {**request, "flagged": 1}),
                ("bridge_set_result_review", {**request, "expected_generation": False}),
                ("bridge_set_result_review", {**request, "expected_generation": marker}),
                ("bridge_set_result_review", {**request, "expected_epoch": marker}),
            ):
                with self.subTest(tool=tool, arguments=arguments):
                    refused = await client.call_tool(tool, arguments)
                    self.assertTrue(refused.is_error)
                    self.assertNotIn(marker, refused.content[0].text)
            before = self.queue.status("batch")
            receipt = (await client.call_tool("bridge_set_result_review", request)).structured_content
            self.assertEqual(receipt["review"], {**row["review"], "flagged": True, "generation": 1})
            replay = await client.call_tool("bridge_set_result_review", request)
            self.assertEqual(replay.structured_content, receipt)
            status = (await client.call_tool("bridge_batch_status", {"batch_id": "batch"})).structured_content
            before["tasks"][0]["review"] = receipt["review"]
            self.assertEqual(status, before)
            conflict = await client.call_tool("bridge_set_result_review", {**request, "flagged": False})
            unknown = await client.call_tool("bridge_set_result_review", {**request, "task_id": "batch:9"})
            future = await client.call_tool("bridge_find_results", {**window, "until_utc": format_utc(self.now + 1)})
        for refused, message in (
            (conflict, "REVIEW_CONFLICT: Review state changed. Read status before retrying."),
            (unknown, "UNKNOWN_RESULT: Unknown task."),
            (future, "INVALID_INCIDENT_WINDOW: Use a past UTC window with an exclusive end."),
        ):
            self.assertTrue(refused.is_error)
            self.assertTrue(refused.content[0].text.endswith(message), refused.content[0].text)

    async def test_bridge_call_exposes_only_public_rejections(self):
        from mcp.server.mcpserver.exceptions import ToolError

        async def public_async():
            raise BridgeRejection("Public async rejection.")

        def public_sync():
            raise PublicBridgeError("UNKNOWN_WORKER", "Unknown worker.")

        def public_thread():
            raise BridgeRejection("Public thread rejection.")

        async def internal_async():
            raise ValueError("sensitive internal detail")

        def internal_sync():
            raise ValueError("sensitive internal detail")

        def cli_only():
            raise BridgeError("CONFIG_INVALID", "/private/config.json is invalid.")

        for call, message in (
            (lambda: bridge_call(public_async), "Public async rejection."),
            (lambda: bridge_call(public_sync), "UNKNOWN_WORKER: Unknown worker."),
            (lambda: bridge_call(asyncio.to_thread, public_thread), "Public thread rejection."),
        ):
            with self.subTest(message=message):
                with self.assertRaises(ToolError) as caught:
                    await call()
                self.assertEqual(str(caught.exception), message)
        for call, expected in (
            (lambda: bridge_call(internal_async), ValueError),
            (lambda: bridge_call(internal_sync), ValueError),
            (lambda: bridge_call(asyncio.to_thread, internal_sync), ValueError),
            (lambda: bridge_call(cli_only), BridgeError),
        ):
            with self.subTest(call=call):
                with self.assertRaises(expected) as caught:
                    await call()
                self.assertNotIsInstance(caught.exception, ToolError)
                if expected is ValueError:
                    self.assertEqual(str(caught.exception), "sensitive internal detail")
                else:
                    self.assertIn("/private/config.json", str(caught.exception))

        server = dispatcher_server(self.dispatcher)
        arguments = {
            "batch_id": "error-map", "worker": "dot", "tasks": [TASK.model_dump()], "channel": "none",
        }
        async with Client(server, mode="legacy") as client:
            with patch.object(self.dispatcher, "batch_send", side_effect=BridgeRejection("Public rejection.")):
                public = await client.call_tool("bridge_batch_send", arguments)
            self.assertTrue(public.is_error)
            self.assertIn("Public rejection.", public.content[0].text)
            with patch.object(self.dispatcher, "batch_send", side_effect=ValueError("sensitive internal detail")):
                internal = await client.call_tool("bridge_batch_send", arguments)
            self.assertTrue(internal.is_error)
            self.assertNotIn("sensitive internal detail", internal.content[0].text)
            self.assertIn("Error executing tool bridge_batch_send", internal.content[0].text)

    async def test_cli_and_mcp_share_auto_default_and_reject_changed_channel(self):
        config_path = self.root / "config.json"
        config_path.write_text(self.config.model_dump_json())
        command = [sys.executable, "-m", "babojubus", "--config", str(config_path)]

        async def cli(batch, *arguments):
            return await asyncio.to_thread(
                subprocess.run, [*command, "dispatch", batch, "--worker", "dot", *arguments],
                input=TASK.model_dump_json(), capture_output=True, text=True, timeout=120,
            )

        server = StdioServerParameters(
            command=command[0], args=[*command[1:], "dispatcher"], env=os.environ.copy(),
        )
        async with Client(server, mode="legacy") as client:
            async def mcp(batch, **arguments):
                return await client.call_tool("bridge_batch_send", {
                    "batch_id": batch, "worker": "dot", "tasks": [TASK.model_dump()], **arguments,
                })

            cli_first = await cli("cli-first")
            self.assertEqual(cli_first.returncode, 0, cli_first.stderr)
            for arguments in ({}, {"channel": "auto"}):
                replay = await mcp("cli-first", **arguments)
                self.assertFalse(replay.is_error)
                self.assertEqual(replay.structured_content, json.loads(cli_first.stdout))

            for batch, arguments in (("mcp-default", {}), ("mcp-explicit", {"channel": "auto"})):
                mcp_first = await mcp(batch, **arguments)
                self.assertFalse(mcp_first.is_error)
                replay = await cli(batch)
                self.assertEqual(replay.returncode, 0, replay.stderr)
                self.assertEqual(json.loads(replay.stdout), mcp_first.structured_content)

            before = self.queue.status("cli-first")
            conflict = await mcp("cli-first", channel="events")
            self.assertTrue(conflict.is_error)
            self.assertIn("different submission", conflict.content[0].text)
            self.assertEqual(self.queue.status("cli-first"), before)
            before = self.queue.status("mcp-default")
            cli_conflict = await cli("mcp-default", "--channel", "events")
            self.assertEqual(cli_conflict.returncode, 2)
            self.assertIn("different submission", cli_conflict.stderr)
            self.assertEqual(self.queue.status("mcp-default"), before)

            legacy = await self.submit("legacy", channel="events")
            before = self.queue.status("legacy")
            legacy_cli = await cli("legacy", "--channel", "events")
            self.assertEqual(legacy_cli.returncode, 0, legacy_cli.stderr)
            self.assertEqual(json.loads(legacy_cli.stdout), legacy)
            legacy_mcp = await mcp("legacy", channel="events")
            self.assertFalse(legacy_mcp.is_error)
            self.assertEqual(legacy_mcp.structured_content, legacy)
            changed_default = await cli("legacy")
            self.assertEqual(changed_default.returncode, 2)
            self.assertIn("different submission", changed_default.stderr)
            self.assertEqual(self.queue.status("legacy"), before)
