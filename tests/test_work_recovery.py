import asyncio
import base64
import io
import json
import os
import sqlite3
import sys
import tempfile
import unittest
import urllib.parse
from contextlib import contextmanager, redirect_stderr, redirect_stdout
from pathlib import Path
from unittest.mock import patch

import httpx
from mcp import Client
from starlette.testclient import TestClient

from babojubus import __main__ as cli
from babojubus.notify import _notifications
from babojubus.dispatch import _node_credential, remote
from babojubus import runtime
from babojubus.core._encoding import MAX_WORK_RESPONSE_BYTES
from babojubus.hub._hub_nodes import HubNodes, NodeAuthenticationError
from babojubus.hub.dispatcher_mcp import dispatcher_server
from babojubus.core._incident_review import format_utc
from babojubus.core._node_protocol import PROTOCOL_VERSION
from babojubus.storage._hub_storage import generate_hub_key
from babojubus.dispatch._remote_dispatcher import RemoteDispatcher
from babojubus.storage._storage import open_hub
from babojubus.notify._subscriptions import EventSubscriptions
from babojubus.configuration.settings import Config, Worker
from babojubus.notify.doorbell import Doorbell
from babojubus.core.errors import PublicBridgeError, RemoteOutcomeUnknown
from babojubus.notify.hub_delivery import HubDelivery
from babojubus.prepare.manifest import create_manifest
from babojubus.queue.queue import Queue
from babojubus.core._batch_admission import admit_batch
from babojubus.core._hub_status import HUB_STATUS_ATTEMPT_LIMIT, HUB_STATUS_NOTIFICATION_LIMIT
from babojubus.core._task_outcome import Result
from babojubus.core.task_snapshot import Task


ORIGIN = "https://hub.example.test"
EVENT_URL = "https://receiver.example.test/callback"
EVENT_SECRET = "whsec_" + base64.b64encode(b"k" * 32).decode("ascii")


def make_task(marker: str) -> Task:
    return Task(
        task_version=2, project="Recovery",
        instruction=f"Review the recovery fixture for {marker}.",
        model="gpt-6.3-astra", effort="high", allowed_paths=["main.py"],
        artifacts={"main.py": f"value = {marker!r}\n"},
    )


def write_private(path: Path, text: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    os.chmod(path.parent, 0o700)
    path.write_text(text, encoding="utf-8")
    os.chmod(path, 0o600)


class RecoveryCallback:
    def __init__(self):
        self.delivery = None
        self.calls = []

    def __call__(self, url, subscription_id, event_id, payload, keys, *, read_challenge=False):
        self.calls.append((url, subscription_id, event_id, payload.copy(), tuple(keys), read_challenge))
        if read_challenge:
            return 200, json.dumps({"challenge": payload["challenge"]}).encode("utf-8")
        if self.delivery is not None:
            return self.delivery(
                url, subscription_id, event_id, payload, keys, read_challenge=read_challenge,
            )
        return 202, b""

    @property
    def deliveries(self) -> int:
        return sum(not call[-1] for call in self.calls)


class LossPlan:
    def __init__(self):
        self._paths = []

    def lose_next(self, path: str) -> None:
        self._paths.append(path)

    def __call__(self, method: str, path: str) -> bool:
        if path in self._paths:
            self._paths.remove(path)
            return True
        return False


class HubTestClient(TestClient):
    """Run real ASGI Hub requests in-process, optionally dropping a committed response."""

    def __init__(self, app, *, origin: str, loss=None, **kwargs):
        self._loss = loss
        super().__init__(
            app, base_url=origin, raise_server_exceptions=True,
            follow_redirects=kwargs.get("follow_redirects", False),
        )

    def __enter__(self):
        # Avoid TestClient's lifespan/background task; work routes run per request.
        return self

    def __exit__(self, *exc_info):
        self.close()
        return False

    @contextmanager
    def stream(self, method: str, url, **kwargs):
        path = urllib.parse.urlsplit(str(url)).path
        with super().stream(method, url, **kwargs) as response:
            if self._loss is not None and self._loss(method, path):
                response.read()  # The real app already committed before cutting the response.
                raise httpx.ReadError("simulated lost response after commit")
            yield response


class WorkRecoveryTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory())).resolve()
        os.chmod(self.root, 0o700)
        self.now = 10_000
        self.clock = lambda: self.now
        generate_hub_key(self.root / "hub.key")
        environment = patch.dict(os.environ, {
            "HUB_RECOVERY_DOT_TOKEN": "a" * 40,
            "HUB_RECOVERY_OTHER_TOKEN": "b" * 40,
        })
        environment.start()
        self.addCleanup(environment.stop)
        self.hub_config = Config(
            mode="hub", database=str(self.root / "hub.sqlite3"),
            workers={
                "dot": {"token_env": "HUB_RECOVERY_DOT_TOKEN"},
                "other": {"token_env": "HUB_RECOVERY_OTHER_TOKEN"},
            },
            hub={
                "origin": ORIGIN, "key_file": str(self.root / "hub.key"),
                "listen": {
                    "mode": "ingress", "trusted_upstream": True,
                    "host": "127.0.0.1", "port": 8743,
                },
            },
        )
        self.callback = RecoveryCallback()
        self.loss = LossPlan()
        self.parts = self._open_parts()
        self.app = runtime.build_hub_app(self.hub_config, parts=self.parts, clock=self.clock)

        enrollment = self.parts.nodes.redeem(self.parts.nodes.issue_invite(ttl=3600).invitation)
        node_dir = self.root / "node"
        node_dir.mkdir(mode=0o700)
        os.chmod(node_dir, 0o700)
        self.config_path = node_dir / "config.json"
        write_private(self.config_path, json.dumps({
            "mode": "remote", "remote": {"origin": ORIGIN, "credential_file": "credential.json"},
        }))
        self.remote_config = Config.load(self.config_path)
        _node_credential.persist_credential(
            self.remote_config, self.config_path, origin=ORIGIN, hub_id=enrollment.hub_id,
            node_id=enrollment.node_id, credential=enrollment.credential, replacing=False,
        )
        destination = _node_credential.bound_destination(self.remote_config, self.config_path)
        self.dispatcher = RemoteDispatcher(self.remote_config, self.config_path, destination)

    def _open_parts(self):
        store = open_hub(
            self.hub_config.database, key_source=self.hub_config.hub.key_file, clock=self.clock,
        )
        events = EventSubscriptions(store, clock=self.clock, callback=self.callback)
        doorbell = Doorbell(store, self.hub_config, clock=self.clock, events=events)
        queue = Queue(store, self.hub_config.lease_seconds, clock=self.clock)
        nodes = HubNodes(store, origin=ORIGIN, clock=self.clock)
        return runtime.HubParts(store, queue, events, doorbell, nodes, self.clock)

    def _restart_hub(self):
        self.parts = self._open_parts()
        self.app = runtime.build_hub_app(self.hub_config, parts=self.parts, clock=self.clock)

    @contextmanager
    def _remote_client(self):
        def factory(**kwargs):
            return HubTestClient(self.app, origin=ORIGIN, loss=self.loss, **kwargs)
        with patch.object(remote.httpx, "Client", new=factory):
            yield

    async def _expect_unknown(self, operation, guidance: str):
        with self.assertRaises(RemoteOutcomeUnknown) as caught:
            await operation
        self.assertEqual(caught.exception.code, "REMOTE_OUTCOME_UNKNOWN")
        self.assertIn(guidance, str(caught.exception))

    async def _expect_rejection(self, operation, code: str):
        with self.assertRaises(PublicBridgeError) as caught:
            await operation
        self.assertNotIsInstance(caught.exception, RemoteOutcomeUnknown)
        self.assertEqual(caught.exception.code, code)

    async def test_lost_committed_responses_replay_once_after_restart_and_conflicts_reject(self):
        task = make_task("recovery")
        with self._remote_client():
            self.loss.lose_next(remote.WORK_PATHS["submit"])
            await self._expect_unknown(
                self.dispatcher.batch_send("recover", "dot", [task], channel="none"),
                "Outcome is unknown for batch recover",
            )
            submitted = self.dispatcher.batch_status("recover")
            self.assertEqual(len(submitted["tasks"]), 1)
            task_id = submitted["tasks"][0]["task_id"]
            submit_notice_id = submitted["notifications"][0]["id"]

            self.loss.lose_next(remote.WORK_PATHS["instruction"])
            await self._expect_unknown(
                self.dispatcher.add_instruction(task_id, "instr-1", "Apply recovery guidance."),
                "Outcome is unknown for change request instr-1",
            )
            after_instruction = self.dispatcher.batch_status("recover")
            self.assertEqual(after_instruction["tasks"][0]["revision"], 2)
            self.assertEqual(len(after_instruction["notifications"]), 2)
            instruction_notice_id = after_instruction["notifications"][-1]["id"]

            self.loss.lose_next(remote.WORK_PATHS["ring"])
            await self._expect_unknown(
                self.dispatcher.ring_doorbell("recover", "dot", "ring-1", channel="none"),
                "Outcome is unknown for reminder request ring-1",
            )
            after_ring = self.dispatcher.batch_status("recover")
            self.assertEqual(len(after_ring["notifications"]), 3)
            ring_notice_id = after_ring["notifications"][-1]["id"]

            claim, = self.parts.queue.claim("dot", 1)
            self.assertEqual(claim["task_id"], task_id)
            self.loss.lose_next(remote.WORK_PATHS["reassign"])
            await self._expect_unknown(
                self.dispatcher.reassign_task(task_id, "move-1", "other"),
                "Outcome is unknown for change request move-1",
            )
            committed = self.dispatcher.batch_status("recover")
            task_state = committed["tasks"][0]
            self.assertEqual((task_state["task_id"], task_state["worker"], task_state["revision"]),
                             (task_id, "other", 3))
            self.assertEqual(len(committed["notifications"]), 5)
            reassignment = committed["notifications"][3:]
            self.assertEqual(
                [(notice["kind"], notice["worker"]) for notice in reassignment],
                [("new_assignment", "other"), ("revoked", "dot")],
            )
            reassign_notice_ids = [notice["id"] for notice in reassignment]
        self.assertEqual([
            notice["id"] for notice in committed["notifications"]
        ], [submit_notice_id, instruction_notice_id, ring_notice_id, *reassign_notice_ids])

        self._restart_hub()

        with self._remote_client(), patch.object(
            _notifications, "reserve", side_effect=AssertionError("Identical replay reserved a new notice"),
        ) as reserve:
            # Identical replays after restart return the same committed receipts without new effects.
            replayed_submit = await self.dispatcher.batch_send("recover", "dot", [task], channel="none")
            self.assertEqual(replayed_submit["batch_id"], "recover")
            self.assertEqual(replayed_submit["notification"]["id"], submit_notice_id)
            replayed_instruction = await self.dispatcher.add_instruction(
                task_id, "instr-1", "Apply recovery guidance.",
            )
            replayed_ring = await self.dispatcher.ring_doorbell(
                "recover", "dot", "ring-1", channel="none",
            )
            replayed_reassign = await self.dispatcher.reassign_task(task_id, "move-1", "other")
            self.assertEqual(
                [item["id"] for item in replayed_instruction["notifications"]],
                [instruction_notice_id],
            )
            self.assertEqual(replayed_ring["id"], ring_notice_id)
            self.assertEqual(
                [item["id"] for item in replayed_reassign["notifications"]],
                reassign_notice_ids,
            )
            self.assertEqual(self.dispatcher.batch_status("recover"), committed)
            reserve.assert_not_called()

            # Changed arguments with the same IDs are explicit rejections, not outcome-unknown.
            await self._expect_rejection(
                self.dispatcher.batch_send("recover", "dot", [make_task("changed")], channel="none"),
                "BATCH_CONFLICT",
            )
            await self._expect_rejection(
                self.dispatcher.add_instruction(task_id, "instr-1", "Different guidance."),
                "REQUEST_CONFLICT",
            )
            await self._expect_rejection(
                self.dispatcher.ring_doorbell("recover", "dot", "ring-1", channel="events"),
                "REQUEST_CONFLICT",
            )
            await self._expect_rejection(
                self.dispatcher.reassign_task(task_id, "move-1", "dot"),
                "REQUEST_CONFLICT",
            )
            self.assertEqual(self.dispatcher.batch_status("recover"), committed)

    async def test_lost_review_reply_is_already_committed_before_the_same_request_repeats_it(self):
        with self._remote_client():
            await self.dispatcher.batch_send("review", "dot", [make_task("review")], channel="none")
            claim, = self.parts.queue.claim("dot", 1)
            self.parts.queue.submit(
                "dot", claim["task_id"], claim["claim_token"], 1, Result(outcome="unverified", body="Partly checked."),
            )
            window = "dot", format_utc(self.now), format_utc(self.now + 1)
            self.now += 60
            original = self.dispatcher.batch_status("review")
            page = self.dispatcher.find_results(*window)
            task, = original["tasks"]
            request = {
                "flagged": True, "expected_generation": 0, "expected_epoch": task["review"]["epoch"],
            }
            self.loss.lose_next(remote.WORK_PATHS["set_result_review"])
            await self._expect_unknown(
                asyncio.to_thread(self.dispatcher.set_result_review, task["task_id"], **request),
                "Outcome is unknown for this result review.",
            )

        self._restart_hub()

        with self._remote_client():
            # Read before repeating the request: a repeat would also hide a mark that was never stored.
            marked = {**task["review"], "flagged": True, "generation": 1}
            committed = {**original, "tasks": [{**task, "review": marked}]}
            self.assertEqual(self.dispatcher.batch_status("review"), committed)
            self.assertEqual(self.dispatcher.find_results(*window), {
                **page, "results": [{**page["results"][0], "review": marked}],
            })
            self.assertEqual(
                self.dispatcher.set_result_review(task["task_id"], **request),
                {"task_id": task["task_id"], "review": marked},
            )
            self.assertEqual(self.dispatcher.batch_status("review"), committed)

    async def test_replays_and_rejections_precede_worker_registry_policy(self):
        task = make_task("registry")
        expired_task = make_task("expired")
        with self._remote_client():
            submitted = await self.dispatcher.batch_send("registry", "dot", [task], channel="none")
            ring = await self.dispatcher.ring_doorbell("registry", "dot", "ring-registry", channel="none")
            task_id = self.dispatcher.batch_status("registry")["tasks"][0]["task_id"]
            moved = await self.dispatcher.reassign_task(task_id, "move-registry", "other")
            await self.dispatcher.batch_send("expired-batch", "dot", [expired_task], channel="none")
            await self.dispatcher.batch_send("ring-expired", "dot", [expired_task], channel="none")
            committed = self.dispatcher.batch_status("registry")
            owner = self.dispatcher._destination.node_id
            with self.parts.store.transaction() as db:
                accessor = self.parts.store.accessor(db)
                batch_lookup = accessor.tombstone_lookup("batch", owner, "expired-batch")
                accessor.mark_tombstone("batch", batch_lookup, self.now)
                ring_event = self.parts.store.event_tag(owner, "ring", "expired-ring")
                ring_lookup = accessor.tombstone_lookup("ring", owner, ring_event)
                accessor.mark_tombstone("ring", ring_lookup, self.now)
                change_key = self.parts.store.change_tag(owner, "expired-change")
                change_lookup = accessor.tombstone_lookup("change", owner, change_key)
                accessor.mark_tombstone("change", change_lookup, self.now)

        self.hub_config = self.hub_config.model_copy(deep=True)
        self.hub_config.workers = {"extra": Worker(token_env="HUB_RECOVERY_OTHER_TOKEN")}
        self._restart_hub()

        with self._remote_client():
            replayed_submit = await self.dispatcher.batch_send(
                "registry", "dot", [task], channel="none",
            )
            self.assertEqual(replayed_submit, submitted)
            self.assertEqual(
                await self.dispatcher.ring_doorbell(
                    "registry", "dot", "ring-registry", channel="none",
                ),
                ring,
            )
            self.assertEqual(
                await self.dispatcher.reassign_task(task_id, "move-registry", "other"),
                moved,
            )
            await self._expect_rejection(
                self.dispatcher.batch_send(
                    "registry", "dot", [make_task("changed")], channel="none",
                ),
                "BATCH_CONFLICT",
            )
            await self._expect_rejection(
                self.dispatcher.ring_doorbell(
                    "registry", "dot", "ring-registry", channel="events",
                ),
                "REQUEST_CONFLICT",
            )
            await self._expect_rejection(
                self.dispatcher.reassign_task(task_id, "move-registry", "dot"),
                "REQUEST_CONFLICT",
            )
            await self._expect_rejection(
                self.dispatcher.batch_send(
                    "expired-batch", "dot", [expired_task], channel="none",
                ),
                "BATCH_EXPIRED",
            )
            await self._expect_rejection(
                self.dispatcher.ring_doorbell(
                    "ring-expired", "dot", "expired-ring", channel="none",
                ),
                "REQUEST_EXPIRED",
            )
            await self._expect_rejection(
                self.dispatcher.reassign_task(task_id, "expired-change", "dot"),
                "REQUEST_EXPIRED",
            )
            await self._expect_rejection(
                self.dispatcher.batch_send(
                    "new-batch", "dot", [make_task("new")], channel="none",
                ),
                "UNKNOWN_WORKER",
            )
            await self._expect_rejection(
                self.dispatcher.ring_doorbell(
                    "registry", "dot", "new-ring", channel="none",
                ),
                "UNKNOWN_WORKER",
            )
            await self._expect_rejection(
                self.dispatcher.reassign_task(task_id, "new-move", "dot"),
                "UNKNOWN_WORKER",
            )
            self.assertEqual(self.dispatcher.batch_status("registry"), committed)

    def _register_workers(self, *workers: str) -> None:
        self.hub_config = self.hub_config.model_copy(deep=True)
        self.hub_config.workers = {
            worker: Worker(token_env=f"HUB_RECOVERY_{worker.upper()}_TOKEN") for worker in workers
        }
        self._restart_hub()

    async def test_lost_automatic_submission_is_recovered_with_the_worker_it_names(self):
        task = make_task("lost")
        path = self.root / "lost.json"
        write_private(path, task.model_dump_json())

        async def cli_send(batch, worker=None):
            output, errors = io.StringIO(), io.StringIO()
            argv = [
                "babojubus", "--json-errors", "--config", str(self.config_path), "dispatch", batch, "--channel", "events",
                "--task", str(path), *(("--worker", worker) if worker else ()),
            ]

            def run():
                with patch.object(sys, "argv", argv), redirect_stdout(output), redirect_stderr(errors):
                    cli.main()

            try:
                await asyncio.to_thread(run)
            except SystemExit:
                return None, errors.getvalue()
            return json.loads(output.getvalue()), None

        async def mcp_send(batch, worker=None):
            async with Client(dispatcher_server(self.dispatcher)) as client:
                reply = await client.call_tool("bridge_batch_send", {
                    "batch_id": batch, "tasks": [task.model_dump(mode="json")], "channel": "events",
                    **({"worker": worker} if worker else {}),
                })
            return (None, reply.content[0].text) if reply.is_error else (reply.structured_content, None)

        lost = {
            "lost-cli": '{"error": {"code": "REMOTE_OUTCOME_UNKNOWN", "retryable": false, "worker": "dot"}}',
            "lost-mcp": "REMOTE_OUTCOME_UNKNOWN: Outcome is unknown for batch lost-mcp to Worker dot",
        }
        for batch, send in (("lost-cli", cli_send), ("lost-mcp", mcp_send)):
            with self.subTest(batch=batch), self._remote_client():
                self._register_workers("dot")
                self.loss.lose_next("/hub/v1/work/submit")
                _, failure = await send(batch)
                self.assertIn(lost[batch], failure)
                committed = self.dispatcher.batch_status(batch)

                self._register_workers("dot", "other")
                self.assertIn("WORKER_REQUIRED", (await send(batch))[1])
                self._register_workers("other")
                self.assertIn("BATCH_CONFLICT", (await send(batch))[1])
                receipt, _ = await send(batch, "dot")
                notice, = committed["notifications"]
                self.assertEqual(
                    (receipt["batch_id"], receipt["worker"], receipt["notification"]["id"]), (batch, "dot", notice["id"]),
                )
                self.assertEqual(self.dispatcher.batch_status(batch), committed)
                self.assertEqual([entry["worker"] for entry in committed["tasks"]], ["dot"])

    async def test_failed_simulated_notice_leaves_work_for_explicit_reminder(self):
        await self.parts.events.subscribe("dot", url=EVENT_URL, secret=EVENT_SECRET)
        self.callback.delivery = lambda *args, **kwargs: (400, b"")
        task = make_task("notice")
        with self._remote_client():
            sent = await self.dispatcher.batch_send("notice-fail", "dot", [task], channel="events")
            notice_id = sent["notification"]["id"]
            self.assertEqual(sent["notification"]["state"], "pending")

            async with HubDelivery(
                self.parts.store, self.parts.doorbell, clock=self.parts.clock,
            ).running():
                deadline = asyncio.get_running_loop().time() + 2
                while self.parts.doorbell.notification_receipt(notice_id)["state"] in {"pending", "sending"}:
                    if asyncio.get_running_loop().time() >= deadline:
                        self.fail("Hub delivery did not settle failed notice.")
                    await asyncio.sleep(0.01)
            self.assertEqual(self.parts.doorbell.notification_receipt(notice_id), {
                "id": notice_id, "state": "failed", "detail": "MCP event rejected (HTTP 400).",
            })
            failed_status = self.dispatcher.batch_status("notice-fail")
            task_id = failed_status["tasks"][0]["task_id"]
            self.assertEqual(failed_status["tasks"][0]["state"], "queued")
            failed_notice = failed_status["notifications"][0]
            self.assertEqual(
                (failed_notice["id"], failed_notice["kind"], failed_notice["state"], failed_notice["detail"]),
                (notice_id, "new", "failed", "MCP event rejected (HTTP 400)."),
            )
            self.assertEqual(failed_notice["attempts"], [{
                "transport": "mcp-events", "state": "failed",
                "detail": "MCP event rejected (HTTP 400).", "updated_at": self.now,
            }])
            self.assertEqual(self.callback.deliveries, 1)

            self._restart_hub()
            self.callback.delivery = lambda *args, **kwargs: (202, b"")
            reminder = await self.dispatcher.ring_doorbell(
                "notice-fail", "dot", "remind-after-failure", channel="events",
            )
            self.assertNotEqual(reminder["id"], notice_id)
            self.assertEqual(reminder["state"], "pending")

            # Only the explicit reminder is pending; the failed notice is not retried.
            async with HubDelivery(
                self.parts.store, self.parts.doorbell, clock=self.parts.clock,
            ).running():
                deadline = asyncio.get_running_loop().time() + 2
                while self.parts.doorbell.notification_receipt(reminder["id"])["state"] in {"pending", "sending"}:
                    if asyncio.get_running_loop().time() >= deadline:
                        self.fail("Hub delivery did not settle explicit reminder.")
                    await asyncio.sleep(0.01)
            accepted = {
                "id": reminder["id"], "state": "accepted",
                "detail": "MCP event acknowledged (HTTP 202).",
            }
            self.assertEqual(self.parts.doorbell.notification_receipt(reminder["id"]), accepted)
            self.assertEqual(self.callback.deliveries, 2)

            # Replaying the reminder returns the durable receipt without another delivery.
            self.assertEqual(
                await self.dispatcher.ring_doorbell(
                    "notice-fail", "dot", "remind-after-failure", channel="events",
                ),
                accepted,
            )
            self.assertEqual(self.callback.deliveries, 2)
            final = self.dispatcher.batch_status("notice-fail")
            self.assertEqual(final["tasks"][0]["task_id"], task_id)
            self.assertEqual(final["tasks"][0]["state"], "queued")
            self.assertEqual(
                [(item["id"], item["kind"], item["state"]) for item in final["notifications"]],
                [(notice_id, "new", "failed"), (reminder["id"], "manual", "accepted")],
            )

    async def test_status_retrieval_bounds_oversized_history_and_keeps_completed_result(self):
        task = make_task("oversized-history")
        with self._remote_client():
            await self.dispatcher.batch_send("oversized", "dot", [task], channel="none")
        claimed = self.parts.queue.claim("dot", 1)[0]
        result = Result(
            outcome="completed", body="Findings remain retrievable despite notification history.",
            model=task.model, effort=task.effort, run_reference="run-oversized-history",
        )
        self.assertEqual(self.parts.queue.submit(
            "dot", claimed["task_id"], claimed["claim_token"], claimed["revision"], result,
        )["state"], "completed")

        notice_count = HUB_STATUS_NOTIFICATION_LIMIT * 12
        attempt_count = HUB_STATUS_ATTEMPT_LIMIT * 5
        detail = "SMTP is not configured for this worker and no MCP Events subscription is active."
        with self.parts.store.transaction() as db:
            ref = db.execute(
                "SELECT ref FROM dispatcher_batches WHERE owner = ? AND local_id = ?",
                (self.dispatcher._destination.node_id, "oversized"),
            ).fetchone()["ref"]
            db.executemany(
                """INSERT INTO notifications(id, event, batch, worker, kind, channel, task,
                                             state, detail, updated_at)
                   VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
                (
                    (f"history-{i:05d}", f"event-{i}", ref, "dot", "manual", "none", None,
                     "disabled", detail, self.now + i)
                    for i in range(notice_count)
                ),
            )
            db.executemany(
                """INSERT INTO deliveries(notification, sequence, transport, state, detail, updated_at)
                   VALUES (?, ?, ?, ?, ?, ?)""",
                (
                    (f"history-{i:05d}", sequence, "smtp", "disabled", detail, self.now + sequence)
                    for i in range(notice_count)
                    for sequence in range(1, attempt_count + 1)
                ),
            )

        # This synthetic history would exceed the 16 MiB remote response bound without projection limits.
        with self._remote_client():
            status = self.dispatcher.batch_status("oversized")

        self.assertEqual(status["tasks"][0]["state"], "completed")
        self.assertEqual(status["tasks"][0]["result"], result.model_dump(mode="json"))
        first_retained = notice_count - HUB_STATUS_NOTIFICATION_LIMIT
        self.assertEqual(
            [notice["id"] for notice in status["notifications"]],
            [f"history-{i:05d}" for i in range(first_retained, notice_count)],
        )
        for notice in status["notifications"]:
            self.assertEqual(len(notice["attempts"]), HUB_STATUS_ATTEMPT_LIMIT)
        first_attempts = status["notifications"][0]["attempts"]
        self.assertEqual(
            [attempt["updated_at"] for attempt in first_attempts],
            [self.now + sequence for sequence in range(
                attempt_count - HUB_STATUS_ATTEMPT_LIMIT + 1, attempt_count + 1,
            )],
        )
        self.assertLess(
            len(json.dumps(status, ensure_ascii=False, separators=(",", ":")).encode("utf-8")),
            MAX_WORK_RESPONSE_BYTES,
        )

    async def test_standalone_status_keeps_history_beyond_both_hub_limits(self):
        config_path = self.root / "standalone.json"
        database = self.root / "standalone.sqlite3"
        write_private(config_path, json.dumps({"database": str(database), "workers": {"dot": {}}}))
        dispatcher = runtime.select_dispatcher(Config.load_verified(config_path), config_path=config_path)
        batch = "standalone-history"
        sent = await dispatcher.batch_send(batch, "dot", [make_task("standalone")], channel="none")
        notice_id = sent["notification"]["id"]
        ring_ids = [f"ring-{i}" for i in range(100)]
        with dispatcher.queue._store.transaction() as db:
            db.executemany(
                """INSERT INTO notifications(id, event, batch, worker, kind, channel, updated_at)
                   VALUES (?, ?, ?, 'dot', 'manual', 'none', ?)""",
                [(ring_id, ring_id, batch, self.now) for ring_id in ring_ids],
            )
            db.executemany(
                """INSERT INTO deliveries(notification, sequence, transport, state, updated_at)
                   VALUES (?, ?, 'smtp', 'failed', ?)""",
                [(notice_id, i, self.now + i) for i in range(1, 22)],
            )
        notices = dispatcher.batch_status(batch)["notifications"]
        self.assertEqual([notice["id"] for notice in notices], [notice_id, *ring_ids])
        self.assertEqual(len(notices[0]["attempts"]), 21)
        self.assertEqual(
            [attempt["updated_at"] for attempt in notices[0]["attempts"]],
            list(range(self.now + 1, self.now + 22)),
        )

    async def test_cli_approved_handoff_reaches_the_selected_queue(self):
        local_path = self.root / "local.json"
        local_db = self.root / "local.sqlite3"
        write_private(local_path, json.dumps({"database": str(local_db), "workers": {"dot": {}}}))

        def run_cli(argv):
            stdout = io.StringIO()
            with patch.object(sys, "argv", argv), redirect_stdout(stdout):
                cli.main()
            return json.loads(stdout.getvalue())

        for kind, config_path in (("standalone", local_path), ("remote", self.config_path)):
            with self.subTest(kind=kind):
                task = make_task(kind)
                work = self.root / kind
                path = work / "task.json"
                write_private(path, task.model_dump_json())
                created = create_manifest(
                    work, cli=sys.executable, config=str(config_path),
                    worker="dot", batch_id=kind, channel="none", tasks=[path],
                )
                argv = [
                    "babojubus", "--config", str(config_path), "submit", kind, "--worker", "dot",
                    "--channel", "none", "--work", str(work), "--cli", sys.executable,
                    "--approved-sha256", created["sha256"],
                ]
                with patch.object(runtime, "_Store", side_effect=AssertionError("Opened local queue")), \
                        patch.object(remote, "work_call", side_effect=AssertionError("Contacted Hub")):
                    dry = await asyncio.to_thread(run_cli, [*argv, "--dry-run"])
                self.assertEqual(dry["send_args"]["destination"]["kind"], kind)
                self.assertEqual(dry["send_args"]["tasks"], [task.model_dump(mode="json")])
                with self._remote_client():
                    submitted = await asyncio.to_thread(run_cli, argv)
                    dispatcher = (
                        self.dispatcher if kind == "remote"
                        else runtime.select_dispatcher(Config.load_verified(local_path), config_path=local_path)
                    )
                    status = dispatcher.batch_status(kind)
                self.assertEqual(status["tasks"][0]["state"], "queued")
                self.assertEqual(status["notifications"][0]["id"], submitted["notification"]["id"])

    def test_bound_owner_rechecks_live_generation_before_replaying_any_mutation(self):
        nodes = self.parts.nodes
        enrollment = nodes.redeem(nodes.issue_invite(ttl=3600).invitation)
        old_queue = nodes.queue_for(nodes.authenticate(enrollment.credential), clock=self.clock)
        task = make_task("rotated")
        old_queue.enqueue("rotated", "dot", [task], "none")
        task_id = old_queue.status("rotated")["tasks"][0]["task_id"]
        calls = (
            lambda queue: queue.enqueue("rotated", "dot", [task], "none"),
            lambda queue: queue.ring("rotated", "dot", "ring", "none"),
            lambda queue: queue.change(task_id, "edit", "instruction", "More detail."),
            lambda queue: queue.change(task_id, "move", "reassign", "other"),
        )
        receipts = [call(old_queue) for call in calls]
        committed = old_queue.status("rotated")
        rotated = nodes.redeem(nodes.rotate(enrollment.node_id).invitation)
        current = nodes.queue_for(nodes.authenticate(rotated.credential), clock=self.clock)
        for call, receipt in zip(calls, receipts):
            with self.assertRaises(NodeAuthenticationError):
                call(old_queue)
            self.assertEqual(call(current), receipt)
        self.assertEqual(current.status("rotated"), committed)

    async def test_hub_ack_reads_receipts_before_wake_and_survives_lookup_or_wake_failure(self):
        from starlette.requests import Request

        from babojubus.hub.server import hub_work_routes

        enrollment = self.parts.nodes.redeem(self.parts.nodes.issue_invite(ttl=3600).invitation)
        credential = enrollment.credential
        principal = self.parts.nodes.authenticate(credential)
        node_queue = self.parts.nodes.queue_for(principal, clock=self.clock)
        destination = {
            "kind": "remote", "origin": ORIGIN, "hub_id": enrollment.hub_id,
            "node_id": enrollment.node_id, "protocol_version": PROTOCOL_VERSION,
        }
        events = []

        def waking():
            events.append("wake")

        def failed_receipt(notification_id):
            raise RuntimeError("receipt lookup failed")

        def observed_receipt(notification_id):
            events.append("receipt")
            return self.parts.doorbell.notification_receipt(notification_id)

        def build_routes(read_receipt, wake):
            return {
                route.path: route.endpoint
                for route in hub_work_routes(
                    self.parts.nodes, self.hub_config,
                    read_receipt=read_receipt, read_suspended=set, clock=self.parts.clock, wake=wake,
                )
            }

        routes = build_routes(observed_receipt, waking)

        def request(path, document):
            body = json.dumps(document).encode("utf-8")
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
                    (b"authorization", f"Bearer {credential}".encode()),
                ],
                "client": ("127.0.0.1", 1234), "server": ("127.0.0.1", 8743),
            }, receive)

        submit_document = {
            "destination": destination, "batch_id": "ack-failure", "worker": "dot",
            "channel": "none", "tasks": [make_task("ack").model_dump_json()],
        }
        response = await build_routes(failed_receipt, waking)["/hub/v1/work/submit"](request(
            "/hub/v1/work/submit", submit_document,
        ))
        self.assertEqual(response.status_code, 500)
        self.assertEqual(json.loads(response.body)["error"]["code"], "HUB_ERROR")
        self.assertEqual(events, [])
        status = node_queue.status("ack-failure")
        self.assertEqual(len(status["tasks"]), 1)
        self.assertEqual(len(status["notifications"]), 1)
        notice_id = status["notifications"][0]["id"]

        response = await routes["/hub/v1/work/submit"](request(
            "/hub/v1/work/submit", submit_document,
        ))
        self.assertEqual(response.status_code, 200)
        self.assertEqual(json.loads(response.body), {
            "batch_id": "ack-failure",
            "notification": {"id": notice_id, "state": "pending", "detail": None},
        })
        self.assertEqual(events, ["receipt", "wake"])
        self.assertEqual(len(node_queue.status("ack-failure")["notifications"]), 1)

        def broken_wake():
            events.append("wake")
            raise RuntimeError("wake failed")

        broken_routes = build_routes(observed_receipt, broken_wake)
        events.clear()
        ring_document = {
            "destination": destination, "batch_id": "ack-failure", "worker": "dot",
            "request_id": "ring-ack", "channel": "none",
        }
        response = await broken_routes["/hub/v1/work/ring"](request(
            "/hub/v1/work/ring", ring_document,
        ))
        self.assertEqual(response.status_code, 200)
        self.assertEqual(events, ["receipt", "wake"])
        self.assertEqual(json.loads(response.body)["state"], "pending")

        claim, = self.parts.queue.claim("dot", 1)
        events.clear()
        reassign_document = {
            "destination": destination, "task_id": claim["task_id"],
            "request_id": "move-ack", "worker": "other",
        }
        response = await routes["/hub/v1/work/reassign"](request(
            "/hub/v1/work/reassign", reassign_document,
        ))
        self.assertEqual(response.status_code, 200)
        payload = json.loads(response.body)
        self.assertEqual(len(payload["notifications"]), 2)
        self.assertEqual(events, ["receipt", "receipt", "wake"])

    def test_submit_replay_repairs_missing_receipt_without_revalidating_worker(self):
        nodes = self.parts.nodes
        enrollment = nodes.redeem(nodes.issue_invite(ttl=3600).invitation)
        queue = nodes.queue_for(nodes.authenticate(enrollment.credential), clock=self.clock)
        task = make_task("missing-receipt")
        batch_id = "missing-receipt"
        original = queue.enqueue(batch_id, "dot", [task], "none")
        original_tasks = queue.status(batch_id)["tasks"]
        # Imported work can exist without a preserved notification.
        with self.parts.store.transaction() as db:
            db.execute("DELETE FROM notifications WHERE id = ?", (original,))
        self.assertEqual(queue.status(batch_id)["notifications"], [])

        def reject_validation(worker):
            self.fail(f"Revalidated worker {worker} for a committed batch")

        batch = admit_batch(batch_id, [task])
        repaired = queue.enqueue_admitted(batch, "dot", "none", validate_worker=reject_validation)
        self.assertNotEqual(repaired, original)
        self.assertEqual(queue.enqueue_admitted(batch, "dot", "none", validate_worker=reject_validation), repaired)
        status = queue.status(batch_id)
        self.assertEqual(status["tasks"], original_tasks)
        self.assertEqual([notice["id"] for notice in status["notifications"]], [repaired])

    def test_notice_write_failure_rolls_back_each_owned_mutation_and_allows_retry(self):
        nodes = self.parts.nodes
        enrollment = nodes.redeem(nodes.issue_invite(ttl=3600).invitation)
        queue = nodes.queue_for(nodes.authenticate(enrollment.credential), clock=self.clock)
        worker_queue = self.parts.queue
        task = make_task("rollback")
        queue.enqueue("existing", "dot", [task], "none")
        claim = worker_queue.claim("dot", 1)[0]
        task_id = claim["task_id"]
        real_reserve = _notifications.reserve

        def reserve_then_fail(*args, **kwargs):
            notification_id = real_reserve(*args, **kwargs)
            if kwargs["kind"] != "new_assignment":
                raise sqlite3.OperationalError("fixture write failure")
            return notification_id

        operations = (
            ("new-batch", lambda: queue.enqueue("new-batch", "dot", [task], "none")),
            ("existing", lambda: queue.ring("existing", "dot", "retry-ring", "none")),
            ("existing", lambda: queue.change(task_id, "retry-edit", "instruction", "More detail.")),
            ("existing", lambda: queue.change(task_id, "retry-move", "reassign", "other")),
        )
        for batch_id, operation in operations:
            before = queue.status(batch_id) if batch_id == "existing" else None
            with patch.object(_notifications, "reserve", side_effect=reserve_then_fail):
                with self.assertRaises(sqlite3.OperationalError):
                    operation()
            if before is None:
                with self.assertRaises(PublicBridgeError) as caught:
                    queue.status(batch_id)
                self.assertEqual(caught.exception.code, "UNKNOWN_BATCH")
            else:
                self.assertEqual(queue.status(batch_id), before)
            receipt = operation()
            self.assertEqual(operation(), receipt)
            if before is None:
                submitted = queue.status(batch_id)
                self.assertEqual(len(submitted["tasks"]), 1)
                self.assertEqual([notice["id"] for notice in submitted["notifications"]], [receipt])
        moved = queue.status("existing")
        self.assertEqual(moved["tasks"][0]["worker"], "other")
        self.assertEqual(moved["tasks"][0]["revision"], claim["revision"] + 2)
        self.assertEqual(
            [notice["kind"] for notice in moved["notifications"]],
            ["new", "manual", "update", "new_assignment", "revoked"],
        )


if __name__ == "__main__":
    unittest.main()
