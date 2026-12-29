import asyncio
import base64
import hashlib
import json
import re
import shutil
import sqlite3
import tempfile
import threading
import unittest
from contextlib import closing, contextmanager, nullcontext, suppress
from functools import partial
from pathlib import Path
from unittest.mock import Mock, patch

from pydantic import ValidationError

from babojubus.core._encoding import encoded
from babojubus.core._hub_status import legacy_status
from babojubus.core._incident_review import format_utc
from babojubus.storage import _storage
from babojubus.storage._storage import REVIEW_SCHEMA_STATEMENTS, STORAGE_APPLICATION_ID, _Store
from babojubus.core.errors import BridgeRejection
from babojubus.prepare.prepare_inputs import TaskSpec
from babojubus.queue.queue import Queue
from babojubus.core._batch_admission import TaskAdmissionError, admit_submitted_tasks, admit_task_documents
from babojubus.core._task_outcome import Result
from babojubus.core.task_snapshot import DIFF_ARTIFACT, LEGACY_TASK_ERROR, Task, build_task, parse_task_json, task_wire_payload
from old_formats import rewrite_as
from test_doorbell import TASK


INVALID_CLAIM = r"^Task claim is invalid, reassigned, expired, or already finished\.$"
REVISION_CHANGED = r"^Task revision changed\. Read the task again and incorporate the latest instructions\.$"
DIFFERENT_RESULT = r"^A different result was already submitted\.$"
PROOF_REQUIRED = (
    "Completed reviews need the requested model, effort and a run reference. "
    "Report unverified if an answer was produced, or blocked if not."
)
CONTRADICTORY_PROOF = (
    "Unverified reviews cannot include complete matching execution evidence. "
    "Report completed if verified, or omit unverifiable fields."
)
BLOCKED = Result(outcome="blocked", body="Unable to review because the required snapshot is missing.")
UNVERIFIED = Result(outcome="unverified", body="No defects found. Execution settings could not be verified.")
COMPLETED = Result(outcome="completed", body="Review complete.", model=TASK.model, effort=TASK.effort, run_reference="run-1")
MEDIUM_TASK = TASK.model_copy(update={"effort": "medium"})
MEDIUM_COMPLETED = COMPLETED.model_copy(update={"effort": "medium"})


class ClaimsTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.database = str(self.root / "queue.sqlite")
        self.now = 1000
        self.queue = Queue(_Store(self.database, clock=self.clock), 60, clock=self.clock)

    def clock(self):
        return self.now

    def claim_one(self, batch="batch", *, task=TASK):
        self.queue.enqueue(batch, "dot", [task], "none")
        claim, = self.queue.claim("dot", 1, batch)
        return claim

    def test_fresh_store_initializes_current_sentinel(self):
        with closing(sqlite3.connect(self.database)) as db:
            self.assertEqual(db.execute("PRAGMA user_version").fetchone()[0], 3)
            tables = {
                row[0] for row in db.execute(
                    "SELECT name FROM sqlite_schema WHERE type = 'table' AND name NOT LIKE 'sqlite_%'",
                )
            }
        self.assertEqual(tables, {
            "batches", "tasks", "changes", "notifications", "deliveries",
            "event_subscriptions", "event_verifications", "review_epoch",
        })

    def rows(self, sql, *values, database=None):
        with closing(sqlite3.connect(database or self.database)) as db:
            return db.execute(sql, values).fetchall()

    def test_submission_time_is_the_first_accepted_write(self):
        claim = self.claim_one()
        self.now = 1010
        for result in (BLOCKED, BLOCKED, COMPLETED):
            with suppress(BridgeRejection):
                self.queue.submit("dot", claim["task_id"], claim["claim_token"], 1, result)
            self.now += 5
        self.assertEqual(
            self.rows("SELECT state, terminal_at, unknown_by, review_generation FROM tasks"),
            [("blocked", 1010, None, 0)],
        )

    def test_standalone_owner_finds_and_sets_aside_answers_across_reopen(self):
        claims = {}
        for at, batch in ((1100, "one"), (1101, "two")):
            self.now = at
            claims[batch] = self.claim_one(batch)
            self.queue.submit("dot", claims[batch]["task_id"], claims[batch]["claim_token"], 1, BLOCKED)
        self.now = 10**9
        window = "dot", format_utc(1100), format_utc(1101)
        page = self.queue.find_results(*window)
        row, = page["results"]
        self.assertEqual((row["batch_id"], row["task_id"], row["state"]), ("one", "one:1", "blocked"))
        # A standalone queue never expires answers and keeps no access history.
        self.assertEqual(page["coverage"], {"complete": True, "reasons": [], "completed_retention_seconds": None})
        self.assertEqual(self.rows("SELECT name FROM sqlite_schema WHERE name LIKE 'hub_%'"), [])
        epoch = row["review"]["epoch"]
        self.queue.set_result_review("one:1", flagged=True, expected_generation=0, expected_epoch=epoch)
        # Retention belongs to a Hub, so a period given to a standalone store changes nothing.
        store = _Store(self.database, completed_retention=1, clock=self.clock)
        self.queue = Queue(store, 60, clock=self.clock)
        self.assertEqual(self.queue.find_results(*window), {
            **page, "results": [{**row, "review": {"flagged": True, "generation": 1, "epoch": epoch}}],
        })
        self.assertTrue(self.queue.set_result_review(
            "two:1", flagged=True, expected_generation=0, expected_epoch=epoch,
        )["review"]["flagged"])
        self.assertEqual(store.prune_completed(), 0)
        self.assertEqual(self.queue.status("one")["tasks"][0]["result"]["body"], BLOCKED.body)
        # Spelled out here, so that a shared mistake in building and checking pages cannot hide.
        anchor = json.dumps([1, epoch, "dot", 1100, 1200, 1100, "one:1"], separators=(",", ":"))
        first = self.queue.find_results("dot", format_utc(1100), format_utc(1200), limit=1)
        self.assertEqual(first, {
            "worker": "dot", "from_utc": "1970-01-01T00:18:20Z", "until_utc": "1970-01-01T00:20:00Z",
            "results": [{
                "batch_id": "one", "task_id": "one:1", "worker": "dot", "state": "blocked",
                "submitted_at": "1970-01-01T00:18:20Z", "review": {"flagged": True, "generation": 1, "epoch": epoch},
            }],
            "coverage": {"complete": True, "reasons": [], "completed_retention_seconds": None},
            "next_cursor": base64.urlsafe_b64encode(anchor.encode()).rstrip(b"=").decode(),
        })
        second = self.queue.find_results("dot", format_utc(1100), format_utc(1200), limit=1, cursor=first["next_cursor"])
        self.assertEqual(second["results"], [{
            "batch_id": "two", "task_id": "two:1", "worker": "dot", "state": "blocked",
            "submitted_at": "1970-01-01T00:18:21Z", "review": {"flagged": True, "generation": 1, "epoch": epoch},
        }])
        whole = self.queue.find_results("dot", format_utc(1100), format_utc(1200), limit=2)
        self.assertEqual(whole["results"], [*first["results"], *second["results"]])
        self.assertEqual((second["next_cursor"], whole["next_cursor"]), (None, None))

    def test_older_standalone_queue_upgrades_once_without_inventing_times(self):
        claims = [self.claim_one(batch) for batch in ("done", "open")]
        self.queue.submit("dot", claims[0]["task_id"], claims[0]["claim_token"], 1, COMPLETED)
        expected = [legacy_status(self.queue.status(batch)) for batch in ("done", "open")]
        fresh_schema = self.rows("SELECT type, name, tbl_name, sql FROM sqlite_schema ORDER BY name")
        for label, application_id in (("tagged", None), ("untagged", 0)):
            with self.subTest(label=label):
                path = self.root / f"{label}.sqlite"
                shutil.copy2(self.database, path)
                rewrite_as(path, "standalone", 2, application_id=application_id)
                self.now = 5000
                store = _Store(str(path), clock=self.clock)
                first = path.read_bytes()
                self.now = 6000
                _Store(str(path), clock=self.clock)
                self.assertEqual(path.read_bytes(), first)
                rows = partial(self.rows, database=path)
                self.assertEqual(
                    rows("SELECT state, terminal_at, unknown_by, review_generation FROM tasks ORDER BY id"),
                    [("completed", None, 5000, 0), ("claimed", None, None, 0)],
                )
                self.assertEqual(
                    (rows("PRAGMA user_version"), rows("PRAGMA application_id")),
                    ([(3,)], [(STORAGE_APPLICATION_ID,)]),
                )
                self.assertEqual(
                    rows("SELECT type, name, tbl_name, sql FROM sqlite_schema ORDER BY name"), fresh_schema,
                )
                self.assertEqual(rows("SELECT started_at, restored_from FROM review_epoch"), [(5000, None)])
                queue = Queue(store, 60, clock=lambda: 1000)
                self.assertEqual([legacy_status(queue.status(batch)) for batch in ("done", "open")], expected)

    def test_refused_standalone_formats_are_left_unchanged(self):
        claim = self.claim_one("done")
        self.queue.submit("dot", claim["task_id"], claim["claim_token"], 1, COMPLETED)
        self.claim_one()
        broken = "CREATE INDEX IF NOT EXISTS incident_unknown ON tasks(unknown_by,worker)"
        cases = {
            "untagged-current": (None, "PRAGMA application_id = 0", None),
            # An answer with neither time would silently be missing from a complete search.
            "untimed": (None, "UPDATE tasks SET terminal_at = NULL WHERE state = 'completed'", None),
            "extra-column": (2, "ALTER TABLE tasks ADD COLUMN terminal_at INTEGER", None),
            # The new columns exist by the time this statement leaves the wrong index behind.
            "halfway": (2, None, (*REVIEW_SCHEMA_STATEMENTS[:1], broken, *REVIEW_SCHEMA_STATEMENTS[2:])),
            "failed-statement": (2, None, (*REVIEW_SCHEMA_STATEMENTS, "CREATE TABLE")),
        }
        for label, (version, damage, statements) in cases.items():
            with self.subTest(label=label):
                path = self.root / f"{label}.sqlite"
                shutil.copy2(self.database, path)
                if version is not None:
                    rewrite_as(path, "standalone", version)
                if damage is not None:
                    with closing(sqlite3.connect(path)) as db, db:
                        db.execute(damage)
                before = path.read_bytes()
                replaced = patch("babojubus.storage._storage.REVIEW_SCHEMA_STATEMENTS", statements)
                with replaced if statements else nullcontext(), self.assertRaises((ValueError, sqlite3.Error)):
                    _Store(str(path), clock=self.clock)
                self.assertEqual(path.read_bytes(), before)
                if statements:
                    _Store(str(path), clock=self.clock)

    def test_new_database_is_checked_before_it_is_published(self):
        broken = "CREATE INDEX IF NOT EXISTS incident_unknown ON tasks(unknown_by,worker)"
        hub = {"mode": "hub", "key_source": bytes(32)}
        for name, options in (("REVIEW_SCHEMA_STATEMENTS", {}), ("HUB_REVIEW_SCHEMA_STATEMENTS", hub)):
            with self.subTest(name=name):
                path = self.root / f"{name}.sqlite"
                statements = getattr(_storage, name)
                statements = (*statements[:1], broken, *statements[2:])
                with patch.object(_storage, name, statements), self.assertRaises(ValueError):
                    _Store(str(path), clock=self.clock, **options)
                self.assertEqual(self.rows("SELECT name FROM sqlite_schema", database=path), [])
                _Store(str(path), clock=self.clock, **options)

    def test_queue_boundary_retains_batch_identity_and_count_checks(self):
        for batch in ("9", "Batch_1.a-" + "b" * 70):
            with self.subTest(batch=batch):
                self.queue.enqueue(batch, "dot", [TASK], "none")
                self.assertEqual(self.queue.status(batch)["tasks"][0]["task_id"], f"{batch}:1")
        for batch, tasks, message in (
            *((batch, [TASK], "1–80 letters") for batch in (
                "bad id", "", "b" * 81, ".batch", "-batch", "_batch", "é", "batch\n",
            )),
            ("bad id", [], "1–80 letters"),
            ("batch", [], "1–6 tasks"),
            ("batch", [TASK] * 7, "1–6 tasks"),
        ):
            with self.subTest(batch=batch, count=len(tasks)):
                with self.assertRaisesRegex(BridgeRejection, message):
                    self.queue.enqueue(batch, "dot", tasks, "none")
        with self.assertRaisesRegex(ValueError, "Unknown batch"):
            self.queue.status("batch")

    def test_deadline_and_renewal(self):
        claim = self.claim_one()
        task, token = claim["task_id"], claim["claim_token"]
        self.assertEqual(claim["lease_until"], 1060)
        self.now = 1059
        self.assertEqual(self.queue.get_task("dot", task, token), {
            **TASK.model_dump(), "task_id": task, "batch_id": "batch",
            "revision": 1, "lease_until": 1060, "updates": [],
        })
        self.assertEqual(self.queue.status("batch")["tasks"][0]["lease_until"], 1060)
        renewed = self.queue.progress("dot", task, token, "Reviewing")
        self.assertEqual(renewed, {"revision": 1, "lease_until": 1119})
        self.now = 1118
        self.assertEqual(self.queue.get_task("dot", task, token)["lease_until"], 1119)
        self.now = 1119
        operations = (
            lambda: self.queue.get_task("dot", task, token),
            lambda: self.queue.progress("dot", task, token, "Still reviewing"),
            lambda: self.queue.submit("dot", task, token, 1, COMPLETED),
            lambda: self.queue.submit("dot", task, token, 1, UNVERIFIED),
            lambda: self.queue.submit("dot", task, token, 1, BLOCKED),
        )
        for operation in operations:
            with self.assertRaisesRegex(ValueError, INVALID_CLAIM):
                operation()
        self.assertEqual(self.queue.status("batch")["tasks"][0], {
            "task_id": task, "worker": "dot", "state": "queued", "revision": 1,
            "claimed_at": 1000, "lease_until": None, "progress": None, "result": None,
            "review": None,
        })

    def test_legacy_stored_payload_is_rejected_strictly_without_mutation(self):
        legacy_payload = {
            "role": "reviewer", "project": "Example", "instruction": "Review.",
            "allowed_paths": ["main.py"], "artifacts": {"main.py": "pass\n"},
        }
        legacy_hash = hashlib.sha256(encoded(["dot", [legacy_payload], "none"]).encode()).hexdigest()
        with self.queue._store.transaction() as db:
            db.execute("INSERT INTO batches VALUES (?, ?, ?)", ("legacy", legacy_hash, 1000))
            db.execute(
                "INSERT INTO tasks(id, batch, worker, payload) VALUES (?, ?, ?, ?)",
                ("legacy:1", "legacy", "dot", encoded(legacy_payload)),
            )
        before = self.queue.status("legacy")["tasks"][0]
        with self.assertRaisesRegex(ValueError, r"^Legacy task format; prepare and approve a new v2 task\.$"):
            self.queue.claim("dot", 1, "legacy")
        after = self.queue.status("legacy")["tasks"][0]
        self.assertEqual(after, before)
        self.assertEqual(after["state"], "queued")
        self.assertIsNone(after["lease_until"])
        self.queue.enqueue("v2-batch", "dot", [TASK], "none")
        claim, = self.queue.claim("dot", 1, "v2-batch")
        view = self.queue.get_task("dot", claim["task_id"], claim["claim_token"])
        self.assertEqual(view["task_version"], 2)
        self.assertEqual(view["committed_paths"], [])
        changed = TASK.model_copy(update={"instruction": "Different instruction."})
        with self.assertRaisesRegex(Exception, "already used for a different submission"):
            self.queue.enqueue("v2-batch", "dot", [changed], "none")

    def test_malformed_claimed_payload_blocks_progress_without_lease_change(self):
        for name, payload in (
            ("legacy", {
                "role": "reviewer", "project": "Example", "instruction": "Review.",
                "allowed_paths": ["main.py"], "artifacts": {"main.py": "pass\n"},
            }),
            ("invalid-v2", {
                "task_version": 2, "role": "reviewer", "project": "Example", "instruction": "Review.",
                "allowed_paths": ["main.py"], "artifacts": {"main.py": "pass\n"},
            }),
        ):
            with self.subTest(case=name):
                claim = self.claim_one(f"malformed-{name}")
                task_id, token = claim["task_id"], claim["claim_token"]
                with closing(sqlite3.connect(self.database)) as db, db:
                    db.execute("UPDATE tasks SET payload = ? WHERE id = ?", (json.dumps(payload), task_id))
                before = self.queue.status(f"malformed-{name}")["tasks"][0]
                self.now = claim["lease_until"] - 30
                with self.assertRaises(ValueError):
                    self.queue.progress("dot", task_id, token, "Still reviewing")
                after = self.queue.status(f"malformed-{name}")["tasks"][0]
                self.assertEqual(after, before)
                self.assertEqual(after["lease_until"], claim["lease_until"])
                self.assertIsNone(after["progress"])

    def test_task_artifact_budget_checks_incremental_utf8_bytes(self):
        with patch("babojubus.core.task_snapshot.MAX_ARTIFACT_BYTES", 10):
            with self.assertRaisesRegex(ValueError, "within 512 KiB"):
                Task(task_version=2, project="Example", instruction="Review.", model="m",
                     effort="high", allowed_paths=["a"], artifacts={"a": "é" * 6})
            Task(task_version=2, project="Example", instruction="Review.", model="m",
                 effort="high", allowed_paths=["a"], artifacts={"a": "é" * 5})

    def test_indexed_opt_in_is_strict_and_nonindexed_wire_is_unchanged(self):
        base = {
            "task_version": 2, "project": "Example", "instruction": "Review.", "model": "m",
            "effort": "high", "allowed_paths": ["a"], "artifacts": {"a": "x"},
        }
        plain = Task(**base)
        self.assertNotIn("indexed", plain.model_dump())
        self.assertNotIn("indexed", json.loads(plain.model_dump_json()))
        self.assertNotIn("indexed", task_wire_payload(plain))
        indexed = Task(**base, indexed=True)
        self.assertIs(indexed.indexed, True)
        self.assertIs(task_wire_payload(indexed)["indexed"], True)
        self.assertIs(parse_task_json(indexed.model_dump_json()).indexed, True)
        for value in (False, 1, 0, "true"):
            with self.subTest(value=value):
                with self.assertRaises(ValidationError):
                    Task(**base, indexed=value)
                with self.assertRaisesRegex(ValueError, "indexed must be true"):
                    parse_task_json(json.dumps({**base, "indexed": value}))
        self.assertIsNone(parse_task_json(json.dumps({**base, "indexed": None})).indexed)

    def test_task_spec_indexed_requires_a_strict_boolean(self):
        base = {
            "project": "Example", "profile": "reviewer", "instruction_file": Path("request.md"),
            "include": ("a.txt",),
        }
        self.assertIs(TaskSpec(**base).indexed, False)
        self.assertIs(TaskSpec(**base, indexed=True).indexed, True)
        self.assertIs(TaskSpec(**base, indexed=False).indexed, False)
        for value in ("yes", "1", "true", 1, 0):
            with self.subTest(value=value):
                with self.assertRaises(ValidationError):
                    TaskSpec(**base, indexed=value)

    def test_indexed_admission_serializes_once_and_stored_reads_never_serialize(self):
        task = Task(
            task_version=2, project="Example", instruction="Review.", model="m", effort="high",
            allowed_paths=["a.txt"], artifacts={"a.txt": "hé😀"}, indexed=True,
        )
        with patch("babojubus.core.task_snapshot.task_wire_payload", wraps=task_wire_payload) as serialize, \
                patch("babojubus.core.task_snapshot.encoded", wraps=encoded) as encode:
            self.queue.enqueue("indexed-count", "dot", [task], "none")
            self.assertEqual((serialize.call_count, encode.call_count), (1, 1))
            serialize.reset_mock()
            encode.reset_mock()
            claim, = self.queue.claim("dot", 1, "indexed-count")
            task_id, token = claim["task_id"], claim["claim_token"]
            self.queue.get_task("dot", task_id, token)
            self.queue.read_artifact("dot", task_id, token, 1, "a.txt", 0, 1)
            self.queue.read_artifact("dot", task_id, token, 1, "a.txt", 3, 4)
            self.queue.progress("dot", task_id, token, "Reviewing")
            serialize.assert_not_called()
            encode.assert_not_called()

    def test_indexed_task_round_trips_through_json(self):
        fields = {
            "task_version": 2, "project": "Example", "instruction": "Review.", "model": "m",
            "effort": "high", "allowed_paths": ["a.txt"], "artifacts": {"a.txt": "hé😀"},
            "indexed": True,
        }
        task = Task(**fields)
        self.assertEqual(parse_task_json(task.model_dump_json()), task)

    def test_indexed_external_validation_rejects_oversized_artifacts_and_wire_payloads(self):
        fields = {
            "task_version": 2, "project": "Example", "instruction": "Review.", "model": "m",
            "effort": "high", "allowed_paths": ["a"],
        }
        oversized = {"a": "x" * 11}
        with patch("babojubus.core.task_snapshot.MAX_TASK_BYTES", 10):
            with self.assertRaisesRegex(ValueError, "Task exceeds the 2 MiB serialized limit."):
                Task(**fields, artifacts=oversized, indexed=True)
            raw = json.dumps({**fields, "artifacts": oversized, "indexed": True})
            with self.assertRaisesRegex(ValueError, "2 MiB serialized"):
                parse_task_json(raw)

        minimal = Task(**fields, artifacts={"a": "x"}, indexed=True)
        metadata_cap = len(encoded(task_wire_payload(minimal)).encode("utf-8")) - 1
        with patch("babojubus.core.task_snapshot.MAX_TASK_BYTES", metadata_cap):
            with self.assertRaisesRegex(ValueError, "Task exceeds the 2 MiB serialized limit."):
                Task(**fields, artifacts={"a": "x"}, indexed=True)

        baseline = Task(**fields, artifacts={"a": "x" * 20}, indexed=True)
        escaping_cap = len(encoded(task_wire_payload(baseline)).encode("utf-8"))
        self.assertLess(len(b"\x00" * 20), escaping_cap)
        with patch("babojubus.core.task_snapshot.MAX_TASK_BYTES", escaping_cap):
            with self.assertRaisesRegex(ValueError, "Task exceeds the 2 MiB serialized limit."):
                Task(**fields, artifacts={"a": "\x00" * 20}, indexed=True)

    def test_indexed_admission_revalidates_mutated_inputs_and_rejects_oversized_tasks(self):
        base = Task(
            task_version=2, project="Example", instruction="Review.", model="m", effort="high",
            allowed_paths=["a"], artifacts={"a": "x"}, indexed=True,
        )
        for name, mutated, message in (
            ("duplicate", base.model_copy(update={"allowed_paths": ["a", "a"]}), "allowed_paths contains duplicates"),
            ("artifact", base.model_copy(update={"artifacts": {"other": "x"}}), "exact list of allowed_paths"),
            ("indexed-false", base.model_copy(update={"indexed": False}), "indexed must be true"),
        ):
            batch = f"mutated-indexed-{name}"
            with self.subTest(name=name):
                with self.assertRaisesRegex(ValueError, message):
                    self.queue.enqueue(batch, "dot", [mutated], "none")
            with self.assertRaisesRegex(ValueError, "Unknown batch"):
                self.queue.status(batch)
        baseline_size = len(encoded(task_wire_payload(base)).encode("utf-8"))
        over_cap = base.model_copy(update={"artifacts": {"a": "\x00" * 2}})
        with patch("babojubus.core.task_snapshot.MAX_TASK_BYTES", baseline_size):
            with self.assertRaisesRegex(ValueError, "2 MiB serialized"):
                self.queue.enqueue("mutated-indexed-over-cap", "dot", [over_cap], "none")
        with self.assertRaisesRegex(ValueError, "Unknown batch"):
            self.queue.status("mutated-indexed-over-cap")

    def test_indexed_artifact_index_and_bounded_utf8_reads(self):
        task = Task(
            task_version=2, project="Example", instruction="Review.", model="m", effort="high",
            allowed_paths=["a.txt"], artifacts={"a.txt": "hé😀"}, indexed=True,
        )
        claim = self.claim_one(task=task)
        task_id, token = claim["task_id"], claim["claim_token"]
        view = self.queue.get_task("dot", task_id, token)
        self.assertEqual(view["artifacts"], {})
        self.assertIs(view["indexed"], True)
        self.assertEqual(view["artifact_index"], [{"path": "a.txt", "bytes": 7}])
        self.assertEqual(self.queue.read_artifact("dot", task_id, token, 1, "a.txt", 0, 2), {
            "path": "a.txt", "offset": 0, "next_offset": 1, "eof": False, "content": "h",
        })
        with self.assertRaisesRegex(ValueError, "too small to fit the next UTF-8 character"):
            self.queue.read_artifact("dot", task_id, token, 1, "a.txt", 1, 1)
        with self.assertRaisesRegex(ValueError, "UTF-8 character boundary"):
            self.queue.read_artifact("dot", task_id, token, 1, "a.txt", 2, 2)
        self.assertEqual(self.queue.read_artifact("dot", task_id, token, 1, "a.txt", 1, 2)["content"], "é")
        self.assertEqual(self.queue.read_artifact("dot", task_id, token, 1, "a.txt", 3, 4), {
            "path": "a.txt", "offset": 3, "next_offset": 7, "eof": True, "content": "😀",
        })
        self.assertEqual(self.queue.read_artifact("dot", task_id, token, 1, "a.txt", 7, 1), {
            "path": "a.txt", "offset": 7, "next_offset": 7, "eof": True, "content": "",
        })
        for args, message in (
            ((2, "a.txt", 0, 1), "revision changed"),
            ((1, "other.txt", 0, 1), "not supplied"),
            ((1, "a.txt", 8, 1), "past the end"),
            ((1, "a.txt", 0, 16385), "between 1 and 16384"),
            ((True, "a.txt", 0, 1), "revision changed"),
        ):
            with self.subTest(args=args):
                with self.assertRaisesRegex(ValueError, message):
                    self.queue.read_artifact("dot", task_id, token, *args)
        with self.assertRaisesRegex(ValueError, INVALID_CLAIM):
            self.queue.read_artifact("other", task_id, token, 1, "a.txt", 0, 1)
        self.assertEqual(self.queue.get_task("dot", task_id, token)["lease_until"], 1060)

    def test_snapshot_build_thresholds_force_index_and_canonical_cap(self):
        base = {
            "project": "Example", "instruction": "Review.", "model": "m", "effort": "high",
            "allowed_paths": ["a"],
        }
        with patch("babojubus.core.task_snapshot.MAX_ARTIFACT_BYTES", 10):
            exact = build_task(**base, artifacts={"a": "é" * 5})
            self.assertIsNone(exact.indexed)
            over = build_task(**base, artifacts={"a": "é" * 6})
            self.assertIs(over.indexed, True)
            forced = build_task(**base, artifacts={"a": "x"}, force_indexed=True)
            self.assertIs(forced.indexed, True)
        baseline = build_task(**base, artifacts={"a": "x" * 20}, force_indexed=True)
        cap = len(encoded(task_wire_payload(baseline)).encode("utf-8"))
        with patch("babojubus.core.task_snapshot.MAX_TASK_BYTES", cap):
            exact_cap = build_task(**base, artifacts={"a": "x" * 20}, force_indexed=True)
            self.assertEqual(len(encoded(task_wire_payload(exact_cap)).encode("utf-8")), cap)
            with self.assertRaisesRegex(ValueError, "2 MiB serialized"):
                build_task(**base, artifacts={"a": "\x00" + "x" * 19}, force_indexed=True)

    def test_admission_revalidates_mutated_task_scope_and_committed_metadata(self):
        preamble = f"Base commit {'a' * 40}\nHead commit {'b' * 40}\n"
        base = Task(
            task_version=2, project="Example", instruction="Review.", model="m", effort="high",
            allowed_paths=["a", DIFF_ARTIFACT], artifacts={"a": "x", DIFF_ARTIFACT: preamble},
        )
        self.queue.enqueue("valid-scope", "dot", [
            base.model_copy(update={"committed_paths": ["a"]}),
        ], "none")
        for name, mutated, message in (
            ("duplicate", base.model_copy(update={"allowed_paths": ["a", "a"]}), "allowed_paths contains duplicates"),
            ("artifact", base.model_copy(update={"artifacts": {"other": "x"}}), "exact list of allowed_paths"),
            ("committed-outside", base.model_copy(update={"committed_paths": ["other"]}), "within allowed_paths"),
            ("diff-committed", base.model_copy(update={"committed_paths": [DIFF_ARTIFACT]}), "generated diff path"),
            ("missing-preamble", base.model_copy(update={"artifacts": {"a": "x"}, "committed_paths": ["a"]}), "prepared diff preamble"),
            ("indexed-false", base.model_copy(update={"indexed": False}), "indexed must be true"),
        ):
            batch = f"mutated-{name}"
            with self.subTest(name=name), self.assertRaisesRegex(ValueError, message):
                self.queue.enqueue(batch, "dot", [mutated], "none")
            with self.assertRaisesRegex(ValueError, "Unknown batch"):
                self.queue.status(batch)

    def test_artifact_range_multibyte_pagination_split_start_and_exact_eof(self):
        task = Task(
            task_version=2, project="Example", instruction="Review.", model="m", effort="high",
            allowed_paths=["a.txt"], artifacts={"a.txt": "aé😀b"}, indexed=True,
        )
        claim = self.claim_one(task=task)
        task_id, token = claim["task_id"], claim["claim_token"]
        self.assertEqual(self.queue.read_artifact("dot", task_id, token, 1, "a.txt", 0, 1), {
            "path": "a.txt", "offset": 0, "next_offset": 1, "eof": False, "content": "a",
        })
        with self.assertRaisesRegex(ValueError, "too small to fit the next UTF-8 character"):
            self.queue.read_artifact("dot", task_id, token, 1, "a.txt", 1, 1)
        self.assertEqual(self.queue.read_artifact("dot", task_id, token, 1, "a.txt", 1, 2), {
            "path": "a.txt", "offset": 1, "next_offset": 3, "eof": False, "content": "é",
        })
        with self.assertRaisesRegex(ValueError, "too small to fit the next UTF-8 character"):
            self.queue.read_artifact("dot", task_id, token, 1, "a.txt", 3, 3)
        self.assertEqual(self.queue.read_artifact("dot", task_id, token, 1, "a.txt", 3, 4), {
            "path": "a.txt", "offset": 3, "next_offset": 7, "eof": False, "content": "😀",
        })
        with self.assertRaisesRegex(ValueError, "UTF-8 character boundary"):
            self.queue.read_artifact("dot", task_id, token, 1, "a.txt", 4, 1)
        self.assertEqual(self.queue.read_artifact("dot", task_id, token, 1, "a.txt", 7, 1), {
            "path": "a.txt", "offset": 7, "next_offset": 8, "eof": True, "content": "b",
        })
        self.assertEqual(self.queue.read_artifact("dot", task_id, token, 1, "a.txt", 8, 1), {
            "path": "a.txt", "offset": 8, "next_offset": 8, "eof": True, "content": "",
        })
        with self.assertRaisesRegex(ValueError, "past the end"):
            self.queue.read_artifact("dot", task_id, token, 1, "a.txt", 9, 1)
        with self.assertRaisesRegex(ValueError, "revision changed"):
            self.queue.read_artifact("dot", task_id, token, 2, 1, -1, 0)
        with self.assertRaisesRegex(ValueError, "exact supplied path"):
            self.queue.read_artifact("dot", task_id, token, 1, 1, -1, 0)
        with self.assertRaisesRegex(ValueError, "non-negative integer"):
            self.queue.read_artifact("dot", task_id, token, 1, "a.txt", -1, 0)
        with self.assertRaisesRegex(ValueError, "between 1 and 16384"):
            self.queue.read_artifact("dot", task_id, token, 1, "a.txt", 0, 0)
        self.assertEqual(self.queue.get_task("dot", task_id, token)["lease_until"], 1060)

    def test_nonindexed_artifact_read_error_order(self):
        task = Task(
            task_version=2, project="Example", instruction="Review.", model="m", effort="high",
            allowed_paths=["a.txt"], artifacts={"a.txt": "x"},
        )
        claim = self.claim_one(task=task)
        task_id, token = claim["task_id"], claim["claim_token"]
        with self.assertRaisesRegex(ValueError, "exact supplied path"):
            self.queue.read_artifact("dot", task_id, token, 1, None, -1, 0)
        with self.assertRaisesRegex(ValueError, "non-negative integer"):
            self.queue.read_artifact("dot", task_id, token, 1, "a.txt", -1, 0)
        with self.assertRaisesRegex(ValueError, "between 1 and 16384"):
            self.queue.read_artifact("dot", task_id, token, 1, "a.txt", 0, 0)
        with self.assertRaisesRegex(ValueError, "require an indexed task"):
            self.queue.read_artifact("dot", task_id, token, 1, "missing", 0, 1)
        self.assertEqual(self.queue.get_task("dot", task_id, token)["lease_until"], 1060)

    def test_legacy_nonindexed_reads_survive_above_wire_cap_but_indexed_admission_does_not(self):
        with patch("babojubus.core.task_snapshot.MAX_TASK_BYTES", 1000):
            legacy = Task(
                task_version=2, project="Example", instruction="Review.", model="m", effort="high",
                allowed_paths=["a"], artifacts={"a": "\x00" * 200},
            )
            claim = self.claim_one(task=legacy)
            self.assertEqual(
                self.queue.get_task("dot", claim["task_id"], claim["claim_token"])["artifacts"],
                legacy.artifacts,
            )
            small_indexed = Task(
                task_version=2, project="Example", instruction="Review.", model="m", effort="high",
                allowed_paths=["a"], artifacts={"a": "x"}, indexed=True,
            )
            mutated = small_indexed.model_copy(update={"artifacts": {"a": "\x00" * 200}})
            with self.assertRaisesRegex(ValueError, "2 MiB serialized"):
                self.queue.enqueue("cap", "dot", [mutated], "none")
            with self.assertRaisesRegex(ValueError, "2 MiB serialized"):
                Task(
                    task_version=2, project="Example", instruction="Review.", model="m", effort="high",
                    allowed_paths=["a"], artifacts={"a": "\x00" * 200}, indexed=True,
                )
            with self.assertRaisesRegex(ValueError, "2 MiB serialized"):
                Task(
                    task_version=2, project="Example", instruction="Review.", model="m", effort="high",
                    allowed_paths=["a"], artifacts={"a": "x" * 1001}, indexed=True,
                )

    def test_reclaim_replaces_token_and_preserves_revision(self):
        first = self.claim_one()
        task, old_token = first["task_id"], first["claim_token"]
        self.queue.change(task, "change", "instruction", "Check the boundary.")
        self.queue.progress("dot", task, old_token, "Reviewing")
        self.now = first["lease_until"]
        reclaimed, = self.queue.claim("dot", 1)
        token = reclaimed["claim_token"]
        self.assertNotEqual(token, old_token)
        self.assertEqual((reclaimed["task_id"], reclaimed["revision"], reclaimed["lease_until"]), (task, 2, 1120))
        with self.assertRaisesRegex(ValueError, INVALID_CLAIM):
            self.queue.get_task("dot", task, old_token)
        self.assertEqual(self.queue.get_task("dot", task, token)["updates"], [
            {"revision": 2, "instruction": "Check the boundary."},
        ])
        status, = self.queue.status("batch")["tasks"]
        self.assertEqual((status["claimed_at"], status["progress"]), (1060, None))

    def test_filtered_claim_counts_all_batches(self):
        self.queue.enqueue("first", "dot", [TASK] * 5, "none")
        self.queue.enqueue("second", "dot", [TASK] * 6, "none")
        self.queue.enqueue("other", "other", [TASK], "none")
        for limit in (0, 7):
            with self.assertRaisesRegex(ValueError, r"^Claim 1–6 tasks at a time\.$"):
                self.queue.claim("dot", limit, "first")
        first = self.queue.claim("dot", 6, "first")
        self.assertEqual([claim["task_id"] for claim in first], [f"first:{i}" for i in range(1, 6)])
        self.now += 1
        second, = self.queue.claim("dot", 6, "second")
        self.assertEqual(second["task_id"], "second:1")
        self.assertEqual(self.queue.claim("dot", 1, "second"), [])
        other, = self.queue.claim("other", 6)
        self.assertEqual(other["task_id"], "other:1")
        self.now = first[0]["lease_until"]
        self.assertEqual([claim["task_id"] for claim in self.queue.claim("dot", 6, "second")],
                         [f"second:{i}" for i in range(2, 7)])
        self.assertEqual(self.queue.claim("dot", 1, "first"), [])
        self.assertEqual(self.queue.get_task("other", other["task_id"], other["claim_token"])["revision"], 1)

    def test_rejects_inconsistent_evidence_without_writing(self):
        high_rejections = (
            (Result(outcome="completed", body="No defects found."), PROOF_REQUIRED),
            (COMPLETED.model_copy(update={"model": None}), PROOF_REQUIRED),
            (COMPLETED.model_copy(update={"model": "other-model-v1"}), PROOF_REQUIRED),
            (COMPLETED.model_copy(update={"effort": "medium"}), PROOF_REQUIRED),
            (COMPLETED.model_copy(update={"run_reference": None}), PROOF_REQUIRED),
            (COMPLETED.model_copy(update={"outcome": "unverified"}), CONTRADICTORY_PROOF),
        )
        medium_rejections = (
            (COMPLETED, PROOF_REQUIRED),
            (MEDIUM_COMPLETED.model_copy(update={"outcome": "unverified"}), CONTRADICTORY_PROOF),
        )
        for task, cases in ((TASK, high_rejections), (MEDIUM_TASK, medium_rejections)):
            batch = f"rejections-{task.effort}"
            claim = self.claim_one(batch, task=task)
            before = self.queue.status(batch)
            self.assertEqual((before["tasks"][0]["state"], before["tasks"][0]["result"]), ("claimed", None))
            for result, message in cases:
                with self.subTest(requested_effort=task.effort, result=result):
                    with self.assertRaises(BridgeRejection) as rejected:
                        self.queue.submit("dot", claim["task_id"], claim["claim_token"], claim["revision"], result)
                    self.assertEqual(str(rejected.exception), message)
                    self.assertEqual(self.queue.status(batch), before)

    def test_result_metadata_matrix(self):
        self.assertEqual(TASK.effort, "high")
        complete = {"model": TASK.model, "effort": TASK.effort, "run_reference": "run-1"}
        cases = (
            (TASK, UNVERIFIED, {}),
            (TASK, UNVERIFIED, {"model": TASK.model, "run_reference": "run-1"}),
            (TASK, UNVERIFIED, {**complete, "effort": "medium", "body": "No defects found. Actual effort was medium."}),
            (TASK, UNVERIFIED, {**complete, "model": "other-model-v1", "body": "No defects found. Actual model differed."}),
            (TASK, BLOCKED, {}),
            (TASK, BLOCKED, {"effort": TASK.effort}),
            (TASK, BLOCKED, complete),
            (TASK, COMPLETED, {}),
            (MEDIUM_TASK, MEDIUM_COMPLETED, {}),
            (MEDIUM_TASK, UNVERIFIED, {**complete, "body": "No defects found. Actual effort was high."}),
        )
        for index, (task, report, metadata) in enumerate(cases):
            with self.subTest(requested_effort=task.effort, outcome=report.outcome, metadata=metadata):
                result = Result.model_validate({**report.model_dump(), **metadata})
                batch = f"metadata-{index}"
                claim = self.claim_one(batch, task=task)
                receipt = self.queue.submit("dot", claim["task_id"], claim["claim_token"], claim["revision"], result)
                self.assertEqual(receipt, {"task_id": claim["task_id"], "state": result.outcome})
                status, = self.queue.status(batch)["tasks"]
                self.assertEqual((status["state"], status["result"]), (result.outcome, result.model_dump()))

    def test_result_shape_and_trimming(self):
        self.assertEqual(Result(outcome="unverified", body="Findings", effort="persistent").effort, "persistent")
        self.assertEqual(
            Task(task_version=2, project="Example", instruction="Review.", model="custom-model",
                 effort="xhigh", allowed_paths=["a"], artifacts={"a": "x"}).effort,
            "xhigh",
        )
        for body, reference in (("é", "r"), ("é" * 100000, "r" * 500)):
            result = Result(outcome="unverified", body=f" \n{body}\t ", run_reference=f" \n{reference}\t ")
            self.assertEqual((result.body, result.run_reference), (body, reference))
        for fields in (
            {"body": ""}, {"body": " \n\t"}, {"body": "é" * 100001},
            {"run_reference": ""}, {"run_reference": " \n\t"}, {"run_reference": "r" * 501},
            {"outcome": "queued"}, {"extra": "forbidden"}, {"model": "bad/model"}, {"effort": "High"},
        ):
            with self.subTest(fields=list(fields)), self.assertRaises(ValidationError):
                Result.model_validate({"outcome": "unverified", "body": "Findings", **fields})

    def test_custom_model_and_profile_wire_compatibility(self):
        direct = Task(
            task_version=2, project="Example", instruction="Review.", model="gpt-6.3-astra",
            effort="high", allowed_paths=["a"], artifacts={"a": "x"},
        )
        self.assertEqual(task_wire_payload(direct), {
            "task_version": 2, "project": "Example", "instruction": "Review.",
            "model": "gpt-6.3-astra", "effort": "high", "allowed_paths": ["a"], "artifacts": {"a": "x"},
        })
        self.assertNotIn("profile_id", direct.model_dump())
        self.assertEqual(
            json.loads(direct.model_dump_json())["allowed_paths"], ["a"],
        )
        direct_batch = "direct-golden"
        self.queue.enqueue(direct_batch, "dot", [direct], "none")
        with closing(sqlite3.connect(self.database)) as db, db:
            stored, = db.execute("SELECT payload FROM tasks WHERE batch = ?", (direct_batch,)).fetchone()
            fingerprint, = db.execute("SELECT submission_hash FROM batches WHERE id = ?", (direct_batch,)).fetchone()
        expected_fingerprint = hashlib.sha256(
            encoded(["dot", [task_wire_payload(direct)], "none"]).encode(),
        ).hexdigest()
        self.assertEqual(fingerprint, expected_fingerprint)
        self.assertNotIn("profile_id", json.loads(stored))
        self.assertEqual(stored, json.dumps(task_wire_payload(direct), ensure_ascii=False, sort_keys=True, separators=(",", ":")))

        profiled = Task(
            task_version=2, project="Example", instruction="Analyze.", model="example-model-v2",
            effort="medium", profile_id="paper-compare", allowed_paths=["a"], artifacts={"a": "x"},
        )
        payload = task_wire_payload(profiled)
        self.assertEqual(payload["profile_id"], "paper-compare")
        self.assertEqual(payload["model"], "example-model-v2")
        self.assertEqual(payload["effort"], "medium")
        claim = self.claim_one("profiled", task=profiled)
        self.assertEqual(claim["task_version"], 2)
        self.assertEqual(claim["model"], "example-model-v2")
        self.assertEqual(claim["effort"], "medium")
        self.assertEqual(claim["profile_id"], "paper-compare")
        self.assertNotIn("role", claim)
        view = self.queue.get_task("dot", claim["task_id"], claim["claim_token"])
        self.assertEqual(view["profile_id"], "paper-compare")
        self.assertEqual(view["task_version"], 2)
        self.assertNotIn("role", view)
        complete = Result(
            outcome="completed", body="Done.", model="example-model-v2", effort="medium", run_reference="run-2",
        )
        self.assertEqual(
            self.queue.submit("dot", claim["task_id"], claim["claim_token"], 1, complete),
            {"task_id": claim["task_id"], "state": "completed"},
        )
        self.assertEqual(
            self.queue.submit("dot", claim["task_id"], claim["claim_token"], 1, complete),
            {"task_id": claim["task_id"], "state": "completed"},
        )
        with self.assertRaisesRegex(ValueError, "different submission"):
            self.queue.enqueue(
                "profiled", "dot",
                [profiled.model_copy(update={"profile_id": "other-profile"})], "none",
            )
        mismatched_claim = self.claim_one("mismatched-model", task=profiled)
        mismatched = Result(
            outcome="unverified", body="Actual model differed.", model="other-model-v1", effort="medium",
        )
        self.assertEqual(
            self.queue.submit("dot", mismatched_claim["task_id"], mismatched_claim["claim_token"], 1, mismatched),
            {"task_id": mismatched_claim["task_id"], "state": "unverified"},
        )
        direct_claim = self.claim_one("direct-view", task=direct)
        self.assertNotIn("profile_id", direct_claim)
        self.assertNotIn("profile_id", self.queue.get_task("dot", direct_claim["task_id"], direct_claim["claim_token"]))

        for fields in (
            {"profile_id": "paper-compare"},
            {"profile_id": "paper-compare", "model": "example-model-v2"},
            {"profile_id": "paper-compare", "effort": "medium"},
            {"profile_id": "bad id", "model": "m", "effort": "high"},
            {"role": "reviewer", "model": "m", "effort": "high"},
            {"profile": "reviewer", "model": "m", "effort": "high"},
        ):
            with self.subTest(fields=fields), self.assertRaises(ValidationError):
                Task.model_validate({
                    "task_version": 2, "project": "Example", "instruction": "Review.",
                    "allowed_paths": ["a"], "artifacts": {"a": "x"}, **fields,
                })

        legacy = {
            "role": "reviewer", "project": "Example", "instruction": "Review.",
            "allowed_paths": ["a"], "artifacts": {"a": "x"},
        }
        with self.assertRaisesRegex(ValueError, r"^Legacy task format; prepare and approve a new v2 task\.$"):
            parse_task_json(json.dumps(legacy))
        with self.assertRaisesRegex(ValueError, "model|Field required"):
            parse_task_json(json.dumps({
                "task_version": 2, "project": "Example", "instruction": "Review.",
                "allowed_paths": ["a"], "artifacts": {"a": "x"},
            }))

    def test_parse_task_json_rejects_duplicate_keys(self):
        raw = json.dumps(task_wire_payload(TASK), separators=(",", ":"))
        self.assertEqual(parse_task_json(raw), TASK)
        duplicate = raw.replace('"project":"Example"', '"project":"Example","project":"Changed"')
        with self.assertRaisesRegex(ValueError, "duplicate JSON key: project"):
            parse_task_json(duplicate)

    def test_terminal_replay_precedence(self):
        for result in (COMPLETED, UNVERIFIED, BLOCKED):
            with self.subTest(state=result.outcome):
                batch = result.outcome
                claim = self.claim_one(batch)
                task, token = claim["task_id"], claim["claim_token"]
                self.queue.change(task, "revision-" + batch, "instruction", "Check edge cases.")
                progress = self.queue.progress("dot", task, token, "Checking")
                invalid = Result(outcome="completed", body="Missing proof")
                with self.assertRaisesRegex(BridgeRejection, REVISION_CHANGED):
                    self.queue.submit("dot", task, token, 1, invalid)
                receipt = {"task_id": task, "state": result.outcome}
                padded = {"body": f" \n{result.body}\t "}
                if result.run_reference is not None:
                    padded["run_reference"] = f" \n{result.run_reference}\t "
                first = Result.model_validate({**result.model_dump(), **padded})
                self.assertEqual(self.queue.submit("dot", task, token, 2, first), receipt)
                with self.assertRaisesRegex(ValueError, INVALID_CLAIM):
                    self.queue.get_task("dot", task, token)
                self.now = progress["lease_until"] + 1
                field_values = dict(reversed(list(result.model_dump(exclude_none=True).items())))
                identical = Result.model_validate(field_values)
                self.assertEqual(self.queue.submit("dot", task, token, 2, identical), receipt)
                for worker, proof_token in (("other", token), ("dot", "incorrect")):
                    with self.assertRaisesRegex(BridgeRejection, INVALID_CLAIM):
                        self.queue.submit(worker, task, proof_token, 1, invalid)
                with self.assertRaisesRegex(BridgeRejection, REVISION_CHANGED):
                    self.queue.submit("dot", task, token, 1, invalid)
                for conflicting in (invalid, COMPLETED.model_copy(update={"outcome": "unverified"})):
                    with self.assertRaisesRegex(BridgeRejection, DIFFERENT_RESULT):
                        self.queue.submit("dot", task, token, 2, conflicting)
                with self.assertRaisesRegex(ValueError, INVALID_CLAIM):
                    self.queue.progress("dot", task, token, "Done")
                status, = self.queue.status(batch)["tasks"]
                self.assertEqual(status, {
                    "task_id": task, "worker": "dot", "state": result.outcome, "revision": 2,
                    "claimed_at": claim["lease_until"] - 60, "lease_until": None,
                    "progress": "Checking", "result": result.model_dump(),
                    "review": {"flagged": False, "generation": 0, "epoch": status["review"]["epoch"]},
                })
                self.assertEqual(self.queue.claim("dot", 1, batch), [])

    def test_each_terminal_result_immediately_releases_capacity(self):
        self.queue.enqueue("first", "dot", [TASK] * 6, "none")
        self.queue.enqueue("second", "dot", [TASK] * 3, "none")
        claims = self.queue.claim("dot", 6, "first")
        for index, (claim, result) in enumerate(zip(claims, (COMPLETED, UNVERIFIED, BLOCKED)), 1):
            with self.subTest(outcome=result.outcome):
                self.assertEqual(self.queue.claim("dot", 6), [])
                self.queue.submit("dot", claim["task_id"], claim["claim_token"], claim["revision"], result)
                status = self.queue.status("first")["tasks"][index - 1]
                self.assertIsNone(status["lease_until"])
                replacement, = self.queue.claim("dot", 6)
                self.assertEqual(replacement["task_id"], f"second:{index}")

    def test_legacy_blocked_projection_and_replay_after_reopen(self):
        claim = self.claim_one()
        task, token = claim["task_id"], claim["claim_token"]
        historical = (
            '{"body":"Full findings: résumé reviewed.","effort":null,"model":null,'
            '"outcome":"blocked","run_reference":null}'
        )
        with closing(sqlite3.connect(self.database)) as db, db:
            db.execute(
                "UPDATE tasks SET state = 'blocked', result = ?, lease_until = NULL, unknown_by = 1000 WHERE id = ?",
                (historical, task),
            )
        self.now = claim["lease_until"] + 1
        reopened = Queue(self.database, 60, clock=self.clock)
        status, = reopened.status("batch")["tasks"]
        self.assertEqual((status["state"], status["result"]), ("blocked", json.loads(historical)))
        for identical in (Result(outcome="blocked", body="Full findings: résumé reviewed."), Result.model_validate_json(historical)):
            self.assertEqual(reopened.submit("dot", task, token, 1, identical), {"task_id": task, "state": "blocked"})
        with self.assertRaisesRegex(ValueError, DIFFERENT_RESULT):
            reopened.submit("dot", task, token, 1, BLOCKED)
        with closing(sqlite3.connect(self.database)) as db:
            stored, = db.execute("SELECT CAST(result AS BLOB) FROM tasks WHERE id = ?", (task,)).fetchone()
        self.assertEqual(stored, historical.encode("utf-8"))

    def test_reassign_uses_one_timestamp(self):
        claim = self.claim_one()
        self.now = claim["lease_until"] - 1
        clock = Mock(return_value=self.now)
        queue = Queue(self.database, 60, clock=clock)
        ids = queue.change(claim["task_id"], "move", "reassign", "other")
        clock.assert_called_once_with()
        rows = self.queue.status("batch")["notifications"][1:]
        self.assertEqual([(row["kind"], row["id"], row["updated_at"]) for row in rows], [
            ("new_assignment", ids[0], self.now), ("revoked", ids[1], self.now),
        ])

    def test_status_expires_claims_for_other_workers_and_batches(self):
        self.claim_one()
        self.queue.enqueue("another", "other", [TASK], "none")
        other, = self.queue.claim("other", 1, "another")
        self.queue.progress("other", other["task_id"], other["claim_token"], "Checking")
        self.now = other["lease_until"]
        with self.assertRaisesRegex(ValueError, r"^Unknown batch\.$"):
            self.queue.status("unknown")
        self.now -= 1
        self.queue.get_task("other", other["task_id"], other["claim_token"])
        self.now += 1
        self.queue.status("batch")
        self.now -= 1
        with self.assertRaisesRegex(ValueError, INVALID_CLAIM):
            self.queue.get_task("other", other["task_id"], other["claim_token"])
        self.assertEqual(self.queue.status("another")["tasks"], [{
            "task_id": other["task_id"], "worker": "other", "state": "queued", "revision": 1,
            "claimed_at": other["lease_until"] - 60, "lease_until": None, "progress": None, "result": None,
            "review": None,
        }])

    async def test_concurrent_queues_share_cross_batch_cap(self):
        for batch in ("one", "two"):
            self.queue.enqueue(batch, "dot", [TASK] * 6, "none")
        reopened = Queue(self.database, 60, clock=self.clock)
        start = threading.Barrier(2)

        def claim(queue, batch):
            start.wait(timeout=2)
            return queue.claim("dot", 6, batch)

        claims = await asyncio.gather(
            asyncio.to_thread(claim, self.queue, "one"),
            asyncio.to_thread(claim, reopened, "two"),
        )
        self.assertEqual(sorted(map(len, claims)), [0, 6])
        self.assertEqual(reopened.claim("dot", 1), [])

    def test_reassignment_rolls_back_if_second_notice_fails(self):
        claim = self.claim_one()
        task_id, token = claim["task_id"], claim["claim_token"]
        self.queue.progress("dot", task_id, token, "Reviewing")
        before = self.queue.status("batch")
        with self._reject_revoked_insert():
            with self.assertRaisesRegex(sqlite3.IntegrityError, "revocation unavailable"):
                self.queue.change(task_id, "move", "reassign", "other")
        self.assertEqual(self.queue.status("batch"), before)
        self.assertEqual(self.queue.get_task("dot", task_id, token)["revision"], 1)

        ids = self.queue.change(task_id, "move", "reassign", "other")
        after = self.queue.status("batch")
        self.assertEqual([(row["id"], row["kind"], row["worker"]) for row in after["notifications"][1:]], [
            (ids[0], "new_assignment", "other"), (ids[1], "revoked", "dot"),
        ])
        self.assertEqual(after["tasks"], [{
            "task_id": task_id, "worker": "other", "state": "queued", "revision": 2,
            "claimed_at": None, "lease_until": None, "progress": None, "result": None,
            "review": None,
        }])
        self.assertEqual(self.queue.change(task_id, "move", "reassign", "other"), ids)
        self.assertEqual(self.queue.status("batch"), after)
        replacement, = self.queue.claim("other", 1)
        self.assertEqual((replacement["task_id"], replacement["revision"]), (task_id, 2))
        for worker in ("dot", "other"):
            with self.assertRaisesRegex(ValueError, INVALID_CLAIM):
                self.queue.get_task(worker, task_id, token)

    def test_change_rejects_unknown_operation_without_mutating_task_or_request(self):
        claim = self.claim_one()
        task_id = claim["task_id"]
        before = self.queue.status("batch")
        with self.assertRaisesRegex(ValueError, "Unknown task change operation"):
            self.queue.change(task_id, "change", "unsupported", "Review again.")
        self.assertEqual(self.queue.status("batch"), before)
        update, = self.queue.change(task_id, "change", "instruction", "Review again.")
        self.assertEqual(self.queue.status("batch")["notifications"][-1]["id"], update)

    def test_lease_deadline_boundaries_across_public_operations(self):
        for offset in (-1, 0, 1):
            with self.subTest(offset=offset):
                batch = f"boundary-{offset}"
                self.now = 1000
                self.queue.enqueue(batch, "dot", [TASK], "none")
                claim, = self.queue.claim("dot", 1, batch)
                task_id, token = claim["task_id"], claim["claim_token"]
                self.now = claim["lease_until"] + offset
                if offset < 0:
                    self.assertEqual(self.queue.get_task("dot", task_id, token)["task_id"], task_id)
                    self.assertEqual(
                        self.queue.progress("dot", task_id, token, "Checking")["revision"], 1,
                    )
                    moved = self.queue.change(task_id, f"move-{batch}", "reassign", "other")
                    self.assertEqual(len(moved), 2)
                    status, = self.queue.status(batch)["tasks"]
                    self.assertEqual((status["worker"], status["claimed_at"]), ("other", None))
                else:
                    with self.assertRaisesRegex(ValueError, INVALID_CLAIM):
                        self.queue.get_task("dot", task_id, token)
                    with self.assertRaisesRegex(ValueError, INVALID_CLAIM):
                        self.queue.progress("dot", task_id, token, "Checking")
                    moved = self.queue.change(task_id, f"move-{batch}", "reassign", "other")
                    self.assertEqual(len(moved), 1)
                    status, = self.queue.status(batch)["tasks"]
                    self.assertEqual(
                        (status["worker"], status["state"], status["claimed_at"], status["lease_until"]),
                        ("other", "queued", None, None),
                    )

        self.now = 1000
        self.queue.enqueue("deadline-reclaim", "dot", [TASK], "none")
        claim, = self.queue.claim("dot", 1, "deadline-reclaim")
        self.now = claim["lease_until"]
        with self.assertRaisesRegex(ValueError, INVALID_CLAIM):
            self.queue.get_task("dot", claim["task_id"], claim["claim_token"])
        reclaimed, = self.queue.claim("dot", 1, "deadline-reclaim")
        self.assertNotEqual(reclaimed["claim_token"], claim["claim_token"])
        self.assertEqual((reclaimed["revision"], reclaimed["lease_until"]), (1, self.now + 60))
        self.assertEqual(self.queue.get_task(
            "dot", reclaimed["task_id"], reclaimed["claim_token"],
        )["revision"], 1)

    def test_claim_uses_one_timestamp(self):
        self.queue.enqueue("clock", "dot", [TASK], "none")
        clock = Mock(return_value=self.now)
        queue = Queue(self.database, 60, clock=clock)
        queue.claim("dot", 1, "clock")
        clock.assert_called_once_with()

    def test_claim_and_batch_limits_are_independent_in_both_directions(self):
        with patch("babojubus.core._batch_admission.MAX_BATCH_TASKS", 4):
            for index in range(6):
                self.queue.enqueue(f"small-{index}", "low", [TASK], "none")
            self.assertEqual(len(self.queue.claim("low", 6)), 6)
        with patch("babojubus.core._batch_admission.MAX_BATCH_TASKS", 8):
            self.queue.enqueue("wide", "high", [TASK] * 7, "none")
            with self.assertRaisesRegex(ValueError, r"^Claim 1–6 tasks at a time\.$"):
                self.queue.claim("high", 7, "wide")
            self.assertEqual(len(self.queue.claim("high", 6, "wide")), 6)

    def test_read_only_lease_observation_leaves_expired_claim_untouched(self):
        from babojubus.storage._claim_leases import ClaimLeases

        claim = self.claim_one()
        self.now = claim["lease_until"]
        with self.queue._store.transaction(read_only=True) as db:
            leases = ClaimLeases(db, self.now)
            row = db.execute("SELECT * FROM tasks WHERE id = ?", (claim["task_id"],)).fetchone()
            self.assertFalse(leases.is_live(row))
            candidates = leases.candidate_page(0, 10**12, 10)
            self.assertEqual(
                [(item["batch"], item["worker"]) for item in candidates],
                [("batch", "dot")],
            )
        with self.queue._store.transaction(read_only=True) as db:
            stored = db.execute(
                "SELECT state, claim_token, claimed_at, lease_until, progress FROM tasks WHERE id = ?",
                (claim["task_id"],),
            ).fetchone()
        self.assertEqual(tuple(stored), (
            "claimed", claim["claim_token"], 1000, claim["lease_until"], None,
        ))

    def test_raw_documents_and_object_submission_share_ordered_frozen_payloads(self):
        first = Task(
            task_version=2, project="Résumé", instruction="Review.", model="m", effort="high",
            allowed_paths=["a.txt"], artifacts={"a.txt": "hé"},
        )
        second = Task(
            task_version=2, project="Second", instruction="Check order.", model="m", effort="high",
            allowed_paths=["b.txt"], artifacts={"b.txt": "value"},
        )
        raw_first = (
            r'{ "artifacts": {"a.txt": "h\u00e9"}, "allowed_paths": ["a.txt"], '
            r'"effort": "high", "instruction": "Review.", "model": "m", '
            r'"project": "R\u00e9sum\u00e9", "task_version": 2 }'
        )
        raw_second = json.dumps(task_wire_payload(second), indent=2, ensure_ascii=False)
        expected = admit_submitted_tasks("order", [first, second])
        from_raw = admit_task_documents("order", [raw_first.encode("utf-8"), raw_second])
        self.assertEqual(from_raw, expected)
        self.assertEqual(from_raw.payloads, expected.payloads)
        self.assertNotEqual(
            len(raw_first.encode("utf-8")), len(expected.payloads[0].encode("utf-8")),
        )
        self.queue.enqueue_admitted(from_raw, "dot", "none")
        claims = self.queue.claim("dot", 2, "order")
        self.assertEqual([claim["task_id"] for claim in claims], ["order:1", "order:2"])
        self.assertEqual([claim["project"] for claim in claims], ["Résumé", "Second"])

    def test_raw_rejections_distinguish_parse_and_freeze_stages(self):
        valid = TASK.model_dump_json()
        duplicate_keys = valid.replace(
            '"project":"Example"', '"project":"Example","project":"Changed"',
        )
        invalid_utf8 = b'{"task_version":2,"project":"\xff"}'
        for raw in (duplicate_keys, invalid_utf8):
            with self.subTest(raw=raw[:24]):
                with self.assertRaises(TaskAdmissionError) as caught:
                    admit_task_documents("batch", [raw])
                self.assertEqual(caught.exception.stage, "parse")
                self.assertIsInstance(caught.exception.cause, (ValueError, UnicodeError))

        with patch(
            "babojubus.core._batch_admission.freeze_task",
            side_effect=BridgeRejection("Task payload exceeds the 2 MiB serialized limit."),
        ):
            with self.assertRaises(TaskAdmissionError) as caught:
                admit_task_documents("batch", [valid])
        self.assertEqual(caught.exception.stage, "freeze")
        self.assertIsInstance(caught.exception.cause, BridgeRejection)
        self.assertIn("2 MiB serialized", str(caught.exception))

    def test_admission_reports_type_then_version_then_identity_faults(self):
        legacy = TASK.model_copy(update={"task_version": 1})
        for tasks, message in (
            ([legacy, "not a task"], "Expected Task instances."),
            ([TASK, legacy], LEGACY_TASK_ERROR),
            ([TASK] * 7, "Use 1–80"),
        ):
            with self.subTest(message=message), self.assertRaisesRegex(ValueError, f"^{re.escape(message)}"):
                admit_submitted_tasks("bad id", tasks)

    def test_document_source_failure_is_not_a_parse_rejection(self):
        def documents():
            yield TASK.model_dump_json()
            raise ValueError("source closed")

        with self.assertRaisesRegex(ValueError, "^source closed$") as caught:
            admit_task_documents("batch", documents())
        self.assertNotIsInstance(caught.exception, TaskAdmissionError)

    def test_frozen_admission_isolates_payloads_and_revalidates_mutated_tasks(self):
        task = Task(
            task_version=2, project="Example", instruction="Review.", model="m", effort="high",
            allowed_paths=["a"], artifacts={"a": "x"},
        )
        admitted = admit_submitted_tasks("frozen", [task])
        original = admitted.payloads
        task.allowed_paths.append("a")
        task.artifacts["a"] = "mutated"
        self.assertEqual(admitted.payloads, original)

        parsed = parse_task_json(Task(
            task_version=2, project="Example", instruction="Review.", model="m", effort="high",
            allowed_paths=["a"], artifacts={"a": "x"},
        ).model_dump_json())
        parsed.allowed_paths.append("a")
        with self.assertRaisesRegex(ValueError, "allowed_paths contains duplicates"):
            admit_submitted_tasks("mutated", [parsed])
        parsed_artifact = parse_task_json(Task(
            task_version=2, project="Example", instruction="Review.", model="m", effort="high",
            allowed_paths=["a"], artifacts={"a": "x"},
        ).model_dump_json())
        parsed_artifact.artifacts["b"] = "outside"
        with self.assertRaisesRegex(ValueError, "exact list of allowed_paths"):
            admit_submitted_tasks("mutated-artifact", [parsed_artifact])

    @contextmanager
    def _reject_revoked_insert(self):
        with closing(sqlite3.connect(self.database)) as db:
            db.execute("""CREATE TRIGGER reject_revocation BEFORE INSERT ON notifications
                          WHEN NEW.kind = 'revoked'
                          BEGIN SELECT RAISE(ABORT, 'revocation unavailable'); END""")
            try:
                yield
            finally:
                db.execute("DROP TRIGGER reject_revocation")
