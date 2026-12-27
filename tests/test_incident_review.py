import base64
import json
import time
import unittest
from unittest.mock import patch

from babojubus.core import _incident_review as review
from babojubus.core.errors import PublicBridgeError


EPOCH = "0123456789abcdef" * 2


class IncidentReviewContractTests(unittest.TestCase):
    def assert_rejected(self, code, call, *args):
        with self.assertRaises(PublicBridgeError) as caught:
            call(*args)
        self.assertEqual((caught.exception.code, str(caught.exception)), (code, review.INCIDENT_ERRORS[code][1]))

    def test_window_accepts_only_canonical_utc_seconds(self):
        with patch.dict("os.environ", {"TZ": "Asia/Seoul"}):
            time.tzset()
            self.addCleanup(time.tzset)
            for text, second in (
                ("1970-01-01T00:00:00Z", 0), ("2024-02-29T23:59:59Z", 1709251199),
                ("9999-12-31T23:59:58Z", 253402300798),
            ):
                self.assertEqual(review.format_utc(second), text)
                self.assertEqual(review.parse_window(text, "9999-12-31T23:59:59Z"), (second, 253402300799))
        good = "2026-01-02T03:04:05Z"
        for bad in (
            "2026-01-02T03:04:05", "2026-01-02T03:04:05+00:00", "2026-01-02T03:04:05.0Z", "2026-01-02 03:04:05Z",
            "2026-01-02t03:04:05z", " 2026-01-02T03:04:05Z", "2026-01-02T03:04:05Z\n", "2026-02-29T00:00:00Z",
            "2026-13-01T00:00:00Z", "2026-01-02T24:00:00Z", "2026-01-02T03:04:60Z", "1969-12-31T23:59:59Z",
            "0000-01-01T00:00:00Z", "٢٠٢٦-01-02T03:04:05Z", "", None, True, 1767323045,
        ):
            with self.subTest(bad=bad):
                self.assert_rejected("INVALID_INCIDENT_WINDOW", review.parse_window, bad, "2027-01-01T00:00:00Z")
                self.assert_rejected("INVALID_INCIDENT_WINDOW", review.parse_window, "2025-01-01T00:00:00Z", bad)
        self.assert_rejected("INVALID_INCIDENT_WINDOW", review.parse_window, good, good)
        self.assert_rejected("INVALID_INCIDENT_WINDOW", review.parse_window, "2026-01-02T03:04:06Z", good)

    def test_page_arguments_are_strict(self):
        for limit in (1, 50, 100):
            review.validate_page_args(limit, None)
        review.validate_page_args(1, "a" * 2048)
        for limit, cursor in (
            (0, None), (101, None), (True, None), ("5", None), (1.0, None), (None, None),
            (1, ""), (1, "a" * 2049), (1, "é"), (1, 5), (1, False),
        ):
            with self.subTest(limit=limit, cursor=cursor):
                self.assert_rejected("INVALID_INCIDENT_PAGE", review.validate_page_args, limit, cursor)

    def test_cursor_is_bound_to_its_kind_lineage_and_filter(self):
        for kind, key in ((review.RESULT_CURSOR, "batch-é:1"), (review.AUDIT_CURSOR, 7)):
            token = review.encode_cursor(kind, EPOCH, "dot", 10, 20, 15, key)
            self.assertEqual(review.decode_cursor(token, kind, EPOCH, "dot", 10, 20), (15, key))
            other = review.AUDIT_CURSOR if kind == review.RESULT_CURSOR else review.RESULT_CURSOR
            for changed in (
                (other, EPOCH, "dot", 10, 20), (kind, "f" * 32, "dot", 10, 20), (kind, EPOCH, "other", 10, 20),
                (kind, EPOCH, "dot", 11, 20), (kind, EPOCH, "dot", 10, 21),
            ):
                self.assert_rejected("INVALID_INCIDENT_PAGE", review.decode_cursor, token, *changed)

        def raw(value):
            text = value if isinstance(value, str) else json.dumps(value, separators=(",", ":"))
            return base64.urlsafe_b64encode(text.encode()).rstrip(b"=").decode()

        anchor = [1, EPOCH, "dot", 10, 20, 15, "b:1"]
        good = raw(anchor)
        self.assertEqual(review.decode_cursor(good, 1, EPOCH, "dot", 10, 20), (15, "b:1"))
        for bad in (
            good + "=", good[:-1], "%%%", raw("[" * 1000), raw(json.dumps(anchor)), raw([*anchor, 1]), raw(anchor[:-1]),
            raw([True, *anchor[1:]]), raw([1.0, *anchor[1:]]), raw([*anchor[:5], 15.0, "b:1"]), raw([*anchor[:5], 9, "b:1"]),
            raw([*anchor[:5], 20, "b:1"]), raw([*anchor[:6], 7]), raw([*anchor[:6], None]), raw({"a": 1}), raw("null"),
            raw('[1,"' + EPOCH + '","dot",10,20,15,"\\ud800"]'),
        ):
            with self.subTest(bad=bad[:40]):
                self.assert_rejected("INVALID_INCIDENT_PAGE", review.decode_cursor, bad, 1, EPOCH, "dot", 10, 20)
        for sequence in (0, -1):
            token = review.encode_cursor(review.AUDIT_CURSOR, EPOCH, "dot", 10, 20, 15, sequence)
            self.assert_rejected(
                "INVALID_INCIDENT_PAGE", review.decode_cursor, token, review.AUDIT_CURSOR, EPOCH, "dot", 10, 20,
            )

    def test_answers_from_a_hub_must_match_the_request_exactly(self):
        start, until = review.format_utc(100), review.format_utc(200)

        def row(at, task, generation=0, **changes):
            return {
                "batch_id": "b", "task_id": task, "worker": "dot", "state": "blocked",
                "submitted_at": review.format_utc(at), "review": review.review_value(EPOCH, generation), **changes,
            }

        rows = [row(100, "b:2"), row(150, "a:1", 3), row(150, "b:1")]
        cursor = review.encode_cursor(1, EPOCH, "dot", 100, 200, 150, "b:1")
        good = {
            "worker": "dot", "from_utc": start, "until_utc": until, "results": rows, "next_cursor": cursor,
            "coverage": {"complete": False, "reasons": ["before_tracking", "result_expired"],
                         "completed_retention_seconds": 100},
        }
        covered = {"complete": True, "reasons": [], "completed_retention_seconds": None}

        def validate(document, cursor=None):
            return review.validate_result_page(document, "dot", start, until, 3, cursor)

        for document in (good, {**good, "next_cursor": None}, {**good, "coverage": covered},
                         {**good, "results": [], "next_cursor": None}):
            self.assertEqual(validate(document), document)
        late = review.encode_cursor(1, EPOCH, "dot", 100, 200, 151, "b:1")
        other_row = review.encode_cursor(1, EPOCH, "dot", 100, 200, 150, "a:1")
        for name, change in {
            "extra": {"owner": "x"}, "worker": {"worker": "other"}, "echo": {"until_utc": start},
            "count": {"results": [*rows, row(160, "b:3")], "next_cursor": None}, "order": {"results": rows[::-1]},
            "repeat": {"results": [rows[0], rows[0]], "next_cursor": None},
            "repeat-later": {"results": [rows[0], row(150, "b:2")], "next_cursor": None}, "short": {"results": rows[:2]},
            "cursor": {"next_cursor": late}, "cursor-row": {"next_cursor": other_row}, "cursor-type": {"next_cursor": 5}, "empty": {"results": []},
            "complete": {"coverage": {**covered, "complete": 1}},
            "agreement": {"coverage": {**covered, "reasons": ["result_expired"]}},
            "reason": {"coverage": {**covered, "complete": False, "reasons": ["other"]}},
            "reason-type": {"coverage": {**covered, "complete": False, "reasons": [["result_expired"]]}},
            "reason-order": {"coverage": {**good["coverage"], "reasons": ["result_expired", "before_tracking"]}},
            "reason-repeat": {"coverage": {**good["coverage"], "reasons": ["result_expired", "result_expired"]}},
            "retention": {"coverage": {**covered, "completed_retention_seconds": 0}},
            **{f"row-{index}": {"results": [changed], "next_cursor": None} for index, changed in enumerate((
                row(99, "b:1"), row(200, "b:1"), row(150, ""), row(150, "b:1", worker="other"),
                row(150, "b:1", state="expired"), row(150, "b:1", state=["blocked"]), row(150, "b:1", batch_id="b c"),
                row(150, "b:1", result=None), row(150, "b:1", submitted_at=150), row(150, "b:1", review=None),
                row(150, "b:1", review={"flagged": True, "generation": 0, "epoch": EPOCH}),
                row(150, "b:1", review={"flagged": 0, "generation": 0, "epoch": EPOCH}),
                row(150, "b:1", review={"flagged": True, "generation": True, "epoch": EPOCH}),
            ))},
            "epochs": {"results": [rows[0], row(150, "b:1", review=review.review_value("f" * 32, 0))],
                       "next_cursor": None},
        }.items():
            with self.subTest(name=name), self.assertRaises(ValueError):
                validate({**good, **change})
        with self.assertRaises(ValueError):
            validate([])

        # A continuation answers only with rows after the one its cursor names, in the same history.
        def after(ts, task, epoch=EPOCH):
            return review.encode_cursor(1, epoch, "dot", 100, 200, ts, task)

        empty = {**good, "results": [], "next_cursor": None}
        for document, requested in ((good, after(100, "a:9")), (empty, cursor)):
            self.assertEqual(validate(document, requested), document)
        for requested in (
            cursor, after(100, "b:1"), after(100, "b:2"), after(100, "b:3"), after(100, "a:9", "f" * 32), "%%%",
        ):
            with self.subTest(requested=requested), self.assertRaises(ValueError):
                validate(good, requested)

        receipt = {"task_id": "b:1", "review": review.review_value(EPOCH, 3)}
        for expected in (2, 3):
            self.assertEqual(review.validate_review_receipt(receipt, "b:1", True, expected, EPOCH), receipt)
        for document, args in (
            (receipt, ("b:2", True, 3, EPOCH)), (receipt, ("b:1", False, 3, EPOCH)),
            (receipt, ("b:1", True, 1, EPOCH)), (receipt, ("b:1", True, 3, "f" * 32)),
            ({**receipt, "changed": True}, ("b:1", True, 3, EPOCH)), (None, ("b:1", True, 3, EPOCH)),
        ):
            with self.subTest(args=args), self.assertRaises(ValueError):
                review.validate_review_receipt(document, *args)


if __name__ == "__main__":
    unittest.main()
