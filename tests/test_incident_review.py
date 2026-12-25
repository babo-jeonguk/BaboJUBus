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


if __name__ == "__main__":
    unittest.main()
