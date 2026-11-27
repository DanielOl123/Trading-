import unittest
from datetime import date
from main import local_day, token_ids, quote


class SnapshotTests(unittest.TestCase):
    def test_timezone(self):
        self.assertEqual(local_day("2026-11-26T23:30:00Z"), date(2026, 11, 27))
        self.assertEqual(local_day("2026-11-27T23:30:00Z"), date(2026, 11, 28))
        self.assertEqual(local_day("2026-11-27"), date(2026, 11, 27))
        self.assertIsNone(local_day(None))

    def test_tokens(self):
        self.assertEqual(token_ids({"clobTokenIds": '["11","22","33"]'}), ["11","22","33"])
        self.assertEqual(token_ids({"clobTokenIds": None}), [])

    def test_book(self):
        book = {"asks": [{"price": "0.5", "size": "1"}, {"price": "0.4", "size": "2"},
                         {"price": "0.4", "size": "3"}],
                "bids": [{"price": "0.3", "size": "2"}, {"price": "0.2", "size": "1"}]}
        self.assertEqual(quote(book, "asks"), {"price": "0.4", "size": "5"})
        self.assertEqual(quote(book, "bids"), {"price": "0.3", "size": "2"})
        self.assertIsNone(quote({}, "asks"))
