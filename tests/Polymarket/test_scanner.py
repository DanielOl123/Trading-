import unittest
from datetime import date, timezone
from decimal import Decimal
from zoneinfo import ZoneInfo

from legacy_scanner import eligible_pair, implication_pairs, market_on_day, scan


def market(i, question, description, volume=5001, end="2026-11-27T23:30:00Z"):
    return {"id": str(i), "question": question, "description": description,
            "endDate": end, "resolutionSource": "Source", "closed": False,
            "acceptingOrders": True, "volumeNum": volume, "outcomes": ["Yes", "No"],
            "clobTokenIds": [str(i * 2), str(i * 2 + 1)]}


class ScannerTests(unittest.TestCase):
    def setUp(self):
        self.zone = ZoneInfo("Europe/Berlin")
        self.today = date(2026, 11, 27)

    def test_date_and_strict_volume(self):
        m = market(1, "Q", "R", end="2026-11-26T23:30:00Z")
        self.assertTrue(market_on_day(m, {}, self.today, self.zone))
        self.assertIsNotNone(eligible_pair(m, {}, self.today, self.zone))
        m["volumeNum"] = 5000
        self.assertIsNone(eligible_pair(m, {}, self.today, self.zone))
        m["endDate"] = "2026-11-27T23:30:00Z"
        self.assertFalse(market_on_day(m, {}, self.today, self.zone))

    def test_threshold_implication(self):
        a = market(1, "Will BTC be above $90,000?", "BTC closing price above $90,000.")
        b = market(2, "Will BTC be above $100,000?", "BTC closing price above $100,000.")
        entries = [(a, ("2", "3"), {"id": "a"}), (b, ("4", "5"), {"id": "b"})]
        pairs = list(implication_pairs(entries))
        self.assertEqual([(x[1][0], x[3][1]) for x in pairs], [("2", "5")])
        b["description"] += " Different settlement rules."
        self.assertEqual(list(implication_pairs(entries)), [])

    def test_lower_threshold_direction(self):
        a = market(1, "Will BTC be below $90,000?", "BTC closing price below $90,000.")
        b = market(2, "Will BTC be below $100,000?", "BTC closing price below $100,000.")
        pairs = list(implication_pairs([(a, ("2", "3"), {}), (b, ("4", "5"), {})]))
        self.assertEqual([(x[1][0], x[3][1]) for x in pairs], [("4", "3")])

    def test_winner_scope(self):
        a = market(1, "Will Cowboys win?", "Winner rules.")
        b = market(2, "Will Cowboys win by more than 10 points?", "Margin rules.")
        self.assertEqual(len(list(implication_pairs([(a, ("2", "3"), {"id": "a"}),
                                                     (b, ("4", "5"), {"id": "a"})]))), 1)
        self.assertEqual(len(list(implication_pairs([(a, ("2", "3"), {"id": "a"}),
                                                     (b, ("4", "5"), {"id": "b"})]))), 0)

    def test_scan_threshold_and_margin(self):
        a = market(1, "Will BTC be above $90,000?", "BTC closing price above $90,000.",
                   end="2026-11-27T15:00:00Z")
        b = market(2, "Will BTC be above $100,000?", "BTC closing price above $100,000.",
                   end="2026-11-27T15:00:00Z")
        events = [{"id": "a", "markets": [a]}, {"id": "b", "markets": [b]}]
        books = {token: {"asks": [{"price": price, "size": "20"}], "min_order_size": "5"}
                 for token, price in {"2": "0.60", "3": "0.41", "4": "0.66", "5": "0.38"}.items()}
        rows = scan(events, books, Decimal("0.02"), self.today, self.zone)
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0][2][0], Decimal("0.02"))
        self.assertIn("ПРЕДВАРИТЕЛЬНО", rows[0][2][2])


if __name__ == "__main__":
    unittest.main()
