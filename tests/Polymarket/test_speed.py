import tempfile
import unittest
from pathlib import Path
from datetime import date
from unittest.mock import patch
from collector import get_books,tradable_tokens,cache_markets

class SpeedTests(unittest.TestCase):
    def test_skip_only_explicit_nontradable(self):
        markets={"1":{"closed":True,"clobTokenIds":["1","2"]},
                 "2":{"closed":False,"acceptingOrders":True,"clobTokenIds":["2","3"]},
                 "3":{"clobTokenIds":["4"]},
                 "4":{"acceptingOrders":False,"clobTokenIds":["5"]}}
        self.assertEqual(tradable_tokens(markets),(["2","3","4"],["1","5"]))
    def test_parallel_books_preserve_missing(self):
        def fake(url,payload):
            return [{"asset_id":r["token_id"]} for r in payload if r["token_id"]!="101"]
        with patch("collector.fetch",side_effect=fake):
            books,missing,errors=get_books([str(i) for i in range(220)],workers=4)
        self.assertEqual(len(books),219)
        self.assertEqual(missing,["101"])
        self.assertFalse(errors)
    def test_metadata_cache_and_forced_refresh(self):
        with tempfile.TemporaryDirectory() as d:
            path=Path(d)/"cache.gz"
            with patch("collector.collect_markets",return_value=({"x":{}},{},{},{})) as fetch:
                self.assertFalse(cache_markets(date(2026,11,27),path)[4])
                self.assertTrue(cache_markets(date(2026,11,27),path)[4])
                self.assertFalse(cache_markets(date(2026,11,27),path,ttl=0)[4])
                self.assertEqual(fetch.call_count,2)
                self.assertFalse(cache_markets(date(2026,11,28),path)[4])

    def test_single_batch_and_duplicate_tokens(self):
        with patch("collector.fetch",return_value=[{"asset_id":"1"}]) as fetch:
            books,missing,errors=get_books(["1","1","2"])
            self.assertEqual(list(books),["1"])
            self.assertEqual(missing,["2"])
            self.assertEqual(fetch.call_count,1)
