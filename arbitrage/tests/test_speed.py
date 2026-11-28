import tempfile
import unittest
from pathlib import Path
from datetime import date
from unittest.mock import patch
from core.collector import tradable_tokens,cache_markets

class SpeedTests(unittest.TestCase):
    def test_skip_only_explicit_nontradable(self):
        markets={"1":{"closed":True,"clobTokenIds":["1","2"]},
                 "2":{"closed":False,"acceptingOrders":True,"clobTokenIds":["2","3"]},
                 "3":{"clobTokenIds":["4"]},
                 "4":{"acceptingOrders":False,"clobTokenIds":["5"]}}
        self.assertEqual(tradable_tokens(markets),(["2","3","4"],["1","5"]))
    def test_metadata_cache_and_forced_refresh(self):
        with tempfile.TemporaryDirectory() as d:
            path=Path(d)/"cache.gz"
            with patch("core.collector.collect_markets",return_value=({"x":{}},{},{},{})) as fetch:
                self.assertFalse(cache_markets(date(2026,11,27),path)[4])
                self.assertTrue(cache_markets(date(2026,11,27),path)[4])
                self.assertFalse(cache_markets(date(2026,11,27),path,ttl=0)[4])
                self.assertEqual(fetch.call_count,2)
                self.assertFalse(cache_markets(date(2026,11,28),path)[4])

