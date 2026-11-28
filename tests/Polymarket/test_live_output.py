import unittest
from unittest.mock import patch,MagicMock
from arbitrage.intra_market.realtime import coverage,live_status,startup_warmup

class LiveOutputTests(unittest.TestCase):
    def test_partial_coverage_and_no_fake_hundred_percent(self):
        self.assertIn("0.8%",coverage(44,5298))
        self.assertNotIn("100.0%",coverage(44,5298))
        self.assertNotIn("100.0%",coverage(0,0))
    def test_status_distinguishes_snapshot_coverage_and_pairs(self):
        d={"websocket":{"connections_active":2,"connections_configured":3,"initial_snapshots":288},
           "books_in_ram":270,"ws_updates":500,"checked_markets":47,"currently_valid_basic":0,"pair_calculation_p95_ms":.125}
        line=live_status(d,288)
        for expected in ("WS 2/3","288/288","RAM 270/288","пары 47/144","сигналы 0","0.125 мс"):
            self.assertIn(expected,line)
    def test_warmup_uses_received_not_processed(self):
        r=MagicMock();r.tokens=("a","b");timer=MagicMock()
        def fake(tokens,progress):
            progress(2,1);return {"a":{}},["missing"]
        with patch("arbitrage.intra_market.realtime.warmup_books",side_effect=fake):
            startup_warmup(r,timer)
        lines=[c.args[0] for c in timer.show.call_args_list]
        self.assertIn("50.0%",lines[-1])
        self.assertNotIn("100.0%",lines[-1])
        self.assertIn("не получено 1",lines[-1])
