import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch, MagicMock
from arbitrage.intra_market.realtime import loop

class StepModeTests(unittest.TestCase):
    def test_enter_gates_second_cycle(self):
        order=[]
        with tempfile.TemporaryDirectory() as d:
            with patch("arbitrage.intra_market.realtime.Research") as research,patch("arbitrage.intra_market.realtime.save_cache"),patch("arbitrage.intra_market.realtime.warmup_books",return_value=({},[])),patch("arbitrage.intra_market.realtime.collect_markets",return_value=({}, {}, {}, {})) as catalog,patch("arbitrage.intra_market.realtime.scan_cycle") as scan,patch("arbitrage.intra_market.realtime.await_enter") as enter:
                r=research.return_value;r.feed=None;r.tokens=();r.excluded={"catalog_markets":0};r.tech=Path(d);r.warm_errors=[]
                scan.side_effect=lambda *a,**k:order.append("scan")
                r.persist.side_effect=lambda:order.append("persist")
                def key(*args):
                    order.append("input")
                    if order.count("input")==2:raise KeyboardInterrupt
                enter.side_effect=key
                loop(Path(d),step=True)
                self.assertEqual(order,["scan","input","persist","scan","input","persist"])
                self.assertEqual(catalog.call_count,2)
    def test_once_never_requests_input(self):
        with tempfile.TemporaryDirectory() as d:
            with patch("arbitrage.intra_market.realtime.Research") as research,patch("arbitrage.intra_market.realtime.save_cache"),patch("arbitrage.intra_market.realtime.warmup_books",return_value=({},[])),patch("arbitrage.intra_market.realtime.collect_markets",return_value=({}, {}, {}, {})),patch("arbitrage.intra_market.realtime.scan_cycle") as scan,patch("arbitrage.intra_market.realtime.save_cycle_snapshot") as snapshot,patch("builtins.input") as enter:
                r=research.return_value;r.feed=None;r.tokens=();r.excluded={"catalog_markets":0};r.tech=Path(d)
                loop(Path(d),once=True)
                scan.assert_called_once();snapshot.assert_called_once();enter.assert_not_called()

    def test_default_does_not_call_scan_cycle_or_await_enter(self):
        with tempfile.TemporaryDirectory() as d:
            with patch("arbitrage.intra_market.realtime.Research") as research,patch("arbitrage.intra_market.realtime.RealtimeFeed") as feed,patch("arbitrage.intra_market.realtime.save_cache"),patch("arbitrage.intra_market.realtime.warmup_books",return_value=({},[])) as warm,patch("arbitrage.intra_market.realtime.collect_markets",return_value=({}, {}, {}, {})),patch("arbitrage.intra_market.realtime.scan_cycle") as scan,patch("arbitrage.intra_market.realtime.await_enter") as enter,patch("arbitrage.intra_market.realtime.time.sleep",side_effect=KeyboardInterrupt):
                r=research.return_value;r.feed=None;r.tokens=();r.excluded={"catalog_markets":0};r.tech=Path(d)
                r.diagnostics.return_value={"websocket":{},"ws_updates":0,"checked":0,"structures":0,"currently_valid_basic":0,"pair_calculation_p95_ms":None}
                loop(Path(d))
                warm.assert_called_once()
                feed.return_value.start.assert_called_once_with(())
                scan.assert_not_called();enter.assert_not_called()
