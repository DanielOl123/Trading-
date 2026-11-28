import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch, MagicMock
from intra_market.strategy import loop

class StepModeTests(unittest.TestCase):
    def test_enter_gates_second_cycle(self):
        order=[]
        with tempfile.TemporaryDirectory() as d:
            with patch("intra_market.strategy.Research") as research,patch("intra_market.strategy.save_cache"),patch("intra_market.strategy.warmup_books",return_value=({},[])),patch("intra_market.strategy.collect_markets",return_value=({}, {}, {}, {})) as catalog,patch("intra_market.strategy.scan_cycle") as scan,patch("intra_market.strategy.await_enter") as enter:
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
            with patch("intra_market.strategy.Research") as research,patch("intra_market.strategy.save_cache"),patch("intra_market.strategy.warmup_books",return_value=({},[])),patch("intra_market.strategy.collect_markets",return_value=({}, {}, {}, {})),patch("intra_market.strategy.scan_cycle") as scan,patch("intra_market.strategy.save_cycle_snapshot") as snapshot,patch("builtins.input") as enter:
                r=research.return_value;r.feed=None;r.tokens=();r.excluded={"catalog_markets":0};r.tech=Path(d)
                loop(Path(d),once=True)
                scan.assert_called_once();snapshot.assert_called_once();enter.assert_not_called()

    def test_default_does_not_call_scan_cycle_or_await_enter(self):
        with tempfile.TemporaryDirectory() as d:
            with patch("intra_market.strategy.Research") as research,patch("intra_market.strategy.RealtimeFeed") as feed,patch("intra_market.strategy.save_cache"),patch("intra_market.strategy.warmup_books",return_value=({},[])) as warm,patch("intra_market.strategy.collect_markets",return_value=({}, {}, {}, {})),patch("intra_market.strategy.scan_cycle") as scan,patch("intra_market.strategy.await_enter") as enter,patch("intra_market.strategy.time.sleep",side_effect=KeyboardInterrupt):
                r=research.return_value;r.feed=None;r.tokens=();r.excluded={"catalog_markets":0};r.tech=Path(d)
                r.diagnostics.return_value={"websocket":{},"ws_updates":0,"checked":0,"structures":0,"currently_valid_basic":0,"pair_calculation_p95_ms":None}
                loop(Path(d))
                warm.assert_called_once()
                feed.return_value.start.assert_called_once_with(())
                scan.assert_not_called();enter.assert_not_called()
