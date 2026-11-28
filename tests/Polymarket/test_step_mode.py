import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch, MagicMock
from realtime import loop

class StepModeTests(unittest.TestCase):
    def test_enter_gates_second_cycle(self):
        order=[]
        with tempfile.TemporaryDirectory() as d:
            with patch("realtime.Research") as research,patch("realtime.save_cache"),patch("realtime.warmup_books",return_value=({},[])),patch("realtime.collect_markets",return_value=({}, {}, {}, {})) as catalog,patch("realtime.scan_cycle") as scan,patch("realtime.await_enter") as enter:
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
            with patch("realtime.Research") as research,patch("realtime.save_cache"),patch("realtime.warmup_books",return_value=({},[])),patch("realtime.collect_markets",return_value=({}, {}, {}, {})),patch("realtime.scan_cycle") as scan,patch("realtime.save_cycle_snapshot") as snapshot,patch("builtins.input") as enter:
                r=research.return_value;r.feed=None;r.tokens=();r.excluded={"catalog_markets":0};r.tech=Path(d)
                loop(Path(d),once=True)
                scan.assert_called_once();snapshot.assert_called_once();enter.assert_not_called()
