import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch
import main

class EntryPointTests(unittest.TestCase):
    def test_default_is_event_driven(self):
        with tempfile.TemporaryDirectory() as d:
            with patch("arbitrage.intra_market.realtime.loop") as loop:
                self.assertEqual(main.main(["--output",d]),0)
                loop.assert_called_once_with(Path(d).resolve(),0,180)
    def test_once_is_finite(self):
        with tempfile.TemporaryDirectory() as d:
            with patch("main.run_once") as once:
                self.assertEqual(main.main(["--once","--output",d]),0)
                self.assertEqual(once.call_count,1)
    def test_snapshot_only(self):
        with patch("main.run_once") as once:
            self.assertEqual(main.main(["--snapshot-only"]),0)
            self.assertTrue(once.call_args.args[2])
    def test_interval(self):
        with patch("arbitrage.intra_market.realtime.loop") as loop:
            self.assertEqual(main.main(["--interval","5"]),0)
            self.assertEqual(loop.call_args.args[1],5)


    def test_once_uses_the_same_loop(self):
        with tempfile.TemporaryDirectory() as d:
            with patch("arbitrage.intra_market.realtime.loop") as loop:
                self.assertEqual(main.main(["--once","--compact","--output",d]),0)
                loop.assert_called_once_with(Path(d).resolve(),0,180,once=True,compact=True,live_seconds=0,live_limit=8000)


    def test_continuous_opt_in(self):
        with patch("arbitrage.intra_market.realtime.loop") as loop:
            self.assertEqual(main.main(["--continuous"]),0)
            self.assertTrue(loop.call_args.kwargs["continuous"])

    def test_step_opt_in(self):
        with patch("arbitrage.intra_market.realtime.loop") as loop:
            self.assertEqual(main.main(["--step"]),0)
            self.assertTrue(loop.call_args.kwargs["step"])
