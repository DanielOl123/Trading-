import unittest
from unittest.mock import patch
from core.cycle_timing import CycleTimer,duration,progress_bar

class CycleTimingTests(unittest.TestCase):
    def test_forecast_learns_and_scales(self):
        timer=CycleTimer()
        timer.samples.extend([(100,10),(100,12),(100,14)])
        self.assertEqual(timer.forecast(100)[0],12)
        self.assertEqual(timer.forecast(200)[0],24)
    def test_failed_cycle_not_learned(self):
        timer=CycleTimer()
        with patch("core.cycle_timing.time.monotonic",side_effect=[100,110]),patch("builtins.print"):
            timer.begin(100)
            timer.finish(50,50,0,success=False)
        self.assertEqual(len(timer.samples),0)
    def test_duration(self):
        self.assertEqual(duration(65),"1 мин 5.0 с")
    def test_successful_cycle_is_measured(self):
        timer=CycleTimer()
        with patch("core.cycle_timing.time.monotonic",side_effect=[100,114]),patch("builtins.print"):
            timer.begin(23668)
            timer.finish(23668,0,3)
        self.assertEqual(timer.samples[-1],(23668,14))

    def test_arrow_progress_bar(self):
        self.assertEqual(progress_bar(0,100,10),"[>---------]   0.0%")
        self.assertEqual(progress_bar(50,100,10),"[=====>----]  50.0%")
        self.assertEqual(progress_bar(100,100,10),"[==========] 100.0%")
        self.assertEqual(progress_bar(110,100,10),"[==========] 100.0%")

    def test_live_line_and_eta(self):
        timer=CycleTimer()
        timer.inline=True
        with patch("core.cycle_timing.time.monotonic",side_effect=[100,105,110]),patch("builtins.print") as output:
            timer.begin(100)
            timer.progress(50,50)
            timer.finish(100,0,1)
        lines=[str(c.args[0]) for c in output.call_args_list if c.args]
        self.assertTrue(any(x.startswith("\r") and "50.0%" in x and "осталось ~5.0 с" in x for x in lines))
        self.assertTrue(any(x.startswith("\r") and "100.0%" in x for x in lines))

    def test_incomplete_finish_reports_real_coverage_in_non_tty(self):
        timer=CycleTimer()
        timer.inline=False
        with patch("core.cycle_timing.time.monotonic",side_effect=[100,102,110]),patch("builtins.print") as output:
            timer.begin(100)
            timer.progress(40,40)
            timer.finish(70,30,0,success=False)
        lines=[str(c.args[0]) for c in output.call_args_list if c.args]
        self.assertTrue(any("40.0%" in x and "40/100" in x for x in lines))
        self.assertTrue(any("70.0%" in x and "70/100" in x for x in lines))
        self.assertFalse(any("100.0%" in x for x in lines))

    def test_websocket_scan_updates_timer_with_unique_received_tokens(self):
        from arbitrage.intra_market.realtime import scan_cycle
        from threading import RLock
        from unittest.mock import MagicMock
        r=MagicMock()
        r.lock=RLock()
        r.tokens=("a","b","c","d")
        r.seen={"a","b"}
        timer=MagicMock()
        with patch("arbitrage.intra_market.realtime.RealtimeFeed") as feed:
            feed.return_value.stats.return_value={}
            scan_cycle(r,timer,seconds=0)
        timer.begin.assert_called_once_with(4)
        timer.progress.assert_called_once_with(2,2)
        timer.finish.assert_called_once_with(2,2,r.last_count,success=False)
