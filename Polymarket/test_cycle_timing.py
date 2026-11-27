import unittest
from unittest.mock import patch
from cycle_timing import CycleTimer,duration

class CycleTimingTests(unittest.TestCase):
    def test_forecast_learns_and_scales(self):
        timer=CycleTimer()
        timer.samples.extend([(100,10),(100,12),(100,14)])
        self.assertEqual(timer.forecast(100)[0],12)
        self.assertEqual(timer.forecast(200)[0],24)
    def test_failed_cycle_not_learned(self):
        timer=CycleTimer()
        with patch("cycle_timing.time.monotonic",side_effect=[100,110]),patch("builtins.print"):
            timer.begin(100)
            timer.finish(50,50,0,success=False)
        self.assertEqual(len(timer.samples),0)
    def test_duration(self):
        self.assertEqual(duration(65),"1 мин 5.0 с")
    def test_successful_cycle_is_measured(self):
        timer=CycleTimer()
        with patch("cycle_timing.time.monotonic",side_effect=[100,114]),patch("builtins.print"):
            timer.begin(23668)
            timer.finish(23668,0,3)
        self.assertEqual(timer.samples[-1],(23668,14))
