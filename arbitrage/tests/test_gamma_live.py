import unittest
from datetime import date
from unittest.mock import patch
from core.gamma_live import pack, merge, recent_markets
from core.collector import collect_markets

class GammaLiveTests(unittest.TestCase):
    def test_fast_removal_and_fallback(self):
        day=date(2026,11,27)
        old=pack(day,({"1":{"endDate":"2026-11-27T18:00:00Z","acceptingOrders":True},
                       "2":{"endDate":None,"acceptingOrders":True}},{},{},{}),"full")
        new=pack(day,({"3":{"endDate":"2026-11-27T19:00:00Z","acceptingOrders":True}},{},{},{}),"fast")
        merged=merge(old,new)
        self.assertFalse(merged["markets"]["1"]["acceptingOrders"])
        self.assertTrue(merged["markets"]["2"]["acceptingOrders"])
        self.assertIn("3",merged["markets"])
    def test_fast_reactivation(self):
        day=date(2026,11,27)
        old=pack(day,({"1":{"_fast_absent":True,"acceptingOrders":False}},{},{},{}),"fast")
        new=pack(day,({"1":{"acceptingOrders":True}},{},{},{}),"fast")
        self.assertNotIn("_fast_absent",merge(old,new)["markets"]["1"])
    def test_recent_probe_is_bounded(self):
        with patch("core.gamma_live.pages",return_value=iter({"id":str(i),"endDate":"2026-11-27"} for i in range(10))):
            result=recent_markets(date(2026,11,27),limit=3)
        self.assertEqual(len(result[0]),3)
    def test_fast_uses_six_independent_windows(self):
        with patch("core.collector.pages",return_value=[]) as p:
            collect_markets(date(2026,11,27),fast=True)
        self.assertEqual(p.call_count,12)
        self.assertTrue(all(x.args[1]["closed"]=="false" for x in p.call_args_list))

    def test_slow_full_does_not_replace_fresh_record(self):
        day=date(2026,11,27)
        old=pack(day,({"1":{"acceptingOrders":True,"_gamma_seen_at":"2026-11-27T15:00:10+00:00"}},{},{},{}),"head")
        new=pack(day,({"1":{"acceptingOrders":False}},{},{},{}),"full")
        new["started_at"]="2026-11-27T15:00:00+00:00"
        self.assertTrue(merge(old,new)["markets"]["1"]["acceptingOrders"])
    def test_full_removes_absent_old_record(self):
        day=date(2026,11,27)
        old=pack(day,({"1":{"acceptingOrders":True,"_gamma_seen_at":"2026-11-27T15:00:00+00:00"}},{},{},{}),"head")
        new=pack(day,({},{},{},{}),"full")
        new["started_at"]="2026-11-27T15:00:10+00:00"
        self.assertNotIn("1",merge(old,new)["markets"])
