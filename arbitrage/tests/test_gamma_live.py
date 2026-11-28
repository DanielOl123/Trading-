import unittest
from datetime import date
from unittest.mock import patch
from core.gamma_live import pack, merge, recent_markets
from core.collector import collect_markets, market_query

class GammaLiveTests(unittest.TestCase):
    def test_fast_removal_includes_undated_markets(self):
        day=date(2026,11,27)
        old=pack(day,({"1":{"endDate":"2026-11-27T18:00:00Z","acceptingOrders":True},
                       "2":{"endDate":None,"acceptingOrders":True}},{},{},{}),"full")
        new=pack(day,({"3":{"endDate":"2026-11-27T19:00:00Z","acceptingOrders":True}},{},{},{}),"fast")
        merged=merge(old,new)
        self.assertFalse(merged["markets"]["1"]["acceptingOrders"])
        self.assertFalse(merged["markets"]["2"]["acceptingOrders"])
        self.assertIn("3",merged["markets"])
    def test_fast_reactivation(self):
        day=date(2026,11,27)
        old=pack(day,({"1":{"_fast_absent":True,"acceptingOrders":False}},{},{},{}),"fast")
        new=pack(day,({"1":{"acceptingOrders":True}},{},{},{}),"fast")
        self.assertNotIn("_fast_absent",merge(old,new)["markets"]["1"])
    def test_recent_probe_is_bounded(self):
        with patch("core.gamma_live.pages",return_value=iter({"id":str(i),"closed":False,"endDate":"2026-11-27"} for i in range(10))):
            result=recent_markets(date(2026,11,27),limit=3)
        self.assertEqual(len(result[0]),3)
    def test_catalog_uses_one_filtered_cursor_chain_in_both_modes(self):
        for fast in (False,True):
            with patch("core.collector.pages",return_value=[]) as p:
                collect_markets(date(2026,11,27),fast=fast)
            p.assert_called_once()
            self.assertEqual(p.call_args.args[0],"markets")
            query=p.call_args.args[1]
            self.assertEqual(query["closed"],"false")
            self.assertEqual(query["liquidity_num_min"],"10000")
            self.assertEqual(query["volume_num_min"],"10000")
            self.assertEqual(query["include_tag"],"false")
            self.assertEqual(query["limit"],100)
            self.assertNotIn("volume24hr_min",query)
            self.assertNotIn("end_date_min",query)
            self.assertNotIn("end_date_max",query)

    def test_actual_url_pagination_and_defensive_filter(self):
        from urllib.parse import urlparse,parse_qs
        base={"closed":False,"acceptingOrders":True,"endDate":"2026-11-27T18:00:00Z",
              "events":[{"id":"7","title":"related"}]}
        responses=[{"markets":[{**base,"id":"1"},{**base,"id":"2","closed":True}],
                    "next_cursor":"opaque cursor"},
                   {"markets":[{**base,"id":"3"},{**base,"id":"4","endDate":"2027-11-28T18:00:00Z"},{**base,"id":"5","endDate":None},{**base,"id":"6","acceptingOrders":False}]}]
        with patch("core.collector.fetch",side_effect=responses) as fetch:
            markets,events,members,stats=collect_markets(date(2026,11,27))
        self.assertEqual(set(markets),{"1","3","4","5"})
        self.assertEqual(members,{"7":["1","3","4","5"]})
        self.assertEqual(stats["gamma_pages"],2)
        self.assertEqual(stats["gamma_rows"],6)
        self.assertEqual(stats["gamma_selected_markets"],4)
        self.assertEqual(stats["gamma_scope"],"all_open_dates")
        for call in fetch.call_args_list:
            url=urlparse(call.args[0]);params=parse_qs(url.query)
            self.assertEqual(url.path,"/markets/keyset")
            self.assertEqual(params["closed"],["false"])
            self.assertEqual(params["liquidity_num_min"],["10000"])
            self.assertEqual(params["volume_num_min"],["10000"])
        self.assertEqual(parse_qs(urlparse(fetch.call_args_list[1].args[0]).query)["after_cursor"],["opaque cursor"])

    def test_query_independent_of_calendar_date(self):
        self.assertEqual(market_query(date(2026,3,29)),market_query(date(2027,11,28)))
        self.assertNotIn("end_date_min",market_query(date(2026,3,29)))
        self.assertNotIn("end_date_max",market_query(date(2026,3,29)))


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
