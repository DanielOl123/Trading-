import unittest
from decimal import Decimal as D
from late_entry import eligible,stability,warnings

class LateTests(unittest.TestCase):
    def test_high_ask_alone_not_enough(self):
        self.assertFalse(eligible(D(".40"),D(".99"),10))
        self.assertTrue(eligible(D(".96"),D(".98"),10))
        self.assertFalse(eligible(D(".96"),D(".98"),121))
        self.assertFalse(eligible(D(".96"),D(".98"),0))
    def test_stability_and_drawdown(self):
        rows=[(0,.96,.98,10,10,1),(300,.95,.97,10,10,1),(600,.91,.93,10,10,1),(900,.96,.98,10,10,1)]
        h=stability(rows,900)
        self.assertAlmostEqual(h["drawdown"],.05)
        self.assertAlmostEqual(h["fraction_high"],1.0)
        self.assertTrue(any("нестабильна" in w for w in warnings({},D(".96"),D(".98"),D(5),D(10),h,0)))
    def test_sparse_and_future(self):
        self.assertIsNone(stability([(0,.96,.98),(900,.96,.98),(1000,.96,.98)],900))
        self.assertIsNone(stability([(0,.96,.98),(100,.96,.98),(900,.96,.98)],900))
    def test_sports_and_depth(self):
        w=warnings({"gameId":"x"},D(".96"),D(".98"),D(5),D(2),None,90)
        self.assertEqual(len(w),4)


    def test_sport_kickoff_not_expiry(self):
        from datetime import datetime,timezone,timedelta
        from late_entry import late_window,market_open
        now=datetime.now(timezone.utc)
        start=now+timedelta(minutes=5)
        e={"gameId":123,"startTime":start.isoformat(),"endDate":start.isoformat(),
           "updatedAt":now.isoformat(),"live":False,"ended":False,"period":"1H","elapsed":"0",
           "tags":[{"slug":"soccer"}]}
        m={"sportsMarketType":"moneyline","gameStartTime":start.isoformat(),
           "closed":False,"acceptingOrders":True,"events":[e]}
        self.assertIsNone(late_window(m,now,start))
        e.update(startTime=(now-timedelta(minutes=90)).isoformat(),live=True,period="2H",elapsed="82")
        self.assertTrue(market_open(m,now,now-timedelta(minutes=90)))
        self.assertEqual(late_window(m,now,start)[0],8)
        m["sportsMarketType"]="first_half_totals"
        self.assertIsNone(late_window(m,now,start))
        m["sportsMarketType"]="moneyline"
        e["updatedAt"]=(now-timedelta(minutes=5)).isoformat()
        self.assertIsNone(late_window(m,now,start))
        e["updatedAt"]=now.isoformat()
        e["ended"]=True
        self.assertFalse(market_open(m,now,start))
        self.assertIsNone(late_window(m,now,start))

    def test_basketball_final_clock_not_first_quarter(self):
        from datetime import datetime,timezone,timedelta
        from late_entry import late_window
        now=datetime.now(timezone.utc)
        e={"gameId":1,"startTime":(now-timedelta(hours=2)).isoformat(),"updatedAt":now.isoformat(),
           "live":True,"ended":False,"sport":{"sport":"nba"},"period":"Q1","elapsed":"04:20"}
        m={"sportsMarketType":"moneyline","events":[e]}
        self.assertIsNone(late_window(m,now,now))
        e["period"]="Q4"
        self.assertAlmostEqual(late_window(m,now,now)[0],4+20/60)
        e["elapsed"]="00:00"
        self.assertIsNone(late_window(m,now,now))


    def test_inclusive_pre_fee_probability_band(self):
        for bid,ask in ((".89",".91"),(".97",".99"),(".90",".92")):
            self.assertTrue(eligible(D(bid),D(ask),5))
        for bid,ask in ((".88",".90"),(".98",".99")):
            self.assertFalse(eligible(D(bid),D(ask),5))
