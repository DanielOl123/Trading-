import unittest
from pathlib import Path
from tempfile import TemporaryDirectory
from datetime import datetime,timezone,timedelta
from realtime import Research

class ManualReviewTests(unittest.TestCase):
    def test_unmodelled_group_is_displayed_without_profit(self):
        now=datetime.now(timezone.utc)
        markets={}
        for i in ("1","2"):
            markets[i]={"id":i,"question":"Candidate "+i,"slug":"candidate-"+i,
                "endDate":(now+timedelta(hours=1)).isoformat(),"closed":False,
                "acceptingOrders":True,"clobTokenIds":[i+"0",i+"1"],"outcomes":["Yes","No"],
                "feesEnabled":False,"negRisk":True,"negRiskMarketID":"g","volume24hr":"100"}
        data={"date":now.date().isoformat(),"markets":markets,
              "events":{"e":{"title":"Unresolved group","slug":"test-event","negRisk":True,
                              "negRiskAugmented":True,"negRiskMarketID":"g"}},
              "event_market_ids":{"e":["1","2"]}}
        with TemporaryDirectory() as d:
            r=Research(Path(d))
            try:
                r.configure(data)
                r.publish(force=True)
                rows=r.last_rows[0]
                self.assertEqual(len(rows),1)
                self.assertTrue(rows[0]["manual_only"])
                self.assertIsNone(rows[0]["profit"])
                self.assertIn("https://polymarket.com/event/test-event","\n".join(rows[0]["lines"]))
                body=(Path(d)/"01_arbitrage.txt").read_text(encoding="utf-8-sig")
                self.assertIn("БЕЗ РАСЧЁТА ПРИБЫЛИ",body)
                self.assertIn("не являются сигналами",body)
                r.ws_resolved.add("10");r.ws_resolved.add("20")
                r.publish(force=True)
                self.assertFalse(r.last_rows[0])
            finally:
                r.close()
