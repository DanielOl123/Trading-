import unittest
from unittest.mock import patch
from arb_sync import pack_batches,same_request,edge
from collector import get_books

class ArbSyncTests(unittest.TestCase):
    def test_pairs_never_split(self):
        markets={str(i):{"clobTokenIds":[str(i*2),str(i*2+1)]} for i in range(103)}
        batches=pack_batches(markets,["102"],limit=99)
        self.assertEqual(batches[0][:2],["204","205"])
        self.assertEqual(sum(map(len,batches)),206)
        for m in markets.values():
            self.assertTrue(any(set(m["clobTokenIds"])<=set(b) for b in batches))
    def test_same_request(self):
        self.assertFalse(same_request({"a":{"requested_at":"x"},"b":{"requested_at":"y"}},["a","b"]))
        self.assertTrue(same_request({"a":{"requested_at":"x"},"b":{"requested_at":"x"}},["a","b"]))
    def test_explicit_batches(self):
        with patch("collector.fetch",side_effect=lambda u,p:[{"asset_id":x["token_id"]} for x in p]) as f:
            books,missing,errors=get_books(["1","2","3"],batches=[["1"],["2","3"]])
        self.assertEqual(len(books),3)
        self.assertFalse(missing)
        self.assertEqual(f.call_count,2)

    def test_related_markets_together(self):
        markets={str(i):{"clobTokenIds":[str(i*2),str(i*2+1)]} for i in range(12)}
        batches=pack_batches(markets,limit=8,related=[["1","7","11"]])
        self.assertTrue(any({"2","3","14","15","22","23"}<=set(b) for b in batches))
        self.assertEqual(len({t for b in batches for t in b}),24)

    def test_priority_single_market_before_other_groups(self):
        markets={str(i):{"clobTokenIds":[str(i*2),str(i*2+1)]} for i in range(8)}
        batches=pack_batches(markets,priority=["7"],related=[["7"],["0","1"]])
        self.assertEqual(batches[0][:2],["14","15"])

    def test_confirm_then_remove_vanished_arbitrage(self):
        import tempfile
        from pathlib import Path
        from datetime import datetime,timezone,timedelta
        from realtime import Research
        now=datetime.now(timezone.utc)
        market={"id":"1","question":"Test?","description":"Test outcome","slug":"test",
                "closed":False,"acceptingOrders":True,"endDate":(now+timedelta(hours=1)).isoformat(),
                "clobTokenIds":["11","12"],"outcomes":["YES","NO"],"feesEnabled":False}
        data={"date":now.date().isoformat(),"markets":{"1":market},"events":{},"event_market_ids":{}}
        def books(a,b):
            t=datetime.now(timezone.utc).isoformat()
            return {k:{"requested_at":t,"received_at":t,"book":{"min_order_size":"5","asks":[{"price":p,"size":"100"}],
                      "bids":[{"price":".10","size":"100"}]}} for k,p in [("11",a),("12",b)]}
        with tempfile.TemporaryDirectory() as d:
            r=Research(Path(d))
            try:
                r.configure(data)
                positive=books(".45",".45")
                with patch("realtime.get_books",return_value=(positive,[],[])):
                    r.update(positive)
                    r.harvest_verify(wait=True)
                self.assertEqual(r.diagnostics()["currently_valid_basic"],1)
                r.publish(force=True)
                self.assertIn("Показано: 1/10",(Path(d)/"01_arbitrage.txt").read_text(encoding="utf-8-sig"))
                r.update(books(".60",".60"))
                self.assertEqual(r.diagnostics()["currently_valid_basic"],0)
                r.publish(force=True)
                self.assertIn("Показано: 0/10",(Path(d)/"01_arbitrage.txt").read_text(encoding="utf-8-sig"))
            finally:
                r.close()
