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


    def test_completed_cycle_accounts_for_every_structure_even_old_books(self):
        import tempfile
        from pathlib import Path
        from datetime import datetime,timezone,timedelta
        from realtime import Research
        now=datetime.now(timezone.utc)
        markets={str(i):{"id":str(i),"question":"Test "+str(i),"closed":False,"acceptingOrders":True,
                         "endDate":(now+timedelta(hours=1)).isoformat(),"clobTokenIds":[str(i*2),str(i*2+1)],
                         "outcomes":["YES","NO"],"feesEnabled":False} for i in (1,2)}
        data={"date":now.date().isoformat(),"markets":markets,"events":{},"event_market_ids":{}}
        stamp=(now-timedelta(seconds=35)).isoformat()
        books={k:{"requested_at":stamp,"received_at":stamp,"book":{"min_order_size":"5",
                     "asks":[{"price":".60","size":"100"}],"bids":[{"price":".40","size":"100"}]}} for k in ("2","3","4")}
        with tempfile.TemporaryDirectory() as d:
            r=Research(Path(d))
            try:
                r.configure(data);r.reset_stats()
                r.update(books)
                r.finish_coverage()
                diag=r.diagnostics()
                self.assertEqual(diag["assessed"],4)
                self.assertEqual(diag["checked"],2)
                self.assertEqual(diag["not_yet_assessed"],0)
                self.assertEqual(sum(diag["reasons"].values()),4)
                self.assertTrue(diag["complete"])
                self.assertEqual(diag["currently_valid_basic"],0)
            finally:
                r.close()

    def test_callback_error_is_not_a_network_failure(self):
        with patch("collector.fetch",side_effect=lambda u,p:[{"asset_id":x["token_id"]} for x in p]):
            with self.assertRaisesRegex(ValueError,"analysis failed"):
                get_books(["1"],on_batch=lambda b,m:(_ for _ in ()).throw(ValueError("analysis failed")))


    def test_shared_margin_formula(self):
        from decimal import Decimal as D
        from arb_sync import net_terms
        self.assertEqual(net_terms("Buy",D(1),D(".90"),D(".02")),(D(".92"),D(".08")))
        self.assertEqual(net_terms("Sell",D(1),D("1.10"),D(".02")),(D(1),D(".08")))
        self.assertEqual(net_terms("Buy",D(2),D("1.90"),D(".03")),(D("1.93"),D(".07")))

    def test_joint_fresh_requires_same_request_and_fresh_receipts(self):
        from datetime import datetime,timezone,timedelta
        from arb_sync import joint_fresh
        now=datetime.now(timezone.utc)
        books={t:{"requested_at":now.isoformat(),"received_at":now.isoformat()} for t in ("a","b")}
        self.assertTrue(joint_fresh(books,["a","b"],now))
        self.assertFalse(joint_fresh(books,["a","c"],now))
        books["b"]["received_at"]=(now-timedelta(seconds=31)).isoformat()
        self.assertFalse(joint_fresh(books,["a","b"],now))
        books["b"]["received_at"]=now.isoformat()
        books["b"]["requested_at"]="different request"
        self.assertFalse(joint_fresh(books,["a","b"],now))

    def test_screen_defers_depth_calculation_to_confirmation(self):
        import tempfile
        from pathlib import Path
        from datetime import datetime,timezone,timedelta
        from realtime import Research,basket
        now=datetime.now(timezone.utc)
        m={"id":"1","question":"Test","closed":False,"acceptingOrders":True,"endDate":(now+timedelta(hours=1)).isoformat(),
           "clobTokenIds":["10","11"],"outcomes":["Yes","No"],"feesEnabled":False}
        stamp=now.isoformat()
        books={t:{"requested_at":stamp,"received_at":stamp,"book":{"min_order_size":"5",
          "asks":[{"price":".45","size":"2"}],"bids":[{"price":".40","size":"2"}]}} for t in ("10","11")}
        with tempfile.TemporaryDirectory() as d:
            r=Research(Path(d))
            try:
                r.configure({"date":now.date().isoformat(),"markets":{"1":m},"events":{},"event_market_ids":{}})
                r.books.update(books)
                with patch("realtime.get_books",return_value=(books,[],[])),patch("realtime.basket",wraps=basket) as calc:
                    r.assess(0)
                    self.assertEqual(calc.call_count,0)
                    r.harvest_verify(wait=True)
                    self.assertEqual(calc.call_count,1)
                self.assertEqual(r.diagnostics()["currently_valid_basic"],0)
                self.assertEqual(len(r.candidates),1)
            finally:
                r.close()
