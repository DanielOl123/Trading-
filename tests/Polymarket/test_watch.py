import tempfile
import unittest
from pathlib import Path
from datetime import datetime,timezone,timedelta
from arbitrage.intra_market.realtime import Research
from arbitrage.intra_market.live import StreamBooks

def market(i,liq):
    return {"id":i,"question":"Market "+i,"endDate":(datetime.now(timezone.utc)+timedelta(hours=1)).isoformat(),
            "closed":False,"acceptingOrders":True,"clobTokenIds":[i+"0",i+"1"],"outcomes":["Yes","No"],
            "feesEnabled":False,"orderMinSize":5,"liquidityNum":liq,"volume24hr":20000}
def book(t,p):
    return {"event_type":"book","asset_id":t,"timestamp":datetime.now(timezone.utc).isoformat(),
            "asks":[{"price":p,"size":"100"}],"bids":[{"price":".10","size":"100"}]}
def update(r,state,i,p,q):
    b={}
    for t,v in ((i+"0",p),(i+"1",q)):
        b.update(state.apply(book(t,v))[0])
    r.on_update(b)
class WatchTests(unittest.TestCase):
    def test_filter_strict_and_capacity(self):
        with tempfile.TemporaryDirectory() as d:
            r=Research(Path(d),limit=2)
            r.configure({"markets":{i:market(i,v) for i,v in (("1",10000),("2",10001),("3",20000),("4",None))}})
            self.assertEqual(r.tokens,("30","31"))
            self.assertEqual(r.excluded["filtered_markets"],2)
            self.assertEqual(r.excluded["capacity_or_duplicate_excluded"],1)
    def test_removed_position_does_not_reappear_until_enter(self):
        with tempfile.TemporaryDirectory() as d:
            r=Research(Path(d))
            r.configure({"markets":{i:market(i,20000) for i in ("1","2")}})
            s=StreamBooks(r.tokens)
            update(r,s,"1",".40",".40")
            self.assertEqual(len(r.confirmed),1)
            r.allowed=set(r.confirmed)
            update(r,s,"2",".40",".40")
            self.assertEqual(len(r.confirmed),1)
            update(r,s,"1",".70",".40")
            self.assertFalse(r.confirmed)
            update(r,s,"1",".40",".40")
            self.assertFalse(r.confirmed)
    def test_stale_pair_never_calculates_profit(self):
        import time
        from unittest.mock import patch
        with tempfile.TemporaryDirectory() as d:
            r=Research(Path(d));r.configure({"markets":{"1":market("1",20000)}})
            s=StreamBooks(r.tokens)
            w=s.apply(book("10",".40"))[0];w["10"]["received_ns"]-=201_000_000
            w.update(s.apply(book("11",".40"))[0])
            with patch("arbitrage.intra_market.realtime.basket") as calc:
                r.on_update(w)
                calc.assert_not_called()
            self.assertFalse(r.confirmed)
    def test_expired_watch_cannot_revive_before_next_report(self):
        with tempfile.TemporaryDirectory() as d:
            r=Research(Path(d));r.configure({"markets":{"1":market("1",20000)}})
            s=StreamBooks(r.tokens);update(r,s,"1",".40",".40")
            r.allowed=set(r.confirmed)
            for _,b in r.confirmed.values():
                for x in b.values():
                    x["received_ns"]-=201_000_000
            update(r,s,"1",".40",".40")
            self.assertFalse(r.confirmed)
            self.assertFalse(r.allowed)

    def test_volume_is_strict_and_missing_excluded(self):
        with tempfile.TemporaryDirectory() as d:
            r=Research(Path(d))
            markets={i:market(i,20000) for i in ("1","2","3")}
            markets["1"]["volume24hr"]=10000
            markets["2"]["volume24hr"]=10001
            markets["3"].pop("volume24hr")
            r.configure({"markets":markets})
            self.assertEqual(r.tokens,("20","21"))
