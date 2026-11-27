"""Replay old observed prices and exercise all three strategies in the packaged runtime."""
import os
import subprocess
import sys
import unittest
from pathlib import Path
from datetime import datetime, timezone, timedelta
from decimal import Decimal as D
from tempfile import TemporaryDirectory
from realtime import basket
from analyzer import specs
from optimizer import groups


class ArbitrageQualityTests(unittest.TestCase):
    def test_observed_prices_replay(self):
        # Best prices/depth and fee rates from 27 Nov 2026 16:58 DE snapshot.
        cases=[("Buy",".23",".70",".05","50","0.050645"),
               ("Sell",".18",".90",".01","5","0.077624"),
               ("Buy",".96",".02",".01","56","0.019420")]
        for direction,p1,p2,rate,depth,edge in cases:
            with self.subTest(direction=direction,p1=p1):
                m={"question":"Historical replay","feesEnabled":True,"feeSchedule":{"rate":rate,"exponent":1}}
                side="asks" if direction=="Buy" else "bids"
                books={t:{"book":{side:[{"price":p,"size":depth}],"min_order_size":"5"}} for t,p in (("a",p1),("b",p2))}
                spec=("Replay",[("m","a","Yes"),("m","b","No")],D(1),direction,"")
                plan=basket(spec,books,{"m":m})
                self.assertIsNotNone(plan)
                self.assertEqual(plan["profit"]/D(depth),D(edge))

    def test_partial_negative_risk_no_and_threshold_ladder(self):
        now=datetime.now(timezone.utc)
        expiry=(now+timedelta(hours=1)).isoformat()
        markets={}
        for i in range(1,4):
            markets[str(i)]={"id":str(i),"question":"Candidate "+str(i),"closed":False,"acceptingOrders":i!=3,
                "endDate":expiry,"clobTokenIds":[str(i*2),str(i*2+1)],"outcomes":["Yes","No"],
                "negRisk":True,"negRiskMarketID":"g","feesEnabled":False}
        data={"markets":markets,"events":{"e":{"negRisk":True,"negRiskAugmented":False,"negRiskMarketID":"g"}},"event_market_ids":{"e":["1","2","3"]}}
        found=[s for s in specs(data,now) if s[0].startswith("Negative Risk")]
        self.assertEqual(len(found),1)
        self.assertEqual(found[0][2],D(1))
        self.assertEqual([x[2] for x in found[0][1]],["NO","NO"])
        books={t:{"book":{"asks":[{"price":".40","size":"50"}],"min_order_size":"5"}} for t in ("3","5")}
        self.assertGreater(basket(found[0],books,markets)["profit"],0)
        data={"markets":{},"events":{},"event_market_ids":{}}
        for i in range(12):
            data["markets"][str(i)]={"id":str(i),"question":"Will BTC be above $"+str(100+i)+"?",
               "description":"Close price higher than the price specified in the title.","resolutionSource":"Source",
               "closed":False,"acceptingOrders":True,"endDate":expiry,
               "clobTokenIds":[str(i*2),str(i*2+1)],"outcomes":["Yes","No"],"feesEnabled":False}
        gs=list(groups(data,now))
        self.assertEqual(len(gs),1)
        self.assertEqual(len(gs[0]["states"]),13)
        self.assertTrue(all(all(a>=b for a,b in zip(s,s[1:])) for s in gs[0]["states"]))

    def test_packaged_runtime_all_three_reports(self):
        root=Path(__file__).resolve().parents[2]
        script=r"""
import runpy,sys, tempfile, time
from pathlib import Path
from datetime import datetime,timezone,timedelta
from unittest.mock import patch
runtime=runpy.run_path(sys.argv[1])
finder=runtime["EmbeddedModules"]()
sys.meta_path.insert(0,finder)
from realtime import Research,scan_cycle
from cycle_timing import CycleTimer
from optimizer import solver_health
assert solver_health()["ok"],solver_health()
now=datetime.now(timezone.utc)
def market(i,minutes):
    return {"id":i,"question":"Test "+i,"closed":False,"acceptingOrders":True,
            "endDate":(now+timedelta(minutes=minutes)).isoformat(),
            "clobTokenIds":[i+"0",i+"1"],"outcomes":["Yes","No"],"feesEnabled":False,"volume24hr":"10000"}
data={"date":now.date().isoformat(),"markets":{"1":market("1",40),"2":market("2",5),"3":market("3",120)},
      "events":{},"event_market_ids":{}}
prices={"10":(".40",".35"),"11":(".40",".35"),"20":(".98",".97"),"21":(".03",".02"),"30":(".50",".40"),"31":(".55",".50")}
def fake(tokens,workers=12,on_batch=None,batches=None):
    stamp=datetime.now(timezone.utc).isoformat()
    result={t:{"requested_at":stamp,"received_at":stamp,"book":{"min_order_size":"5","tick_size":".01","asks":[{"price":prices[t][0],"size":"100"}],"bids":[{"price":prices[t][1],"size":"100"}]}} for t in tokens}
    if on_batch:
        for batch in batches or [tokens]:
            on_batch({t:result[t] for t in batch},[])
    return result,[],[]
with tempfile.TemporaryDirectory() as d:
    r=Research(Path(d))
    try:
        r.configure(data)
        for ago in (840,660,480,300,120):
            r.hist["30"].append((now.timestamp()-ago,.40,.50,100.,100.,10000.))
        with patch("realtime.get_books",side_effect=fake):
            scan_cycle(r,CycleTimer(),wait_optimizer=True)
        for name in ("01_arbitrage.txt","02_market_making.txt","03_late_entry.txt"):
            body=(Path(d)/name).read_text(encoding="utf-8-sig")
            assert "Показано: 0/10" not in body,name
        diag=r.diagnostics()
        assert diag["assessed"]==diag["structures"] and diag["currently_valid_basic"]>=1,diag
        assert not diag["multi_errors"],diag
    finally:
        r.close()
"""
        env={**os.environ,"PYTHONUTF8":"1","PYTHONIOENCODING":"utf-8"}
        env.pop("PYTHONPATH",None)
        with TemporaryDirectory() as d:
            result=subprocess.run([sys.executable,"-c",script,str(root/"Polymarket"/"main.py")],cwd=d,env=env,capture_output=True,text=True,encoding="utf-8",timeout=60)
        self.assertEqual(result.returncode,0,result.stdout+"\n"+result.stderr)
