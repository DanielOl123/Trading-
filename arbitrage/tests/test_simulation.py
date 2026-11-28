import time
import unittest
from datetime import datetime, timezone, timedelta
from decimal import Decimal as D
from pathlib import Path
from tempfile import TemporaryDirectory
from intra_market.simulation import Simulation, top_of_book, virtual_buy_merge, virtual_split_sell
from intra_market.strategy import Research, live_status
from intra_market.live import StreamBooks


def book(ask,bid,ask_qty="100",bid_qty="100"):
    return {"asks":[{"price":ask,"size":ask_qty}],
            "bids":[{"price":bid,"size":bid_qty}]}


def wrapper(ask,bid,now,source="ws"):
    return {"book":book(ask,bid),"source":source,"received_ns":now}


class SimulationTests(unittest.TestCase):
    def test_virtual_both_directions(self):
        a=top_of_book(book(".40",".35","25","20"))
        b=top_of_book(book(".50",".45","30","10"))
        buy=virtual_buy_merge(a,b)
        self.assertEqual(buy["qty"],D("25"))
        self.assertEqual(buy["profit"],D("2.50"))
        self.assertTrue(buy["positive"])
        a=top_of_book(book(".65",".60","30","20"))
        b=top_of_book(book(".60",".55","30","10"))
        sell=virtual_split_sell(a,b)
        self.assertEqual(sell["qty"],D("10"))
        self.assertEqual(sell["profit"],D("1.50"))
        self.assertTrue(sell["positive"])

    def test_cached_partner_and_lifetime(self):
        sim=Simulation();sim.reset({"m":("a","b")},0)
        sim.update("a",wrapper(".60",".40",0),0)
        sim.update("b",wrapper(".50",".40",0),0)
        self.assertTrue(sim.evaluate("m",0))
        sim.update("a",wrapper(".40",".35",500_000_000),500_000_000)
        sim.evaluate("m",500_000_000)
        self.assertIn(("m","Buy + Merge"),sim.active_arbs)
        sim.update("a",wrapper(".55",".35",515_000_000),515_000_000)
        sim.evaluate("m",515_000_000)
        self.assertEqual(sim.completed[0]["duration_ms"],15.0)
        self.assertEqual(sim.summary(1_000_000_000)["lifetime_p50_ms"],15.0)
        self.assertEqual(len(sim.checked),1)

    def test_split_episode_independent(self):
        sim=Simulation();sim.reset({"m":("a","b")},0)
        sim.update("a",wrapper(".65",".45",0),0)
        sim.update("b",wrapper(".65",".50",0),0)
        sim.evaluate("m",0)
        sim.update("a",wrapper(".65",".60",1_000_000),1_000_000)
        sim.evaluate("m",1_000_000)
        self.assertIn(("m","Split + Sell"),sim.active_arbs)
        sim.update("a",wrapper(".65",".49",301_000_000),301_000_000)
        sim.evaluate("m",301_000_000)
        self.assertEqual(sim.completed[0]["direction"],"Split + Sell")
        self.assertEqual(sim.completed[0]["duration_ms"],300)

    def test_seed_and_disconnect_are_not_completed_lifetimes(self):
        sim=Simulation();sim.reset({"m":("a","b")},0)
        sim.seed({"a":book(".40",".35"),"b":book(".40",".35")},0)
        self.assertEqual(len(sim.checked),1)
        self.assertEqual(sim.active_arbs[("m","Buy + Merge")]["quality"],"provisional")
        sim.update("a",wrapper(".40",".35",1),1)
        sim.update("b",wrapper(".40",".35",2),2)
        sim.evaluate("m",2)
        sim.update("a",wrapper(".70",".35",3),3)
        sim.evaluate("m",3)
        self.assertFalse(sim.completed)
        sim.update("a",wrapper(".40",".35",4),4)
        sim.evaluate("m",4)
        sim.invalidate(("b",));sim.evaluate("m",5)
        self.assertFalse(sim.completed)
        self.assertFalse(sim.active_arbs)
        self.assertGreater(sim.censored["missing_or_closed"],0)

    def test_research_warmup_and_one_tick_never_confirms_seed(self):
        now=datetime.now(timezone.utc)
        m={"id":"1","question":"Test","closed":False,"acceptingOrders":True,
           "endDate":(now+timedelta(days=1)).isoformat(),"clobTokenIds":["10","11"],
           "outcomes":["Yes","No"],"feesEnabled":False,"liquidityNum":20000,
           "volume24hr":20000,"orderMinSize":5}
        with TemporaryDirectory() as d:
            r=Research(Path(d));r.configure({"markets":{"1":m}})
            r.warm={"10":book(".60",".35"),"11":book(".50",".35")}
            r.seed_simulation()
            self.assertEqual(len(r.simulation.checked),1)
            self.assertEqual(len(r.books),0)
            r.on_update({"10":wrapper(".40",".35",time.monotonic_ns())})
            diag=r.diagnostics()
            self.assertEqual(diag["simulation_active"],1)
            self.assertEqual(diag["checked_markets"],0)
            self.assertEqual(diag["books_in_ram"],2)
            self.assertFalse(r.confirmed)
            self.assertIn("пары 1/1",live_status(diag,2))
            r.on_update({},{"11"})
            self.assertFalse(r.simulation.active_arbs)

    def test_provisional_ws_delta_is_exposed_only_with_opt_in(self):
        seed={"10":{**book(".40",".35"),"timestamp":datetime.now(timezone.utc).isoformat()}}
        s=StreamBooks(["10"],seed,publish_provisional=True)
        event={"event_type":"price_change","timestamp":datetime.now(timezone.utc).isoformat(),
               "price_changes":[{"asset_id":"10","side":"SELL","price":".40","size":"50",
                                  "best_ask":".40","best_bid":".35"}]}
        rows,lost,_=s.apply(event)
        self.assertFalse(lost)
        self.assertEqual(rows["10"]["source"],"ws_provisional")
        self.assertFalse(s.snapshots)
