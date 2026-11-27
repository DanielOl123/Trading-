import tempfile
import unittest
from decimal import Decimal as D
from datetime import datetime,timezone,timedelta
from pathlib import Path
from realtime import basket,solve_group,Research,unknown_pair,utc_now

def book(t,p,q="1000",bid=".10"):
    s=utc_now()
    return {t:{"requested_at":s,"received_at":s,"book":{"min_order_size":"5",
           "asks":[{"price":p,"size":q}],"bids":[{"price":bid,"size":q}]}}}

class UnlimitedAndManualTests(unittest.TestCase):
    def test_basket_uses_all_profitable_depth(self):
        m={"question":"Test","feesEnabled":False}
        books={**book("10",".45"),**book("11",".45")}
        spec=("Binary",[("1","10","YES"),("1","11","NO")],D(1),"Buy","")
        row=basket(spec,books,{"1":m})
        self.assertEqual(row["capital"],D(900))
        self.assertEqual(row["profit"],D(100))
        self.assertLessEqual(basket(spec,books,{"1":m},D(100))["capital"],100)

    def test_optimizer_unlimited_with_finite_sell_depth(self):
        markets={"1":{"question":"A","feesEnabled":False},"2":{"question":"B","feesEnabled":False}}
        g={"ids":["1","2"],"states":[(1,0),(0,1)],"review":"","label":"Two"}
        books={**book("10",".40"),**book("20",".40")}
        row=solve_group(g,{"markets":markets},books,{"1":("10","11"),"2":("20","21")})
        self.assertIsNotNone(row)
        self.assertGreater(row["capital"],100)
        self.assertGreater(row["profit"],0)

    def test_unknown_pair_is_only_manual_with_rules(self):
        now=datetime.now(timezone.utc)
        ms={i:{"id":i,"question":"Unmodelled "+i,"description":"Different exact rules "+i,
            "resolutionSource":"Test source","endDate":(now+timedelta(hours=1)).isoformat(),
            "clobTokenIds":[i+"0",i+"1"],"outcomes":["Yes","No"],"closed":False,
            "acceptingOrders":True,"feesEnabled":False} for i in ("1","2")}
        data={"date":now.date().isoformat(),"markets":ms,"events":{"e":{"title":"Same event","slug":"same"}},
              "event_market_ids":{"e":["1","2"]}}
        with tempfile.TemporaryDirectory() as d:
            r=Research(Path(d))
            try:
                r.configure(data)
                r.books.update({**book("10",".40"),**book("21",".45")})
                r.cycle_complete=True
                r.publish(force=True)
                rows=r.last_rows[0]
                self.assertEqual(len(rows),1)
                self.assertTrue(rows[0]["manual_only"])
                self.assertIsNone(rows[0]["profit"])
                self.assertEqual(rows[0]["hypothesis"],(("1","YES"),("2","NO")))
                self.assertIn("Different exact rules 1","\n".join(rows[0]["lines"]))
                self.assertIn("Different exact rules 2","\n".join(rows[0]["lines"]))
                r.books.update(book("21",".70"))
                r.publish(force=True)
                self.assertFalse(r.last_rows[0])
            finally:
                r.close()
