import tempfile
import unittest
from pathlib import Path
from datetime import datetime,timezone,timedelta
from decimal import Decimal as D
from unittest.mock import patch
from realtime import basket,late_plan,swing_plan,Research,fresh

class RealtimeTests(unittest.TestCase):
    def test_basket_fees_and_cap(self):
        markets={"m":{"feesEnabled":True,"feeSchedule":{"rate":".05","exponent":1},"question":"Test","slug":"test"}}
        books={t:{"book":{"asks":[{"price":p,"size":"1000"}],"min_order_size":"5"}} for t,p in [("1",".49"),("2",".43")]}
        spec=("Полный набор",[("m","1","YES"),("m","2","NO")],D(1),"Buy","")
        r=basket(spec,books,markets)
        self.assertIsNotNone(r)
        self.assertLessEqual(r["capital"],D(100))
        self.assertGreater(r["fees"],0)
        self.assertGreater(r["profit"],0)
        books["2"]["book"]["asks"][0]["price"]=".60"
        self.assertIsNone(basket(spec,books,markets))
    def test_expired_quote(self):
        now=datetime.now(timezone.utc)
        self.assertFalse(fresh({"received_at":(now-timedelta(seconds=31)).isoformat()},now))
    def test_empty_and_stop_report(self):
        with tempfile.TemporaryDirectory() as d:
            r=Research(Path(d))
            try:
                r.publish(force=True)
                self.assertEqual(len(list(Path(d).glob("*.txt"))),3)
            finally:
                r.close()
