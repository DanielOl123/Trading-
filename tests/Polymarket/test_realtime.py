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
        r=basket(spec,books,markets,D(100))
        self.assertIsNotNone(r)
        self.assertLessEqual(r["capital"],D(100))
        self.assertEqual(basket(spec,books,markets)["capital"],D("944.75"))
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

    def test_top_ten_by_volume_and_unique_market(self):
        with tempfile.TemporaryDirectory() as d:
            r=Research(Path(d))
            try:
                r.data={"markets":{str(i):{"volumeNum":(15-i)*1000,"volume24hr":i*100} for i in range(15)}}
                rows=[{"ids":(str(i),),"profit":D(100-i),"roi":D(1),"title":str(i)} for i in range(15)]
                rows.append({"ids":("14",),"profit":D(1000),"roi":D(5),"title":"best variant"})
                result=r.top_rows(rows)
                self.assertEqual(len(result),10)
                self.assertEqual([x["ids"][0] for x in result],[str(i) for i in range(14,4,-1)])
                self.assertEqual(result[0]["title"],"best variant")
            finally:
                r.close()
    def test_no_padding_and_no_extra_volatility_markets(self):
        with tempfile.TemporaryDirectory() as d:
            r=Research(Path(d))
            try:
                r.data={"markets":{"1":{"volumeNum":100,"volume24hr":10}}}
                row={"ids":("1",),"tokens":("a",),"profit":D(1),"roi":D(1),"title":"one"}
                self.assertEqual(len(r.top_rows([row])),1)
                r.volatility={"a":{5:{"range":2}},"b":{5:{"range":99}}}
                text=r.volatility_text([row])
                self.assertIn("2.00",text)
                self.assertNotIn("99.00",text)
            finally:
                r.close()

    def test_rolling_volume_unknown_and_basket_minimum(self):
        with tempfile.TemporaryDirectory() as d:
            r=Research(Path(d))
            try:
                r.data={"markets":{"1":{"volume24hr":"200"},"2":{"volume24hr":"50"},
                                   "3":{"volumeNum":999999},"4":{"volume24hr":0}}}
                rows=[{"ids":ids,"profit":D(1),"roi":D(1),"title":str(ids)} for ids in
                      [("1","2"),("3",),("4",),("1",)]]
                self.assertEqual([x["ids"] for x in r.top_rows(rows)],[("1",),("1","2"),("4",),("3",)])
                self.assertIsNone(r.volume24(rows[1]))
            finally:
                r.close()


    def test_late_entry_earliest_expiry_before_volume_and_limit(self):
        with tempfile.TemporaryDirectory() as d:
            r=Research(Path(d))
            try:
                now=datetime.now(timezone.utc)
                r.data={"markets":{str(i):{"endDate":(now+timedelta(minutes=i)).isoformat(),
                                           "volume24hr":i*100} for i in range(1,13)}}
                rows=[{"ids":(str(i),),"profit":D(1),"roi":D(1),"title":str(i)}
                      for i in range(1,13)]
                self.assertEqual([x["title"] for x in r.top_rows(rows,by_expiry=True)],
                                 [str(i) for i in range(1,11)])
                self.assertEqual(r.top_rows(rows)[0]["title"],"12")
                r.data["markets"]["2"]["endDate"]=r.data["markets"]["1"]["endDate"]
                self.assertEqual(r.top_rows(rows,by_expiry=True)[0]["title"],"2")
            finally:
                r.close()
