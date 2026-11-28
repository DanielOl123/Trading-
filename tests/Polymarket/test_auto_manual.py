import unittest
from datetime import datetime, timezone, timedelta
from pathlib import Path
from tempfile import TemporaryDirectory
from decimal import Decimal as D
from legacy_scanner import proven_implication
from analyzer import specs
from realtime import Research, basket, WatchList

class AutoManualTests(unittest.TestCase):
    def market(self,i,value,description=None):
        return {"id":i,"question":f"Will BTC be above ${value} at 2030-12-31 12:00 UTC?",
                "description":description or 'This market resolves to "Yes" if the price of BTC at 2030-12-31 12:00 UTC is strictly above the price specified in the title. Otherwise, this market resolves to "No".',
                "resolutionSource":"Test price source","endDate":"2030-12-31T12:00:00Z",
                "closed":False,"acceptingOrders":True,"clobTokenIds":[i+"0",i+"1"],"outcomes":["Yes","No"],"feesEnabled":False}
    def test_strict_proof_and_reject_extra_conditions(self):
        a,b=self.market("1",100),self.market("2",110)
        self.assertTrue(proven_implication(a,b))
        self.assertFalse(proven_implication(b,a))
        self.assertFalse(proven_implication(a,{**b,"resolutionSource":"Other"}))
        self.assertFalse(proven_implication(a,{**b,"description":b["description"]+" An exception applies."}))
        data={"markets":{"1":a,"2":b},"events":{},"event_market_ids":{}}
        pairs=[s for s in specs(data,datetime.now(timezone.utc)) if s[0]=="Вложенные события"]
        self.assertEqual(len(pairs),1)
        self.assertEqual(pairs[0][-1],"")
    def test_unproven_positive_candidate_is_manual_and_watchable(self):
        a,b=self.market("1",100,"Close price higher than the price specified in the title."),self.market("2",110,"Close price higher than the price specified in the title.")
        now=datetime.now(timezone.utc)
        data={"date":now.date().isoformat(),"markets":{"1":a,"2":b},"events":{},"event_market_ids":{}}
        with TemporaryDirectory() as d:
            r=Research(Path(d))
            try:
                r.configure(data)
                i=next(i for i,s in enumerate(r.specs) if s[0]=="Вложенные события")
                books={t:{"requested_at":now.isoformat(),"received_at":now.isoformat(),"book":{"asks":[{"price":".40","size":"50"}],"bids":[],"min_order_size":"5"}} for t in ("10","21")}
                r.books.update(books)
                row=basket(r.specs[i],books,data["markets"])
                self.assertGreater(row["profit"],0)
                r.confirmed[i]=(row,books)
                r.publish(force=True,now=now)
                manual=r.last_rows[0][0]
                self.assertTrue(manual["manual_only"])
                self.assertIsNone(manual["profit"])
                self.assertIsNone(manual["roi"])
                text=(Path(d)/"arbitrage.txt").read_text(encoding="utf-8-sig")
                self.assertIn("[MANUAL",text)
                self.assertNotIn("УСЛОВНЫЙ АРБИТРАЖ",text)
                self.assertNotIn("| прибыль",text)
                watch=WatchList(r)
                try:
                    self.assertEqual(watch.entries[0]["kind"],"basic")
                finally:
                    watch.close()
            finally:
                r.close()
