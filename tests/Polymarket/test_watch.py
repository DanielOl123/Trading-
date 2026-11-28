import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch
from datetime import datetime,timezone,timedelta
from realtime import Research,WatchList,basket,utc_now

def books(p,q):
    stamp=utc_now()
    return {t:{"requested_at":stamp,"received_at":stamp,"book":{"asks":[{"price":v,"size":"100"}],
              "bids":[{"price":".10","size":"100"}],"min_order_size":"5"}} for t,v in (("10",p),("11",q))}

class WatchTests(unittest.TestCase):
    def test_selected_arbitrage_updates_then_disappears_without_replacement(self):
        now=datetime.now(timezone.utc)
        markets={"1":{"id":"1","question":"Market 1","endDate":(now+timedelta(minutes=30)).isoformat(),
                   "closed":False,"acceptingOrders":True,"clobTokenIds":["10","11"],"outcomes":["Yes","No"],
                   "feesEnabled":False,"volume24hr":"100"}}
        data={"date":now.date().isoformat(),"markets":markets,"events":{},"event_market_ids":{}}
        with tempfile.TemporaryDirectory() as d:
            r=Research(Path(d))
            try:
                r.configure(data)
                b=books(".40",".40")
                i=next(i for i,s in enumerate(r.specs) if s[3]=="Buy")
                row=basket(r.specs[i],b,markets)
                r.books.update(b);r.confirmed[i]=(row,b)
                r.last_rows=([row],);r.last_diag={}
                w=WatchList(r)
                try:
                    with patch("realtime.watch_metadata",return_value=(set(),set())), patch("realtime.watch_books",side_effect=[books(".42",".40"),books(".70",".40")]) as fetch:
                        w.refresh()
                        self.assertEqual(len(r.last_rows[0]),1)
                        self.assertIn("42¢"," ".join(r.last_rows[0][0]["lines"]))
                        w.refresh()
                        self.assertFalse(r.last_rows[0])
                        self.assertEqual(w.removed,1)
                        w.refresh()
                        self.assertEqual(fetch.call_count,2)
                finally:
                    w.close()
            finally:
                r.close()
