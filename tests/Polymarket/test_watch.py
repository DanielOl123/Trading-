import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch
from datetime import datetime,timezone,timedelta
from realtime import Research,WatchList,late_plan,utc_now

def books(t,p,bid):
    stamp=utc_now()
    return {t:{"requested_at":stamp,"received_at":stamp,"book":{"asks":[{"price":p,"size":"100"}],
              "bids":[{"price":bid,"size":"100"}],"min_order_size":"5"}}}

class WatchTests(unittest.TestCase):
    def test_selected_late_updates_then_disappears_without_replacement(self):
        now=datetime.now(timezone.utc)
        markets={i:{"id":i,"question":"Market "+i,"endDate":(now+timedelta(minutes=30)).isoformat(),
                   "closed":False,"acceptingOrders":True,"clobTokenIds":[i+"0",i+"1"],"outcomes":["Yes","No"],
                   "feesEnabled":False,"volume24hr":"100"} for i in ("1","2")}
        data={"date":now.date().isoformat(),"markets":markets,"events":{},"event_market_ids":{}}
        with tempfile.TemporaryDirectory() as d:
            r=Research(Path(d))
            try:
                r.configure(data)
                initial=books("10",".95",".93")
                row=late_plan(markets["1"],"10","Yes",initial["10"]["book"],[],now)
                row["ids"]=("1",)
                r.last_rows=([],[],[row]);r.last_diag={}
                w=WatchList(r)
                try:
                    with patch("realtime.watch_metadata",return_value=(set(),set())), \
                         patch("realtime.watch_books",side_effect=[books("10",".94",".92"),books("10",".89",".87")]) as fetch:
                        w.refresh()
                        self.assertEqual(len(r.last_rows[2]),1)
                        self.assertIn("94¢",r.last_rows[2][0]["lines"][0])
                        w.refresh()
                        self.assertFalse(r.last_rows[2])
                        self.assertEqual(w.removed,1)
                        w.refresh()
                        self.assertEqual(fetch.call_count,2)
                        self.assertTrue(all(call.args[0]==("10",) for call in fetch.call_args_list))
                finally:
                    w.close()
            finally:
                r.close()
