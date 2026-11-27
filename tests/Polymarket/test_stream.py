import unittest
from datetime import datetime,timezone,timedelta
from decimal import Decimal as D
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch
from live import StreamBooks,RealtimeFeed
from realtime import Research,drain_feed
from collector import utc_now

def book(t,p=".45",bid=".40"):
    return {"event_type":"book","asset_id":t,"timestamp":utc_now(),
            "asks":[{"price":p,"size":"50"}],"bids":[{"price":bid,"size":"50"}]}

class StreamTests(unittest.TestCase):
    def test_delta_absolute_and_delete(self):
        s=StreamBooks(["10"])
        rows,_,_=s.apply(book("10"))
        self.assertEqual(len(rows),1)
        event={"event_type":"price_change","timestamp":utc_now(),"price_changes":[
            {"asset_id":"10","side":"SELL","price":".45","size":"0","best_bid":".40","best_ask":".44"},
            {"asset_id":"10","side":"SELL","price":".44","size":"12","best_bid":".40","best_ask":".44"}]}
        rows,lost,_=s.apply(event)
        self.assertFalse(lost)
        self.assertEqual(rows["10"]["book"]["asks"],[{"price":"0.44","size":"12"}])
        event["price_changes"]=[{"asset_id":"10","side":"BUY","price":".40","size":"2","best_bid":".41","best_ask":".44"}]
        rows,lost,_=s.apply(event)
        self.assertFalse(rows);self.assertEqual(lost,{"10"})
        self.assertFalse(s.apply(event)[0])
    def test_out_of_order_and_resolution(self):
        s=StreamBooks(["10"])
        s.apply(book("10"))
        old=book("10",".10")
        old["timestamp"]=(datetime.now(timezone.utc)-timedelta(days=1)).isoformat()
        self.assertFalse(s.apply(old)[0])
        _,lost,resolved=s.apply({"event_type":"market_resolved","assets_ids":["10"]})
        self.assertEqual(lost,{"10"});self.assertEqual(resolved,lost)
        self.assertFalse(s.apply(book("10"))[0])
    def test_ws_candidate_http_confirmation_and_disconnect(self):
        now=datetime.now(timezone.utc)
        m={"id":"1","question":"Test","closed":False,"acceptingOrders":True,"endDate":(now+timedelta(hours=1)).isoformat(),
           "clobTokenIds":["10","11"],"outcomes":["Yes","No"],"feesEnabled":False,"orderMinSize":5}
        with TemporaryDirectory() as d:
            r=Research(Path(d))
            try:
                r.configure({"date":now.date().isoformat(),"markets":{"1":m},"events":{},"event_market_ids":{}})
                r.feed=RealtimeFeed(0)
                s=StreamBooks(["10","11"])
                for t in ("10","11"):
                    r.feed.pending.update(s.apply(book(t))[0])
                t=utc_now()
                http={k:{"requested_at":t,"received_at":t,"book":{**book(k),"min_order_size":"5"}} for k in ("10","11")}
                with patch("realtime.get_books",return_value=(http,[],[])):
                    drain_feed(r);r.harvest_verify(wait=True)
                self.assertEqual(len(r.ws_candidates),1)
                self.assertEqual(r.diagnostics()["currently_valid_basic"],1)
                r.feed.lost={"10","11"};drain_feed(r)
                self.assertEqual(r.diagnostics()["currently_valid_basic"],0)
            finally:
                r.close()
