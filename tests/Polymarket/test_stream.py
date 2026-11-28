import unittest
import time
from datetime import datetime,timezone,timedelta
from decimal import Decimal as D
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch
from arbitrage.intra_market.live import StreamBooks,RealtimeFeed
from arbitrage.intra_market.realtime import Research
from core.collector import utc_now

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
    def test_ws_candidate_and_disconnect(self):
        now=datetime.now(timezone.utc)
        m={"id":"1","question":"Test","closed":False,"acceptingOrders":True,"endDate":(now+timedelta(hours=1)).isoformat(),
           "clobTokenIds":["10","11"],"outcomes":["Yes","No"],"feesEnabled":False,"orderMinSize":5,"liquidityNum":10001,"volume24hr":10001}
        with TemporaryDirectory() as d:
            r=Research(Path(d))
            try:
                r.configure({"date":now.date().isoformat(),"markets":{"1":m},"events":{},"event_market_ids":{}})
                s=StreamBooks(["10","11"])
                for t in ("10","11"):
                    r.on_update(s.apply(book(t))[0])
                self.assertEqual(r.diagnostics()["currently_valid_basic"],1)
                r.on_update({},{"10","11"})
                self.assertEqual(r.diagnostics()["currently_valid_basic"],0)
            finally:
                r.close()
    def test_tick_size_does_not_refresh_depth(self):
        s=StreamBooks(["10"])
        rows,_,_=s.apply(book("10"))
        self.assertIn("received_ns",rows["10"])
        rows,_,_=s.apply({"event_type":"tick_size_change","asset_id":"10","timestamp":utc_now(),"new_tick_size":".001"})
        self.assertFalse(rows)
    def test_pool_pairs_and_cap(self):
        feed=RealtimeFeed(lambda *args:None,shard=4)
        with patch("arbitrage.intra_market.live.threading.Thread") as thread:
            feed.start(["0","1","2","3","4","5"])
            self.assertEqual([x.kwargs["args"][1] for x in thread.call_args_list],[("0","1","2","3"),("4","5")])
        with self.assertRaises(ValueError):
            RealtimeFeed(lambda *args:None,shard=3)

    def test_initial_snapshot_without_event_type(self):
        state=StreamBooks(["10"])
        e=book("10");del e["event_type"]
        rows,lost,_=state.apply(e)
        self.assertIn("10",rows)
        self.assertEqual(state.snapshots,{"10"})
        self.assertFalse(lost)

    def test_inconsistent_token_does_not_invalidate_other_book(self):
        state=StreamBooks(["10","11"])
        state.apply(book("10"));state.apply(book("11"))
        e={"event_type":"price_change","timestamp":utc_now(),"price_changes":[
            {"asset_id":"10","side":"BUY","price":".40","size":"2","best_bid":".41","best_ask":".45"}]}
        _,lost,_=state.apply(e)
        self.assertEqual(lost,{"10"})
        self.assertIn("11",state.books)
        self.assertNotIn("10",state.books)
        state.apply(book("10"))
        self.assertEqual(set(state.books),{"10","11"})

    def test_warmup_delta_is_provisional_until_ws_snapshot(self):
        state=StreamBooks(["10"],{"10":book("10")})
        self.assertIn("10",state.books)
        self.assertIn("10",state.provisional)
        event={"event_type":"price_change","timestamp":utc_now(),"price_changes":[
            {"asset_id":"10","side":"SELL","price":".45","size":"50","best_ask":".45","best_bid":".40"}]}
        self.assertFalse(state.apply(event)[0])
        self.assertIn("10",state.apply(book("10"))[0])
        self.assertNotIn("10",state.provisional)
        event["timestamp"]=utc_now()
        self.assertIn("10",state.apply(event)[0])

    def test_warmup_batch_once_and_missing_tokens(self):
        from arbitrage.intra_market.live import warmup_books
        from unittest.mock import MagicMock
        def post(url,json,timeout):
            response=MagicMock()
            response.__enter__.return_value=response
            response.json.return_value=[book(x["token_id"]) for x in json if x["token_id"]!="101"]
            return response
        with patch("arbitrage.intra_market.live.session") as session:
            session.return_value.post.side_effect=post
            books,errors=warmup_books([str(i) for i in range(220)])
            self.assertEqual(len(books),219)
            self.assertNotIn("101",books)
            self.assertFalse(errors)
            self.assertEqual(session.return_value.post.call_count,3)
