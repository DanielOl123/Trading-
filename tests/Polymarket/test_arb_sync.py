import time
import unittest
from decimal import Decimal as D
from datetime import datetime,timezone
from arbitrage.intra_market.arb_sync import net_terms,ws_pair,TTL_NS,fresh_ws

def wrapper(mono,wall,price=".45"):
    return {"source":"ws","received_ns":mono,"received_wall_ns":wall,
            "received_at":datetime.fromtimestamp(wall/1e9,timezone.utc).isoformat(),
            "book":{"timestamp":datetime.fromtimestamp(wall/1e9,timezone.utc).isoformat(),
                    "asks":[{"price":price,"size":"100"}],"bids":[{"price":".10","size":"100"}]}}

class ArbSyncTests(unittest.TestCase):
    def test_shared_margin_formula(self):
        self.assertEqual(net_terms("Buy",D(1),D(".90"),D(".02")),(D(".92"),D(".08")))
        self.assertEqual(net_terms("Sell",D(1),D("1.10"),D(".02")),(D(1),D(".08")))
    def test_ttl_boundary_and_missing_leg(self):
        now=1_000_000_000;wall=1_800_000_000_000_000_000
        b={"a":wrapper(now-TTL_NS,wall-TTL_NS),"b":wrapper(now,wall)}
        self.assertTrue(ws_pair(b,("a","b"),now))
        self.assertFalse(ws_pair(b,("a","b"),now+1))
        self.assertFalse(ws_pair(b,("a","c"),now))
        self.assertFalse(ws_pair(b,("a","a"),now))
    def test_http_and_future_clock_rejected(self):
        now=time.monotonic_ns();wall=time.time_ns()
        b={"a":wrapper(now,wall),"b":wrapper(now,wall)}
        b["a"]["source"]="http"
        self.assertFalse(ws_pair(b,("a","b"),now))
        self.assertFalse(fresh_ws(wrapper(now+1,wall),now))
    def test_exchange_timestamp_skew_and_old_replayed_event(self):
        now=time.monotonic_ns();wall=time.time_ns()
        b={"a":wrapper(now,wall),"b":wrapper(now,wall)}
        b["a"]["book"]["timestamp"]=datetime.fromtimestamp((wall-250_000_000)/1e9,timezone.utc).isoformat()
        self.assertFalse(ws_pair(b,("a","b"),now))
        for w in b.values():
            w["book"]["timestamp"]=datetime.fromtimestamp((wall-400_000_000)/1e9,timezone.utc).isoformat()
        self.assertFalse(ws_pair(b,("a","b"),now))
