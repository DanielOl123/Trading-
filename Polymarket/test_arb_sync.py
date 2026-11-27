import unittest
from unittest.mock import patch
from arb_sync import pack_batches,same_request,edge
from collector import get_books

class ArbSyncTests(unittest.TestCase):
    def test_pairs_never_split(self):
        markets={str(i):{"clobTokenIds":[str(i*2),str(i*2+1)]} for i in range(103)}
        batches=pack_batches(markets,["102"],limit=99)
        self.assertEqual(batches[0][:2],["204","205"])
        self.assertEqual(sum(map(len,batches)),206)
        for m in markets.values():
            self.assertTrue(any(set(m["clobTokenIds"])<=set(b) for b in batches))
    def test_same_request(self):
        self.assertFalse(same_request({"a":{"requested_at":"x"},"b":{"requested_at":"y"}},["a","b"]))
        self.assertTrue(same_request({"a":{"requested_at":"x"},"b":{"requested_at":"x"}},["a","b"]))
    def test_explicit_batches(self):
        with patch("collector.fetch",side_effect=lambda u,p:[{"asset_id":x["token_id"]} for x in p]) as f:
            books,missing,errors=get_books(["1","2","3"],batches=[["1"],["2","3"]])
        self.assertEqual(len(books),3)
        self.assertFalse(missing)
        self.assertEqual(f.call_count,2)

    def test_related_markets_together(self):
        markets={str(i):{"clobTokenIds":[str(i*2),str(i*2+1)]} for i in range(12)}
        batches=pack_batches(markets,limit=8,related=[["1","7","11"]])
        self.assertTrue(any({"2","3","14","15","22","23"}<=set(b) for b in batches))
        self.assertEqual(len({t for b in batches for t in b}),24)
