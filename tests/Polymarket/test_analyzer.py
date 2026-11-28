import unittest
from decimal import Decimal as D
from arbitrage.intra_market.analyzer import fee, passive, calc, full_depth

class AnalyzerTests(unittest.TestCase):
    def setUp(self):
        self.m={"feesEnabled":True,"feeSchedule":{"rate":0.05,"exponent":1}}
        self.books={"1":{"book":{"asks":[{"price":"0.49","size":"10"}],"bids":[{"price":"0.42","size":"10"}],"tick_size":"0.01","min_order_size":"5"}},
                    "2":{"book":{"asks":[{"price":"0.43","size":"8"}],"bids":[{"price":"0.41","size":"8"}],"tick_size":"0.01","min_order_size":"5"}}}
        self.legs=[("m","1","A"),("m","2","B")]
    def test_fee(self):
        self.assertEqual(fee(self.m,D(".49")),D(".012495"))
        self.assertIsNone(fee({},D(".49")))
        self.assertEqual(fee({"feesEnabled":False},D(".49")),D(0))
    def test_buy(self):
        r=calc(self.legs,self.books,{"m":self.m},"Buy",D(1),False)
        self.assertEqual(r["profit"],D(".05525"))
        self.assertEqual(r["qty"],D(8))
        r=calc(self.legs,self.books,{"m":self.m},"Buy",D(1),True)
        self.assertEqual(r["prices"],[D(".48"),D(".42")])
        self.assertEqual(r["profit"],D(".10"))
        self.assertIsNone(r["qty"])
    def test_depth(self):
        r=full_depth(self.legs,self.books,{"m":self.m},"Buy",D(1),D(5))
        self.assertEqual(r[:2],(D(8),D(".442")))
    def test_post_only(self):
        self.assertEqual(passive(self.books["1"]["book"],"Sell"),D(".43"))
        self.assertIsNone(passive({"asks":[],"bids":[]},"Buy"))
