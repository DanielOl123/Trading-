import unittest
from arbitrage.intra_market.paper import observe

class PaperTests(unittest.TestCase):
    def test_taker_must_be_synchronized(self):
        plan=dict(ts=0,end=1000,qty=5,mode="Taker",legs=[dict(token="a",price=.4),dict(token="b",price=.5)])
        h={"a":[(10,.3,.4,10,10)],"b":[(20,.4,.5,10,10)]}
        self.assertNotIn("вся связка",observe(plan,h,1000)[0])
        h["b"]=[(10.5,.4,.5,10,10)]
        self.assertIn("вся связка",observe(plan,h,1000)[0])
    def test_no_lookahead_before_signal(self):
        plan=dict(ts=10,end=1000,qty=5,mode="Maker",legs=[dict(token="a",price=.4)])
        self.assertEqual(observe(plan,{"a":[(9,.3,.4,10,10)]},1000)[0],"неполные данные")
