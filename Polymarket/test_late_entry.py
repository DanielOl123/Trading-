import unittest
from decimal import Decimal as D
from late_entry import eligible,stability,warnings

class LateTests(unittest.TestCase):
    def test_high_ask_alone_not_enough(self):
        self.assertFalse(eligible(D(".40"),D(".99"),10))
        self.assertTrue(eligible(D(".96"),D(".98"),10))
        self.assertFalse(eligible(D(".96"),D(".98"),121))
        self.assertFalse(eligible(D(".96"),D(".98"),0))
    def test_stability_and_drawdown(self):
        rows=[(0,.96,.98,10,10,1),(300,.95,.97,10,10,1),(600,.91,.93,10,10,1),(900,.96,.98,10,10,1)]
        h=stability(rows,900)
        self.assertAlmostEqual(h["drawdown"],.05)
        self.assertAlmostEqual(h["fraction_high"],.75)
        self.assertTrue(any("нестабильна" in w for w in warnings({},D(".96"),D(".98"),D(5),D(10),h,0)))
    def test_sparse_and_future(self):
        self.assertIsNone(stability([(0,.96,.98),(900,.96,.98),(1000,.96,.98)],900))
        self.assertIsNone(stability([(0,.96,.98),(100,.96,.98),(900,.96,.98)],900))
    def test_sports_and_depth(self):
        w=warnings({"gameId":"x"},D(".96"),D(".98"),D(5),D(2),None,90)
        self.assertEqual(len(w),4)
