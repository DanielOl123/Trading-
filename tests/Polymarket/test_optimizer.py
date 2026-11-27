import unittest
from decimal import Decimal as D
from optimizer import solve, solver_health

class OptimizerTests(unittest.TestCase):
    def test_mixed_cover(self):
        def a(token,p,states):
            return dict(mid=token,token=token,side="Buy",cap=D(p),revenue=D(0),pay=tuple(map(D,states)),limit=D(100),minimum=D(5))
        # NO C covers A and B; YES C completes all three.
        actions=[a("NO C",".30",[1,1,0]),a("YES C",".50",[0,0,1]),a("YES A",".40",[1,0,0]),a("YES B",".40",[0,1,0])]
        r=solve(actions,3,D(40))
        self.assertIsNotNone(r)
        self.assertGreater(r["profit"],D(0))
        self.assertGreaterEqual(min(r["payouts"])+r["revenue"],r["capital"])
    def test_no_profit(self):
        a=dict(mid="m",token="x",side="Buy",cap=D(".5"),revenue=D(0),pay=(D(1),D(0)),limit=D(100),minimum=D(5))
        self.assertIsNone(solve([a],2,D(100)))
    def test_collateral(self):
        split=dict(mid="m",token="",side="Split",cap=D(1),revenue=D(0),pay=(D(1),D(1)),limit=D(100),minimum=D(0))
        s1=dict(mid="m",token="y",side="Sell",cap=D(0),revenue=D(".7"),pay=(D(-1),D(0)),limit=D(100),minimum=D(5))
        s2=dict(mid="m",token="n",side="Sell",cap=D(0),revenue=D(".5"),pay=(D(0),D(-1)),limit=D(100),minimum=D(5))
        r=solve([split,s1,s2],2,D(10))
        self.assertEqual(r["capital"],D(10))
        self.assertEqual(r["profit"],D(2))


    def test_native_solver_health(self):
        status=solver_health()
        self.assertTrue(status["ok"],status)

    def test_group_can_use_available_tokens_and_keep_all_states(self):
        from realtime import solve_group
        data={"markets":{"1":{"question":"A","feesEnabled":False},"2":{"question":"B","feesEnabled":False}}}
        g={"ids":["1","2"],"states":[(1,0),(0,1)],"review":"","label":"Two exclusive outcomes"}
        def b(p):
            return {"book":{"min_order_size":"5","asks":[{"price":p,"size":"100"}],"bids":[]}}
        result=solve_group(g,data,{"11":b(".40"),"21":b(".40")},{"1":("11","12"),"2":("21","22")})
        self.assertIsNotNone(result)
        self.assertEqual(set(result["tokens"]),{"11","21"})
        self.assertGreater(result["profit"],0)
