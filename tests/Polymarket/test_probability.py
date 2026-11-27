import unittest
from datetime import datetime,timezone,timedelta
from decimal import Decimal as D
from unittest.mock import patch
from probability import evaluate,historical_estimate,close_contract
from realtime import late_plan

class ProbabilityTests(unittest.TestCase):
    def test_unknown_is_manual_without_market_probability(self):
        now=datetime.now(timezone.utc)
        m={"question":"Unknown event","endDate":(now+timedelta(minutes=10)).isoformat(),"feesEnabled":False}
        b={"asks":[{"price":".95","size":"1000"}],"bids":[{"price":".93","size":"1000"}],"min_order_size":"5"}
        r=late_plan(m,"t","Yes",b,[],now)
        self.assertTrue(r["manual_only"])
        self.assertIsNone(r["profit"])
        self.assertIsNone(r["roi"])
        self.assertIn("950.0000 USD",r["lines"][2])
    def test_confirmed_fact_edge_and_wrong_outcome(self):
        now=datetime.now(timezone.utc)
        m={"question":"Known","endDate":(now+timedelta(minutes=10)).isoformat(),"feesEnabled":False}
        b={"asks":[{"price":".95","size":"1000"}],"bids":[{"price":".93","size":"1000"}],"min_order_size":"5"}
        evidence=dict(category="crypto",source="test",facts=[],reason="test",validated=True,kind="fact",probability=D(1))
        with patch("realtime.evaluate",return_value=evidence):
            r=late_plan(m,"t","Yes",b,[],now)
            self.assertEqual(r["profit"],D(50))
            self.assertEqual(r["capital"],D(950))
        evidence["probability"]=D(0)
        with patch("realtime.evaluate",return_value=evidence):
            self.assertIsNone(late_plan(m,"t","Yes",b,[],now))
    def test_unrecognized_rule_never_uses_network(self):
        now=datetime.now(timezone.utc)
        with patch("probability.candles") as fetch:
            r=evaluate({"question":"Bitcoin above $100k on November 27?","description":"Unknown rules"},"Yes",now,now)
            self.assertFalse(r["validated"])
            fetch.assert_not_called()
    def test_small_sample_is_not_model(self):
        self.assertIsNone(historical_estimate([(i,D(100+i)) for i in range(20)],1,D(100),True))
