import unittest
from semantic_graph import candidate_pairs, joined_groups, joint_states, semantic_groups


class SemanticGraphTests(unittest.TestCase):
    def test_multi_hop_relation(self):
        # A => B, B == C. A=1 and C=0 must be impossible.
        gs = [{"ids": ["A", "B"], "states": [(0,0),(0,1),(1,1)], "review": ""},
              {"ids": ["B", "C"], "states": [(0,0),(1,1)], "review": "AI"}]
        g, = joined_groups(gs)
        self.assertEqual(g["ids"], ["A", "B", "C"])
        self.assertEqual(set(g["states"]), {(0,0,0),(0,1,1),(1,1,1)})
        self.assertTrue(g["review"])

    def test_physical_plus_semantic(self):
        gs = [{"ids": ["A", "B"], "states": [(1,0),(0,1)], "review": ""},
              {"ids": ["B", "C"], "states": [(0,0),(1,1)], "review": "AI"}]
        g, = joined_groups(gs)
        self.assertEqual(set(g["states"]), {(1,0,0),(0,1,1)})

    def test_overflow_never_returns_truncated_states(self):
        self.assertIsNone(joint_states(["A","B","C"], [], limit=2))
        self.assertEqual(joint_states(["A"], [(["A"], [(0,)]), (["A"], [(1,)])]), [])

    def test_cross_event_discovery_and_manual_verdict(self):
        data = {"markets": {
            "A": {"question": "Bitcoin closing price above threshold", "description": "rules A"},
            "B": {"question": "Bitcoin closing price below threshold", "description": "rules B"}},
            "event_market_ids": {}}
        pairs = {"A": ("a1","a2"), "B": ("b1","b2")}
        self.assertEqual(candidate_pairs(data, pairs), [("A","B")])
        g, = semantic_groups(data, pairs,
            classifier=lambda a,b: {"relation":"exclusive","reason":"same observation"})
        self.assertNotIn((1,1), g["states"])
        self.assertIn("вручную", g["review"])
