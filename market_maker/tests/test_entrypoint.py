import subprocess
import sys
import unittest
from pathlib import Path


class MarketMakerEntrypointTests(unittest.TestCase):
    def test_scaffold_exits_without_trading(self):
        main = Path(__file__).resolve().parents[1] / "main.py"
        result = subprocess.run([sys.executable, str(main)], capture_output=True,
                                text=True, timeout=15, check=True)
        self.assertIn("not implemented yet", result.stdout)
        self.assertIn("No market connections or orders", result.stdout)
