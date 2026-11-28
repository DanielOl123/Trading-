import tempfile
import unittest
from pathlib import Path
from core.report_layout import FILES,technical_dir
from arbitrage.intra_market.realtime import Research

class ReportLayoutTests(unittest.TestCase):
    def test_single_report_and_safe_migration(self):
        with tempfile.TemporaryDirectory() as d:
            out=Path(d)
            (out/"02_market_making.txt").write_text("old",encoding="utf-8")
            (out/"notes.txt").write_text("keep",encoding="utf-8")
            r=Research(out)
            try:
                r.publish(force=True)
                self.assertEqual(FILES,("arbitrage.txt",))
                self.assertEqual({x.name for x in out.glob("*.txt")},{"arbitrage.txt","notes.txt"})
                self.assertTrue((r.tech/"previous_layout"/"02_market_making.txt").exists())
            finally:
                r.close()
