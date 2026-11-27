import tempfile
import unittest
from pathlib import Path
from report_layout import FILES,technical_dir,publish

class ReportLayoutTests(unittest.TestCase):
    def test_three_files_and_technical_migration(self):
        with tempfile.TemporaryDirectory() as d:
            out=Path(d)
            (out/"taker.txt").write_text("old",encoding="utf-8")
            (out/"05_broadcast_lead.txt").write_text("previous",encoding="utf-8")
            t=technical_dir(out)
            self.assertTrue((t/"taker.txt").exists())
            for name in ("multi_outcome.txt","market_dynamics.txt","volatility.txt","late_entry.txt"):
                (t/name).write_text(name,encoding="utf-8")
            publish(out,t,{"markets":{}},[],"header\n",lambda *a:"row")
            self.assertEqual(set(x.name for x in out.glob("*.txt")),set(FILES))
            self.assertIn("multi_outcome.txt",(out/FILES[0]).read_text(encoding="utf-8-sig"))
            self.assertIn("volatility.txt",(out/FILES[1]).read_text(encoding="utf-8-sig"))
            self.assertTrue((t/"previous_layout"/"05_broadcast_lead.txt").exists())
