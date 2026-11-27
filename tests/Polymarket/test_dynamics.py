import tempfile
import unittest
from pathlib import Path
from dynamics import database,series_metrics,replay_mm
from live import parse_message

class DynamicsTests(unittest.TestCase):
    def test_trend_and_reversal(self):
        rows=[(0,.39,.41,10,10,100),(150,.49,.51,10,10,200),(300,.39,.41,10,10,300)]
        m=series_metrics(rows,300)
        self.assertAlmostEqual(m["range"],10)
        self.assertAlmostEqual(m["efficiency"],0)
        self.assertEqual(m["reversal"],1)
        self.assertIsNone(series_metrics(rows,900))
    def test_replay_future_only(self):
        rows=[(0,.40,.45,10,10,100),(60,.38,.40,10,10,100),(120,.47,.49,10,10,100)]
        r=replay_mm(rows,.01)
        self.assertEqual(r["filled"],1)
        self.assertEqual(r["closed"],1)
        self.assertGreater(r["pnl"],0)
    def test_sqlite(self):
        with tempfile.TemporaryDirectory() as d:
            c=database(Path(d)/"x.sqlite3")
            c.execute("INSERT INTO quotes VALUES (?,?,?,?,?,?,?)",("x",1,.4,.5,10,10,100))
            c.commit()
            self.assertEqual(c.execute("SELECT COUNT(*) FROM quotes").fetchone()[0],1)
            c.close()
    def test_live_parser(self):
        self.assertEqual(parse_message("PONG"),[])
        self.assertEqual(parse_message('{"event_type":"book"}'),[{"event_type":"book"}])
