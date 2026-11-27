import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch, MagicMock
from datetime import datetime,timezone
from realtime import loop

class StepModeTests(unittest.TestCase):
    def test_enter_gates_second_cycle_and_preserves_reports(self):
        order=[]
        today=datetime.now(timezone.utc).astimezone().date().isoformat()
        with tempfile.TemporaryDirectory() as d:
            with patch("realtime.Research") as research, patch("realtime.RealtimeFeed") as feed, \
                 patch("realtime.load_cache",return_value=None),patch("realtime.save_cache"), \
                 patch("realtime.collect_markets",return_value=({}, {}, {}, {})) as catalog, \
                 patch("realtime.scan_cycle") as scan,patch("realtime.await_enter") as enter:
                r=research.return_value;r.data=None
                r.last_rows=([{"manual_only":True}],[],[]);r.cycle_number=0
                def configure(data,**kw):
                    r.data=data
                r.configure.side_effect=configure
                def fresh_feed():
                    instance=MagicMock()
                    instance.close.side_effect=lambda **kw:order.append(("closed",kw["wait"]))
                    return instance
                feed.side_effect=fresh_feed
                def cycle(*args):
                    r.cycle_number+=1;order.append(("scan",r.cycle_number))
                    return ({},[],[],None)
                scan.side_effect=cycle
                r.persist.side_effect=lambda:order.append(("persist",r.cycle_number))
                def key(*args):
                    order.append(("input",r.cycle_number))
                    self.assertIsNone(r.feed)
                    self.assertEqual(scan.call_count,r.cycle_number)
                    self.assertEqual(catalog.call_count,r.cycle_number)
                    if r.cycle_number==2:raise KeyboardInterrupt
                    return None
                enter.side_effect=key
                loop(Path(d))
                self.assertEqual(order,[("scan",1),("closed",True),("persist",1),("input",1),
                                        ("scan",2),("closed",True),("persist",2),("input",2)])
                self.assertEqual(r.close.call_count,1)
    def test_once_never_requests_input(self):
        with tempfile.TemporaryDirectory() as d:
            with patch("realtime.Research") as research,patch("realtime.RealtimeFeed"), \
                 patch("realtime.load_cache",return_value=None),patch("realtime.save_cache"), \
                 patch("realtime.collect_markets",return_value=({}, {}, {}, {})), \
                 patch("realtime.scan_cycle",return_value=({},[],[],None)) as scan, \
                 patch("realtime.save_cycle_snapshot") as snapshot,patch("builtins.input") as enter:
                r=research.return_value;r.data=None
                r.configure.side_effect=lambda data,**kw:setattr(r,'data',data)
                loop(Path(d),once=True)
                scan.assert_called_once();snapshot.assert_called_once();enter.assert_not_called()
