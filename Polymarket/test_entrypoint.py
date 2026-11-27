import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch
import main


class EntryPointTests(unittest.TestCase):
    def test_default_runs_collection_and_analysis(self):
        with tempfile.TemporaryDirectory() as tmp:
            out = Path(tmp)
            data = {"date": "2026-11-27"}
            with patch("main.export", return_value=data) as collect, patch("main.run") as analyze:
                self.assertEqual(main.main(["--output", str(out)]), 0)
                collect.assert_called_once_with(out.resolve())
                analyze.assert_called_once_with(data, out.resolve() / "reports",
                                                out.resolve() / "reports" / "history.json", refresh=True)

    def test_workflow_history(self):
        with tempfile.TemporaryDirectory() as tmp:
            out = Path(tmp)
            prior = out / "prior.json"
            with patch("main.export", return_value={}), patch("main.run") as analyze:
                self.assertEqual(main.main(["--once", "--output", str(out), "--history", str(prior)]), 0)
                analyze.assert_called_once_with({}, out.resolve() / "reports", prior, refresh=True)

    def test_snapshot_only(self):
        with tempfile.TemporaryDirectory() as tmp:
            with patch("main.export", return_value={}) as collect, patch("main.run") as analyze:
                self.assertEqual(main.main(["--snapshot-only", "--output", tmp]), 0)
                collect.assert_called_once()
                analyze.assert_not_called()

    def test_repeat_uses_new_history(self):
        with tempfile.TemporaryDirectory() as tmp:
            out = Path(tmp)
            with patch("main.run_once") as once, patch("main.time.sleep", side_effect=[None, KeyboardInterrupt]):
                self.assertEqual(main.main(["--interval", "30", "--output", str(out)]), 0)
                self.assertEqual(once.call_count, 2)
                self.assertEqual(once.call_args_list[1].args[1], out / "reports" / "history.json")
