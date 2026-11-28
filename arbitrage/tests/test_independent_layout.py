"""The complete bot directory can run on its own, without the repository root."""
import os
import shutil
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

class LayoutTests(unittest.TestCase):
    def test_arbitrage_directory_is_standalone(self):
        source=Path(__file__).resolve().parents[1]
        with tempfile.TemporaryDirectory() as tmp:
            copy=Path(tmp)/"copied_bot"
            shutil.copytree(source,copy,ignore=shutil.ignore_patterns("output","tests","__pycache__"))
            env=dict(os.environ)
            env.pop("PYTHONPATH",None)
            result=subprocess.run([sys.executable,str(copy/"main.py"),"--help"],cwd=tmp,env=env,capture_output=True,text=True,timeout=30)
            self.assertEqual(result.returncode,0,result.stderr)
            self.assertIn("--once",result.stdout)
            self.assertIn("--step",result.stdout)
    def test_default_output_is_beside_main(self):
        import main
        self.assertEqual(main.DEFAULT_OUTPUT,Path(main.__file__).resolve().parent/"output")
