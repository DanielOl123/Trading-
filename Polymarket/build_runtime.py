"""Build the end-user distribution without tests or research-only files."""
import argparse
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import zipapp
import zipfile

SOURCE=Path(__file__).resolve().parent
MODULES=("main","realtime","collector","analyzer","optimizer","arb_sync","cycle_timing",
         "dynamics","gamma_live","late_entry","legacy_scanner","live","report_layout")
LAUNCHER='''"""Start Polymarket from the packaged runtime."""
from pathlib import Path
import runpy

if __name__ == "__main__":
    runpy.run_path(str(Path(__file__).resolve().with_name("bot.pyz")), run_name="__main__")
'''
ENTRY='''import sys
from pathlib import Path
import main

if __name__ == "__main__":
    for stream in (sys.stdout,sys.stderr):
        if hasattr(stream,"reconfigure"):
            stream.reconfigure(encoding="utf-8",errors="replace")
    main.DEFAULT_OUTPUT=Path(sys.argv[0]).resolve().parent/"polymarket-data"
    raise SystemExit(main.main())
'''
IGNORE=".venv/\n__pycache__/\n*.py[cod]\npolymarket-data/\n"


def build(destination):
    destination=Path(destination).resolve()
    app=destination/"Polymarket"
    app.mkdir(parents=True,exist_ok=True)
    with tempfile.TemporaryDirectory() as tmp:
        stage=Path(tmp)
        for name in MODULES:
            shutil.copyfile(SOURCE/(name+".py"),stage/(name+".py"))
        (stage/"__main__.py").write_text(ENTRY,encoding="utf-8")
        zipapp.create_archive(stage,app/"bot.pyz",compressed=True)
    (app/"main.py").write_text(LAUNCHER,encoding="utf-8")
    shutil.copyfile(SOURCE/"requirements.txt",app/"requirements.txt")
    (destination/".gitignore").write_text(IGNORE,encoding="utf-8")
    return app


def smoke(app):
    app=Path(app).resolve()
    with zipfile.ZipFile(app/"bot.pyz") as z:
        assert set(z.namelist())=={n+".py" for n in MODULES}|{"__main__.py"}
    env={**os.environ,"PYTHONUTF8":"1","PYTHONIOENCODING":"utf-8"}
    # A separate process with no source directory on its path tests the
    # actual shipped archive, not the developer checkout.
    subprocess.run([sys.executable,str(app/"main.py"),"--help"],cwd=app,env=env,check=True)
    probe="""import sys
from pathlib import Path
from unittest.mock import patch
from tempfile import TemporaryDirectory
sys.path.insert(0,sys.argv[1])
import main,realtime,live
from optimizer import solver_health
assert solver_health()['ok'],solver_health()
with TemporaryDirectory() as d:
    with patch('realtime.loop') as loop:
        main.main(['--output',d])
        loop.assert_called_once()
    research=realtime.Research(Path(d))
    try:
        research.publish(force=True)
        assert len(list(Path(d).glob('*.txt')))==3
    finally:
        research.close()
print('Packaged runtime OK')
"""
    subprocess.run([sys.executable,"-c",probe,str(app/"bot.pyz")],cwd=app,env=env,check=True)


if __name__=="__main__":
    p=argparse.ArgumentParser()
    p.add_argument("destination",type=Path)
    p.add_argument("--check",action="store_true")
    args=p.parse_args()
    app=build(args.destination)
    if args.check:
        smoke(app)
