"""Run the same Polymarket research pipeline locally and in GitHub Actions."""
import argparse
import sys
import time
from pathlib import Path
from collector import export, local_day, token_ids, quote
from analyzer import run

DEFAULT_OUTPUT = Path(__file__).resolve().parent / "polymarket-data"


def run_once(output, history=None, snapshot_only=False):
    output = Path(output).resolve()
    print("Сбор сегодняшних рынков Polymarket...", flush=True)
    data = export(output)
    if not snapshot_only:
        reports = output / "reports"
        print("Анализ Taker, Maker, комбинаторных связок и маркет-мейкинга...", flush=True)
        run(data, reports, history or reports / "history.json", refresh=True)
        print(f"Отчёты: {reports}", flush=True)
    print(f"Исходный JSON: {output / 'snapshot.json'}", flush=True)


def main(argv=None):
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--output", type=Path, default=DEFAULT_OUTPUT)
    p.add_argument("--history", type=Path, help="Previous history.json, optional")
    mode = p.add_mutually_exclusive_group()
    mode.add_argument("--once", action="store_true", help="One complete run (default)")
    mode.add_argument("--interval", type=float, help="Repeat; seconds of pause after each completed run")
    p.add_argument("--snapshot-only", action="store_true", help="Collect JSON without analysis")
    a = p.parse_args(argv)
    if a.interval is not None:
        import math
        if not math.isfinite(a.interval) or a.interval <= 0:
            p.error("--interval must be finite and positive")
    history = a.history
    try:
        while True:
            run_once(a.output, history, a.snapshot_only)
            if a.interval is None:
                return 0
            if not a.snapshot_only:
                history = a.output / "reports" / "history.json"
            print(f"Следующий проход через {a.interval:g} с. Ctrl+C для остановки.", flush=True)
            time.sleep(a.interval)
    except KeyboardInterrupt:
        print("\nСканирование остановлено.", flush=True)
        return 0


if __name__ == "__main__":
    for stream in (sys.stdout, sys.stderr):
        if hasattr(stream, "reconfigure"):
            stream.reconfigure(encoding="utf-8", errors="replace")
    raise SystemExit(main())
