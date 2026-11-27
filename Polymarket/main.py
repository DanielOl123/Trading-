"""Run the same Polymarket research pipeline locally and in GitHub Actions."""
import argparse
import json
import sys
import time
from pathlib import Path
from collector import export, local_day, token_ids, quote, CACHE_SECONDS
from analyzer import run

DEFAULT_OUTPUT = Path(__file__).resolve().parent / "polymarket-data"


def run_once(output, history=None, snapshot_only=False, live_seconds=0, live_limit=500, cache_seconds=CACHE_SECONDS, compact=False):
    output = Path(output).resolve()
    print("Сбор сегодняшних рынков Polymarket...", flush=True)
    clock=time.perf_counter()
    data = export(output) if cache_seconds==CACHE_SECONDS and not compact else export(output,cache_seconds=cache_seconds,compact=compact)
    if not snapshot_only:
        reports = output / "reports"
        print("Анализ Taker, Maker, комбинаторных связок и маркет-мейкинга...", flush=True)
        if live_seconds:
            from live import collect
            from report_layout import technical_dir
            tech = technical_dir(reports)
            print("Дополнительное наблюдение через публичный Polymarket WebSocket...", flush=True)
            result = collect(data, tech / "research.sqlite3", live_seconds, live_limit)
            (tech / "live_summary.json").write_text(json.dumps(result, ensure_ascii=False, indent=2), encoding="utf-8")
        run(data, reports, history or reports / "history.json", refresh=True)
        print(f"Отчёты: {reports}", flush=True)
    print(f"Исходный JSON: {output / 'snapshot.json'}", flush=True)
    print(f"Полный цикл: {time.perf_counter()-clock:.1f} с.",flush=True)


def main(argv=None):
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--output", type=Path, default=DEFAULT_OUTPUT)
    p.add_argument("--history", type=Path, help="Previous history.json, optional")
    mode = p.add_mutually_exclusive_group()
    mode.add_argument("--once", action="store_true", help="One complete run (default)")
    mode.add_argument("--interval", type=float, help="Repeat; seconds of pause after each completed run")
    p.add_argument("--snapshot-only", action="store_true", help="Collect JSON without analysis")
    p.add_argument("--live-seconds", type=int, default=0, help="Optional public Polymarket stream observation before analysis")
    p.add_argument("--live-limit", type=int, default=500, help="Maximum subscribed token count (default 500)")
    p.add_argument("--cache-seconds",type=int,default=CACHE_SECONDS,help="Metadata cache TTL; 0 forces full discovery")
    p.add_argument("--compact",action="store_true",help="Save full snapshot and reports, omit thousands of per-market files")
    a = p.parse_args(argv)
    if not 0<=a.cache_seconds<=600:
        p.error("--cache-seconds must be 0..600")
    if not 0 <= a.live_seconds <= 3600 or not 1 <= a.live_limit <= 1000:
        p.error("--live-seconds must be 0..3600 and --live-limit 1..1000")
    if a.snapshot_only and a.live_seconds:
        p.error("--snapshot-only cannot be combined with --live-seconds")
    if a.interval is not None:
        import math
        if not math.isfinite(a.interval) or a.interval <= 0:
            p.error("--interval must be finite and positive")
    history = a.history
    try:
        while True:
            if a.cache_seconds!=CACHE_SECONDS or a.compact:
                run_once(a.output,history,a.snapshot_only,a.live_seconds,a.live_limit,a.cache_seconds,a.compact)
            elif a.live_seconds:
                run_once(a.output, history, a.snapshot_only, a.live_seconds, a.live_limit)
            else:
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
