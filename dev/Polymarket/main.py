"""Default: continuous Taker research; --once for GitHub Actions."""
import argparse
import json
import sys
import time
from pathlib import Path
from collector import export, local_day, token_ids, quote, CACHE_SECONDS
from cycle_timing import duration, local_time

DEFAULT_OUTPUT=Path(__file__).resolve().parent/"polymarket-data"


def run_once(output, history=None, snapshot_only=False, live_seconds=0, live_limit=500, cache_seconds=CACHE_SECONDS, compact=False):
    from realtime import snapshot_reports
    output=Path(output).resolve()
    started=time.monotonic()
    expected=177+live_seconds if not snapshot_only else 170
    print(f"[{local_time():%H:%M:%S}] Разовый цикл: прогноз ~{duration(expected)} (ориентир по предыдущему облачному запуску, не гарантия).",flush=True)
    if snapshot_only:
        export(output,cache_seconds=cache_seconds,compact=compact)
    else:
        from collector import cache_markets, ZONE, utc_now
        from datetime import datetime
        today=datetime.now(ZONE).date()
        markets,events,ids,sources,hit,age=cache_markets(today,output/"market-cache.json.gz",cache_seconds)
        data=dict(date=today.isoformat(),markets=markets,events=events,event_market_ids=ids,sources=sources,
                  metadata_cache_hit=hit,metadata_cache_age_seconds=age,started_at=utc_now(),finished_at=utc_now())
        print(f"Метаданные: {len(markets)} рынков, факт {duration(time.monotonic()-started)}.",flush=True)
        if live_seconds:
            from live import collect
            from report_layout import technical_dir
            tech=technical_dir(output/"reports")
            result=collect(data,tech/"research.sqlite3",live_seconds,live_limit)
            (tech/"live_summary.json").write_text(json.dumps(result,ensure_ascii=False,indent=2),encoding="utf-8")
        snapshot_reports(data,output/"reports",compact)
        print(f"Отчёты: {output/'reports'}",flush=True)
    print(f"[{local_time():%H:%M:%S}] Разовый цикл завершён | прогноз ~{duration(expected)} | факт {duration(time.monotonic()-started)}.",flush=True)


def main(argv=None):
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--output",type=Path,default=DEFAULT_OUTPUT)
    p.add_argument("--history",type=Path,help="Legacy workflow history argument; SQLite is authoritative")
    mode=p.add_mutually_exclusive_group()
    mode.add_argument("--once",action="store_true",help="One full scan and exit")
    mode.add_argument("--interval",type=float,default=0,help="Pause after a complete continuous scan; default 0")
    p.add_argument("--snapshot-only",action="store_true")
    p.add_argument("--live-seconds",type=int,default=0,help="Optional additional trade observation in --once mode")
    p.add_argument("--live-limit",type=int,default=500)
    p.add_argument("--cache-seconds",type=int,default=CACHE_SECONDS)
    p.add_argument("--compact",action="store_true",help="Omit per-market files in --once; continuous mode is compact")
    a=p.parse_args(argv)
    import math
    if not math.isfinite(a.interval) or a.interval<0:
        p.error("--interval must be finite and nonnegative")
    if not 0<=a.cache_seconds<=600 or not 0<=a.live_seconds<=3600 or not 1<=a.live_limit<=1000:
        p.error("invalid cache or live observation limits")
    if a.live_seconds and (a.snapshot_only or not a.once):
        p.error("--live-seconds requires --once and analysis")
    if a.once or a.snapshot_only:
        run_once(a.output,a.history,a.snapshot_only,a.live_seconds,a.live_limit,a.cache_seconds,a.compact)
    else:
        from realtime import loop
        loop(a.output.resolve(),a.interval,a.cache_seconds)
    return 0


if __name__=="__main__":
    for stream in (sys.stdout,sys.stderr):
        if hasattr(stream,"reconfigure"):
            stream.reconfigure(encoding="utf-8",errors="replace")
    raise SystemExit(main())
