"""Default: continuous event-driven scanner; --step for manual search; --once for CI."""
import argparse
import io
import json
import sys
import time
from pathlib import Path
from core.collector import export, local_day, token_ids, quote, CACHE_SECONDS
from core.cycle_timing import duration, local_time

from config import STREAM_DEFAULT

DEFAULT_OUTPUT=Path(__file__).resolve().parent/"output"


def run_once(output, history=None, snapshot_only=False, live_seconds=0, live_limit=STREAM_DEFAULT, cache_seconds=CACHE_SECONDS, compact=False):
    if snapshot_only:
        export(Path(output).resolve(),cache_seconds=cache_seconds,compact=compact)
    else:
        from intra_market.strategy import loop
        loop(Path(output).resolve(),0,cache_seconds,once=True,compact=compact,
             live_seconds=live_seconds,live_limit=live_limit)


def main(argv=None):
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--output",type=Path,default=DEFAULT_OUTPUT)
    p.add_argument("--history",type=Path,help="Legacy workflow history argument; SQLite is authoritative")
    mode=p.add_mutually_exclusive_group()
    mode.add_argument("--once",action="store_true",help="One full scan and exit")
    mode.add_argument("--continuous",action="store_true",help="Continuous event-driven scanner (default)")
    mode.add_argument("--step",action="store_true",help="Manual Enter-gated search")
    mode.add_argument("--interval",type=float,default=None,help="Catalog refresh interval in seconds")
    p.add_argument("--snapshot-only",action="store_true")
    p.add_argument("--live-seconds",type=int,default=0,help="Maximum initial WebSocket scan seconds in --once mode")
    p.add_argument("--live-limit",type=int,default=STREAM_DEFAULT)
    p.add_argument("--cache-seconds",type=int,default=CACHE_SECONDS)
    p.add_argument("--compact",action="store_true",help="Omit per-market files in --once; continuous mode is compact")
    a=p.parse_args(argv)
    import math
    if a.interval is not None and (not math.isfinite(a.interval) or a.interval<0):
        p.error("--interval must be finite and nonnegative")
    if not 0<=a.cache_seconds<=600 or not 0<=a.live_seconds<=3600 or not 2<=a.live_limit<=STREAM_DEFAULT:
        p.error("invalid cache or live observation limits")
    if a.live_seconds and (a.snapshot_only or not a.once):
        p.error("--live-seconds requires --once and analysis")
    if a.once or a.snapshot_only:
        run_once(a.output,a.history,a.snapshot_only,a.live_seconds,a.live_limit,a.cache_seconds,a.compact)
    else:
        from intra_market.strategy import loop
        if a.step:
            loop(a.output.resolve(),0,a.cache_seconds,step=True)
        elif a.continuous or a.interval is not None:
            loop(a.output.resolve(),a.interval or 0,a.cache_seconds,continuous=True)
        else:
            loop(a.output.resolve(),0,a.cache_seconds)
    return 0


def configure_console() -> None:
    for stream in (sys.stdout, sys.stderr):
        if isinstance(stream, io.TextIOWrapper):
            stream.reconfigure(encoding="utf-8", errors="replace")


if __name__=="__main__":
    configure_console()
    raise SystemExit(main())
