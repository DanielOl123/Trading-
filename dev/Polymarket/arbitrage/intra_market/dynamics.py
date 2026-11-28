"""Persistent quote history for arbitrage research and replay."""
import json
import sqlite3
from collections import defaultdict
from datetime import datetime, timezone
from decimal import Decimal as D
from pathlib import Path
from core.collector import token_ids, ZONE
from arbitrage.intra_market.analyzer import names, end, levels, passive, fee, num, volume, link, cents, stamp

MAX_ROWS=150000
MAX_AGE=24*3600


def database(path):
    c=sqlite3.connect(path)
    c.execute("PRAGMA journal_mode=DELETE")
    c.executescript("""
      CREATE TABLE IF NOT EXISTS quotes(
        token TEXT NOT NULL, ts REAL NOT NULL, bid REAL NOT NULL, ask REAL NOT NULL,
        bid_size REAL NOT NULL, ask_size REAL NOT NULL, volume REAL NOT NULL,
        PRIMARY KEY(token,ts));
      CREATE INDEX IF NOT EXISTS quotes_time ON quotes(ts);
      CREATE TABLE IF NOT EXISTS trades(
        token TEXT NOT NULL, ts REAL NOT NULL, price REAL NOT NULL,
        size REAL NOT NULL, side TEXT NOT NULL,
        PRIMARY KEY(token,ts,price,size,side));
      CREATE INDEX IF NOT EXISTS trades_time ON trades(ts);
      CREATE TABLE IF NOT EXISTS settlements(
        token TEXT PRIMARY KEY, ts REAL NOT NULL, payout REAL NOT NULL);
      CREATE TABLE IF NOT EXISTS signals(
        run TEXT NOT NULL, kind TEXT NOT NULL, count INTEGER NOT NULL,
        PRIMARY KEY(run,kind));
    """)
    return c


def prune(c,now):
    for table in ("quotes","trades"):
        c.execute(f"DELETE FROM {table} WHERE ts < ?",(now-MAX_AGE,))
        c.execute(f"DELETE FROM {table} WHERE rowid IN (SELECT rowid FROM {table} ORDER BY ts DESC LIMIT -1 OFFSET ?)",(MAX_ROWS,))
    c.execute("DELETE FROM settlements WHERE ts < ?",(now-7*MAX_AGE,))
    c.execute("DELETE FROM signals WHERE run < ?",(datetime.fromtimestamp(now-7*MAX_AGE,timezone.utc).isoformat(),))
    c.commit()
    # Limit file size after deletions before cloud publication.
    c.execute("VACUUM")


def ingest(c,data):
    rows=[];settlements=[]
    for mid,m in data["markets"].items():
        ts=token_ids(m)
        if m.get("closed") is True and str(m.get("umaResolutionStatus","")).casefold()=="resolved":
            raw=m.get("outcomePrices")
            try:
                ps=json.loads(raw) if isinstance(raw,str) else raw
                ps=[D(str(p)) for p in ps]
                if len(ps)==len(ts) and len(ts)==2 and sum(ps)==1 and set(ps)=={D(0),D(1)}:
                    settlements.extend((t,stamp(data["finished_at"]).timestamp(),float(p)) for t,p in zip(ts,ps))
            except (TypeError,ValueError,ArithmeticError):
                pass
        for t in ts:
            wrapper=data["books"].get(t,{})
            b=wrapper.get("book",{})
            a,d=levels(b,"asks"),levels(b,"bids")
            moment=stamp(wrapper.get("received_at"))
            if not a or not d or not moment or d[0][0]>=a[0][0]:
                continue
            rows.append((t,moment.timestamp(),float(d[0][0]),float(a[0][0]),
                         float(d[0][1]),float(a[0][1]),float(volume(m))))
    c.executemany("INSERT OR REPLACE INTO quotes VALUES (?,?,?,?,?,?,?)",rows)
    c.executemany("INSERT OR REPLACE INTO settlements VALUES (?,?,?)",settlements)
    c.commit()
    return len(rows)


