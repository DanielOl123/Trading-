"""Read-only daily Gamma discovery with server-side market filters."""
import gzip
import os
import threading
from concurrent.futures import ThreadPoolExecutor, wait, FIRST_COMPLETED
from collections import deque
import json
import time
from datetime import date, datetime, time as wall_time, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from zoneinfo import ZoneInfo

GAMMA = "https://gamma-api.polymarket.com"
GAMMA_WORKERS = 6
from config import METADATA_TTL, MIN_LIQUIDITY, MIN_VOLUME24
CACHE_SECONDS = METADATA_TTL
_LOCAL = threading.local()
_LOCK = threading.Lock()
_REQUESTS = {k:deque() for k in ("markets","events")}
_RATE = {"markets":24,"events":35}  # below documented limits; shared per process

try:
    ZONE = ZoneInfo("Europe/Berlin")
except Exception as exc:
    from zoneinfo import ZoneInfoNotFoundError
    if isinstance(exc, ZoneInfoNotFoundError):
        raise SystemExit("Install timezone data: python -m pip install tzdata") from exc
    raise


def utc_now():
    return datetime.now(timezone.utc).isoformat()


def throttle(kind):
    while True:
        with _LOCK:
            now=time.monotonic()
            q=_REQUESTS[kind]
            while q and now-q[0]>=1:
                q.popleft()
            if len(q)<_RATE[kind]:
                q.append(now)
                return
            delay=max(.005,1-(now-q[0]))
        time.sleep(delay)


def session():
    import requests
    if not hasattr(_LOCAL,"session"):
        s=requests.Session()
        s.headers.update({"Accept":"application/json","User-Agent":"daily-market-research/2.0"})
        _LOCAL.session=s
    return _LOCAL.session


def fetch(url,payload=None):
    import requests
    kind="events" if "/events/" in url else "markets"
    for attempt in range(5):
        throttle(kind)
        try:
            with session().request("GET" if payload is None else "POST",url,json=payload,timeout=(10,45)) as response:
                if response.status_code>=400:
                    code=response.status_code
                    if code not in (429,500,502,503,504) or attempt==4:
                        raise HTTPError(url,code,response.reason,response.headers,None)
                    retry=response.headers.get("Retry-After","")
                    delay=min(60,int(retry)) if retry.isdigit() else 2**attempt
                else:
                    return response.json()
        except requests.RequestException as exc:
            if attempt==4:
                raise URLError(str(exc)) from exc
            delay=2**attempt
        time.sleep(delay)



def pages(kind, params, stats=None):
    params = dict(params)
    params.setdefault("limit",500 if kind=="events" else 100)
    seen = set()
    while True:
        response = fetch(f"{GAMMA}/{kind}/keyset?{urlencode(params, doseq=True)}")
        if stats is not None:
            stats["gamma_pages"] = stats.get("gamma_pages", 0) + 1
        rows = response.get(kind)
        if not isinstance(rows, list):
            raise ValueError(f"Unexpected {kind} response")
        yield from rows
        cursor = response.get("next_cursor")
        if not cursor:
            return
        if cursor in seen:
            raise RuntimeError(f"Repeated {kind} cursor")
        seen.add(cursor)
        params["after_cursor"] = cursor


def local_day(raw):
    if not isinstance(raw, str):
        return None
    try:
        if len(raw) == 10:
            return date.fromisoformat(raw)
        stamp = datetime.fromisoformat(raw.replace("Z", "+00:00"))
        return stamp.astimezone(ZONE).date() if stamp.tzinfo else None
    except ValueError:
        return None


def token_ids(market):
    raw = market.get("clobTokenIds")
    if isinstance(raw, str):
        try:
            raw = json.loads(raw)
        except ValueError:
            return []
    return [str(t) for t in raw if str(t).isdigit()] if isinstance(raw, list) else []


def event_meta(event):
    return {k: v for k, v in event.items() if k != "markets"}


def market_query(today):
    """Documented keyset parameters; volume_num is cumulative, not volume24hr."""
    start=datetime.combine(today,wall_time.min,ZONE).astimezone(timezone.utc)
    stop=datetime.combine(today+timedelta(days=1),wall_time.min,ZONE).astimezone(timezone.utc)
    return {
        "closed":"false",
        "liquidity_num_min":str(MIN_LIQUIDITY),
        "volume_num_min":str(MIN_VOLUME24),
        "include_tag":"false",
        "end_date_min":start.isoformat(),
        "end_date_max":stop.isoformat(),
        "limit":100,
        "order":"id",
        "ascending":"true",
    }


def on_local_day(m,today):
    related=m.get("events") or []
    return local_day(m.get("endDate"))==today or (
        not m.get("endDate") and any(local_day(e.get("endDate"))==today for e in related if isinstance(e,dict))
    )


def collect_markets(today,fast=False):
    """Exhaust the filtered cursor chain; no closed-market or event-catalog sweeps.

    The server filters market end dates. Event metadata comes from each
    returned market; event-only markets omitted by that filter are not fetched.
    The live strategy still checks status, 24-hour volume and outcome tokens.
    fast is retained for compatibility; both modes use the same filtered catalog.
    """
    started=time.perf_counter()
    markets,events,group_members={},{},{}
    sources={"gamma_pages":0,"gamma_rows":0}
    for m in pages("markets",market_query(today),stats=sources):
        sources["gamma_rows"]+=1
        if not isinstance(m,dict) or m.get("id") is None:
            continue
        if m.get("closed") is not False or m.get("archived") is True or m.get("acceptingOrders") is False:
            continue
        if not on_local_day(m,today):
            continue
        mid=str(m["id"])
        markets[mid]=m
        for e in m.get("events") or []:
            if isinstance(e,dict) and e.get("id") is not None:
                eid=str(e["id"])
                events[eid]=event_meta(e)
                group_members.setdefault(eid,set()).add(mid)
    # Membership contains selected markets only, not a complete event group.
    group_members={eid:sorted(ids) for eid,ids in group_members.items()}
    sources["gamma_selected_markets"]=len(markets)
    sources["gamma_elapsed_seconds"]=round(time.perf_counter()-started,3)
    return markets,events,group_members,sources


def cache_markets(today,path,ttl=CACHE_SECONDS):
    """Reuse metadata only, never reuse quotes. Date and TTL are explicit."""
    now=time.time()
    if ttl>0 and path.exists():
        try:
            with gzip.open(path,"rt",encoding="utf-8") as fh:
                cached=json.load(fh)
            age=now-cached["collected_at"]
            if cached.get("schema")==1 and cached.get("date")==today.isoformat() and 0<=age<ttl:
                return (*cached["data"],True,age)
        except (OSError,ValueError,TypeError,KeyError):
            pass
    data=collect_markets(today)
    path.parent.mkdir(parents=True,exist_ok=True)
    tmp=path.with_suffix(".tmp")
    with gzip.open(tmp,"wt",encoding="utf-8",compresslevel=3) as fh:
        json.dump({"schema":1,"date":today.isoformat(),"collected_at":time.time(),"data":data},fh,ensure_ascii=False,separators=(",",":"))
    tmp.replace(path)
    return (*data,False,0)


def tradable_tokens(markets):
    # Closed or explicitly non-accepting markets retain all metadata. Tokens
    # shared with an open market are requested. Unknown status is not skipped.
    all_tokens={t for m in markets.values() for t in token_ids(m)}
    requested={t for m in markets.values() if m.get("closed") is not True and m.get("acceptingOrders") is not False and m.get("archived") is not True for t in token_ids(m)}
    return sorted(requested),sorted(all_tokens-requested)



def quote(book, side):
    rows = []
    for row in book.get(side, []):
        try:
            price, size = Decimal(str(row["price"])), Decimal(str(row["size"]))
            if price.is_finite() and size.is_finite() and 0 <= price <= 1 and size > 0:
                rows.append((price, size))
        except (ArithmeticError, KeyError, TypeError):
            continue
    if not rows:
        return None
    price = (min if side == "asks" else max)(p for p, _ in rows)
    return {"price": str(price), "size": str(sum(s for p, s in rows if p == price))}


def write_json(path, data):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(data, ensure_ascii=False, separators=(",", ":"), allow_nan=False),
                    encoding="utf-8")


def export(out,cache_seconds=CACHE_SECONDS,compact=False):
    # Snapshot-only is also WebSocket-only; it uses the same finite cycle.
    from intra_market.strategy import loop
    return loop(out,ttl=cache_seconds,once=True,compact=compact)

def save_snapshot(out,full,compact=False):
    markets=full["markets"];events=full["events"];memberships=full["event_market_ids"]
    books=full["books"];missing=full["missing_books"];skipped=full.get("skipped_books",[])
    tokens_count=full["requested_token_count"]
    cache_hit=full.get("metadata_cache_hit",False);cache_age=full.get("metadata_cache_age_seconds",0)
    write_json(out / "snapshot.json", full)
    clock=time.perf_counter()
    index = []
    skipped_set=set(skipped)
    for mid, market in sorted(markets.items()) if not compact else []:
        related = [str(e["id"]) for e in market.get("events") or []
                   if isinstance(e, dict) and e.get("id") is not None]
        ids = token_ids(market)
        filename = f"markets/{mid}.json"
        if not mid.isdecimal():
            raise ValueError(f"Unexpected market id: {mid}")
        write_json(out / filename, {"market": market, "event_ids": related,
                                    "event_market_ids": {e: memberships.get(e) for e in related},
                                    "books": {t: books.get(t) for t in ids}})
        item = {k: market.get(k) for k in ("id", "question", "slug", "endDate", "closed",
                "active", "acceptingOrders", "outcomes", "volumeNum", "volume24hr",
                "liquidityNum", "negRisk", "negRiskMarketID", "sportsMarketType",
                "line", "gameId", "feesEnabled", "feeSchedule")}
        item.update({"event_ids": related, "path": filename, "quotes": [
            {"token_id": t, "bid": quote(books[t]["book"], "bids"),
             "ask": quote(books[t]["book"], "asks"),
             "timestamp": books[t]["book"].get("timestamp"),
             "min_order_size": books[t]["book"].get("min_order_size"),
             "received_at": books[t]["received_at"]}
            if t in books else {"token_id":t,"skipped":True} if t in skipped_set else {"token_id": t, "missing": True} for t in ids]})
        index.append(item)
    chunks = []
    for offset in range(0, len(index), 25):
        filename = f"index/{offset//25:04d}.json"
        write_json(out / filename, index[offset:offset+25])
        chunks.append(filename)
    for eid in sorted(events) if not compact else []:
        if eid.isdecimal():
            write_json(out / f"events/{eid}.json",
                       {"event": events[eid], "market_ids": memberships.get(eid)})
    manifest = {k: full[k] for k in ("schema", "date", "timezone", "started_at",
                                     "finished_at", "sources")}
    manifest.update({"market_count": len(markets), "token_count": tokens_count+len(skipped), "requested_token_count":tokens_count,"skipped_book_count":len(skipped),
                     "book_count": len(books), "missing_book_count": len(missing),
                     "index_files": chunks, "full_snapshot_artifact": "snapshot.json",
                     "market_date_rule": "market.endDate; event.endDate fallback; Europe/Berlin",
                     "snapshot_not_history": True,"compact":compact,"metadata_cache_hit":cache_hit,
                     "metadata_cache_age_seconds":round(cache_age,2),"timings":{**full["timings"],"export_seconds":round(time.perf_counter()-clock,3)}})
    write_json(out / "manifest.json", manifest)
    print(json.dumps(manifest, ensure_ascii=False), flush=True)
    return full

