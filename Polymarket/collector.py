"""Read-only daily Polymarket snapshot; no volume, margin or outcome filters."""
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
CLOB = "https://clob.polymarket.com/books"
BOOK_WORKERS = 12
GAMMA_WORKERS = 6
CACHE_SECONDS = 180
_LOCAL = threading.local()
_LOCK = threading.Lock()
_REQUESTS = {k:deque() for k in ("markets","events","books")}
_RATE = {"markets":24,"events":35,"books":20}  # below documented limits; shared per process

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
    kind="books" if url==CLOB else "events" if "/events/" in url else "markets"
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



def pages(kind, params):
    params = dict(params)
    params.setdefault("limit",500 if kind=="events" else 100)
    seen = set()
    while True:
        response = fetch(f"{GAMMA}/{kind}/keyset?{urlencode(params, doseq=True)}")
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


def collect_markets(today,fast=False):
    start=datetime.combine(today,wall_time.min,ZONE)
    stop=datetime.combine(today+timedelta(days=1),wall_time.min,ZONE)
    # Preserve the original broad window and exact local-day check. Do not
    # silently lose markets with date-only or event-fallback timestamps.
    # Fast lane covers the local calendar day. Full reconciliation retains
    # the original three-day window and closed market metadata.
    low=start if fast else start-timedelta(days=1)
    high=stop if fast else stop+timedelta(days=1)
    low=low.astimezone(timezone.utc);high=high.astimezone(timezone.utc)
    windows=[]
    for i in range(6 if fast else 12):
        n=6 if fast else 12
        a=low+(high-low)*i/n;b=low+(high-low)*(i+1)/n
        windows.append({"end_date_min":a.isoformat(),"end_date_max":b.isoformat()})
    markets,events,group_members,sources={},{},{},{}
    def market_stream(status,window):
        count=0;selected={};related_events={}
        for m in pages("markets",dict(window,closed=status,include_tag="false" if fast else "true")):
            count+=1
            related=m.get("events") or []
            if local_day(m.get("endDate"))==today or (not m.get("endDate") and any(local_day(e.get("endDate"))==today for e in related if isinstance(e,dict))):
                selected[str(m["id"])]=m
                for e in related:
                    if isinstance(e,dict) and e.get("id") is not None:
                        related_events[str(e["id"])]=event_meta(e)
        return count,selected,related_events
    def event_stream(window):
        found=[]
        for e in pages("events",dict(window,closed="false" if fast else "any")):
            nested=e.get("markets") or []
            if any(local_day(m.get("endDate") or e.get("endDate"))==today for m in nested):
                found.append(e)
        return found
    # Independent cursor chains; cursor pages within one chain remain serial.
    with ThreadPoolExecutor(max_workers=12 if fast else 16) as pool:
        statuses=("false",) if fast else ("false","true")
        jobs=[(s,pool.submit(market_stream,s,w)) for s in statuses for w in windows]
        event_jobs=[pool.submit(event_stream,w) for w in windows]
        for status,job in jobs:
            count,ms,es=job.result()
            markets.update(ms);events.update(es)
            key=f"markets_closed_{status}_window"
            sources[key]=sources.get(key,0)+count
        all_events=[e for job in event_jobs for e in job.result()]
    for e in all_events:
        eid=str(e["id"]);nested=e.get("markets") or []
        selected=[m for m in nested if local_day(m.get("endDate") or e.get("endDate"))==today]
        events[eid]=event_meta(e)
        group_members[eid]=[str(m["id"]) for m in nested]
        for m in selected:
            mid=str(m["id"])
            merged={**m,**markets.get(mid,{})}
            related={str(x["id"]):event_meta(x) for x in merged.get("events") or [] if isinstance(x,dict) and x.get("id") is not None}
            related[eid]=event_meta(e);merged["events"]=list(related.values())
            markets[mid]=merged
    ids=sorted({str(e["id"]) for m in markets.values() for e in m.get("events") or [] if isinstance(e,dict) and e.get("id") is not None}-group_members.keys())
    def group_batch(batch):
        return list(pages("events",{"id":batch,"closed":"any"}))
    with ThreadPoolExecutor(max_workers=GAMMA_WORKERS) as pool:
        for batch in pool.map(group_batch,[ids[i:i+50] for i in range(0,len(ids),50)]):
            for e in batch:
                eid=str(e["id"]);events[eid]=event_meta(e)
                group_members[eid]=[str(m["id"]) for m in e.get("markets") or []]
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



def get_books(tokens,workers=BOOK_WORKERS,on_batch=None,batches=None):
    tokens=list(dict.fromkeys(tokens))
    def batch(ids):
        started=utc_now()
        try:
            rows=fetch(CLOB,[{"token_id":t} for t in ids])
        except HTTPError as exc:
            if exc.code in (400,404,422):
                if len(ids)>1:
                    n=len(ids)//2
                    left,lm,le=batch(ids[:n]);right,rm,re=batch(ids[n:])
                    return {**left,**right},lm+rm,le+re
                return {},ids,[{"token_id":ids[0],"http_status":exc.code}]
            raise
        if not isinstance(rows,list):
            raise ValueError("Unexpected CLOB response")
        received=utc_now();wanted=set(ids);books={}
        for book in rows:
            token=str(book.get("asset_id"))
            if token in wanted:
                books[token]={"requested_at":started,"received_at":received,"book":book}
        return books,[t for t in ids if t not in books],[]
    chunks=[tokens[i:i+100] for i in range(0,len(tokens),100)] if batches is None else [list(dict.fromkeys(b)) for b in batches if b]
    if any(len(b)>100 for b in chunks):
        raise ValueError('CLOB batch exceeds 100 tokens')
    if set(tokens)!={t for b in chunks for t in b}:
        raise ValueError('CLOB batch coverage mismatch')
    books,missing,errors={},[],[]
    if not chunks:
        return books,missing,errors
    def consume(b,m,e):
        books.update(b);missing.extend(m);errors.extend(e)
        if on_batch:
            on_batch(b,m)
    if len(chunks)==1 and on_batch is None:
        consume(*batch(chunks[0]))
    else:
        with ThreadPoolExecutor(max_workers=min(workers,len(chunks))) as pool:
            # Keep bounded in-flight responses: a slow local callback must
            # not leave hundreds of already fetched books ageing in a queue.
            remaining=iter(chunks)
            pending={}
            def submit_next():
                chunk=next(remaining,None)
                if chunk is not None:
                    pending[pool.submit(batch,chunk)]=chunk
            for _ in range(min(workers,len(chunks))):
                submit_next()
            while pending:
                done,_=wait(pending,timeout=1,return_when=FIRST_COMPLETED)
                if not done and on_batch:
                    on_batch({},[])
                for future in done:
                    ids=pending.pop(future)
                    try:
                        result=future.result()
                    except (OSError,ValueError) as exc:
                        result=({},ids,[{"token_id":t,"error":str(exc)[:200]} for t in ids])
                    submit_next()
                    # Never mislabel an analysis callback exception as HTTP failure.
                    consume(*result)
    return books,sorted(set(missing)),errors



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
    started=utc_now()
    clock=time.perf_counter()
    today=datetime.now(ZONE).date()
    markets,events,memberships,sources,cache_hit,cache_age=cache_markets(today,out/"market-cache.json.gz",cache_seconds)
    metadata_seconds=time.perf_counter()-clock
    tokens,skipped=tradable_tokens(markets)
    print(f"{today}: {len(markets)} markets, {len(tokens)} requested tokens, {len(skipped)} intentionally skipped; metadata cache={cache_hit}",flush=True)
    clock=time.perf_counter()
    books,missing,errors=get_books(tokens)
    books_seconds=time.perf_counter()-clock
    if datetime.now(ZONE).date() != today:
        raise RuntimeError("Local date changed during collection; retry.")
    full = {"schema": 1, "date": today.isoformat(), "timezone": str(ZONE),
            "started_at": started, "finished_at": utc_now(), "sources": sources,
            "markets": markets, "events": events, "event_market_ids": memberships,
            "books": books, "missing_books": missing, "book_errors": errors,
            "skipped_books": skipped, "requested_token_count": len(tokens),
            "metadata_cache_hit":cache_hit,"metadata_cache_age_seconds":round(cache_age,2),
            "timings":{"metadata_seconds":round(metadata_seconds,3),"books_seconds":round(books_seconds,3)}}
    save_snapshot(out,full,compact)
    return full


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

