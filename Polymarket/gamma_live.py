"""Independent fast Gamma discovery, with conservative reconciliation."""
import gzip
import json
import time
from datetime import datetime, timezone
from itertools import islice
from collector import ZONE, pages, local_day, event_meta, collect_markets, utc_now

FAST_SECONDS=15
HEAD_SECONDS=5
FULL_SECONDS=600


def recent_markets(today,limit=300):
    """Bounded newest-ID probe. Not an exhaustive catalog."""
    # The complete fast/full passes cover older IDs and changes to old records.
    rows=islice(pages("markets",{"closed":"false","order":"id","ascending":"false","include_tag":"false"}),limit)
    markets={};events={}
    for m in rows:
        related=m.get("events") or []
        if local_day(m.get("endDate"))!=today and not (not m.get("endDate") and any(local_day(e.get("endDate"))==today for e in related if isinstance(e,dict))):
            continue
        markets[str(m["id"])]=m
        for e in related:
            if isinstance(e,dict) and e.get("id") is not None:
                events[str(e["id"])]=event_meta(e)
    return markets,events,{},{"recent_probe":len(markets)}


def pack(today,raw,kind):
    m,e,g,s=raw
    return dict(date=today.isoformat(),markets=m,events=e,event_market_ids=g,sources=s,
                started_at=utc_now(),finished_at=utc_now(),metadata_cache_hit=kind=="cache",catalog_kind=kind)


def load_cache(today,path):
    try:
        with gzip.open(path,"rt",encoding="utf-8") as fh:
            data=json.load(fh)
        if data.get("schema")==1 and data.get("date")==today.isoformat():
            age=time.time()-data["collected_at"]
            if 0<=age<=600:
                return pack(today,data["data"],"cache")
    except (OSError,ValueError,TypeError,KeyError):
        pass
    return None


def save_cache(data,path):
    # Save the reconciled catalog, not only the bounded newest-ID probe.
    path.parent.mkdir(parents=True,exist_ok=True)
    tmp=path.with_suffix(".gamma.tmp")
    with gzip.open(tmp,"wt",encoding="utf-8",compresslevel=1) as fh:
        json.dump({"schema":1,"date":data["date"],"collected_at":time.time(),
                   "data":[data[k] for k in ("markets","events","event_market_ids","sources")]},
                  fh,ensure_ascii=False,separators=(",",":"))
    tmp.replace(path)


def merge(old,new):
    if old is None or old["date"]!=new["date"]:
        return new
    kind=new["catalog_kind"]
    markets=dict(old["markets"]);events=dict(old["events"]);members=dict(old["event_market_ids"])
    if kind=="full":
        # Complete wide scan is authoritative for removals. A recent market
        # may be created while it is running; keep newer IDs absent from full
        # until the next narrow sweep, but never retain explicitly closed ones.
        markets={**markets,**new["markets"]}
        # Prefer newer fast/head metadata over a slow overlapping full scan,
        # except explicit closed status (conservative).
        # Do not keep absent old records forever: fast sweep handles exact-day
        # missing records; full marks records outside its coverage unavailable.
        for mid,m in list(markets.items()):
            if mid not in new["markets"] and m.get("_fast_absent"):
                markets.pop(mid,None)
    elif kind=="fast":
        # A complete narrow active pass can invalidate previously seen explicit
        # local-day markets. Event-fallback records remain for broad verification.
        for mid,m in list(markets.items()):
            raw=m.get("endDate")
            day=local_day(raw)
            if mid not in new["markets"] and isinstance(raw,str) and len(raw)>10 and day and day.isoformat()==new["date"]:
                markets[mid]={**m,"acceptingOrders":False,"_fast_absent":True}
        for mid,m in new["markets"].items():
            markets[mid]={**markets.get(mid,{}),**m}
            markets[mid].pop("_fast_absent",None)
    else:
        for mid,m in new["markets"].items():
            # A bounded head probe cannot establish group completeness.
            markets[mid]={**markets.get(mid,{}),**m}
            markets[mid].pop("_fast_absent",None)
    events.update(new["events"]);members.update(new["event_market_ids"])
    return {**new,"markets":markets,"events":events,"event_market_ids":members,
            "sources":{**old.get("sources",{}),**new.get("sources",{})}}
