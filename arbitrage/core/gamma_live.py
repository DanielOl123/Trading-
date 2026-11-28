"""Independent fast Gamma discovery, with conservative reconciliation."""
import gzip
import json
import time
from datetime import datetime, timezone, timedelta, time as wall_time
from itertools import islice
from core.collector import ZONE, pages, local_day, event_meta, collect_markets, utc_now

FAST_SECONDS=15
HEAD_SECONDS=5
FULL_SECONDS=600


def recent_markets(today,limit=300):
    """Bounded newest-ID probe. Not an exhaustive catalog."""
    # The complete fast/full passes cover older IDs and changes to old records.
    start=datetime.combine(today,wall_time.min,ZONE).astimezone(timezone.utc)
    stop=datetime.combine(today+timedelta(days=1),wall_time.min,ZONE).astimezone(timezone.utc)
    rows=islice(pages("markets",{"closed":"false","order":"id","ascending":"false","include_tag":"false",
        "end_date_min":start.isoformat(),"end_date_max":stop.isoformat()}),limit)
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
    kind=new["catalog_kind"]
    scan=new.get("started_at",new["finished_at"])
    same=old is not None and old["date"]==new["date"]
    markets=dict(old["markets"]) if same else {}
    events=dict(old["events"]) if same else {}
    members=dict(old["event_market_ids"]) if same else {}
    # Use the beginning of each scan as a conservative observation version.
    # A slow older scan cannot replace a record updated by a newer scan.
    if kind in ("full","fast"):
        for mid,m in list(markets.items()):
            if mid in new["markets"] or m.get("_gamma_seen_at","")>scan:
                continue
            raw=m.get("endDate");day=local_day(raw)
            if kind=="full":
                # Complete wide pass did not contain this record.
                markets.pop(mid,None)
            elif isinstance(raw,str) and len(raw)>10 and day and day.isoformat()==new["date"]:
                markets[mid]={**m,"acceptingOrders":False,"_fast_absent":True,"_gamma_seen_at":scan}
    for mid,m in new["markets"].items():
        previous=markets.get(mid,{})
        if previous.get("_gamma_seen_at","")>scan:
            continue
        merged={**previous,**m,"_gamma_seen_at":scan}
        # A partial Gamma response may omit event relation data: keep the
        # already known relation unless a response explicitly supplies it.
        if not m.get("events") and previous.get("events"):
            merged["events"]=previous["events"]
        merged.pop("_fast_absent",None)
        markets[mid]=merged
    # Group membership from a head probe is never authoritative. Keep the
    # most recently scanned complete event group separately.
    versions=dict(old.get("_event_versions",{})) if same else {}
    for eid,e in new["events"].items():
        if kind=="head" and eid in members:
            continue
        if versions.get(eid,"")<=scan:
            events[eid]={**events.get(eid,{}),**e}
            if eid in new["event_market_ids"]:
                members[eid]=new["event_market_ids"][eid]
                versions[eid]=scan
    return {**new,"markets":markets,"events":events,"event_market_ids":members,
            "_event_versions":versions,
            "sources":{**(old.get("sources",{}) if same else {}),**new.get("sources",{})}}
