"""Atomic request grouping and diagnostics for research only."""
from collections import Counter
from decimal import Decimal as D
from analyzer import levels, fee, num, stamp
from collector import token_ids

ZERO=D(0)

def pack_batches(markets,priority=(),limit=100,related=()):
    """Keep binary markets intact; co-locate complete related sets when possible."""
    seen=set();batches=[];batch=[];assigned=set()
    def add(mids):
        nonlocal batch
        ids=list(dict.fromkeys(t for mid in mids for t in token_ids(markets[mid]) if t not in seen))
        if not ids:
            return
        if len(ids)>limit:
            raise ValueError("market group exceeds batch limit")
        if len(batch)+len(ids)>limit:
            batches.append(batch);batch=[]
        batch.extend(ids);seen.update(ids);assigned.update(mids)
    for mids in related:
        mids=list(dict.fromkeys(mids))
        if not mids or any(m not in markets or m in assigned for m in mids):
            continue
        if len({t for m in mids for t in token_ids(markets[m])})<=limit:
            add(mids)
    for mid in dict.fromkeys([*priority,*markets]):
        if mid in markets and mid not in assigned:
            add([mid])
    if batch:
        batches.append(batch)
    return batches


def net_terms(direction,payout,total,commission):
    """Capital and guaranteed minimum net margin per equal-sized basket."""
    if direction=="Buy":
        capital=total+commission
        return capital,payout-capital
    return payout,total-commission-payout


def edge(spec,books,markets,cache=None):
    _,legs,payout,direction,_=spec
    total=commission=ZERO
    side="asks" if direction=="Buy" else "bids"
    for mid,t,_ in legs:
        key=(mid,t,side)
        cached=cache.get(key) if cache is not None else None
        if cached is None:
            lv=levels(books.get(t,{}).get("book",{}),side)
            p=lv[0][0] if lv else None
            f=fee(markets[mid],p) if p is not None else None
            cached=(p,f)
            if cache is not None:
                cache[key]=cached
        p,f=cached
        if p is None:
            return None,"нет котировки"
        if f is None:
            return None,"неизвестная комиссия"
        total+=p;commission+=f
    _,value=net_terms(direction,payout,total,commission)
    return value,"после комиссии нет прибыли" if value<=0 else "положительная цена"


# Local receipt time is monotonic, never refreshed by a read or a heartbeat.
TTL_NS=200_000_000
MAX_SKEW_NS=200_000_000
MAX_SOURCE_LAG_NS=300_000_000

def fresh_ws(w,now_ns):
    t=w.get("received_ns")
    return w.get("source")=="ws" and type(t) is int and 0<=now_ns-t<=TTL_NS

def ws_pair(books,tokens,now_ns):
    tokens=tuple(tokens)
    if len(tokens)!=2 or len(set(tokens))!=2:
        return False
    rows=[books.get(t,{}) for t in tokens]
    if not all(fresh_ws(w,now_ns) for w in rows):
        return False
    received=[w["received_ns"] for w in rows]
    if max(received)-min(received)>MAX_SKEW_NS:
        return False
    # Reject queued/replayed old exchange events as well as local stale ticks.
    # This additional guard requires a synchronized system wall clock.
    times=[stamp(w.get("book",{}).get("timestamp")) for w in rows]
    if not all(times):
        return False
    if (max(times)-min(times)).total_seconds()>.2:
        return False
    for w,t in zip(rows,times):
        wall=w.get("received_wall_ns")
        if type(wall) is not int:
            return False
        lag=wall-int(t.timestamp()*1_000_000_000)+(now_ns-w["received_ns"])
        if not -100_000_000<=lag<=MAX_SOURCE_LAG_NS:
            return False
    return True
