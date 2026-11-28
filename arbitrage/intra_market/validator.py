"""Atomic request grouping and diagnostics for research only."""
from decimal import Decimal as D
from intra_market.calculator import levels, fee, num, stamp

ZERO=D(0)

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
            w=books.get(t,{})
            if side in w.get("best",{}):
                p=num(w["best"][side])
            else:
                lv=levels(w.get("book",{}),side)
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
from config import TTL_MS, MAX_PAIR_SKEW_MS, MAX_SOURCE_AGE_MS

TTL_NS=TTL_MS*1_000_000
MAX_SKEW_NS=MAX_PAIR_SKEW_MS*1_000_000
MAX_SOURCE_LAG_NS=MAX_SOURCE_AGE_MS*1_000_000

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
    if (max(times)-min(times)).total_seconds()>MAX_PAIR_SKEW_MS/1000:
        return False
    for w,t in zip(rows,times):
        wall=w.get("received_wall_ns")
        if type(wall) is not int:
            return False
        lag=wall-int(t.timestamp()*1_000_000_000)+(now_ns-w["received_ns"])
        if not -100_000_000<=lag<=MAX_SOURCE_LAG_NS:
            return False
    return True
