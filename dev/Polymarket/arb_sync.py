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


def same_request(books,tokens):
    values=[books.get(t,{}).get("requested_at") for t in tokens]
    return bool(values) and all(values) and len(set(values))==1


def joint_fresh(books,tokens,now,max_age=30):
    """One HTTP request, every leg present, no expired/future receipt times."""
    tokens=tuple(tokens)
    if not same_request(books,tokens):
        return False
    for t in tokens:
        received=stamp(books[t].get("received_at"))
        if received is None or not 0<=(now-received).total_seconds()<=max_age:
            return False
    return True


def receipt_gap(books,tokens):
    values=[stamp(books.get(t,{}).get("received_at")) for t in tokens]
    if not values or not all(values):
        return None
    return (max(values)-min(values)).total_seconds()
