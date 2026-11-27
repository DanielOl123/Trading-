"""Atomic request grouping and diagnostics for research only."""
from collections import Counter
from decimal import Decimal as D
from analyzer import levels, fee, num, stamp
from collector import token_ids

ZERO=D(0)

def pack_batches(markets,priority=(),limit=100):
    """Keep complete binary markets together; never split at a batch boundary."""
    seen=set();batches=[];batch=[]
    for mid in list(dict.fromkeys([*priority,*markets])):
        if mid not in markets:
            continue
        ids=[t for t in token_ids(markets[mid]) if t not in seen]
        if not ids:
            continue
        if len(ids)>limit:
            raise ValueError("market exceeds batch limit")
        if len(batch)+len(ids)>limit:
            batches.append(batch);batch=[]
        batch.extend(ids);seen.update(ids)
    if batch:
        batches.append(batch)
    return batches


def edge(spec,books,markets):
    _,legs,payout,direction,_=spec
    total=commission=ZERO
    side="asks" if direction=="Buy" else "bids"
    for mid,t,_ in legs:
        b=books.get(t,{}).get("book",{})
        lv=levels(b,side)
        if not lv:
            return None,"нет котировки"
        p=lv[0][0];f=fee(markets[mid],p)
        if f is None:
            return None,"неизвестная комиссия"
        total+=p;commission+=f
    value=payout-total-commission if direction=="Buy" else total-commission-payout
    return value,"после комиссии нет прибыли" if value<=0 else "положительная цена"


def same_request(books,tokens):
    values=[books.get(t,{}).get("requested_at") for t in tokens]
    return bool(values) and all(values) and len(set(values))==1


def receipt_gap(books,tokens):
    values=[stamp(books.get(t,{}).get("received_at")) for t in tokens]
    if not values or not all(values):
        return None
    return (max(values)-min(values)).total_seconds()
