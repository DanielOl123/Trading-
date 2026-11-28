"""Read-only scanner. Uses existing public Polymarket books; no orders or new APIs."""
import argparse
import time
from concurrent.futures import ThreadPoolExecutor
import json
from collections import defaultdict
from datetime import datetime, timezone
from decimal import Decimal as D, InvalidOperation
from pathlib import Path
from core.collector import ZONE, token_ids
from core.market_status import market_open

Z, O = D(0), D(1)


def num(x, default=None):
    try:
        n = D(str(x))
        return n if n.is_finite() else default
    except (InvalidOperation, ValueError, TypeError):
        return default


def stamp(x):
    try:
        if str(x).isdigit():
            n = int(x)
            return datetime.fromtimestamp(n / 1000 if n > 10**11 else n, timezone.utc)
        d = datetime.fromisoformat(str(x).replace("Z", "+00:00"))
        return d if d.tzinfo else None
    except (ValueError, TypeError, OSError, OverflowError):
        return None


def names(m):
    v = m.get("outcomes")
    try:
        return json.loads(v) if isinstance(v, str) else v or []
    except ValueError:
        return []


def fee(m, p):
    if m.get("feesEnabled") is False:
        return Z
    s = m.get("feeSchedule") or {}
    rate = num(s.get("rate"))
    if m.get("feesEnabled") is not True or rate is None or rate < 0 or num(s.get("exponent")) != 1:
        return None
    return rate*p*(O-p)


def levels(b, side):
    rows = defaultdict(lambda: Z)
    for x in b.get(side, []):
        p,q = num(x.get("price")),num(x.get("size"))
        if p is not None and q is not None and Z<p<O and q>0:
            rows[p]+=q
    return sorted(rows.items(),reverse=side=="bids")


def passive(b, side):
    a,d=levels(b,"asks"),levels(b,"bids")
    t=num(b.get("tick_size"))
    if not a or not d or t is None or not Z<t<O:
        return None
    a,d=a[0][0],d[0][0]
    if a<=d or a%t or d%t:
        return None
    p=a-t if side=="Buy" else d+t
    return p if Z<p<O else None


def end(m):
    raw=m.get("endDate") or next((e.get("endDate") for e in m.get("events") or [] if e.get("endDate")),None)
    return stamp(raw) if raw and len(str(raw))>10 else None


def volume(m):
    return num(m.get("volumeNum"),num(m.get("volume"),Z))


def link(m):
    slug=next((e.get("slug") for e in m.get("events") or [] if e.get("slug")),m.get("slug"))
    return "https://polymarket.com/event/"+str(slug or "")


def calc(legs,books,markets,direction,payout,maker):
    side="asks" if direction=="Buy" else "bids"
    ps,fs,depth,mins=[],[],[],[]
    for mid,t,_ in legs:
        b=books.get(t,{}).get("book",{})
        lv=levels(b,side)
        p=passive(b,direction) if maker else (lv[0][0] if lv else None)
        if p is None:
            return None
        f=Z if maker else fee(markets[mid],p)
        minimum=num(b.get("min_order_size"))
        if f is None or minimum is None or minimum<=0:
            return None
        ps.append(p);fs.append(f);depth.append(lv[0][1] if lv else Z);mins.append(minimum)
    total,commission=sum(ps),sum(fs)
    capital=total+commission if direction=="Buy" else payout
    profit=payout-total-commission if direction=="Buy" else total-commission-payout
    return dict(prices=ps,fee=commission,capital=capital,profit=profit,roi=profit/capital*100,
                minimum=max(mins),qty=None if maker else min(depth))


def full_depth(legs,books,markets,direction,payout,minimum):
    side="asks" if direction=="Buy" else "bids"
    ls=[levels(books[t]["book"],side) for _,t,_ in legs]
    if any(not l for l in ls):
        return None
    ix=[0]*len(ls);left=[l[0][1] for l in ls];qty=profit=capital=Z
    while all(i<len(l) for i,l in zip(ix,ls)):
        ps=[l[i][0] for i,l in zip(ix,ls)]
        fs=[fee(markets[m],p) for (m,_,_),p in zip(legs,ps)]
        if any(f is None for f in fs):
            return None
        c=sum(ps)+sum(fs) if direction=="Buy" else payout
        edge=payout-c if direction=="Buy" else sum(ps)-sum(fs)-payout
        if edge<=0:
            break
        q=min(left);qty+=q;profit+=q*edge;capital+=q*c
        for j in range(len(ls)):
            left[j]-=q
            if left[j]==0:
                ix[j]+=1
                if ix[j]<len(ls[j]):
                    left[j]=ls[j][ix[j]][1]
    return (qty,profit,capital) if qty>=minimum else None


def specs(data,now):
    markets=data["markets"]
    for mid,m in markets.items():
        if not market_open(m,now,end(m)):
            continue
        ts,ns=token_ids(m),names(m)
        if len(ts)!=2 or len(ns)!=2 or len(set(ts))!=2:
            continue
        legs=[(mid,t,str(n)) for t,n in zip(ts,ns)]
        yield ("Полный набор",legs,O,"Buy","")
        yield ("Полный набор (Split)",legs,O,"Sell","")


def cents(p):
    return f"{p*100:.3f}".rstrip("0").rstrip(".")+"¢"
