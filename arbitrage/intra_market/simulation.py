"""Read-only top-of-book simulation and observed opportunity lifetimes.

Last-known quotes are not simultaneous execution evidence. Provisional HTTP
depth is never promoted into the strict WS signal path.
"""
from collections import Counter, deque
from heapq import nsmallest
import time
from decimal import Decimal as D
from intra_market.calculator import levels

DIRECTIONS=("Buy + Merge","Split + Sell")


def top_of_book(book):
    result={}
    for side in ("asks","bids"):
        lv=levels(book,side)
        result[side]=lv[0] if lv else None
    return result


def _virtual(a,b,side):
    x,y=a.get(side),b.get(side)
    if x is None or y is None:
        return None
    p,q=x;other,other_qty=y
    qty=min(q,other_qty)
    total=p+other
    margin=D(1)-total if side=="asks" else total-D(1)
    return {"price_sum":total,"qty":qty,"profit":margin*qty,
            "positive":margin>0 and qty>0}


def virtual_buy_merge(a,b):
    return _virtual(a,b,"asks")


def virtual_split_sell(a,b):
    return _virtual(a,b,"bids")


def percentile(values,fraction):
    values=sorted(values)
    return round(values[int(fraction*(len(values)-1))],3) if values else None


class Simulation:
    def __init__(self):
        self.pairs={};self.quotes={};self.checked=set()
        self.active_arbs={};self.baseline={};self.latencies=deque(maxlen=20000)
        self.completed=deque(maxlen=20000);self.censored=Counter();self.opened=Counter()
        self.closed=Counter();self.stats_at=None;self.cached_stats={}

    def reset(self,pairs,now_ns):
        for key in list(self.active_arbs):
            self._censor(key,"catalog_reset")
        self.pairs=dict(pairs);self.quotes.clear();self.checked.clear();self.baseline.clear()
        self.latencies.clear();self.stats_at=None

    def update(self,token,wrapper,now_ns):
        self.quotes[token]={"top":top_of_book(wrapper["book"]),
                            "source":wrapper["source"],"received_ns":wrapper.get("received_ns",now_ns)}

    def seed(self,books,now_ns):
        for token,book in books.items():
            self.update(token,{"source":"http_seed","book":book},now_ns)
        for mid in self.pairs:
            before=time.monotonic_ns()
            if self.evaluate(mid,now_ns):
                self.latencies.append((time.monotonic_ns()-before)/1e6)

    def invalidate(self,tokens):
        for token in tokens:
            self.quotes.pop(token,None)

    def _censor(self,key,reason):
        if self.active_arbs.pop(key,None) is not None:
            self.censored[reason]+=1
        self.baseline.pop(key,None)

    def evaluate(self,mid,now_ns,available=True):
        tokens=self.pairs.get(mid,())
        if not available or len(tokens)!=2 or not all(t in self.quotes for t in tokens):
            for direction in DIRECTIONS:
                self._censor((mid,direction),"missing_or_closed")
            return False
        a,b=(self.quotes[t] for t in tokens)
        quality="ws_cached" if a["source"]==b["source"]=="ws" else "provisional"
        self.checked.add(mid)
        for direction,func in zip(DIRECTIONS,(virtual_buy_merge,virtual_split_sell)):
            key=(mid,direction)
            value=func(a["top"],b["top"])
            positive=value is not None and value["positive"]
            previous=self.baseline.get(key)
            episode=self.active_arbs.get(key)
            # A change in confidence is not a market-price closure.
            if previous is not None and previous[0]!=quality:
                self._censor(key,"source_changed")
                previous=None;episode=None
            if positive:
                if episode is None:
                    episode={"market_id":mid,"direction":direction,"quality":quality,
                             "start_ns":now_ns,"left_censored":previous is None}
                    self.active_arbs[key]=episode;self.opened[quality]+=1
                episode.update({"qty":str(value["qty"]),"profit":str(value["profit"]),
                                "price_sum":str(value["price_sum"])})
            elif episode is not None:
                self.active_arbs.pop(key)
                if episode["left_censored"]:
                    self.censored["already_open_at_first_observation"]+=1
                elif quality!="ws_cached":
                    self.censored["provisional_episode"]+=1
                else:
                    self.closed[direction]+=1
                    self.completed.append({"market_id":mid,"direction":direction,
                        "duration_ms":max(0,now_ns-episode["start_ns"])/1e6,
                        "gross_profit_last":episode["profit"],"qty_last":episode["qty"]})
            self.baseline[key]=(quality,positive)
        return True

    def stop(self):
        for key in list(self.active_arbs):
            self._censor(key,"observation_stopped")

    def summary(self,now_ns):
        if self.stats_at is None or now_ns-self.stats_at>=1_000_000_000:
            durations=[r["duration_ms"] for r in self.completed]
            self.cached_stats={"simulation_p95_ms":percentile(self.latencies,.95),
                "lifetime_p50_ms":percentile(durations,.5),
                "lifetime_p90_ms":percentile(durations,.9),
                "lifetime_p95_ms":percentile(durations,.95),
                "lifetime_sample_count":len(durations),
                "lifetime_by_direction":{d:{"completed_total":self.closed[d],
                    "p50_ms":percentile([r["duration_ms"] for r in self.completed if r["direction"]==d],.5),
                    "p90_ms":percentile([r["duration_ms"] for r in self.completed if r["direction"]==d],.9)}
                    for d in DIRECTIONS}}
            self.stats_at=now_ns
        return {**self.cached_stats,"simulation_checked_markets":len(self.checked),
                "simulation_books":len(self.quotes),"simulation_active":len(self.active_arbs),
                "simulation_active_ws_cached":sum(x["quality"]=="ws_cached" for x in self.active_arbs.values()),
                "lifetime_completed_total":sum(self.closed.values()),"lifetime_censored":dict(self.censored),
                "simulation_opened":dict(self.opened)}

    def active_rows(self,now_ns,limit=10):
        result=[]
        for episode in nsmallest(limit,self.active_arbs.values(),key=lambda x:-D(x["profit"])):
            tokens=self.pairs[episode["market_id"]]
            result.append({**episode,"observed_ms":max(0,now_ns-episode["start_ns"])/1e6,
                "max_quote_age_ms":max(max(0,now_ns-self.quotes[t]["received_ns"])/1e6 for t in tokens)})
        return result

    def history(self,now_ns):
        return {"summary":self.summary(now_ns),"completed":list(self.completed),
                "active":self.active_rows(now_ns),"note":"Observed local tick lifetimes, gross before fees; not exchange execution times."}
