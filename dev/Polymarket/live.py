"""Optional public Polymarket market stream: observations only, no orders."""
import json
import time
from datetime import datetime, timezone
from pathlib import Path
from collector import token_ids
from analyzer import end,volume,stamp,levels
from dynamics import database,prune

URL="wss://ws-subscriptions-clob.polymarket.com/ws/market"


def parse_message(raw):
    try:
        v=json.loads(raw)
    except (ValueError,TypeError):
        return []
    return v if isinstance(v,list) else [v] if isinstance(v,dict) else []


def collect(data,db_path,seconds=60,limit=500):
    import websocket
    now=datetime.now(timezone.utc)
    eligible=[m for m in data["markets"].values() if m.get("closed") is False and m.get("acceptingOrders") is True and (not end(m) or end(m)>now)]
    eligible.sort(key=volume,reverse=True)
    tokens=list(dict.fromkeys(t for m in eligible for t in token_ids(m)))[:limit]
    volumes={t:float(volume(m)) for m in eligible for t in token_ids(m)}
    if not tokens:
        return {"subscribed":0,"trades":0,"quotes":0,"errors":[]}
    allowed=set(tokens)
    c=database(db_path);deadline=time.monotonic()+seconds
    trades=quotes=0;errors=[];ws=None
    last_quote={}
    try:
        while time.monotonic()<deadline:
            try:
                ws=websocket.create_connection(URL,timeout=min(5,max(1,deadline-time.monotonic())))
                ws.send(json.dumps({"assets_ids":tokens,"type":"market","custom_feature_enabled":True}))
                heartbeat=time.monotonic()
                while time.monotonic()<deadline:
                    if time.monotonic()-heartbeat>=9:
                        ws.send("PING");heartbeat=time.monotonic()
                    try:
                        raw=ws.recv()
                    except websocket.WebSocketTimeoutException:
                        continue
                    if not raw:
                        break
                    for e in parse_message(raw):
                        if not isinstance(e,dict):
                            continue
                        t=str(e.get("asset_id",""));kind=e.get("event_type")
                        moment=stamp(e.get("timestamp"))
                        if not moment or t not in allowed:
                            continue
                        ts=moment.timestamp()
                        if kind=="last_trade_price":
                            try:
                                p,q=float(e["price"]),float(e["size"])
                                side=str(e.get("side",""))
                                if 0<p<1 and q>0:
                                    cur=c.execute("INSERT OR IGNORE INTO trades VALUES (?,?,?,?,?)",(t,ts,p,q,side))
                                    trades+=cur.rowcount
                            except (KeyError,ValueError,TypeError):
                                pass
                        elif kind=="book":
                            a,b=levels(e,"asks"),levels(e,"bids")
                            if a and b and b[0][0]<a[0][0] and ts-last_quote.get(t,0)>=1:
                                c.execute("INSERT OR REPLACE INTO quotes VALUES (?,?,?,?,?,?,?)",(t,ts,float(b[0][0]),float(a[0][0]),float(b[0][1]),float(a[0][1]),volumes.get(t,0)))
                                quotes+=1;last_quote[t]=ts
                    c.commit()
            except (OSError,websocket.WebSocketException,ValueError) as exc:
                errors.append(str(exc)[:300])
                time.sleep(min(2,max(0,deadline-time.monotonic())))
            finally:
                if ws:
                    ws.close();ws=None
        prune(c,time.time())
    finally:
        c.close()
    return {"subscribed":len(tokens),"trades":trades,"quotes":quotes,"errors":errors}


# Streaming books are only screening observations. Every positive arbitrage
# still needs an independent, joint HTTP depth/fee confirmation.
import os
import threading
from collections import Counter
from decimal import Decimal as D
from analyzer import num
from collector import utc_now

STREAM_DEFAULT=4000
STREAM_SHARD=500

class StreamBooks:
    """A connection-local order book. Deltas contain absolute level sizes."""
    def __init__(self,tokens):
        self.tokens=set(tokens);self.books={};self.times={}
        self.resolved=set()

    def apply(self,e):
        if not isinstance(e,dict):
            return {},set(),set()
        kind=e.get("event_type")
        if kind=="market_resolved":
            gone=self.tokens&set(map(str,e.get("assets_ids") or []))
            self.resolved.update(gone)
            for t in gone:
                self.books.pop(t,None);self.times.pop(t,None)
            return {},gone,gone
        moment=stamp(e.get("timestamp"))
        if not moment:
            return {},set(),set()
        changed=set();invalid=set()
        def valid(t):
            return t in self.tokens and t not in self.resolved and (t not in self.times or moment>=self.times[t])
        if kind=="book":
            t=str(e.get("asset_id",""))
            if valid(t) and isinstance(e.get("asks"),list) and isinstance(e.get("bids"),list):
                b={k:v for k,v in e.items() if k not in ("asks","bids")}
                b.update({side:{p:q for p,q in levels(e,side)} for side in ("asks","bids")})
                self.books[t]=b;self.times[t]=moment;changed.add(t)
        elif kind=="price_change":
            expected={}
            for c in e.get("price_changes") or []:
                if not isinstance(c,dict):
                    continue
                t=str(c.get("asset_id",""))
                if not valid(t) or t not in self.books:
                    continue
                p,q=num(c.get("price")),num(c.get("size"))
                side={"BUY":"bids","SELL":"asks"}.get(c.get("side"))
                if side is None or p is None or q is None or not 0<p<1 or q<0:
                    invalid.add(t);continue
                ladder=self.books[t][side]
                if q==0:
                    ladder.pop(p,None)
                else:
                    ladder[p]=q
                self.times[t]=moment;changed.add(t)
                expected[t]=c
            for t,c in expected.items():
                b=self.books[t]
                for side,key,empty in (("bids","best_bid",D(0)),("asks","best_ask",D(1))):
                    if c.get(key) is None:
                        continue
                    v=num(c[key])
                    actual=(max(b[side]) if side=="bids" else min(b[side])) if b[side] else empty
                    if v is None or v!=actual:
                        invalid.add(t)
        elif kind=="tick_size_change":
            t=str(e.get("asset_id",""))
            if valid(t) and t in self.books:
                tick=num(e.get("new_tick_size"))
                if tick is None or not 0<tick<1:
                    invalid.add(t)
                else:
                    self.books[t]["tick_size"]=str(tick);self.times[t]=moment;changed.add(t)
        # Discard inconsistent state rather than inventing depth from best_bid_ask.
        for t in invalid:
            self.books.pop(t,None);self.times.pop(t,None)
        now=utc_now();result={}
        for t in changed-invalid:
            b=self.books[t]
            result[t]={"source":"ws","requested_at":now,"received_at":now,
                       "book":{**b,"timestamp":self.times[t].isoformat(),"asset_id":t,
                               **{side:[{"price":str(p),"size":str(q)} for p,q in b[side].items()]
                                  for side in ("asks","bids")}}}
        return result,invalid,set()


class RealtimeFeed:
    """Bounded mailboxes coalesce updates by token, not an unbounded tick queue."""
    def __init__(self,limit=None):
        self.limit=limit if limit is not None else max(0,min(20000,int(os.getenv("POLYMARKET_WS_TOKENS",str(STREAM_DEFAULT)))))
        self.lock=threading.Lock()
        self.pending={};self.lost=set();self.resolved=set()
        self.counts=Counter();self.seen=set();self.errors=[]
        self.workers={};self.next_select=0;self.epoch=0
        self.stop=threading.Event()

    def stats(self):
        with self.lock:
            return {**self.counts,"subscribed":sum(len(x[0]) for x in self.workers.values()),
                    "tokens_seen":len(self.seen),"pending":len(self.pending),
                    "errors":self.errors[-5:],"limit":self.limit}

    def choose(self,r):
        if not self.limit or not r.data:
            return
        now=time.monotonic()
        if now<self.next_select and self.workers:
            return
        self.next_select=now+60
        # Keep whole binary markets. Near-arbitrage markets first, then
        # high-volume active markets. Every other market still receives HTTP.
        markets=r.data["markets"];priority=[]
        for i in sorted(r.near,key=lambda i:-r.near[i])[:500]:
            priority.extend(mid for mid,_,_ in r.specs[i][1])
        ids=list(dict.fromkeys([*priority,*sorted(markets,key=lambda m:volume(markets[m]),reverse=True)]))
        wanted=[]
        for mid in ids:
            ts=[t for t in token_ids(markets[mid]) if t in r.by_token]
            if len(ts)!=2 or len(wanted)+len(ts)>self.limit:
                continue
            wanted.extend(ts)
        wanted=list(dict.fromkeys(wanted))
        if not wanted:
            return
        # Preserve connections already carrying wanted tokens to avoid
        # restarting the entire subscription set on each metadata refresh.
        target=set(wanted);retained=set()
        for i,(ts,stop,thread) in list(self.workers.items()):
            if set(ts)<=target and thread.is_alive():
                retained.update(ts)
            else:
                stop.set();self.workers.pop(i)
                with self.lock:
                    self.lost.update(ts);self.pending={t:w for t,w in self.pending.items() if t not in ts}
        rest=[t for t in wanted if t not in retained]
        for j in range(0,len(rest),STREAM_SHARD):
            ts=tuple(rest[j:j+STREAM_SHARD])
            if not ts:
                continue
            self.epoch+=1;idx=self.epoch
            stop=threading.Event()
            worker=threading.Thread(target=self._worker,args=(idx,ts,stop),daemon=True,name=f"clob-ws-{idx}")
            self.workers[idx]=(ts,stop,worker);worker.start()

    def _worker(self,idx,tokens,stop):
        import websocket
        delay=1
        while not self.stop.is_set() and not stop.is_set():
            ws=None;state=StreamBooks(tokens);connected=False
            try:
                ws=websocket.create_connection(URL,timeout=5)
                ws.settimeout(1)
                ws.send(json.dumps({"assets_ids":tokens,"type":"market","custom_feature_enabled":True}))
                connected=True
                with self.lock:
                    self.counts["connections"]+=1;self.counts["connected"]+=1
                heartbeat=time.monotonic();last=heartbeat
                while not self.stop.is_set() and not stop.is_set():
                    now=time.monotonic()
                    if now-heartbeat>=9:
                        ws.send("PING");heartbeat=now
                    if now-last>25:
                        raise TimeoutError("WebSocket heartbeat timeout")
                    try:
                        raw=ws.recv()
                    except websocket.WebSocketTimeoutException:
                        continue
                    if not raw:
                        raise ConnectionError("WebSocket closed")
                    last=time.monotonic();delay=1
                    if raw=="PONG":
                        continue
                    for e in parse_message(raw):
                        b,lost,resolved=state.apply(e)
                        with self.lock:
                            if stop.is_set() or self.stop.is_set():
                                break
                            self.counts["messages"]+=1
                            if isinstance(e,dict):
                                self.counts[str(e.get("event_type","unknown"))]+=1
                            self.counts["book_updates"]+=len(b)
                            self.counts["invalidated"]+=len(lost-resolved)
                            self.seen.update(b)
                            for t in lost:
                                self.pending.pop(t,None);self.lost.add(t)
                            self.resolved.update(resolved)
                            for t,w in b.items():
                                if t in self.pending:
                                    self.counts["coalesced"]+=1
                                self.pending[t]=w;self.lost.discard(t)
            except Exception as exc:
                with self.lock:
                    self.counts["disconnects"]+=1
                    self.errors.append(f"{type(exc).__name__}: {exc}"[:240]);self.errors=self.errors[-10:]
            finally:
                if ws:
                    try:
                        ws.close(timeout=1)
                    except Exception:
                        pass
                with self.lock:
                    if connected:
                        self.counts["connected"]-=1
                    if not stop.is_set():
                        self.lost.update(tokens)
                        for t in tokens:
                            self.pending.pop(t,None)
            if stop.wait(delay):
                break
            delay=min(delay*2,30)

    def drain(self,max_tokens=256):
        with self.lock:
            keys=list(self.pending)[:max_tokens]
            received={t:self.pending.pop(t) for t in keys}
            lost=self.lost;resolved=self.resolved
            self.lost=set();self.resolved=set()
            self.counts["delivered"]+=len(received)
        return received,lost,resolved

    def close(self,wait=False):
        self.stop.set()
        workers=list(self.workers.values())
        for _,stop,_ in workers:
            stop.set()
        if wait:
            for _,_,worker in workers:
                worker.join()
