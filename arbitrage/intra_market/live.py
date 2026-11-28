"""Public CLOB WebSocket pool; order books live only in memory."""
import json
import time
import threading
from collections import Counter
from decimal import Decimal as D
from intra_market.calculator import num,stamp,levels
from core.collector import utc_now,session
from concurrent.futures import ThreadPoolExecutor,as_completed
URL="wss://ws-subscriptions-clob.polymarket.com/ws/market"
from config import (STREAM_SHARD, STREAM_CONNECTIONS, STREAM_DEFAULT, SUBSCRIBE_BATCH,
                    SUBSCRIBE_INTERVAL, REPAIR_INTERVAL, WARMUP_BATCH, WARMUP_WORKERS)
BOOKS_URL="https://clob.polymarket.com/books"

def warmup_books(tokens,progress=None):
    """One startup pass; never refresh a live quote with HTTP."""
    tokens=tuple(dict.fromkeys(tokens));books={};errors=[];done=0
    def fetch(batch):
        with session().post(BOOKS_URL,json=[{"token_id":t} for t in batch],timeout=(3,8)) as response:
            response.raise_for_status();rows=response.json()
        if not isinstance(rows,list):
            raise ValueError("unexpected /books response")
        return {str(b.get("asset_id")):b for b in rows if isinstance(b,dict) and str(b.get("asset_id")) in batch and isinstance(b.get("asks"),list) and isinstance(b.get("bids"),list) and stamp(b.get("timestamp"))}
    with ThreadPoolExecutor(max_workers=WARMUP_WORKERS) as pool:
        jobs={pool.submit(fetch,tokens[i:i+WARMUP_BATCH]):tokens[i:i+WARMUP_BATCH] for i in range(0,len(tokens),WARMUP_BATCH)}
        for job in as_completed(jobs):
            try:books.update(job.result())
            except Exception as exc:errors.append(str(exc)[:240])
            done+=len(jobs[job])
            if progress:progress(done,len(books))
    return books,errors

def parse_message(raw):
    try:
        v=json.loads(raw)
    except (ValueError,TypeError):
        return []
    return v if isinstance(v,list) else [v] if isinstance(v,dict) else []

class StreamBooks:
    """A connection-local order book. Deltas contain absolute level sizes."""
    def __init__(self,tokens,warm=None,publish_provisional=False):
        self.tokens=set(tokens);self.books={};self.times={};self.snapshots=set()
        self.resolved=set();self.provisional=set();self.publish_provisional=publish_provisional
        for t,b in (warm or {}).items():
            if t not in self.tokens:continue
            moment=stamp(b.get("timestamp"))
            if moment and isinstance(b.get("asks"),list) and isinstance(b.get("bids"),list):
                self.books[t]={**b,**{side:dict(levels(b,side)) for side in ("asks","bids")}}
                self.times[t]=moment;self.provisional.add(t)

    def apply(self,e,received_ns=None,received_wall_ns=None):
        received_ns=time.monotonic_ns() if received_ns is None else received_ns
        received_wall_ns=time.time_ns() if received_wall_ns is None else received_wall_ns
        if not isinstance(e,dict):
            return {},set(),set()
        kind=e.get("event_type")
        if kind is None and e.get("asset_id") is not None and isinstance(e.get("asks"),list) and isinstance(e.get("bids"),list):
            kind="book"
        if kind=="market_resolved":
            gone=self.tokens&set(map(str,e.get("assets_ids") or []))
            self.resolved.update(gone)
            for t in gone:
                self.books.pop(t,None);self.times.pop(t,None);self.snapshots.discard(t);self.provisional.discard(t)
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
                self.books[t]=b;self.times[t]=moment;changed.add(t);self.snapshots.add(t);self.provisional.discard(t)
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
                    self.books[t]["tick_size"]=str(tick)  # metadata is not a fresh depth observation
        # Discard inconsistent state rather than inventing depth from best_bid_ask.
        for t in invalid:
            self.books.pop(t,None);self.times.pop(t,None);self.snapshots.discard(t);self.provisional.discard(t)
        now=utc_now();result={}
        for t in changed-invalid-(set() if self.publish_provisional else self.provisional):
            b=self.books[t]
            result[t]={"source":"ws_provisional" if t in self.provisional else "ws","received_at":now,"received_ns":received_ns,"received_wall_ns":received_wall_ns,
                       "best":{side:str((max if side=="bids" else min)(b[side])) if b[side] else None for side in ("asks","bids")},
                       "book":{**b,"timestamp":self.times[t].isoformat(),"asset_id":t,
                               **{side:[{"price":str(p),"size":str(q)} for p,q in b[side].items()]
                                  for side in ("asks","bids")}}}
        return result,invalid,set()

class RealtimeFeed:
    """Up to ten connection workers; each outcome pair stays together."""
    def __init__(self,callback,shard=STREAM_SHARD,warm=None):
        if not 2<=shard<=STREAM_SHARD or shard%2:
            raise ValueError(f"shard must be even, 2..{STREAM_SHARD}")
        self.callback=callback;self.shard=shard
        self.stop=threading.Event();self.lock=threading.Lock()
        self.workers=[];self.sockets={};self.counts=Counter();self.errors=[];self.seen=set();self.snapshots=set();self.sent=set()
        self.tokens=();self.warm=warm or {}

    def start(self,tokens):
        self.tokens=tuple(tokens)
        if len(self.tokens)>self.shard*STREAM_CONNECTIONS or len(self.tokens)%2:
            raise ValueError("pool capacity exceeded or incomplete pair")
        for i in range(0,len(self.tokens),self.shard):
            group=self.tokens[i:i+self.shard]
            t=threading.Thread(target=self._worker,args=(i,group),daemon=True,name=f"clob-ws-{i//self.shard}")
            self.workers.append(t);t.start()

    def stats(self):
        with self.lock:
            return {**self.counts,"subscribed":len(self.tokens),"connections_configured":len(self.workers),
                    "tokens_seen":len(self.seen),"initial_snapshots":len(self.snapshots),"subscriptions_sent":len(self.sent),
                    "connections_active":len(self.sockets),"errors":self.errors[-5:]}

    def _worker(self,idx,tokens):
        import websocket
        delay=1;seed={t:self.warm[t] for t in tokens if t in self.warm}
        while not self.stop.is_set():
            ws=None;state=StreamBooks(tokens,seed,publish_provisional=True);seed={}
            try:
                ws=websocket.create_connection(URL,timeout=5)
                ws.settimeout(.5)
                with self.lock:
                    self.sockets[idx]=ws
                    self.counts["connections"]+=1
                if self.stop.is_set():
                    break
                chunks=[tokens[i:i+SUBSCRIBE_BATCH] for i in range(0,len(tokens),SUBSCRIBE_BATCH)]
                first=chunks.pop(0)
                ws.send(json.dumps({"assets_ids":first,"type":"market","custom_feature_enabled":True,"initial_dump":True}))
                subscribed=set(first)
                with self.lock:
                    self.sent.update(first);self.counts["subscription_frames"]+=1
                heartbeat=last=time.monotonic()
                next_subscribe=last+SUBSCRIBE_INTERVAL
                next_repair=last+REPAIR_INTERVAL
                repair_attempts={}
                pending_repair=set()
                while not self.stop.is_set():
                    now=time.monotonic()
                    if chunks and now>=next_subscribe:
                        group=chunks.pop(0)
                        ws.send(json.dumps({"assets_ids":group,"operation":"subscribe","custom_feature_enabled":True,"initial_dump":True}))
                        subscribed.update(group)
                        with self.lock:
                            self.sent.update(group);self.counts["subscription_frames"]+=1
                        next_subscribe=now+SUBSCRIBE_INTERVAL
                    if not chunks and now>=next_repair:
                        # Only resubscribe affected/missing tokens. Healthy books stay live.
                        needs=(subscribed-state.snapshots-state.resolved)|pending_repair
                        eligible=sorted(t for t in needs if repair_attempts.get(t,0)<2)
                        for i in range(0,len(eligible),SUBSCRIBE_BATCH):
                            group=eligible[i:i+SUBSCRIBE_BATCH]
                            ws.send(json.dumps({"assets_ids":group,"operation":"unsubscribe"}))
                            ws.send(json.dumps({"assets_ids":group,"operation":"subscribe","custom_feature_enabled":True,"initial_dump":True}))
                            for t in group:
                                repair_attempts[t]=repair_attempts.get(t,0)+1
                                pending_repair.discard(t)
                            with self.lock:
                                self.counts["repair_tokens"]+=len(group)
                                self.counts["subscription_frames"]+=2
                        next_repair=now+REPAIR_INTERVAL
                    if now-heartbeat>=9:
                        ws.send("PING");heartbeat=now
                    if now-last>25:
                        raise TimeoutError("WebSocket heartbeat timeout")
                    try:
                        raw=ws.recv()
                        mono=time.monotonic_ns();wall=time.time_ns()
                    except websocket.WebSocketTimeoutException:
                        continue
                    if not raw:
                        raise ConnectionError("WebSocket closed")
                    last=time.monotonic();delay=1
                    if raw=="PONG":
                        continue
                    # Apply an entire WS frame before evaluating any pair.
                    updated={};lost=set();resolved=set();messages=0
                    for e in parse_message(raw):
                        if isinstance(e,dict) and (e.get("error") or e.get("errorMsg")):
                            with self.lock:
                                self.errors.append(str(e.get("error") or e.get("errorMsg"))[:240]);self.errors=self.errors[-10:]
                        b,invalid,closed=state.apply(e,mono,wall);messages+=1
                        for t in invalid:
                            updated.pop(t,None);lost.add(t)
                        resolved.update(closed)
                        for t,w in b.items():
                            updated[t]=w;lost.discard(t)
                    if updated or lost or resolved:
                        self.callback(updated,lost,resolved)
                    with self.lock:
                        self.counts["messages"]+=messages
                        self.counts["book_updates"]+=len(updated)
                        self.counts["invalidated"]+=len(lost-resolved)
                        self.seen.update(t for t,w in updated.items() if w['source']=='ws')
                        self.snapshots.update(state.snapshots)
                    pending_repair.update(lost-resolved)
                    pending_repair.difference_update(updated)
                    pending_repair.difference_update(resolved)
            except Exception as exc:
                if not self.stop.is_set():
                    with self.lock:
                        self.counts["disconnects"]+=1
                        self.errors.append(f"{type(exc).__name__}: {exc}"[:240]);self.errors=self.errors[-10:]
            finally:
                # Invalidate before closing or waiting for reconnect.
                self.callback({},set(tokens),set())
                with self.lock:
                    self.sockets.pop(idx,None)
                if ws:
                    try:
                        ws.close(timeout=1)
                    except Exception:
                        pass
            if self.stop.wait(delay):
                break
            delay=min(delay*2,30)

    def close(self,wait=True):
        self.stop.set()
        with self.lock:
            sockets=list(self.sockets.values())
        for ws in sockets:
            try:
                ws.abort()
            except Exception:
                pass
        if wait:
            for t in self.workers:
                t.join()
