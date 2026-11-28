"""Public CLOB WebSocket pool; order books live only in memory."""
import json
import time
import threading
from collections import Counter
from decimal import Decimal as D
from analyzer import num,stamp,levels
from collector import utc_now
URL="wss://ws-subscriptions-clob.polymarket.com/ws/market"
STREAM_SHARD=2000
STREAM_CONNECTIONS=5
STREAM_DEFAULT=STREAM_SHARD*STREAM_CONNECTIONS
SUBSCRIBE_BATCH=100
SUBSCRIBE_INTERVAL=.10
REPAIR_INTERVAL=3

def parse_message(raw):
    try:
        v=json.loads(raw)
    except (ValueError,TypeError):
        return []
    return v if isinstance(v,list) else [v] if isinstance(v,dict) else []

class StreamBooks:
    """A connection-local order book. Deltas contain absolute level sizes."""
    def __init__(self,tokens):
        self.tokens=set(tokens);self.books={};self.times={};self.snapshots=set()
        self.resolved=set()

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
                self.books[t]=b;self.times[t]=moment;changed.add(t);self.snapshots.add(t)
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
            self.books.pop(t,None);self.times.pop(t,None)
        now=utc_now();result={}
        for t in changed-invalid:
            b=self.books[t]
            result[t]={"source":"ws","received_at":now,"received_ns":received_ns,"received_wall_ns":received_wall_ns,
                       "book":{**b,"timestamp":self.times[t].isoformat(),"asset_id":t,
                               **{side:[{"price":str(p),"size":str(q)} for p,q in b[side].items()]
                                  for side in ("asks","bids")}}}
        return result,invalid,set()

class RealtimeFeed:
    """Five parallel connection workers; each pair stays on one connection."""
    def __init__(self,callback,shard=STREAM_SHARD):
        if not 2<=shard<=STREAM_SHARD or shard%2:
            raise ValueError("shard must be even, 2..2000")
        self.callback=callback;self.shard=shard
        self.stop=threading.Event();self.lock=threading.Lock()
        self.workers=[];self.sockets={};self.counts=Counter();self.errors=[];self.seen=set();self.snapshots=set();self.sent=set()
        self.tokens=()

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
        delay=1
        while not self.stop.is_set():
            ws=None;state=StreamBooks(tokens)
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
                        needs=(subscribed-set(state.books)-state.resolved)|pending_repair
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
                        self.seen.update(updated)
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
