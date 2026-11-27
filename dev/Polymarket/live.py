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
