"""Persistent market research and conservative snapshot replay; no execution."""
import json
import math
import sqlite3
from collections import defaultdict
from datetime import datetime, timezone
from decimal import Decimal as D
from statistics import median, pstdev
from pathlib import Path
from collector import token_ids, ZONE
from analyzer import names, end, levels, passive, fee, num, volume, link, cents, stamp
from legacy_scanner import implication_pairs

MAX_ROWS=150000
MAX_AGE=24*3600


def database(path):
    c=sqlite3.connect(path)
    c.execute("PRAGMA journal_mode=DELETE")
    c.executescript("""
      CREATE TABLE IF NOT EXISTS quotes(
        token TEXT NOT NULL, ts REAL NOT NULL, bid REAL NOT NULL, ask REAL NOT NULL,
        bid_size REAL NOT NULL, ask_size REAL NOT NULL, volume REAL NOT NULL,
        PRIMARY KEY(token,ts));
      CREATE INDEX IF NOT EXISTS quotes_time ON quotes(ts);
      CREATE TABLE IF NOT EXISTS trades(
        token TEXT NOT NULL, ts REAL NOT NULL, price REAL NOT NULL,
        size REAL NOT NULL, side TEXT NOT NULL,
        PRIMARY KEY(token,ts,price,size,side));
      CREATE INDEX IF NOT EXISTS trades_time ON trades(ts);
      CREATE TABLE IF NOT EXISTS settlements(
        token TEXT PRIMARY KEY, ts REAL NOT NULL, payout REAL NOT NULL);
      CREATE TABLE IF NOT EXISTS signals(
        run TEXT NOT NULL, kind TEXT NOT NULL, count INTEGER NOT NULL,
        PRIMARY KEY(run,kind));
    """)
    return c


def prune(c,now):
    for table in ("quotes","trades"):
        c.execute(f"DELETE FROM {table} WHERE ts < ?",(now-MAX_AGE,))
        c.execute(f"DELETE FROM {table} WHERE rowid IN (SELECT rowid FROM {table} ORDER BY ts DESC LIMIT -1 OFFSET ?)",(MAX_ROWS,))
    c.execute("DELETE FROM settlements WHERE ts < ?",(now-7*MAX_AGE,))
    c.execute("DELETE FROM signals WHERE run < ?",(datetime.fromtimestamp(now-7*MAX_AGE,timezone.utc).isoformat(),))
    c.commit()
    # Limit file size after deletions before cloud publication.
    c.execute("VACUUM")


def ingest(c,data):
    rows=[];settlements=[]
    for mid,m in data["markets"].items():
        ts=token_ids(m)
        if m.get("closed") is True and str(m.get("umaResolutionStatus","")).casefold()=="resolved":
            raw=m.get("outcomePrices")
            try:
                ps=json.loads(raw) if isinstance(raw,str) else raw
                ps=[D(str(p)) for p in ps]
                if len(ps)==len(ts) and len(ts)==2 and sum(ps)==1 and set(ps)=={D(0),D(1)}:
                    settlements.extend((t,stamp(data["finished_at"]).timestamp(),float(p)) for t,p in zip(ts,ps))
            except (TypeError,ValueError,ArithmeticError):
                pass
        for t in ts:
            wrapper=data["books"].get(t,{})
            b=wrapper.get("book",{})
            a,d=levels(b,"asks"),levels(b,"bids")
            moment=stamp(wrapper.get("received_at"))
            if not a or not d or not moment or d[0][0]>=a[0][0]:
                continue
            rows.append((t,moment.timestamp(),float(d[0][0]),float(a[0][0]),
                         float(d[0][1]),float(a[0][1]),float(volume(m))))
    c.executemany("INSERT OR REPLACE INTO quotes VALUES (?,?,?,?,?,?,?)",rows)
    c.executemany("INSERT OR REPLACE INTO settlements VALUES (?,?,?)",settlements)
    c.commit()
    return len(rows)


def series_metrics(rows, seconds):
    if not rows:
        return None
    latest=rows[-1][0]
    xs=[r for r in rows if latest-r[0]<=seconds]
    if len(xs)<3 or xs[-1][0]-xs[0][0]<.8*seconds:
        return None
    mids=[(r[1]+r[2])/2 for r in xs]
    changes=[b-a for a,b in zip(mids,mids[1:])]
    movement=sum(abs(x) for x in changes)
    nonzero=[x for x in changes if abs(x)>1e-10]
    reversals=sum(a*b<0 for a,b in zip(nonzero,nonzero[1:]))
    return dict(n=len(xs),span=xs[-1][0]-xs[0][0],range=(max(mids)-min(mids))*100,
                std=pstdev(changes)*100,trend=(mids[-1]-mids[0])*100,
                efficiency=abs(mids[-1]-mids[0])/movement if movement else 0,
                reversal=reversals/max(1,len(nonzero)-1),
                speed=movement*100/max(1,(xs[-1][0]-xs[0][0])/60),
                vol_delta=max(0,xs[-1][5]-xs[0][5]),
                max_gap=max(b[0]-a[0] for a,b in zip(xs,xs[1:])))


def replay_mm(rows,tick,hold=900):
    """Fixed one-share paper experiment, non-overlapping cycles, future quote
    crossing only, not queue execution. Mark unclosed inventory to final bid."""
    if len(rows)<2 or tick<=0:
        return dict(cycles=0,filled=0,closed=0,pnl=0,open=0)
    i=0;cycles=filled=closed=0;pnl=0.;open_count=0
    while i<len(rows)-1:
        ts,bid,ask,*_=rows[i]
        buy=ask-tick;sell=bid+tick
        if sell<=buy:
            buy,sell=bid,ask
        if buy<=0 or sell>=1:
            i+=1;continue
        cycles+=1;j=i+1
        while j<len(rows) and rows[j][0]-ts<=hold and rows[j][2]>buy:
            j+=1
        if j==len(rows) or rows[j][0]-ts>hold:
            i=max(i+1,j);continue
        filled+=1;k=j+1
        while k<len(rows) and rows[k][0]-rows[j][0]<=hold and rows[k][1]<sell:
            k+=1
        if k<len(rows) and rows[k][0]-rows[j][0]<=hold:
            closed+=1;pnl+=sell-buy;i=k+1
        else:
            mark=rows[min(k,len(rows)-1)][1]
            pnl+=mark-buy;open_count+=1;i=max(j+1,k)
    return dict(cycles=cycles,filled=filled,closed=closed,pnl=pnl,open=open_count)


def write_reports(data,out,db_path,stats=None):
    c=database(db_path)
    try:
        inserted=ingest(c,data)
        snapshot_time=stamp(data["finished_at"]).timestamp()
        latest=c.execute("SELECT max(ts) FROM quotes").fetchone()[0]
        now=max(snapshot_time,latest or snapshot_time)
        prune(c,now)
        history=defaultdict(list)
        for t,*r in c.execute("SELECT token,ts,bid,ask,bid_size,ask_size,volume FROM quotes ORDER BY token,ts"):
            history[t].append(r)
        trade_counts=dict(c.execute("SELECT token,count(*) FROM trades WHERE ts>=? GROUP BY token",(now-3600,)))
        markets=data["markets"];active={};mm=[];late=[];back=[]
        for mid,m in markets.items():
            closed=m.get("closed") is not False or m.get("acceptingOrders") is not True
            expiry=end(m)
            for t,n in zip(token_ids(m),names(m)):
                rows=history.get(t,[])
                if not rows:
                    continue
                b=data["books"].get(t,{}).get("book",{})
                tick=num(b.get("tick_size"))
                if tick is not None:
                    replay=replay_mm(rows,float(tick))
                    if replay["cycles"]:
                        back.append((m,n,replay))
                if closed or not expiry or expiry.timestamp()<=now or not b:
                    continue
                ask,bid=levels(b,"asks"),levels(b,"bids")
                if not ask or not bid or ask[0][0]<=bid[0][0]:
                    continue
                a,d=ask[0][0],bid[0][0]
                buy,sell=passive(b,"Buy"),passive(b,"Sell")
                metrics={w:series_metrics(rows,w*60) for w in (5,15,60)}
                active[t]=(mid,n,metrics)
                if buy is not None and sell is not None:
                    if sell<=buy:
                        buy,sell=d,a
                    horizon=metrics[15] or metrics[60] or metrics[5]
                    # Do not assign a made-up fill probability. Activity and
                    # mean reversion are descriptive ranking inputs only.
                    score=(float(sell-buy)*100*(1-horizon["efficiency"])*horizon["reversal"]
                           *math.log1p(max(0,float(volume(m))))) if horizon else None
                    mm.append(dict(mid=mid,name=n,buy=buy,sell=sell,roi=(sell-buy)/buy*100,
                                   metrics=metrics,score=score,trade_count=trade_counts.get(t,0),taker_buy=a,taker_sell=d,taker_buy_fee=fee(m,a),taker_sell_fee=fee(m,d),
                                   bid_depth=sum(q for _,q in bid[:5]),ask_depth=sum(q for _,q in ask[:5])))
                minutes=(expiry.timestamp()-now)/60
                if a>=D(".95") and 0<minutes<=120:
                    f=fee(m,a)
                    if f is None:
                        continue
                    cost=a+f
                    late.append(dict(mid=mid,name=n,ask=a,maker=buy,cost=cost,win=(1-cost)/cost*100,
                                     minutes=minutes,depth=ask[0][1],metrics=metrics))
        def title(mid,n):
            m=markets[mid]
            return f"{m.get('question')} — {n} | {link(m)}"
        mm.sort(key=lambda r:(-r["roi"],-volume(markets[r["mid"]]),end(markets[r["mid"]]).timestamp()))
        lines=["МАРКЕТ-МЕЙКИНГ: сортировка по условной доходности Maker, объёму и времени события; динамика не является вероятностью исполнения.",
               f"Цены заявок из исходного снимка {data['finished_at']}; динамика может содержать более поздние наблюдения. Перед использованием нужны свежие котировки.",
               "Показатели рассчитываются по собственным снимкам. 0 записанных сделок означает 0 наблюдений в локальной ленте, а не отсутствие рыночных сделок."]
        for i,r in enumerate(mm,1):
            lines.append(f"\n{i}. {title(r['mid'],r['name'])}")
            lines.append(f"  Maker: купить {cents(r['buy'])}, продать {cents(r['sell'])}; условная доходность {r['roi']:.3f}%, комиссия 0%; объём {volume(markets[r['mid']]):,.2f} USD; время API {end(markets[r['mid']]).astimezone(ZONE):%d.%m %H:%M} DE.")
            fb,fs=r["taker_buy_fee"],r["taker_sell_fee"]
            if fb is None or fs is None:
                lines.append("  Taker: неизвестна комиссия, доходность не рассчитана.")
            else:
                cost=r["taker_buy"]+fb
                roi=(r["taker_sell"]-fs-cost)/cost*100
                lines.append(f"  Taker: купить {cents(r['taker_buy'])}, продать {cents(r['taker_sell'])} немедленно; доходность {roi:+.3f}%, комиссия {cents(fb+fs)}. Это сравнение, не маркет-мейкинг.")
            lines.append(f"  Глубина пяти уровней Bid/Ask: {r['bid_depth']}/{r['ask_depth']}; записанных принтов за час: {r['trade_count']}.")
            for w,x in r["metrics"].items():
                if x:
                    lines.append(f"  {w} мин: диапазон {x['range']:.2f} п.п.; SD изменений {x['std']:.2f}; тренд {x['trend']:+.2f}; возвратность {x['reversal']:.2f}; направленность {x['efficiency']:.2f}; скорость {x['speed']:.2f} п.п./мин; изменение объёма {x['vol_delta']:.2f}; наибольший разрыв {x['max_gap']:.0f} с.")
                else:
                    lines.append(f"  {w} мин: недостаточно истории.")
        (out/"market_dynamics.txt").write_text("\n".join(lines),encoding="utf-8")
        late.sort(key=lambda r:(-max(r["win"],(1-r["maker"])/r["maker"]*100 if r["maker"] else r["win"]),-volume(markets[r["mid"]]),r["minutes"]))
        lines=["ПОЗДНИЙ ВХОД — только список наблюдения, не арбитраж и не оценка истинной вероятности.",
               f"Котировки из снимка {data['finished_at']}; не проверены в реальном времени.",
               "Условие: Ask от 95¢, до endDate не более 120 мин. endDate может быть временем начала матча, результат не подтверждён."]
        for i,r in enumerate(late,1):
            lines.append(f"\n{i}. {title(r['mid'],r['name'])} | до endDate {r['minutes']:.1f} мин | объём {volume(markets[r['mid']]):,.2f} USD.")
            lines.append(f"  Taker: купить {cents(r['ask'])}; комиссия {cents(r['cost']-r['ask'])}; себестоимость {cents(r['cost'])}; при выплате 1 USD доходность {r['win']:+.3f}%, при проигрыше -100%; минимальная вероятность безубыточности {r['cost']*100:.3f}%.")
            if r["maker"] is not None:
                p=r["maker"];lines.append(f"  Maker: купить {cents(p)}, комиссия 0%; условная доходность при победе {(1-p)/p*100:.3f}%; безубыточная вероятность {p*100:.3f}%; исполнение неизвестно.")
            lines.append(f"  Доступно по Ask {r['depth']} контрактов. Проверить фактический результат и правила: {markets[r['mid']].get('description','')}")
        (out/"late_entry.txt").write_text("\n".join(lines),encoding="utf-8")
        # Related-market momentum discrepancies, no asserted causality.
        pairs={};entries=[]
        for mid,m in markets.items():
            ts,ns=token_ids(m),names(m)
            mapping=dict(zip((str(n).casefold() for n in ns),ts))
            if set(mapping)=={"yes","no"} and mapping["yes"] in active and mapping["no"] in active:
                pairs[mid]=(mapping["yes"],mapping["no"])
                entries.extend((m,pairs[mid],e) for e in (m.get("events") or [{}]))
        lag=[]
        for a,ap,b,bp in implication_pairs(entries):
            for w in (5,15,60):
                x=active[ap[0]][2][w];y=active[bp[0]][2][w]
                if x and y:
                    gap=abs(x["trend"]-y["trend"])
                    if gap>=5:
                        lag.append((gap,w,a,b,x["trend"],y["trend"]))
        lag.sort(key=lambda x:x[0],reverse=True)
        text=["ЗАПАЗДЫВАНИЕ — расхождение движения связанных котировок, не доказательство задержки трансляции."]
        for gap,w,a,b,x,y in lag:
            text.append(f"\n{w} мин | расхождение {gap:.2f} п.п. | {a.get('question')} {x:+.2f} / {b.get('question')} {y:+.2f}\n{link(a)} | {link(b)}\nПравила A: {a.get('description','')}\nПравила B: {b.get('description','')}")
        (out/"lag_review.txt").write_text("\n".join(text),encoding="utf-8")
        back.sort(key=lambda x:x[2]["pnl"],reverse=True)
        lines=["PAPER REPLAY — одна условная акция, один цикл за раз, последующее пересечение лимитной цены в снимках; очередь и реальные исполнения неизвестны.",
               "Незавершённые позиции оценены по наблюдаемому Bid; комиссии экстренного выхода не учтены. Не результат реальной торговли."]
        for m,n,r in back:
            lines.append(f"{m.get('question')} — {n} | попыток {r['cycles']}; наблюдаемое пересечение покупки {r['filled']}; обе стороны {r['closed']}; незакрытых циклов {r['open']}; условный P/L {r['pnl']:+.4f} USD.")
        # Late-entry evaluation only with explicit resolved metadata, no
        # extrapolation from unresolved prices.
        resolved=dict(c.execute("SELECT token,payout FROM settlements"))
        wins=losses=0;pnl=0.
        for t,payout in resolved.items():
            qualifying=[r for r in history.get(t,[]) if r[2]>=.95]
            if qualifying:
                wins+=payout==1;losses+=payout==0;pnl+=payout-qualifying[0][2]
        lines.append(f"\nИсторические покупки при Ask >=95¢ с явно разрешённым UMA исходом: {wins+losses}; побед {wins}; проигрышей {losses}; валовой условный P/L {pnl:+.4f} USD. Здесь нет проверки срока и комиссий, это диагностический тест.")
        (out/"paper_replay.txt").write_text("\n".join(lines),encoding="utf-8")
        if stats:
            c.executemany("INSERT OR REPLACE INTO signals VALUES (?,?,?)",[(data["finished_at"],k,v) for k,v in stats.items() if isinstance(v,int) and not isinstance(v,bool)])
            c.commit()
        return dict(sqlite_quotes=inserted,history_tokens=len(history),dynamic_markets=len(mm),
                    late_watch=len(late),lag_watch=len(lag),paper_replay_tokens=len(back),
                    resolved_replay=wins+losses)
    finally:
        c.close()
