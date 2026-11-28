"""Read-only arbitrage scanner; no trading actions."""
import json
import time
import threading
from queue import Queue, Empty, Full
from collections import defaultdict, deque
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from decimal import Decimal as D, ROUND_DOWN
from pathlib import Path
from collector import ZONE, token_ids, get_books, cache_markets, tradable_tokens, utc_now
from analyzer import specs, names, end, levels, fee, num, volume, link, stamp
from dynamics import database, ingest
from market_status import market_open, is_game
from report_layout import FILES, OLD_PUBLIC, technical_dir
from cycle_timing import CycleTimer, duration, local_time
from gamma_live import FAST_SECONDS, HEAD_SECONDS, FULL_SECONDS, pack, recent_markets, load_cache, save_cache, merge
from collector import collect_markets, save_snapshot, GAMMA, CLOB, session, throttle, event_meta
from arb_sync import pack_batches, edge, net_terms, joint_fresh, same_request, receipt_gap
from collections import Counter
from live import RealtimeFeed

ZERO=D(0)
BUDGET=D(100)
STEP=D("0.01")
MAX_AGE=30
PUBLISH_SECONDS=1
REPORT_LIMIT=10
METADATA_TTL=180
HISTORY_SECONDS=3600


def quantity(x):
    return max(ZERO,x).quantize(STEP,rounding=ROUND_DOWN)


def money(x):
    return f"{x:.4f} USD"


def price(x):
    return f"{x*100:.3f}".rstrip("0").rstrip(".")+"¢"


def now_utc():
    return datetime.now(timezone.utc)


def fresh(wrapper, now):
    t=stamp(wrapper.get("received_at"))
    return t is not None and 0<=(now-t).total_seconds()<=MAX_AGE


def active(m,now):
    return market_open(m,now,end(m))


def fingerprint(wrapper,sides=("asks","bids")):
    b=wrapper.get("book",{})
    return (tuple((side,tuple(levels(b,side))) for side in sides),num(b.get("min_order_size")),num(b.get("tick_size")))


def basket(spec,books,markets,budget=None):
    kind,legs,payout,direction,review=spec
    side="asks" if direction=="Buy" else "bids"
    ladders=[];mins=[]
    for mid,t,_ in legs:
        b=books.get(t,{}).get("book",{})
        lv=levels(b,side);mn=num(b.get("min_order_size"))
        if not lv or mn is None or mn<=0:
            return None
        ladders.append(lv);mins.append(mn)
    ix=[0]*len(legs);left=[lv[0][1] for lv in ladders]
    qtotal=cap=profit=fees=ZERO
    orders=[defaultdict(lambda:ZERO) for _ in legs]
    while all(i<len(lv) for i,lv in zip(ix,ladders)):
        ps=[lv[i][0] for i,lv in zip(ix,ladders)]
        fs=[fee(markets[m],p) for (m,_,_),p in zip(legs,ps)]
        if any(f is None for f in fs):
            return None
        commission=sum(fs)
        c,margin=net_terms(direction,payout,sum(ps),commission)
        if c<=0 or margin<=0:
            break
        # An untradeable sub-cent fragment must not hide deeper liquidity.
        tiny=[j for j,v in enumerate(left) if v<STEP]
        if tiny:
            for j in tiny:
                ix[j]+=1
                if ix[j]<len(ladders[j]):
                    left[j]=ladders[j][ix[j]][1]
            continue
        q=quantity(min(left) if budget is None else min(min(left),(budget-cap)/c))
        if q<=0:
            break
        qtotal+=q;cap+=q*c;profit+=q*margin;fees+=q*commission
        for j,p in enumerate(ps):
            orders[j][p]+=q;left[j]-=q
            if left[j]<STEP:
                ix[j]+=1
                if ix[j]<len(ladders[j]):
                    left[j]=ladders[j][ix[j]][1]
    if qtotal<max(mins) or profit<=0 or cap<=0:
        return None
    lines=[]
    if direction=="Sell":
        lines.append(f"  Предварительно создать через Split {qtotal} полных наборов; обеспечение {money(cap)}.")
    verb="Купить" if direction=="Buy" else "Продать"
    for (mid,_,name),order in zip(legs,orders):
        for p,q in order.items():
            lines.append(f"  {verb} {q} × {name} по {price(p)} | {markets[mid].get('question')} | {link(markets[mid])}")
    return dict(profit=profit,capital=cap,fees=fees,roi=profit/cap*100,lines=lines,
                sides={t:(side,) for _,t,_ in legs},
                title=kind+" — "+" / ".join(dict.fromkeys(str(markets[m].get("question")) for m,_,_ in legs)),
                ids=tuple(dict.fromkeys(m for m,_,_ in legs)),tokens=tuple(t for _,t,_ in legs),review=review)


class Research:
    def __init__(self,out):
        self.out=Path(out);self.out.mkdir(parents=True,exist_ok=True)
        self.tech=technical_dir(self.out)
        self.data=None;self.books={};self.hist=defaultdict(deque)
        self.reverse=defaultdict(set);self.by_token={}
        self.last_publish=0
        self.verify_pool=ThreadPoolExecutor(max_workers=4)
        self.verifying={};self.confirmed={};self.near={};self.arb_stats=Counter()
        self.checked=set();self.candidates=set();self.verified=set();self.gone=set()
        self.verification_log=deque(maxlen=200)
        self.outcomes={};self.cycle_received=set();self.cycle_active=False;self.cycle_complete=False;self.cycle_number=0
        self.deferred={}
        self.priority_cursor=0;self.priority_books={}
        self.edge_cache={};self.feed=None;self.ws_candidates=set();self.ws_resolved=set();self.ws_received=0
        self.ws_history_at={};self.ws_lag=deque(maxlen=2000);self.ws_verified_at={}
        self.status="Первичная загрузка"
        self.last_count=0;self.last_rows=([],);self.last_diag=None;self.last_report_at=None
        self._load_history()

    def _load_history(self):
        c=database(self.tech/"research.sqlite3")
        try:
            cutoff=time.time()-HISTORY_SECONDS
            for t,*r in c.execute("SELECT token,ts,bid,ask,bid_size,ask_size,volume FROM quotes WHERE ts>=? ORDER BY token,ts",(cutoff,)):
                self.hist[t].append(tuple(r))
        finally:
            c.close()

    def configure(self,data,force=False):
        old=self.data
        # Prefer the newest full event state over nested/stale market metadata.
        for mid,m in data["markets"].items():
            related=[]
            for e in m.get("events") or []:
                current=data["events"].get(str(e.get("id")),{})
                related.append({**e,**current} if str(current.get("updatedAt") or "")>=str(e.get("updatedAt") or "") else {**current,**e})
            if related:
                data["markets"][mid]={**m,"events":related}
        # Price-only metadata (volume etc.) may change every request. Rebuild
        # logical structures only if a relevant market or group changes.
        def signature(m):
            return tuple(str(m.get(k)) for k in ("question","description","resolutionSource","endDate","closed",
                "acceptingOrders","archived","outcomes","clobTokenIds","negRisk","negRiskMarketID","feesEnabled",
                "feeSchedule","sportsMarketType","gameId","line","groupItemTitle","slug"))+(
                tuple((str(e.get("id")),str(e.get("endDate")),str(e.get("slug")),str(e.get("ended"))) for e in m.get("events") or []),)
        same_day=old is not None and old["date"]==data["date"]
        same=same_day and old["markets"].keys()==data["markets"].keys() and old["event_market_ids"]==data["event_market_ids"] and all(
            signature(m)==signature(old["markets"][mid]) for mid,m in data["markets"].items()) and all(
            tuple(e.get(k) for k in ("negRisk","negRiskAugmented","negRiskMarketID","title"))==
            tuple(old["events"].get(eid,{}).get(k) for k in ("negRisk","negRiskAugmented","negRiskMarketID","title")) for eid,e in data["events"].items())
        self.data=data
        if same and not force:
            return
        retained=dict(self.books) if same_day else {}
        self.books={}
        self.confirmed.clear();self.near.clear();self.priority_books.clear()
        self.outcomes.clear();self.checked.clear();self.candidates.clear();self.verified.clear();self.gone.clear();self.arb_stats.clear();self.deferred.clear()
        self.cycle_received.clear();self.cycle_active=False;self.cycle_complete=False
        self.reverse.clear();self.by_token.clear();self.edge_cache.clear();self.ws_candidates.clear();self.ws_verified_at.clear()
        if not same_day:
            self.ws_resolved.clear();self.ws_history_at.clear()
        now=now_utc();markets=data["markets"]
        self.specs=list(specs(data,now))
        for i,s in enumerate(self.specs):
            for _,t,_ in s[1]:
                self.reverse[t].add(i)
        for mid,m in markets.items():
            if active(m,now):
                for t,n in zip(token_ids(m),names(m)):
                    self.by_token[t]=(mid,n)
        self.generation=getattr(self,"generation",0)+1
        self.status="Сканирование текущих котировок"
        # Preserve only current books for still-active tokens; recompute with
        # new fees/rules without manufacturing newer timestamps.
        self.update({t:w for t,w in retained.items() if t in self.by_token and fresh(w,now)})
        self.publish(force=True)

    def assess(self,i,final=False,stream=False):
        s=self.specs[i];markets=self.data["markets"]
        ts=[t for _,t,_ in s[1]]
        now=now_utc()
        if any(t in self.ws_resolved for t in ts) or not all(active(markets[mid],now) for mid,_,_ in s[1]):
            self.outcomes[i]="рынок закрыт/истёк";self.near.pop(i,None);return
        if not all(t in self.books and (stream or not self.cycle_active or t in self.cycle_received) for t in ts):
            if final:
                self.outcomes[i]="нет стаканов в текущем проходе"
            return
        # The screening observation is allowed to be old; it cannot appear
        # in TXT without a new joint request. This prevents local CPU lag
        # from silently dropping potential arbitrage from the scan.
        if not stream:
            self.checked.add(i)
        value,reason=edge(s,self.books,markets,self.edge_cache)
        if value is not None and value>=D("-.01"):
            self.near[i]=value
        else:
            self.near.pop(i,None)
        if value is None or value<=0:
            if not stream:
                self.outcomes[i]=reason
            return
        # Both HTTP and WS use the same positive top-of-book screen.
        # Full depth, order minimum and net profit are calculated only
        # on the jointly refreshed books, not twice on different inputs.
        if stream:
            self.ws_candidates.add(i)
            if time.monotonic()-self.ws_verified_at.get(i,0)<.3:
                return
            self.ws_verified_at[i]=time.monotonic()
        else:
            self.outcomes[i]="положительный кандидат"
            self.candidates.add(i)
        self.schedule_verify(i,s)

    def update(self,received,missing=(),stream=False):
        if not self.data:
            return
        dirty=set()
        markets=self.data["markets"]
        accepted={}
        def invalidate(t):
            if t in self.by_token:
                mid,_=self.by_token[t]
                for side in ("asks","bids"):
                    self.edge_cache.pop((mid,t,side),None)
            dirty.update(self.reverse.get(t,()))
        for t in missing:
            if not stream:
                self.cycle_received.discard(t)
            current=self.books.get(t,{})
            if stream and current.get("source")!="ws" and t not in self.ws_resolved:
                continue
            if not stream and current.get("source")=="ws" and fresh(current,now_utc()) and t not in self.ws_resolved:
                continue
            self.books.pop(t,None)
            invalidate(t)
        for t,w in received.items():
            if t in self.ws_resolved or t not in self.by_token:
                continue
            if not stream and self.cycle_active:
                self.cycle_received.add(t)
            previous=self.books.get(t,{})
            old_time=stamp(previous.get("book",{}).get("timestamp"))
            new_time=stamp(w.get("book",{}).get("timestamp"))
            # Never overwrite a newer WS change with an older HTTP response.
            if old_time and new_time and new_time<old_time:
                if not stream:
                    dirty.update(self.reverse.get(t,()))
                continue
            if stream:
                mid,_=self.by_token[t];m=markets[mid]
                old_book=previous.get("book",{})
                b=dict(w["book"])
                for key,meta in (("min_order_size","orderMinSize"),("tick_size","orderPriceMinTickSize")):
                    if b.get(key) is None:
                        b[key]=old_book.get(key) or m.get(meta)
                w={**w,"book":b}
                self.ws_received+=1
                receipt=stamp(w["received_at"])
                if receipt:
                    self.ws_lag.append(max(0,(now_utc()-receipt).total_seconds()*1000))
            self.books[t]=w;accepted[t]=w;invalidate(t)
        received=accepted
        # Arbitrage first: expensive historical analysis cannot prevent a
        # prompt candidate recheck after receiving the relevant books.
        for i in dirty:
            self.assess(i,stream=stream)
        self.harvest_verify()
        # Publish freshly verified opportunities before optional history work.
        self.publish()
        now=now_utc()
        for t,w in received.items():
            if t not in self.by_token or not fresh(w,now):
                continue
            mid,n=self.by_token[t];m=markets[mid]
            if not active(m,now):
                continue
            b=w["book"];a,d=levels(b,"asks"),levels(b,"bids")
            if a and d and d[0][0]<a[0][0]:
                ts=stamp(w["received_at"]).timestamp()
                h=self.hist[t]
                if not h or ts-h[-1][0]>=(1 if stream else .000001):
                    h.append((ts,float(d[0][0]),float(a[0][0]),float(d[0][1]),float(a[0][1]),float(volume(m))))
                while h and now.timestamp()-h[0][0]>HISTORY_SECONDS:
                    h.popleft()
        self.harvest_verify()
        self.publish()

    def finish_coverage(self):
        for i in range(len(self.specs)):
            if i not in self.outcomes:
                self.assess(i,final=True)
        self.cycle_active=False;self.cycle_complete=True

    def schedule_verify(self,i,spec):
        key=(self.generation,i)
        if key in self.verifying or key in self.deferred:
            return
        tokens=list(dict.fromkeys(t for _,t,_ in spec[1]))
        if len(tokens)>100:
            self.arb_stats["связка больше 100 токенов"]+=1
            return
        # Bound outstanding work so a burst cannot queue stale opportunities.
        if len(self.verifying)>=16:
            self.deferred[key]=spec
            self.arb_stats["перепроверка поставлена в очередь"]+=1
            return
        self.verifying[key]=self.verify_pool.submit(get_books,tokens,workers=1)
        self.arb_stats["запрошена перепроверка"]+=1

    def harvest_verify(self,wait=False):
        while True:
            self._harvest_verify_batch(wait)
            if not wait or not (self.verifying or self.deferred):
                break

    def _harvest_verify_batch(self,wait=False):
        for key,future in list(self.verifying.items()):
            if not wait and not future.done():
                continue
            self.verifying.pop(key,None)
            gen,i=key
            if gen!=self.generation:
                continue
            try:
                books,missing,errors=future.result()
            except Exception as exc:
                self.arb_stats["ошибка перепроверки: "+type(exc).__name__+": "+str(exc)[:180]]+=1
                self.confirmed.pop(i,None)
                continue
            s=self.specs[i];tokens=[t for _,t,_ in s[1]]
            now=now_utc()
            if missing or errors or not joint_fresh(books,tokens,now,MAX_AGE):
                self.arb_stats["неполная совместная перепроверка"]+=1
                self.confirmed.pop(i,None)
                continue
            r=basket(s,books,self.data["markets"])
            self.verification_log.append({"kind":s[0],"legs":[{"market":mid,"token":t,"outcome":name} for mid,t,name in s[1]],
                                          "direction":s[3],"received_at":utc_now(),"positive_after_recheck":bool(r),
                                          "books":books})
            if not r:
                self.gone.add(i);self.arb_stats["исчезла при перепроверке"]+=1
                self.confirmed.pop(i,None)
                continue
            r["lines"].append("  Все части перепроверены одним запросом в "+stamp(books[tokens[0]]["received_at"]).astimezone(ZONE).strftime("%H:%M:%S")+" DE; исполнение не гарантировано.")
            self.verified.add(i)
            # Dedicated verification is a separate observation; keep it until
            # an updated book invalidates the prices or 30 seconds elapse.
            self.confirmed[i]=(r,books)
            self.arb_stats["подтверждена совместным запросом"]+=1
        while self.deferred and len(self.verifying)<16:
            key=next(iter(self.deferred));spec=self.deferred.pop(key)
            if key[0]==self.generation:
                self.schedule_verify(key[1],spec)

    def confirmed_valid(self,r,books,now):
        if any(t in self.ws_resolved for t in r["tokens"]) or not all(active(self.data["markets"][m],now) for m in r["ids"]):
            return False
        for t in r["tokens"]:
            w=books.get(t,{})
            if not fresh(w,now):
                return False
            latest=self.books.get(t)
            if latest and stamp(latest.get("requested_at")) and stamp(w.get("requested_at")) and stamp(latest["requested_at"])>stamp(w["requested_at"]) and fingerprint(latest,r.get("sides",{}).get(t,("asks","bids")))!=fingerprint(w,r.get("sides",{}).get(t,("asks","bids"))):
                return False
            # An explicitly missing token is not safe to display.
            if t not in self.books:
                return False
        return True

    def reset_stats(self):
        self.arb_stats.clear();self.checked.clear();self.candidates.clear();self.verified.clear();self.gone.clear()
        self.verification_log.clear();self.outcomes.clear();self.cycle_received.clear();self.priority_books.clear();self.ws_candidates.clear()
        self.cycle_number+=1;self.cycle_active=True;self.cycle_complete=False

    def diagnostics(self,now=None):
        now=now or now_utc()
        stream=self.feed.stats() if self.feed else {}
        stream.update(processed=self.ws_received,candidates=len(self.ws_candidates),lag_p95_ms=round(sorted(self.ws_lag)[int(.95*(len(self.ws_lag)-1))],2) if self.ws_lag else None)
        return dict(websocket=stream,cycle=self.cycle_number,complete=self.cycle_complete,structures=len(self.specs),
                    assessed=len(self.outcomes),checked=len(self.checked),
                    not_yet_assessed=len(self.specs)-len(self.outcomes),
                    candidates=len(self.candidates),confirmed=len(self.verified),
                    disappeared=len(self.gone),currently_valid_basic=sum(self.confirmed_valid(r,b,now) for r,b in self.confirmed.values()),
                    families=dict(Counter(s[0] for s in self.specs)),
                    checked_families=dict(Counter(self.specs[i][0] for i in self.checked)),
                    candidate_families=dict(Counter(self.specs[i][0] for i in self.candidates)),
                    priority_books=len(self.priority_books),
                     reasons=dict(Counter(self.outcomes.values())),verification_events=dict(self.arb_stats))

    def batches(self):
        now=now_utc()
        markets={mid:m for mid,m in self.data["markets"].items() if active(m,now)}
        # Near-arbitrage contracts first; preserve coverage of every other market.
        priority=[];related=[]
        for i,_ in sorted(self.near.items(),key=lambda x:-x[1])[:250]:
            mids=list(dict.fromkeys(mid for mid,_,_ in self.specs[i][1]))
            priority.extend(mids)
            related.append(mids)
        return pack_batches(markets,priority,related=related)

    def refresh_near(self,max_tokens=200):
        """Rotating extra joint observation, without reducing the full scan."""
        if not self.near or not self.data:
            return
        now=now_utc();markets=self.data["markets"]
        ranked=sorted(self.near,key=lambda i:(-self.near[i],i))
        start=self.priority_cursor%len(ranked)
        ranked=ranked[start:]+ranked[:start]
        selected=set();batches=[];current=[]
        inspected=0
        for i in ranked:
            inspected+=1
            legs=self.specs[i][1]
            if not all(active(markets[mid],now) for mid,_,_ in legs):
                continue
            tokens=list(dict.fromkeys(t for _,t,_ in legs))
            if len(tokens)>100 or set(tokens)<=selected:
                continue
            if len(selected|set(tokens))>max_tokens:
                break
            if len(set(current)|set(tokens))>100:
                batches.append(current);current=[]
            current=list(dict.fromkeys(current+tokens));selected.update(tokens)
        if current:
            batches.append(current)
        self.priority_cursor+=max(1,inspected)
        for batch in batches:
            try:
                books,missing,errors=get_books(batch,workers=1)
            except (OSError,ValueError,RuntimeError) as exc:
                self.arb_stats["ошибка приоритетного запроса: "+type(exc).__name__]+=1
                continue
            self.priority_books.update(books)
            self.update(books,missing)
        self.harvest_verify(wait=True)

    def valid(self,r,now):
        if not all(t in self.books and t not in self.ws_resolved and fresh(self.books[t],now) for t in r["tokens"]):
            return False
        if not all(active(self.data["markets"][mid],now) for mid in r["ids"]):
            return False
        return True

    def volume24(self,r):
        values=[num(self.data["markets"][m].get("volume24hr")) for m in r["ids"]]
        return min(values) if values and all(v is not None and v>=0 for v in values) else None

    def top_rows(self,rows):
        # Keep the best variant per market set, ranked by 24-hour volume.
        unique={}
        for r in rows:
            key=tuple(sorted(set(r["ids"])))
            if not key:
                continue
            old=unique.get(key)
            score=lambda x: (x["profit"],x["roi"],x["title"])
            if old is None or score(r)>score(old):
                unique[key]=r
        return sorted(unique.values(),key=lambda r:(self.volume24(r) is None,-(self.volume24(r) or ZERO),tuple(sorted(set(r["ids"]))),r["title"]))[:REPORT_LIMIT]



    def render(self,title,rows,now,extra=""):
        lines=[title,f"Обновлено: {now.astimezone(ZONE):%d.%m.%Y %H:%M:%S} DE | {self.status}",
               f"Taker. TOP-{REPORT_LIMIT} по объёму 24 ч; Показано: {len(rows)}/{REPORT_LIMIT}. Без фиксированного лимита капитала.",
               "Комиссии оценены по feeSchedule; округление, сеть и изменение цен при исполнении не учтены. Одновременное исполнение не гарантировано.",
               f"Котировки старше {MAX_AGE} секунд исключаются. Метаданные обновляются отдельно; правила и статус нужно проверить.",extra]
        for i,r in enumerate(rows,1):
            mids=r["ids"];m=self.data["markets"]
            vol=self.volume24(r)
            vol_text=money(vol) if vol is not None else "неизвестен"
            ends=[end(m[x]) for x in mids]
            et=min(ends).astimezone(ZONE).strftime("%d.%m %H:%M") if ends and all(ends) else "неизвестно"
            lines.append(f"\n{i}. [AUTO — АВТОМАТИЧЕСКАЯ ПРОВЕРКА] {r['title']} | прибыль {money(r['profit'])} | ROI {r['roi']:+.3f}%")
            timing="спортивный рынок: endDate может быть началом матча" if any(is_game(m[x]) for x in mids) else f"endDate {et} DE"
            lines.append(f"  Капитал {money(r['capital'])}; комиссия {money(r['fees'])}; объём за 24 ч {vol_text}; {timing}.")
            lines.extend(r["lines"])
        if not rows:
            lines.append("\nПоложительных рассчитанных сценариев нет.")
        return "\n".join(lines)+"\n"


    def publish(self,force=False,now=None,diag=None,rows_override=None):
        if not force and time.monotonic()-self.last_publish<(.25 if self.feed else PUBLISH_SECONDS):
            return
        now=now or now_utc()
        if self.data:
            if rows_override is None:
                arb=self.top_rows([r for r,b in self.confirmed.values() if self.confirmed_valid(r,b,now) and not r["review"]])
            else:
                arb,=rows_override
            diag=diag if diag is not None else self.diagnostics(now)
            self.last_rows=(arb,);self.last_diag=diag;self.last_report_at=now.isoformat()
            texts=(self.render("ВНУТРИРЫНОЧНЫЙ АРБИТРАЖ",arb,now,
                               "AUTO — полный набор одного рынка, совместно перепроверенные котировки.\n"+
                               "Диагностика цикла: "+json.dumps(diag,ensure_ascii=False)),)
            self.last_count=len(arb)
        else:
            texts=(f"ВНУТРИРЫНОЧНЫЙ АРБИТРАЖ\n{self.status}\nОбновлено: {now.astimezone(ZONE):%d.%m.%Y %H:%M:%S}\n",)
        for name,body in zip(FILES,texts):
            p=self.out/name;tmp=p.with_suffix(".tmp")
            try:
                tmp.write_text(body,encoding="utf-8-sig");tmp.replace(p)
            except PermissionError:
                # A Windows editor may temporarily lock a report. Retry next tick.
                print(f"Файл занят: {p.name}; обновление повторится.",flush=True)
        self.last_publish=time.monotonic()

    def persist(self,diag=None):
        if not self.data:
            return
        d={**self.data,"books":self.books,"finished_at":self.last_report_at or utc_now()}
        diag=diag if diag is not None else self.last_diag or self.diagnostics()
        c=database(self.tech/"research.sqlite3")
        try:
            ingest(c,d)
            cutoff=time.time()-120
            c.executemany("INSERT OR REPLACE INTO quotes VALUES (?,?,?,?,?,?,?)",((t,*row) for t,h in self.hist.items() for row in h if row[0]>=cutoff))
            c.execute("DELETE FROM quotes WHERE ts<?",(time.time()-HISTORY_SECONDS*24,))
            c.execute("DELETE FROM quotes WHERE rowid IN (SELECT rowid FROM quotes ORDER BY ts DESC LIMIT -1 OFFSET 250000)")
            c.commit()
        finally:
            c.close()
        (self.tech/"arbitrage_diagnostics.json").write_text(json.dumps(diag,ensure_ascii=False,indent=2),encoding="utf-8")
        (self.tech/"summary.json").write_text(json.dumps({"date":d["date"],"finished_at":d["finished_at"],
              "books":len(self.books),"signals":self.last_count,"mode":"Taker intra-market arbitrage","arbitrage":diag},ensure_ascii=False),encoding="utf-8")
        # Keep the existing workflow history path available for compatibility.
        (self.tech/"history.json").write_text(json.dumps({"date":d["date"],"samples":{}},separators=(",",":")),encoding="utf-8")

    def close(self):
        if self.feed:
            self.feed.close()
        self.verify_pool.shutdown(wait=False,cancel_futures=True)


def drain_feed(r):
    if not r.feed:
        return
    received,lost,resolved=r.feed.drain()
    r.ws_resolved.update(resolved)
    if received or lost or resolved:
        r.update(received,lost|resolved,stream=True)
    else:
        r.harvest_verify();r.publish()


def collect_parallel(r,ordered,batches,on_batch):
    """The owner thread processes WS updates during the HTTP sweep."""
    if not r.feed or not r.feed.limit:
        return get_books(ordered,on_batch=on_batch,batches=batches)
    inbox=Queue(maxsize=12);cancel=threading.Event()
    def enqueue(b,m):
        while not cancel.is_set():
            try:
                inbox.put((b,m),timeout=.1);return
            except Full:
                continue
        raise RuntimeError("HTTP consumer stopped")
    with ThreadPoolExecutor(max_workers=1) as pool:
        future=pool.submit(get_books,ordered,on_batch=enqueue,batches=batches)
        try:
            while not future.done() or not inbox.empty():
                drain_feed(r)
                try:
                    b,m=inbox.get(timeout=.02)
                except Empty:
                    continue
                on_batch(b,m)
            drain_feed(r)
            return future.result()
        finally:
            cancel.set()


def scan_cycle(r,timer):
    """Same market pass and same report calculations for local and CI."""
    if r.feed:
        r.feed.choose(r)
    batches=r.batches()
    ordered=[t for b in batches for t in b]
    r.reset_stats()
    r.status=f"Цикл #{r.cycle_number}: сканирование 0/{len(ordered)}"
    r.publish(force=True)
    timer.begin(len(ordered))
    received_count=missing_count=0
    started=utc_now()
    def on_batch(books,missing):
        nonlocal received_count,missing_count
        received_count+=len(books);missing_count+=len(missing)
        r.status=f"Цикл #{r.cycle_number}: сканирование {received_count+missing_count}/{len(ordered)} (получено {received_count})"
        r.update(books,missing)
        timer.progress(received_count+missing_count,received_count)
    try:
        books,missing,errors=collect_parallel(r,ordered,batches,on_batch)
        r.finish_coverage()
        drain_feed(r)
        r.harvest_verify(wait=True)
        r.refresh_near()
        drain_feed(r);r.harvest_verify(wait=True)
        r.status=f"Цикл #{r.cycle_number} завершён: {len(books)}/{len(ordered)} стаканов"
        if getattr(r,"freeze_reports",False):
            r.status+=" | Зафиксированный снимок: до следующего запуска котировки не обновляются"
        now=now_utc();diag=r.diagnostics(now)
        r.publish(force=True,now=now,diag=diag)
        timer.finish(len(books),len(missing),r.last_count,success=not errors)
        print(f"  Арбитраж: учтено {diag['assessed']}/{diag['structures']}, цены проверены {diag['checked']} | кандидатов {diag['candidates']} | совместно подтверждено {diag['confirmed']} | исчезло {diag['disappeared']} | актуально сейчас {diag['currently_valid_basic']}",flush=True)
        print("  Причины (уникальные комбинации): "+json.dumps(diag["reasons"],ensure_ascii=False),flush=True)
        print("  Перепроверки: "+json.dumps(diag["verification_events"],ensure_ascii=False),flush=True)
        return books,missing,errors,started
    except BaseException:
        r.cycle_active=False;r.cycle_complete=False
        timer.finish(received_count,missing_count,0,success=False)
        raise


def save_cycle_snapshot(r,output,result,compact=True):
    books,missing,errors,started=result
    data=r.data
    requested=set(books)|set(missing)
    all_tokens={t for m in data["markets"].values() for t in token_ids(m)}
    # Preserve the sweep and the exact book differences seen by the report.
    # This avoids comparing a mixed live analysis with an earlier HTTP-only snapshot.
    overrides={t:w for t,w in r.books.items() if books.get(t)!=w}
    def serialize(rows):
        return [{k:(str(v) if isinstance(v,D) else v) for k,v in x.items()} for x in rows]
    selected={t for rows in r.last_rows for row in rows for t in row["tokens"]}
    snapshot={**data,"schema":1,"timezone":str(ZONE),"started_at":started,"finished_at":r.last_report_at,
              "books":books,"missing_books":missing,"book_errors":errors,
              "skipped_books":sorted(all_tokens-requested),"requested_token_count":len(requested),
              "timings":{},"arbitrage":r.last_diag,"final_book_overrides":overrides,
              "final_book_removed":sorted(set(books)-set(r.books)),
              "final_reports":{name:serialize(rows) for name,rows in zip(FILES,r.last_rows)},
              "final_history":{t:list(r.hist[t]) for t in selected},
              "resolved_tokens":sorted(r.ws_resolved),
              "verified_arbitrage_books":[{"spec":i,"books":b} for i,(_,b) in r.confirmed.items()],
              "verification_log":list(r.verification_log),"priority_books":r.priority_books}
    save_snapshot(Path(output),snapshot,compact)


def snapshot_reports(data,out,compact=False):
    """Compatibility helper, using the same single-cycle implementation."""
    r=Research(out)
    try:
        r.configure(data);r.feed=RealtimeFeed()
        result=scan_cycle(r,CycleTimer())
        r.persist()
        save_cycle_snapshot(r,Path(out).parent,result,compact)
    finally:
        r.close()


WATCH_INTERVAL=1.0
WATCH_METADATA_SECONDS=10.0


def watch_request(url,payload=None):
    """Single bounded public read; do not retry an obsolete watch observation."""
    throttle("books" if url==CLOB else "events" if "/events/" in url else "markets")
    with session().request("GET" if payload is None else "POST",url,json=payload,timeout=(3,5)) as response:
        response.raise_for_status()
        return response.json()


def watch_books(tokens):
    tokens=list(dict.fromkeys(tokens))
    books={}
    for i in range(0,len(tokens),100):
        batch=tokens[i:i+100];started=utc_now()
        rows=watch_request(CLOB,[{"token_id":t} for t in batch])
        received=utc_now()
        if not isinstance(rows,list):
            raise ValueError("Unexpected watch book response")
        books.update({str(b.get("asset_id")):{"requested_at":started,"received_at":received,"book":b}
                      for b in rows if isinstance(b,dict) and str(b.get("asset_id")) in batch})
    return books


def watch_metadata(r,mids,pool):
    """Read only the already displayed markets and their events."""
    markets=r.data["markets"]
    mids=set(mids)
    eids={str(e["id"]) for mid in mids for e in markets[mid].get("events") or [] if e.get("id") is not None}
    jobs={("market",mid):pool.submit(watch_request,f"{GAMMA}/markets/{mid}") for mid in mids}
    jobs.update({("event",eid):pool.submit(watch_request,f"{GAMMA}/events/{eid}") for eid in eids})
    unavailable=set();changed=set()
    rules=("question","description","resolutionSource","endDate","clobTokenIds","outcomes","negRisk","negRiskMarketID","feeSchedule","feesEnabled")
    for (kind,key),future in jobs.items():
        try:
            item=future.result()
            if not isinstance(item,dict) or str(item.get("id"))!=key:
                raise ValueError("Unexpected market/event metadata")
        except Exception:
            if kind=="market":
                unavailable.add(key)
            else:
                unavailable.update(mid for mid in mids if any(str(e.get("id"))==key for e in markets[mid].get("events") or []))
            continue
        if kind=="event":
            previous=r.data["events"].get(key,{})
            if any(k in item and k in previous and item[k]!=previous[k] for k in ("negRisk","negRiskAugmented","negRiskMarketID")):
                changed.update(mid for mid in mids if any(str(e.get("id"))==key for e in markets[mid].get("events") or []))
            if item.get("markets") is not None and key in r.data["event_market_ids"]:
                old=set(r.data["event_market_ids"][key]);new={str(m["id"]) for m in item["markets"] if m.get("id") is not None}
                if old!=new:
                    changed.update(mid for mid in mids if any(str(e.get("id"))==key for e in markets[mid].get("events") or []))
            r.data["events"][key]={**previous,**event_meta(item)}
        else:
            previous=markets[key]
            if any(k in item and k in previous and item[k]!=previous[k] for k in rules):
                changed.add(key)
            # Do not let a market endpoint's abbreviated event overwrite the
            # dedicated event endpoint. Preserve the selected event identities.
            markets[key]={**previous,**{k:v for k,v in item.items() if k!="events"}}
    for mid in mids:
        m=markets[mid]
        m["events"]=[{**e,**r.data["events"].get(str(e.get("id")),{})} for e in m.get("events") or []]
    return unavailable,changed


class WatchList:
    """Fixed membership from the last complete report, refreshed independently."""
    def __init__(self,r):
        self.r=r;self.entries=[];self.removed=0;self.rounds=0
        self.original_diag=dict(r.last_diag or {})
        self.last_meta=0;self.unavailable=set()
        basic={id(row):i for i,(row,_) in r.confirmed.items()}
        for row in r.last_rows[0]:
            if id(row) not in basic:
                continue
            index=basic[id(row)]
            mids=tuple(row["ids"]);tokens=tuple(row["tokens"])
            self.entries.append(dict(index=index,row=row,mids=mids,model_mids=mids,tokens=tokens))
        self.pool=ThreadPoolExecutor(max_workers=12)
        self.initial=len(self.entries)

    def close(self):
        self.pool.shutdown(wait=True,cancel_futures=True)

    def remove(self,entry):
        self.entries.remove(entry);self.removed+=1

    def refresh(self):
        r=self.r;markets=r.data["markets"]
        if not self.entries:
            return
        clock=time.monotonic()
        if not self.last_meta or clock-self.last_meta>=WATCH_METADATA_SECONDS:
            mids={mid for e in self.entries for mid in e["model_mids"]}
            self.unavailable,changed=watch_metadata(r,mids,self.pool)
            self.last_meta=time.monotonic()
            for e in list(self.entries):
                if changed.intersection(e["model_mids"]):
                    self.remove(e)
        now=now_utc()
        for e in list(self.entries):
            live=[mid for mid in e["mids"] if active(markets[mid],now) and
                  not any(t in r.ws_resolved for t in token_ids(markets[mid]))]
            if len(live)!=len(e["mids"]):
                self.remove(e)
        # Recheck both parts in one request, separately for each tracked market.
        jobs={id(e):self.pool.submit(watch_books,e["tokens"]) for e in self.entries}
        def outcome(job):
            try:
                return job.result() if job else {}
            except Exception:
                return {}
        joint={key:outcome(job) for key,job in jobs.items()}
        current={}
        for b in joint.values():
            current.update(b)
        tracked={t for e in self.entries for t in e["tokens"]}
        for t in tracked:
            r.books.pop(t,None)
        r.books.update(current)
        now=now_utc()
        # A watched market contributes genuine new observations to history.
        for t,w in current.items():
            if t not in r.by_token or not fresh(w,now):
                continue
            mid,_=r.by_token[t];b=w["book"];a,d=levels(b,"asks"),levels(b,"bids")
            h=r.hist[t]
            if a and d and d[0][0]<a[0][0]:
                stamp_seconds=stamp(w["received_at"]).timestamp()
                if not h or stamp_seconds-h[-1][0]>=.5:
                    h.append((stamp_seconds,float(d[0][0]),float(a[0][0]),float(d[0][1]),float(a[0][1]),float(volume(markets[mid]))))
            while h and now.timestamp()-h[0][0]>HISTORY_SECONDS:
                h.popleft()
        result=[[]]
        for e in list(self.entries):
            i=e["index"];row=None
            # Failed metadata is not proof of closure. Hide pending positions
            # until a subsequent successful targeted metadata request.
            if self.unavailable.intersection(e["model_mids"]):
                continue
            b=joint.get(id(e),{})
            if joint_fresh(b,e["tokens"],now,MAX_AGE):
                row=basket(r.specs[i],b,markets)
                if row:
                    row["lines"].append("  Все части обновлены одним совместным запросом; исполнение не гарантировано.")
            if row is None:
                # A missing/invalid quote or no longer qualifying result is
                # removed; only Enter may discover it again.
                self.remove(e)
                continue
            e["row"]=row;result[0].append(row)
        self.rounds+=1
        self.publish(result)

    def publish(self,rows):
        r=self.r;now=now_utc()
        # Re-sort the surviving rows only; no replacement from the full scan.
        arb=sorted(rows[0],key=lambda x:(r.volume24(x) is None,-(r.volume24(x) or ZERO),x["title"]))
        diag={**self.original_diag,"watch":{"round":self.rounds,"initial":self.initial,
                     "remaining":len(self.entries),"visible":len(arb),
                    "removed":self.removed,"metadata_unavailable":len(self.unavailable)}}
        r.status=f"Цикл #{r.cycle_number}: наблюдение найденных позиций до Enter | удалено {self.removed}"
        r.publish(force=True,now=now,diag=diag,rows_override=(arb,))


def await_enter(r):
    """The owner thread updates reports; a single daemon reads the console."""
    ready=threading.Event();answer=[]
    def keyboard():
        try:
            while True:
                if not input("Нажмите Enter для следующего полного цикла (Ctrl+C — выход): ").strip():
                    answer.append(True);break
        except (KeyboardInterrupt,EOFError):
            answer.append(False)
        finally:
            ready.set()
    watch=WatchList(r)
    reader=threading.Thread(target=keyboard,daemon=True,name="enter-reader")
    reader.start()
    try:
        # Keep the final scan report until the first targeted refresh.
        while not ready.is_set():
            if watch.entries:
                started=time.monotonic()
                watch.refresh()
                ready.wait(max(.05,WATCH_INTERVAL-(time.monotonic()-started)))
            else:
                # No full-market requests or polling when no positions remain.
                ready.wait(.25)
        if not answer or not answer[0]:
            raise KeyboardInterrupt
    finally:
        watch.close()
        r.persist()


def step_loop(output,ttl,*,once=False,compact=True,live_seconds=0,live_limit=500):
    """Full scan per Enter, with targeted monitoring between scans."""
    output=Path(output);output.mkdir(parents=True,exist_ok=True)
    r=Research(output)
    r.freeze_reports=once
    timer=CycleTimer();cache=r.tech/"market-cache.json.gz"
    full_at=0;first=True
    try:
        r.publish(force=True)
        if ttl:
            cached=load_cache(now_utc().astimezone(ZONE).date(),cache)
            if cached:
                r.configure(cached)
                full_at=time.monotonic()
        while True:
            # Keep history across steps, but never reuse a paused quote as live.
            r.books.clear();r.edge_cache.clear()
            today=now_utc().astimezone(ZONE).date()
            full=(r.data is None or r.data["date"]!=today.isoformat() or not ttl or
                  time.monotonic()-full_at>=FULL_SECONDS)
            started=utc_now();clock=time.monotonic()
            print("Gamma: "+("полная загрузка" if full else "обновление активных рынков"),flush=True)
            data={**pack(today,collect_markets(today,fast=not full),"full" if full else "fast"),"started_at":started}
            r.configure(merge(r.data,data),force=True)
            if full:
                full_at=time.monotonic()
            save_cache(r.data,cache)
            print(f"Gamma: {len(r.data['markets']):,} рынков | {duration(time.monotonic()-clock)}",flush=True)
            if first and live_seconds:
                from live import collect
                collect(r.data,r.tech/"research.sqlite3",live_seconds,live_limit)
                r.hist.clear();r._load_history()
            first=False
            r.ws_received=0;r.ws_lag.clear()
            r.feed=RealtimeFeed()
            try:
                result=scan_cycle(r,timer)
            finally:
                # Close and join socket workers before the console becomes idle.
                # scan_cycle also waits for all HTTP verification and LP jobs.
                r.feed.close(wait=True)
                r.feed=None
            r.persist()
            if once:
                save_cycle_snapshot(r,output,result,compact)
                print("Один общий цикл завершён; выход.",flush=True)
                return
            arb,=r.last_rows
            print(f"\nЦикл #{r.cycle_number} завершён. Арбитраж: {len(arb)}.",flush=True)
            print("Наблюдение текущих позиций: котировки обновляются, неподходящие удаляются. Новые позиции — только после Enter.",flush=True)
            await_enter(r)
    except (KeyboardInterrupt,EOFError):
        print("\nРабота завершена. Последние отчёты сохранены.",flush=True)
    finally:
        r.close()


def loop(output,interval=0,ttl=METADATA_TTL,*,once=False,compact=True,live_seconds=0,live_limit=500,continuous=False):
    if once or not continuous:
        return step_loop(output,ttl,once=once,compact=compact,live_seconds=live_seconds,live_limit=live_limit)
    output=Path(output);output.mkdir(parents=True,exist_ok=True)
    r=Research(output)
    r.feed=RealtimeFeed()
    metadata=ThreadPoolExecutor(max_workers=3)
    pending={};last={"fast":0,"head":0,"full":0};last_save=0
    timer=CycleTimer();cache=r.tech/"market-cache.json.gz"
    initial=time.monotonic()
    catalog_day=now_utc().astimezone(ZONE).date()
    def load(kind,today):
        started=utc_now()
        raw=recent_markets(today) if kind=="head" else collect_markets(today,fast=kind=="fast")
        return {**pack(today,raw,kind),"started_at":started}
    def apply():
        today=now_utc().astimezone(ZONE).date()
        # Apply finished wide results first; newest probe last.
        for kind in ("full","fast","head"):
            if kind not in pending or not pending[kind][0].done():
                continue
            future,started=pending.pop(kind)
            last[kind]=time.monotonic()
            try:
                new=future.result()
                if new["date"]!=today.isoformat():
                    continue
                r.configure(merge(r.data,new))
                print(f"[{local_time():%H:%M:%S}] Gamma {kind}: {len(new['markets']):,} рынков | {duration(time.monotonic()-started)}",flush=True)
                if kind in ("fast","full"):
                    save_cache(r.data,cache)
            except Exception as exc:
                print(f"[{local_time():%H:%M:%S}] Gamma {kind}: ошибка {exc}; повтор в следующем проходе.",flush=True)
    try:
        r.publish(force=True)
        cached=load_cache(now_utc().astimezone(ZONE).date(),cache) if ttl else None
        if cached:
            r.configure(cached)
        else:
            # Both modes start from the same complete discovery, not a head-only probe.
            print("Gamma: полная первичная загрузка",flush=True)
            initial_data=load("full",catalog_day)
            r.configure(merge(None,initial_data));last["full"]=time.monotonic()
            save_cache(r.data,cache)
        if live_seconds:
            from live import collect
            collect(r.data,r.tech/"research.sqlite3",live_seconds,live_limit)
            r._load_history()
        while True:
            today=now_utc().astimezone(ZONE).date()
            if today!=catalog_day:
                catalog_day=today
                last={k:0 for k in last}
                initial=time.monotonic()
            now=time.monotonic()
            for kind,period in (("fast",FAST_SECONDS),("head",HEAD_SECONDS),("full",FULL_SECONDS)):
                if kind=="full" and not last[kind] and now-initial<30 and not last["fast"]:
                    continue
                if kind not in pending and (not last[kind] or now-last[kind]>=period):
                    pending[kind]=(metadata.submit(load,kind,today),now)
            apply()
            if r.data is None:
                time.sleep(.25);continue
            if r.data["date"]!=now_utc().astimezone(ZONE).date().isoformat():
                r.status="Смена календарного дня; ждём новые рынки";r.books.clear();r.publish(force=True);time.sleep(1);continue
            try:
                result=scan_cycle(r,timer)
                if once or time.monotonic()-last_save>=60:
                    r.persist();last_save=time.monotonic()
                if once:
                    save_cycle_snapshot(r,output,result,compact)
                    print("Один общий цикл завершён; выход.",flush=True)
                    return
            except (OSError,ValueError,RuntimeError) as exc:
                if once:
                    raise
                r.books.clear();r.edge_cache.clear();r.status=f"Ошибка получения котировок: {exc}";r.publish(force=True);time.sleep(2)
            if interval:
                until=time.monotonic()+interval
                while time.monotonic()<until:
                    drain_feed(r);time.sleep(min(.02,max(0,until-time.monotonic())))
    except KeyboardInterrupt:
        r.books.clear();r.status="Остановлено пользователем";r.publish(force=True)
    finally:
        metadata.shutdown(wait=False,cancel_futures=True);r.close()
