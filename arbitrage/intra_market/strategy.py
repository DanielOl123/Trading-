"""Event-driven intra-market scanner. HTTP only for catalog and startup seed."""
import json
import time
import threading
from collections import defaultdict, Counter, deque
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from decimal import Decimal as D, ROUND_DOWN
from pathlib import Path
from core.collector import ZONE, token_ids, utc_now, collect_markets, save_snapshot, GAMMA, session, throttle
from intra_market.calculator import specs, names, end, levels, fee, num, volume, link, stamp
from intra_market.dynamics import database, ingest
from core.market_status import market_open,is_game
from core.report_layout import FILES,technical_dir
from core.cycle_timing import CycleTimer,duration,progress_bar
from core.gamma_live import pack,load_cache,save_cache,merge,FULL_SECONDS
from intra_market.validator import edge,net_terms,ws_pair,fresh_ws,TTL_NS,MAX_SKEW_NS
from intra_market.live import RealtimeFeed,STREAM_DEFAULT,warmup_books
from intra_market.simulation import Simulation

ZERO=D(0)
STEP=D("0.01")
from config import (REPORT_LIMIT, METADATA_TTL, MIN_LIQUIDITY, MIN_VOLUME24, SCAN_SECONDS,
                    REPORT_SECONDS, STATS_SECONDS, TTL_MS, MAX_PAIR_SKEW_MS, MAX_SOURCE_AGE_MS)

def quantity(x):
    return max(ZERO,x).quantize(STEP,rounding=ROUND_DOWN)


def money(x):
    return f"{x:.4f} USD"


def price(x):
    return f"{x*100:.3f}".rstrip("0").rstrip(".")+"¢"


def now_utc():
    return datetime.now(timezone.utc)


def active(m,now):
    return market_open(m,now,end(m))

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

def liquidity(m):
    # Gamma metadata; do not use volume as a proxy for liquidity.
    v=num(m.get("liquidityNum"))
    return num(m.get("liquidity")) if v is None else v

def eligible(m,now):
    liq=liquidity(m)
    ts=token_ids(m)
    vol=num(m.get("volume24hr"))
    return active(m,now) and liq is not None and liq>MIN_LIQUIDITY and vol is not None and vol>MIN_VOLUME24 and len(ts)==2 and len(set(ts))==2 and len(names(m))==2

def coverage(received,total,width=16):
    return f"{progress_bar(received,total,width)} {received:,}/{total:,}" if total else "— 0/0 (нет токенов)"

def format_ms(value):
    return "—" if value is None else f"{value:.3f} мс"

def live_status(diag,total):
    ws=diag.get("websocket",{})
    seen=ws.get("initial_snapshots",0)
    return (f"WS {ws.get('connections_active',0)}/{ws.get('connections_configured',0)} | "
            f"{coverage(seen,total)} | RAM {diag.get('books_in_ram',0):,}/{total:,} | "
            f"тики {diag.get('ws_updates',0):,} | пары {diag.get('simulation_checked_markets',diag.get('checked_markets',0)):,}/{total//2:,} | "
            f"сигналы {diag.get('currently_valid_basic',0)} | "
            f"p95 проверки {format_ms(diag.get('simulation_p95_ms',diag.get('pair_calculation_p95_ms')))} | "
            f"вирт. {diag.get('simulation_active',0)} | lifetime p50 {format_ms(diag.get('lifetime_p50_ms'))}")

def startup_warmup(r,timer):
    total=len(r.tokens);start=time.monotonic();last=start
    def progress(done,received):
        nonlocal last
        now=time.monotonic()
        if now-last>=.5 or done>=total:
            timer.show(f"HTTP-прогрев | {coverage(received,total)} | обработано {done:,}/{total:,} | {duration(now-start)}")
            last=now
    timer.show(f"HTTP-прогрев | {coverage(0,total)}")
    r.warm,r.warm_errors=warmup_books(r.tokens,progress)
    r.seed_simulation()
    timer.show(f"HTTP-прогрев | {coverage(len(r.warm),total)} | не получено {total-len(r.warm):,} | ошибок {len(r.warm_errors)} | {duration(time.monotonic()-start)}")
    timer.end_line()
    print("Далее — только WebSocket для котировок. HTTP-снимки предварительные.",flush=True)

def fresh(wrapper,now_ns):
    return fresh_ws(wrapper,now_ns)

class Research:
    def __init__(self,out,limit=STREAM_DEFAULT):
        self.out=Path(out);self.out.mkdir(parents=True,exist_ok=True)
        self.tech=technical_dir(self.out)
        self.limit=min(STREAM_DEFAULT,max(2,int(limit)))//2*2
        self.lock=threading.RLock()
        self.feed=None;self.data=None;self.books={};self.confirmed={}
        self.last_rows=([],);self.last_diag={};self.last_report_at=None
        self.cycle_number=0;self.status="Первичная загрузка";self.last_count=0
        self.specs=[];self.reverse=defaultdict(set);self.by_token={}
        self.tokens=();self.seen=set();self.ws_resolved=set();self.allowed=None
        self.checked=set();self.candidates=set();self.reasons=Counter()
        self.latencies=deque(maxlen=20000);self.excluded={};self.complete=False
        self.verification_log=deque(maxlen=200);self.report_ns=None
        self.last_publish=0;self.simulation=Simulation()
        self.generation=0
        self.displayed_specs=set();self.warm={};self.warm_errors=[];self.tick_count=0;self.tick_latencies=deque(maxlen=20000);self.stats_at=0;self.latency_stats=(None,None);self.checked_markets=set()

    def configure(self,data,force=False):
        if self.feed:
            self.feed.close();self.feed=None
        with self.lock:
            self.generation+=1
            self.data=data;self.books.clear();self.confirmed.clear()
            self.reverse.clear();self.by_token.clear();self.seen.clear();self.ws_resolved.clear()
            self.checked.clear();self.checked_markets.clear();self.candidates.clear();self.reasons.clear();self.latencies.clear();self.stats_at=0;self.latency_stats=(None,None)
            self.verification_log.clear();self.allowed=None;self.complete=False
            self.cycle_number+=1;self.last_rows=([],)
            now=now_utc();markets=data["markets"]
            eligible_ids=sorted((mid for mid,m in markets.items() if eligible(m,now)),
                                key=lambda mid:(-liquidity(markets[mid]),mid))
            # Never split an outcome pair across shards; avoid ambiguous token IDs.
            selected={};tokens=[];used=set();duplicates=0
            for mid in eligible_ids:
                pair=token_ids(markets[mid])
                if used.intersection(pair):
                    duplicates+=1;continue
                if len(tokens)+2>self.limit:
                    continue
                selected[mid]=markets[mid];tokens.extend(pair);used.update(pair)
            self.excluded={"catalog_markets":len(markets),"eligible_markets":len(eligible_ids),
                           "subscribed_markets":len(selected),"filtered_markets":len(markets)-len(eligible_ids),
                           "capacity_or_duplicate_excluded":len(eligible_ids)-len(selected),"duplicate_token_markets":duplicates}
            self.tokens=tuple(tokens)
            self.simulation.reset({mid:tuple(token_ids(m)) for mid,m in selected.items()},time.monotonic_ns())
            self.specs=list(specs({"markets":selected},now))
            for i,s in enumerate(self.specs):
                for mid,t,n in s[1]:
                    self.reverse[t].add(i);self.by_token[t]=(mid,n)

    def seed_simulation(self):
        with self.lock:
            self.simulation.seed(self.warm,time.monotonic_ns())

    def on_update(self,received,lost=(),resolved=()):
        # Called by connection workers; no file writes, database or HTTP here.
        with self.lock:
            if self.allowed is not None:
                self.expire(time.monotonic_ns())
            dirty=set();dirty_markets=set();market_receipts={};observed_ns=time.monotonic_ns()
            self.ws_resolved.update(resolved)
            self.simulation.invalidate(set(lost)|set(resolved))
            for t in set(lost)|set(resolved):
                self.books.pop(t,None);dirty.update(self.reverse.get(t,()))
                if t in self.by_token:dirty_markets.add(self.by_token[t][0])
            for t,w in received.items():
                if t not in self.by_token or t in self.ws_resolved:
                    continue
                mid,_=self.by_token[t]
                self.simulation.update(t,w,observed_ns);dirty_markets.add(mid)
                receipt=w.get('received_ns',observed_ns)
                market_receipts[mid]=max(receipt,market_receipts.get(mid,receipt))
                if w.get("source")!="ws":
                    self.books.pop(t,None);dirty.update(self.reverse[t]);continue
                b=dict(w["book"]);m=self.data["markets"][mid]
                if b.get("min_order_size") is None:
                    b["min_order_size"]=m.get("orderMinSize")
                if b.get("tick_size") is None:
                    b["tick_size"]=m.get("orderPriceMinTickSize")
                self.books[t]={**w,"book":b}
                self.seen.add(t);dirty.update(self.reverse[t])
            self.tick_count+=len(received)
            for mid in dirty_markets:
                before=time.monotonic_ns()
                if self.simulation.evaluate(mid,market_receipts.get(mid,observed_ns),available=active(self.data['markets'][mid],now_utc()) and not set(self.simulation.pairs[mid])&self.ws_resolved):
                    self.simulation.latencies.append((time.monotonic_ns()-before)/1e6)
            for i in dirty:
                if self.allowed is not None and i not in self.allowed:
                    continue
                before=time.monotonic_ns()
                self.assess(i)
                self.tick_latencies.append((time.monotonic_ns()-before)/1e6)
                if self.allowed is not None and i not in self.confirmed:
                    self.allowed.discard(i)

    def assess(self,i):
        self.confirmed.pop(i,None)
        s=self.specs[i];tokens=tuple(t for _,t,_ in s[1]);mid=s[1][0][0]
        if not active(self.data["markets"][mid],now_utc()) or set(tokens)&self.ws_resolved:
            self.reasons["closed"]+=1;return
        now=time.monotonic_ns()
        if not ws_pair(self.books,tokens,now):
            self.reasons["stale_or_unsynchronized"]+=1;return
        self.checked.add(i);self.checked_markets.add(mid)
        value,reason=edge(s,self.books,self.data["markets"])
        if value is None or value<=0:
            self.reasons[reason]+=1;return
        self.candidates.add(i)
        books={t:self.books[t] for t in tokens}
        row=basket(s,books,self.data["markets"])
        finished=time.monotonic_ns()
        if row is None or not ws_pair(books,tokens,finished):
            self.reasons["depth_or_expired_during_calculation"]+=1;return
        self.confirmed[i]=(row,books)
        self.latencies.append((finished-max(w["received_ns"] for w in books.values()))/1e6)
        self.reasons['positive_fresh_calculation']+=1
        self.verification_log.append({"spec":i,"received_ns":[w["received_ns"] for w in books.values()],
                                      "checked_ns":finished,"profit":str(row["profit"])})

    def expire(self,now_ns):
        for i,(r,b) in list(self.confirmed.items()):
            if (not active(self.data["markets"][r["ids"][0]],now_utc()) or
                not ws_pair(b,r["tokens"],now_ns) or any(self.books.get(t) is not b[t] for t in r["tokens"])):
                self.confirmed.pop(i,None)
                if self.allowed is not None:
                    self.allowed.discard(i)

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

    def diagnostics(self,now_ns=None):
        with self.lock:
            now_ns=time.monotonic_ns() if now_ns is None else now_ns
            self.expire(now_ns)
            # Sorting latency samples on every 50 ms display refresh needlessly
            # blocks the WS ingestion lock. Refresh percentiles once per second.
            if not self.stats_at or now_ns-self.stats_at>=int(STATS_SECONDS*1e9):
                def percentile(samples):
                    lat=sorted(samples)
                    return round(lat[int(.95*(len(lat)-1))],3) if lat else None
                self.latency_stats=(percentile(self.tick_latencies),percentile(self.latencies))
                self.stats_at=now_ns
            sources=(self.data or {}).get("sources",{})
            sim=self.simulation.summary(now_ns)
            return {**self.excluded,**sim,**{k:v for k,v in sources.items() if k.startswith("gamma_")},"cycle":self.cycle_number,"complete":self.complete,
                    "structures":len(self.specs),"assessed":len(self.checked),"checked":len(self.checked),
                    "checked_markets":len(self.checked_markets),"books_in_ram":len(self.simulation.quotes),"strict_ws_books":len(self.books),
                    "initial_tokens_seen":len(self.seen),"subscribed_tokens":len(self.tokens),
                    "missing_initial_tokens":len(set(self.tokens)-self.seen),
                    "candidates":len(self.candidates),"currently_valid_basic":len(self.confirmed),
                    "http_warmup_books":len(self.warm),"http_warmup_errors":self.warm_errors[:5],"ws_updates":self.tick_count,
                    "pair_calculation_p95_ms":self.latency_stats[0],
                    "ttl_ms":TTL_MS,"pair_skew_ms":MAX_PAIR_SKEW_MS,"source_age_ms":MAX_SOURCE_AGE_MS,
                    "receive_to_calculation_p95_ms":self.latency_stats[1],
                    "reasons":dict(self.reasons),"websocket":self.feed.stats() if self.feed else {}}

    def render(self,rows,diag):
        lines=["ВНУТРИРЫНОЧНЫЙ АРБИТРАЖ — WebSocket",
               f"Обновлено: {now_utc().astimezone(ZONE):%d.%m.%Y %H:%M:%S.%f} DE | {self.status}",
               f"Taker. TOP-{REPORT_LIMIT} по объёму 24 ч; Показано: {len(rows)}/{REPORT_LIMIT}. Без фиксированного лимита капитала.",
               f"HTTP-прогрев не является подтверждением; только актуальные стаканы WebSocket. Возраст каждой стороны ≤{TTL_MS} мс; разница ≤{MAX_PAIR_SKEW_MS} мс; возраст события биржи ≤{MAX_SOURCE_AGE_MS} мс.",
               "Это моментальный снимок, не гарантия исполнения. Комиссии по feeSchedule; сеть, округление и движение цен не учтены.",
               "",
               f"Gamma: страниц {diag.get('gamma_pages',0):,} | получено {diag.get('gamma_rows',0):,} | время {diag.get('gamma_elapsed_seconds',0):.3f} с",
               f"Gamma: {diag.get('catalog_markets',0):,} рынков | выбрано {diag.get('subscribed_markets',0):,} | liquidity > ${MIN_LIQUIDITY:,}, volume24hr > ${MIN_VOLUME24:,}",
               f"HTTP-прогрев: {diag.get('http_warmup_books',0):,} стаканов (не сигналы)",
               live_status(diag,diag.get("subscribed_tokens",0)),
               f"Проверено направлений: {diag.get('checked',0):,}/{diag.get('structures',0):,} | p95 от тика до расчёта положительной позиции: {format_ms(diag.get('receive_to_calculation_p95_ms'))}",
               f"Разрывы WS: {diag.get('websocket',{}).get('disconnects',0)} | восстановлений токенов: {diag.get('websocket',{}).get('repair_tokens',0)}",
               f"Строго проверено пар: {diag.get('checked_markets',0):,} | виртуальных пар: {diag.get('simulation_checked_markets',0):,}",
               f"Lifetime: закрытых измеренных {diag.get('lifetime_completed_total',0)} | p50 {format_ms(diag.get('lifetime_p50_ms'))} | p90 {format_ms(diag.get('lifetime_p90_ms'))} | p95 {format_ms(diag.get('lifetime_p95_ms'))}",
               "Подробные технические счётчики: _technical/arbitrage_diagnostics.json",
               "", "=== АКТУАЛЬНЫЕ ВОЗМОЖНОСТИ ==="]
        for i,r in enumerate(rows,1):
            lines.append(f"\n{i}. [AUTO — WS] {r['title']} | прибыль {money(r['profit'])} | ROI {r['roi']:+.3f}%")
            lines.append(f"  Капитал {money(r['capital'])}; комиссия {money(r['fees'])}.")
            lines.extend(r["lines"])
        if not rows:
            lines.append("\nСвежих положительных сценариев нет.")
        lines.extend(["","=== ВИРТУАЛЬНЫЕ ВИЛКИ (ДО КОМИССИЙ) ===",
                      "Последние известные стаканы, не гарантия одновременного исполнения. HTTP/WS provisional — предварительные данные.",
                      "Lifetime: локальное время между наблюдаемыми переходами; неизвестные начала и разрывы исключены из статистики."])
        for row in self.simulation.active_rows(time.monotonic_ns(),REPORT_LIMIT):
            m=(self.data or {}).get("markets",{}).get(row["market_id"],{})
            lines.append(f"{row['direction']} | {m.get('question',row['market_id'])} | сумма {row['price_sum']} | qty {row['qty']} | gross {row['profit']} USD | {row['quality']} | наблюдается {row['observed_ms']:.3f} мс | время с получения старшей котировки {row['max_quote_age_ms']:.3f} мс")
        if not self.simulation.active_arbs:
            lines.append("Нет виртуальных вилок.")
        return "\n".join(lines)+"\n"

    def publish(self,force=False,freeze_membership=False):
        if not force and time.monotonic()-self.last_publish<REPORT_SECONDS:
            return
        with self.lock:
            now_ns=time.monotonic_ns()
            diag=self.diagnostics(now_ns)
            rows=self.top_rows([r for r,b in self.confirmed.values()]) if self.data else []
            displayed={id(row) for row in rows}
            self.displayed_specs={i for i,(row,_) in self.confirmed.items() if id(row) in displayed}
            if freeze_membership:
                self.allowed=set(self.displayed_specs)
                self.confirmed={i:v for i,v in self.confirmed.items() if i in self.allowed}
            self.last_rows=(rows,);self.last_diag=diag;self.last_count=len(rows)
            self.report_ns=now_ns;self.last_report_at=utc_now()
            body=self.render(rows,diag)
        # Disk output is only a display snapshot, never part of quote ingestion.
        self.write_report(body)
        self.last_publish=time.monotonic()

    def write_report(self,body):
        p=self.out/FILES[0];tmp=p.with_suffix(".tmp")
        try:
            tmp.write_text(body,encoding="utf-8-sig");tmp.replace(p)
        except PermissionError:
            pass

    def persist(self):
        if not self.data:
            return
        with self.lock:
            d={**self.data,"books":dict(self.books),"finished_at":utc_now()}
            diag=dict(self.last_diag)
        c=database(self.tech/"research.sqlite3")
        try:
            ingest(c,d)
            c.execute("DELETE FROM quotes WHERE ts<?",(time.time()-86400,))
            c.commit()
        finally:
            c.close()
        (self.tech/"arbitrage_diagnostics.json").write_text(json.dumps(diag,ensure_ascii=False,indent=2),encoding="utf-8")
        self.persist_lifetime()

    def persist_lifetime(self):
        with self.lock:
            history=self.simulation.history(time.monotonic_ns())
        (self.tech/"opportunity_lifetime.json").write_text(json.dumps(history,ensure_ascii=False,indent=2),encoding="utf-8")

    def close(self):
        if self.feed:
            self.feed.close();self.feed=None

def scan_cycle(r,timer,seconds=SCAN_SECONDS,freeze_membership=False):
    r.status="Получение начальных стаканов WebSocket"
    r.feed=RealtimeFeed(r.on_update,warm=r.warm)
    r.feed.start(r.tokens)
    started=utc_now();clock=time.monotonic();timer.begin(len(r.tokens))
    while True:
        r.publish()
        with r.lock:
            seen=len(r.seen);total=len(r.tokens)
        timer.progress(seen,seen)
        elapsed=time.monotonic()-clock
        if seen==total and elapsed>=1 or elapsed>=seconds or not total:
            break
        time.sleep(.01)
    with r.lock:
        r.complete=seen==total
        r.status="Цикл завершён" if r.complete else "Цикл завершён; часть начальных стаканов не получена"
    r.publish(force=True,freeze_membership=freeze_membership)
    timer.finish(seen,total-seen,r.last_count,success=r.complete)
    ws=r.feed.stats()
    print(f"  WS: отправлено подписок {ws.get('subscriptions_sent',0):,}/{total:,} | начальных снимков {ws.get('initial_snapshots',0):,} | восстановлений токенов {ws.get('repair_tokens',0):,} | разрывов {ws.get('disconnects',0)} | проверено структур {len(r.checked):,}/{len(r.specs):,}",flush=True)
    for err in ws.get("errors",[]):
        print("  WS: "+str(err),flush=True)
    return started

def save_cycle_snapshot(r,output,result,compact=True):
    # Freeze a coherent, explicitly historical observation, not a live promise.
    with r.lock:
        now_ns=time.monotonic_ns();diag=r.diagnostics(now_ns)
        rows=r.top_rows([a for a,b in r.confirmed.values()])
        books=dict(r.books);data=r.data
        serial=[{k:(str(v) if isinstance(v,D) else v) for k,v in x.items()} for x in rows]
        r.last_rows=(rows,);r.last_diag=diag;r.last_count=len(rows)
        r.report_ns=now_ns;r.last_report_at=utc_now()
        body=r.render(rows,diag)
        snapshot={**data,"schema":2,"timezone":str(ZONE),"started_at":result,"finished_at":r.last_report_at,
                  "snapshot_monotonic_ns":now_ns,"books":books,"missing_books":sorted(set(r.tokens)-set(books)),
                  "book_errors":r.feed.stats().get("errors",[]) if r.feed else [],
                  "skipped_books":sorted({t for m in data["markets"].values() for t in token_ids(m)}-set(r.tokens)),
                  "requested_token_count":len(r.tokens),"timings":{},"arbitrage":diag,"final_book_overrides":{},
                  "final_book_removed":[],"final_reports":{FILES[0]:serial},"resolved_tokens":sorted(r.ws_resolved),
                  "verified_arbitrage_books":[{"spec":i,"books":b} for i,(_,b) in r.confirmed.items()],
                  "verification_log":list(r.verification_log)}
    r.write_report(body)
    save_snapshot(Path(output),snapshot,compact)

def check_watch_metadata(markets):
    # Gamma only, off the tick path. Missing or changed critical data fails closed.
    invalid=set()
    keys=("question","description","resolutionSource","endDate","clobTokenIds","outcomes",
          "feeSchedule","feesEnabled","orderMinSize","orderPriceMinTickSize")
    for mid,previous in markets.items():
        try:
            throttle("markets")
            with session().get(f"{GAMMA}/markets/{mid}",timeout=(3,5)) as response:
                response.raise_for_status()
                current=response.json()
            if (not isinstance(current,dict) or str(current.get("id"))!=mid or
                not eligible(current,now_utc()) or any(current.get(k)!=previous.get(k) for k in keys)):
                invalid.add(mid)
        except Exception:
            invalid.add(mid)
    return invalid

def await_enter(r):
    ready=threading.Event();answer=[]
    def keyboard():
        try:
            while True:
                if not input("Enter — новый поиск (Ctrl+C — выход): ").strip():
                    answer.append(True);break
        except (KeyboardInterrupt,EOFError):
            answer.append(False)
        finally:
            ready.set()
    with r.lock:
        r.expire(time.monotonic_ns())
        if r.allowed is None:
            r.allowed=set(r.displayed_specs)
        r.allowed.intersection_update(r.confirmed)
        r.confirmed={i:v for i,v in r.confirmed.items() if i in r.allowed}
        r.status="Наблюдение найденных позиций до Enter"
    threading.Thread(target=keyboard,daemon=True,name="enter-reader").start()
    pool=ThreadPoolExecutor(max_workers=1);future=None;last_check=time.monotonic()
    try:
        while not ready.is_set():
            if future is not None and future.done():
                invalid=future.result();future=None
                with r.lock:
                    for i in list(r.allowed):
                        if r.specs[i][1][0][0] in invalid:
                            r.allowed.discard(i);r.confirmed.pop(i,None)
            if future is None and time.monotonic()-last_check>=10:
                with r.lock:
                    mids={r.specs[i][1][0][0] for i in r.allowed}
                    markets={mid:dict(r.data["markets"][mid]) for mid in mids}
                if markets:
                    future=pool.submit(check_watch_metadata,markets)
                last_check=time.monotonic()
            # No discovery in this phase; failed/stale candidates are removed.
            r.publish(force=True)
            ready.wait(REPORT_SECONDS)
        if not answer or not answer[0]:
            raise KeyboardInterrupt
    finally:
        pool.shutdown(wait=False,cancel_futures=True)

def select_signature(data,limit):
    # Compare eligible market/token assignments independent of volume ranking.
    markets=data["markets"];now=now_utc();used=set();chosen={}
    for mid in sorted((i for i,m in markets.items() if eligible(m,now)),key=lambda i:(-liquidity(markets[i]),i)):
        ts=token_ids(markets[mid])
        if used.intersection(ts) or len(used)+2>limit:continue
        used.update(ts)
        chosen[mid]=tuple(ts)
    return chosen

def refresh_catalog(r,catalog,new):
    new=merge(catalog,new)
    current={mid:tuple(token_ids(catalog["markets"][mid])) for mid in {v[0] for v in r.by_token.values()}}
    if select_signature(new,r.limit)!=current:
        # A membership change is not a periodic scan. Restart only for changed
        # subscriptions; no additional HTTP book polling.
        r.warm={}
        r.configure(new)
        r.feed=RealtimeFeed(r.on_update);r.feed.start(r.tokens)
    else:
        with r.lock:
            r.data=new
            # Recalculate active quotes with current fees/rules on the next tick.
            r.confirmed.clear()
    return new

def loop(output,interval=0,ttl=METADATA_TTL,*,once=False,compact=True,live_seconds=0,live_limit=STREAM_DEFAULT,continuous=True,step=False):
    r=Research(output,limit=live_limit)
    timer=CycleTimer();cache=r.tech/"market-cache.json.gz"
    pool=ThreadPoolExecutor(max_workers=1);future=None
    def load():
        today=now_utc().astimezone(ZONE).date()
        return pack(today,collect_markets(today),"full")
    try:
        r.publish(force=True)
        catalog=load();r.configure(catalog);save_cache(catalog,cache)
        source=catalog.get("sources",{})
        print(f"Gamma: {source.get('gamma_pages',0)} страниц | получено {source.get('gamma_rows',0):,} рынков | {source.get('gamma_elapsed_seconds',0):.3f} с",flush=True)
        print(f"Gamma: {r.excluded['catalog_markets']} рынков (все даты); WS: {len(r.tokens)} токенов | liquidity > ${MIN_LIQUIDITY:,} | volume24hr > ${MIN_VOLUME24:,}",flush=True)
        # One bounded HTTP warmup before starting streams; provisional depth
        # never enters Research.confirmed until a full WS snapshot arrives.
        startup_warmup(r,timer)
        if once or step:
            while True:
                result=scan_cycle(r,timer,seconds=live_seconds or SCAN_SECONDS,freeze_membership=step and not once)
                if once:
                    save_cycle_snapshot(r,output,result,compact);r.persist();return
                try:
                    await_enter(r)
                finally:
                    r.persist()
                catalog=load();r.warm={};r.configure(catalog)
        r.feed=RealtimeFeed(r.on_update,warm=r.warm);r.feed.start(r.tokens)
        r.status="Непрерывное наблюдение WebSocket"
        print("WS: непрерывный событийный поиск; Ctrl+C — выход.",flush=True)
        last_log=0;last_catalog=time.monotonic();last_persist=last_catalog
        period=max(30,interval or ttl or 180)
        while True:
            r.publish()
            now=time.monotonic()
            if now-last_log>=1:
                d=r.diagnostics();ws=d["websocket"]
                timer.show(live_status(d,len(r.tokens)));last_log=now
            if future is None and now-last_catalog>=period:
                future=pool.submit(load);last_catalog=now
            if future is not None and future.done():
                try:
                    catalog=refresh_catalog(r,catalog,future.result())
                    save_cache(catalog,cache)
                except Exception as exc:
                    timer.end_line();print(f"Gamma: ошибка обновления: {exc}",flush=True)
                    # No unbounded reliance on stale market metadata.
                    r.close()
                    with r.lock:r.confirmed.clear()
                    raise RuntimeError("Metadata refresh failed; restart scanner") from exc
                finally:future=None
            if now-last_persist>=60:
                r.persist();last_persist=now
            time.sleep(.01)
    except (KeyboardInterrupt,EOFError):
        timer.end_line();print("\nРабота завершена.",flush=True)
    finally:
        pool.shutdown(wait=False,cancel_futures=True);r.close()
        with r.lock:r.simulation.stop()
        r.persist_lifetime()
        if not once:
            with r.lock:r.confirmed.clear();r.status="Остановлено"
            r.publish(force=True)
