"""Read-only scanner. Uses existing public Polymarket books; no orders or new APIs."""
import argparse
import time
from concurrent.futures import ThreadPoolExecutor
import json
from collections import defaultdict
from datetime import datetime, timezone
from decimal import Decimal as D, InvalidOperation
from itertools import combinations
from pathlib import Path
from collector import ZONE, token_ids, get_books
from legacy_scanner import implication_pairs, normalized, proven_implication
from late_entry import market_open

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
    markets=data["markets"];yn={}
    for mid,m in markets.items():
        if not market_open(m,now,end(m)):
            continue
        ts,ns=token_ids(m),names(m)
        if len(ts)!=2 or len(ns)!=2 or len(set(ts))!=2:
            continue
        legs=[(mid,t,str(n)) for t,n in zip(ts,ns)]
        mapping={str(n).casefold():t for t,n in zip(ts,ns)}
        if set(mapping)=={"yes","no"}:
            yn[mid]=(mapping["yes"],mapping["no"])
        yield ("Полный набор",legs,O,"Buy","")
        yield ("Полный набор (Split)",legs,O,"Sell","")
    for eid,e in data["events"].items():
        ids=data["event_market_ids"].get(eid) or []
        gid=e.get("negRiskMarketID")
        if e.get("negRisk") is not True or e.get("negRiskAugmented") is not False or not gid or len(ids)<2 or len(set(ids))!=len(ids):
            continue
        valid=[m for m in ids if m in yn and markets[m].get("negRisk") is True and markets[m].get("negRiskMarketID")==gid]
        if len(valid)<2 or len({t for m in valid for t in yn[m]})!=2*len(valid):
            continue
        # YES needs a complete group; a subset of k NO pays at least k-1
        # if at most one underlying outcome can resolve YES.
        if len(valid)==len(ids):
            legs=[(m,yn[m][0],"YES") for m in valid]
            if len({t for _,t,_ in legs})==len(legs):
                yield ("Negative Risk: все YES",legs,O,"Buy","")
        review="" if len(valid)==len(ids) else "Неполная группа; предполагается не более одного победителя, проверь правила."
        subsets=[valid]
        if len(valid)>2:
            subsets.extend(combinations(valid,2))
        for subset in subsets:
            legs=[(m,yn[m][1],"NO") for m in subset]
            if len({t for _,t,_ in legs})==len(legs):
                yield ("Negative Risk: все NO" if len(subset)==len(ids) else "Negative Risk: NO-набор",legs,D(len(subset)-1),"Buy",review)
    entries=[(markets[m],p,e) for m,p in yn.items() for e in (markets[m].get("events") or [{}])]
    seen=set()
    for a,ap,b,bp in implication_pairs(entries):
        k=ap[0],bp[1]
        if k not in seen:
            seen.add(k)
            yield ("Вложенные события",[(str(a["id"]),ap[0],"YES"),(str(b["id"]),bp[1],"NO")],O,"Buy","" if proven_implication(a,b) else "Вложенность правил не доказана; проверь совпадение расчёта, времени и отмены.")
    groups=defaultdict(list)
    for mid in yn:
        m=markets[mid]
        if m.get("description") and m.get("resolutionSource") and end(m):
            groups[(normalized(m.get("question")),normalized(m["description"]),normalized(m["resolutionSource"]),end(m))].append(mid)
    for g in groups.values():
        for a,b in combinations(g,2):
            for x,y in [(a,b),(b,a)]:
                if yn[x][0]==yn[y][0] or yn[x][0]==yn[y][1]:
                    continue
                yield ("Возможная эквивалентность",[(x,yn[x][0],"YES"),(y,yn[y][1],"NO")],O,"Buy","Совпадение текста не доказывает одинаковый расчёт.")


def evaluate(spec,books,markets):
    kind,legs,payout,direction,review=spec
    t=calc(legs,books,markets,direction,payout,False)
    m=calc(legs,books,markets,direction,payout,True)
    if not ((t and t["roi"]>0) or (m and m["roi"]>0)):
        return None
    if t and t["roi"]>0:
        t["depth"]=full_depth(legs,books,markets,direction,payout,t["minimum"])
    ts=[stamp(books.get(x,{}).get("received_at")) for _,x,_ in legs]
    bs=[stamp(books.get(x,{}).get("book",{}).get("timestamp")) for _,x,_ in legs]
    es=[end(markets[mid]) for mid,_,_ in legs]
    return dict(kind=kind,legs=legs,direction=direction,payout=payout,review=review,Taker=t,Maker=m,
                volume=min(volume(markets[mid]) for mid,_,_ in legs),end=min(es) if all(es) else None,
                received=max(ts) if all(ts) else None,
                gap=(max(ts)-min(ts)).total_seconds() if all(ts) else None,
                book_gap=(max(bs)-min(bs)).total_seconds() if all(bs) else None,rechecked=False)


def recheck(items,markets):
    batches=[];batch=[];tokens=set();oversized=[]
    def flush(job):
        batch,tokens=job
        try:
            books,_,_=get_books(sorted(tokens))
            out=[]
            for spec,old in batch:
                fresh=evaluate(spec,books,markets)
                if fresh:
                    fresh["rechecked"]=True;out.append(fresh)
                else:
                    old["review"]+=" При повторном запросе связка не подтвердилась.";out.append(old)
            return out
        except (OSError,ValueError,ArithmeticError) as exc:
            for _,old in batch:
                old["review"]+=" Ошибка повторного получения: "+str(exc)
            return [old for _,old in batch]
    for spec,old in items:
        ids={t for _,t,_ in spec[1]}
        if len(ids)>100:
            old["review"]+=" Слишком много токенов для одного запроса."
            oversized.append(old);continue
        if len(tokens|ids)>100:
            batches.append((batch,tokens))
            batch,tokens=[],set()
        batch.append((spec,old));tokens.update(ids)
    if batch:
        batches.append((batch,tokens))
    yield from oversized
    with ThreadPoolExecutor(max_workers=8) as pool:
        for result in pool.map(flush,batches):
            yield from result



def cents(p):
    return f"{p*100:.3f}".rstrip("0").rstrip(".")+"¢"


def format_row(r,markets,i):
    when=r["end"].astimezone(ZONE).strftime("%d.%m %H:%M") if r["end"] else "не указан"
    action="Купить" if r["direction"]=="Buy" else "Продать"
    title=" / ".join(dict.fromkeys(str(markets[mid].get("question") or "") for mid,_,_ in r["legs"]))
    s=[f"{i}. {title}",f"Тип: {r['kind']} | объём от {r['volume']:,.2f} USD | время события по API {when} (DE)",
       "Стаканы повторно запрошены: "+("да" if r["rechecked"] else "нет")]
    if r["received"]:
        s.append("Котировки: "+r["received"].astimezone(ZONE).strftime("%H:%M:%S DE"))
    if r["review"]:
        s.append("Статус: требует ручной проверки, не подтверждённая сделка.")
    for mode in ("Taker","Maker"):
        v=r[mode]
        s.append("  "+mode+" — "+("немедленное исполнение" if mode=="Taker" else "пассивные лимитные заявки Post-Only"))
        if not v:
            s.append("  Недостаточно данных.");continue
        for (mid,_,name),p in zip(r["legs"],v["prices"]):
            s.append(f"  {action} {name} по {cents(p)} | {markets[mid].get('question')} | {link(markets[mid])}")
        s.append(f"  Доходность {v['roi']:+.3f}%; стоимость {v['capital']:.4f} USD; прибыль {v['profit']:+.4f} USD; комиссия {v['fee']:.4f} USD на комплект.")
        s.append(f"  Минимум {v['minimum']} контрактов каждой позиции.")
        if mode=="Maker":
            s.append("  Исполнение всех заявок не гарантировано, доступный объём неизвестен.")
        else:
            s.append(f"  По лучшим ценам: {v['qty']} комплектов.")
            if v["qty"]<v["minimum"] and not v.get("depth"):
                s.append("  Недостаточная глубина для минимального ордера.")
            if v.get("depth"):
                q,p,c=v["depth"]
                s.append(f"  По всем прибыльным уровням: {q} комплектов, прибыль {p:.4f} USD, капитал {c:.4f} USD.")
    if r["direction"]=="Sell":
        s.append("  Требуется предварительный Split или наличие полного набора; дополнительные расходы не учтены.")
    if r["review"]:
        s.append("  РУЧНАЯ ПРОВЕРКА: "+r["review"])
        for mid in dict.fromkeys(m for m,_,_ in r["legs"]):
            m=markets[mid]
            s.append(f"  Правила {m.get('question')}: {m.get('description','')}")
    return "\n".join(s)


def market_making(data,out,prior):
    old={}
    if prior and prior.exists():
        try:
            raw=json.loads(prior.read_text(encoding="utf-8"))
            if raw.get("date")==data["date"]:
                old=raw.get("samples",{})
        except (OSError,ValueError):
            pass
    samples={};rows=[];now=stamp(data["finished_at"])
    for mid,m in data["markets"].items():
        if m.get("closed") is not False or m.get("acceptingOrders") is not True or (end(m) and end(m)<=now):
            continue
        for t,n in zip(token_ids(m),names(m)):
            b=data["books"].get(t,{}).get("book",{})
            buy,sell=passive(b,"Buy"),passive(b,"Sell")
            if buy is None or sell is None:
                continue
            a,d=levels(b,"asks"),levels(b,"bids")
            moment=stamp(data["books"][t].get("received_at"))
            if not moment:
                continue
            point=[moment.timestamp(),float((a[0][0]+d[0][0])/2)]
            hs=[x for x in old.get(t,[]) if 0<point[0]-x[0]<=3700]+[point]
            hs.sort();samples[t]=hs
            vol={}
            for w in (5,15,60):
                vals=[x for x in hs if point[0]-x[0]<=w*60]
                span=vals[-1][0]-vals[0][0]
                vol[w]=(round((max(x[1] for x in vals)-min(x[1] for x in vals))*100,5) if len(vals)>=3 and span>=w*60*.8 else None,len(vals))
            if sell<=buy:
                buy,sell=d[0][0],a[0][0]
            bd,ad=sum(q for _,q in d[:5]),sum(q for _,q in a[:5])
            rows.append(dict(mid=mid,name=n,buy=buy,sell=sell,roi=(sell-buy)/buy*100,volume=volume(m),
                             v24=num(m.get("volume24hr"),Z),vol=vol,spread=a[0][0]-d[0][0],bd=bd,ad=ad,imb=(bd-ad)/(bd+ad)))
    (out/"history.json").write_text(json.dumps(dict(date=data["date"],samples=samples),separators=(",",":")),encoding="utf-8")
    def line(r):
        m=data["markets"][r["mid"]]
        v="; ".join(f"{w} мин: {x[0]} п.п. ({x[1]} замеров)" if x[0] is not None else f"{w} мин: мало данных ({x[1]} замеров)" for w,x in r["vol"].items())
        return (f"{m.get('question')} — {r['name']} | {link(m)}\n"
                f"  Купить {cents(r['buy'])}, продать {cents(r['sell'])}; условная доходность {r['roi']:.3f}%; спред {cents(r['spread'])}.\n"
                f"  Объём {r['volume']:,.2f} USD; 24ч {r['v24']:,.2f}; глубина 5 уровней Bid/Ask {r['bd']}/{r['ad']}; дисбаланс {r['imb']:.3f}.\n"
                f"  Волатильность по средним ценам: {v}; endDate {m.get('endDate')}\n")
    header="МАРКЕТ-МЕЙКИНГ: условная прибыль при исполнении обеих заявок. Частота сделок и истинная внутрипериодная волатильность неизвестны.\n"
    ranking=sorted(rows,key=lambda r:(r["roi"],r["v24"]),reverse=True)
    (out/"market_making.txt").write_text(header+"\n".join(line(r) for r in ranking),encoding="utf-8")
    parts=[header]
    for w in (5,15,60):
        subset=[r for r in rows if r["vol"][w][0] is not None]
        subset.sort(key=lambda r:(r["vol"][w][0],r["v24"]),reverse=True)
        parts.append(f"\nTOP-50 за {w} минут: измерено {len(subset)} контрактов.\n")
        if not subset:
            parts.append("Недостаточно повторных снимков.\n")
        parts.extend(line(r) for r in subset[:50])
    (out/"volatility.txt").write_text("\n".join(parts),encoding="utf-8")
    return len(rows)


def run(data,out,prior=None,refresh=False):
    out.mkdir(parents=True,exist_ok=True)
    from report_layout import technical_dir, publish
    public=out
    out=technical_dir(public)
    if prior is None or prior == public/"history.json":
        prior=out/"history.json"
    analysis_clock=time.perf_counter()
    markets=data["markets"];now=datetime.now(timezone.utc) if refresh else stamp(data["finished_at"])
    initial=[];count=0
    for spec in specs(data,now):
        count+=1
        r=evaluate(spec,data["books"],markets)
        if r:
            initial.append((spec,r))
    rows=list(recheck(initial,markets)) if refresh else [r for _,r in initial]
    for r in rows:
        if data.get("metadata_cache_hit"):
            r["review"]+=" Метаданные из кэша: перед сделкой проверить статус и правила рынка."
        if refresh and r["end"] and r["end"]<=datetime.now(timezone.utc):
            r["review"]+=" endDate наступил."
        if r["gap"] is None or r["gap"]>2 or r["book_gap"] is None or r["book_gap"]>5:
            r["review"]+=" Стаканы разновременны; синхронность не доказана."
        if r["end"] is None:
            r["review"]+=" Точное время окончания неизвестно."
    h=(f"Polymarket — {data['date']}. Снимок {data['started_at']} — {data['finished_at']}.\n"
       "Исследовательские сценарии. endDate API не гарантирует конец торгов. Равное число контрактов в каждой части.\n"
       "Taker: оценка по feeSchedule без округлений, сетевых расходов и ребейтов. Maker: условная цена Post-Only.\n"
       "Сортировка: доходность, объём, ближайший endDate. Никаких автоматических ордеров.\n\n")
    stats={}
    for mode in ("Taker","Maker"):
        arr=[r for r in rows if r[mode] and r[mode]["roi"]>0 and not r["review"] and
             (mode=="Maker" or r[mode]["qty"]>=r[mode]["minimum"] or r[mode].get("depth"))]
        arr.sort(key=lambda r:(-r[mode]["roi"],-r["volume"],r["end"].timestamp() if r["end"] else float("inf")))
        stats[mode]=len(arr)
        (out/(mode.lower()+".txt")).write_text(h+"\n\n".join(format_row(r,markets,i) for i,r in enumerate(arr,1)),encoding="utf-8")
    review=[r for r in rows if r["review"] or (r["Taker"] and r["Taker"]["roi"]>0 and r["Taker"]["qty"]<r["Taker"]["minimum"] and not r["Taker"].get("depth"))]
    for r in review:
        if not r["review"]:
            r["review"]="Недостаточная глубина для минимального ордера."
    review.sort(key=lambda r:max(x["roi"] for x in (r["Taker"],r["Maker"]) if x),reverse=True)
    (out/"review.txt").write_text(h+"\n\n".join(format_row(r,markets,i) for i,r in enumerate(review,1)),encoding="utf-8")
    stats.update(review=len(review),market_count=len(markets),candidate_structures_checked=count,initial_positive=len(initial),
                 market_making=market_making(data,out,prior),refresh_requested=refresh,missing_books=len(data.get("missing_books",[])))
    # Lazy imports keep the analyzer reusable and avoid import cycles.
    from optimizer import write_report
    from dynamics import write_reports
    print("Оптимизация мульти-исходов...", flush=True)
    stats.update(write_report(data,out,refresh))
    print("История, динамика, поздний вход и бумажная симуляция...", flush=True)
    stats.update(write_reports(data,out,out/"research.sqlite3",stats))
    from paper import report as paper_report
    stats.update(paper_report(data,out,rows,out/"research.sqlite3"))
    stats["strategy_reports"]=publish(public,out,data,rows,h,format_row)
    requested=len({t for m in markets.values() for t in token_ids(m)})
    requested=data.get("requested_token_count",requested)
    stats["coverage"]={"requested_tokens":requested,"received_books":len(data["books"]),"intentionally_skipped":len(data.get("skipped_books",[])),
                       "book_coverage_pct":round(100*len(data["books"])/requested,2) if requested else None,
                       "late_stability_coverage_pct":round(100*stats["late_with_stability"]/stats["late_watch"],2) if stats["late_watch"] else None,
                       "late_technical_pass_pct":round(100*stats["late_without_technical_warnings"]/stats["late_watch"],2) if stats["late_watch"] else None}
    stats["timings"]={**data.get("timings",{}),"analysis_seconds":round(time.perf_counter()-analysis_clock,3)}
    stats["metadata_cache_hit"]=data.get("metadata_cache_hit",False)
    (out/"summary.json").write_text(json.dumps(stats,ensure_ascii=False,indent=2),encoding="utf-8")
    print(json.dumps(stats,ensure_ascii=False),flush=True)


if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--snapshot",type=Path,required=True)
    p.add_argument("--output",type=Path,required=True)
    p.add_argument("--history",type=Path)
    p.add_argument("--refresh",action="store_true")
    a=p.parse_args()
    run(json.loads(a.snapshot.read_text(encoding="utf-8")),a.output,a.history,a.refresh)
