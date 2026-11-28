"""Conservative scenario optimization. Research only; never places orders."""
from collections import defaultdict
from functools import lru_cache
import sys
from concurrent.futures import ThreadPoolExecutor
from decimal import Decimal as D, ROUND_DOWN
from itertools import product
from datetime import datetime, timezone
import json
from pathlib import Path
from collector import token_ids, get_books, ZONE
from analyzer import names, end, levels, passive, fee, num, volume, link, cents, stamp
from legacy_scanner import implication_pairs, threshold_spec, proven_threshold
from late_entry import market_open

ZERO=D(0)
UNIT=D("0.01")


def market_pairs(data, now):
    pairs={}
    for mid,m in data["markets"].items():
        if not market_open(m,now,end(m)):
            continue
        ts,ns=token_ids(m),names(m)
        if len(ts)==len(ns)==2 and len(set(ts))==2:
            mapping=dict(zip((str(n).casefold() for n in ns),ts))
            if set(mapping)=={"yes","no"}:
                pairs[mid]=(mapping["yes"],mapping["no"])
    return pairs


def _local_groups(data, now):
    """State vectors encode YES payouts; NO pays the complement."""
    pairs=market_pairs(data,now)
    markets=data["markets"]
    for eid,e in data["events"].items():
        ids=list(dict.fromkeys(data["event_market_ids"].get(eid) or []))
        gid=e.get("negRiskMarketID")
        if e.get("negRisk") is not True or not gid or len(ids)<2:
            continue
        valid=[m for m in ids if m in pairs and markets[m].get("negRisk") is True and markets[m].get("negRiskMarketID")==gid]
        augmented=e.get("negRiskAugmented") is not False
        # Do not speculate on which augmented slots have been named.
        if augmented:
            yield dict(label=e.get("title",eid),ids=[],states=[],review="Augmented Negative Risk: меняющиеся Other/placeholder; требуется вручную установить состав и правила.",event=eid)
            continue
        if len(valid)!=len(ids):
            # For a partial group, all selected YES can lose; model that explicitly.
            review="Неполная группа Negative Risk; учитывается сценарий победы вне выбранного набора."
        else:
            review=""
        if len(valid)<2 or len({t for m in valid for t in pairs[m]})!=2*len(valid):
            yield dict(label=e.get("title",eid),ids=[],states=[],review="Недостаточные или повторяющиеся токены Negative Risk; проверь состав группы.",event=eid)
            continue
        states=[tuple(int(i==j) for i in range(len(valid))) for j in range(len(valid))]
        if review:
            states.append((0,)*len(valid))
        yield dict(label=e.get("title",eid),ids=valid,states=states,review=review,event=eid)
    # Construct logical components, retaining every truth assignment satisfying all
    # inferred implications. These are hypotheses, never confirmed arbitrage.
    entries=[(markets[m],p,e) for m,p in pairs.items() for e in (markets[m].get("events") or [{}])]
    # A monotonic ladder has n+1 possible settlement patterns, not 2**n.
    ladders=defaultdict(dict)
    for m,_,e in entries:
        spec=threshold_spec(m,e)
        if spec is not None:
            key,value,direction=spec
            ladders[key][str(m["id"])]=(value,direction)
    covered=set()
    for key,ladder in ladders.items():
        ids=sorted(ladder,key=lambda m:(ladder[m][0],m))
        if not 2<=len(ids)<=40:
            continue
        values=sorted({v for v,_ in ladder.values()})
        direction=ladder[ids[0]][1]
        if len(values)<2 or any(d!=direction for _,d in ladder.values()):
            continue
        states=[]
        for cut in range(len(values)+1):
            states.append(tuple(int((values.index(ladder[m][0])<cut) if direction==1 else (values.index(ladder[m][0])>=cut)) for m in ids))
        yield dict(label="Лестница порогов: "+str(markets[ids[0]].get("question","")),ids=ids,states=states,
                   review="" if all(proven_threshold(markets[m],{}) is not None for m in ids) else "Вложенность порогов по тексту; вручную проверить расчёт и отмену.",event=None)
        covered.update((x,y) for x in ids for y in ids)
    edges=set()
    for a,_,b,_ in implication_pairs(entries):
        x,y=str(a["id"]),str(b["id"])
        if x!=y and x in pairs and y in pairs and (x,y) not in covered:
            edges.add((x,y))  # narrow y implies broad x
    # Exact same rules and source: bidirectional implication hypothesis.
    same=defaultdict(list)
    from legacy_scanner import normalized
    for m in pairs:
        x=markets[m]
        if x.get("description") and x.get("resolutionSource") and end(x):
            same[(normalized(x.get("question")),normalized(x["description"]),normalized(x["resolutionSource"]),end(x))].append(m)
    for ids in same.values():
        for x,y in zip(ids,ids[1:]):
            edges.update(((x,y),(y,x)))
    graph=defaultdict(set)
    for a,b in edges:
        graph[a].add(b);graph[b].add(a)
    unseen=set(graph)
    while unseen:
        root=min(unseen);todo=[root];component=set()
        while todo:
            x=todo.pop()
            if x in component:
                continue
            component.add(x);todo.extend(graph[x]-component)
        unseen-=component
        ids=sorted(component)
        if len(ids)>10:
            # Large components are decomposed into edges, with no silent claim of completeness.
            for a,b in sorted(edges):
                if a in component:
                    yield dict(label="Логическая пара",ids=[a,b],states=[(0,0),(1,0),(1,1)],review="Большой компонент разбит на пары; вложенность не доказана.",event=None)
            continue
        pos={x:i for i,x in enumerate(ids)}
        rel=[(pos[a],pos[b]) for a,b in edges if a in component]
        states=[s for s in product((0,1),repeat=len(ids)) if all(s[b]<=s[a] for a,b in rel)]
        if states:
            yield dict(label="Связанные логические рынки",ids=ids,states=states,review="Логические отношения требуют ручной проверки правил, отмен и источников.",event=None)


def groups(data, now):
    from semantic_graph import semantic_groups, joined_groups
    local = list(_local_groups(data, now))
    inferred = list(semantic_groups(data, market_pairs(data, now)))
    yield from local
    yield from inferred
    yield from joined_groups(local + inferred)


def instruments(group, data, books, mode, budget, pairs=None):
    """Actions have upfront capital, immediate sale revenue and final scenario payouts.
    Selling uses fully collateralized Split on the same market, with no shorting."""
    actions=[]
    pairs=pairs if pairs is not None else market_pairs(data,stamp(data["finished_at"]))
    states=group["states"]
    for j,mid in enumerate(group["ids"]):
        start=len(actions)
        if mid not in pairs:
            continue
        ts=pairs[mid]
        for k,t in enumerate(ts):
            payout=tuple(D(s[j] if k==0 else 1-s[j]) for s in states)
            b=books.get(t,{}).get("book",{})
            minimum=num(b.get("min_order_size"))
            if minimum is None or minimum<=0:
                continue
            for side in ("Buy","Sell"):
                if mode=="Maker":
                    if budget is None:
                        raise ValueError("Maker requires a finite budget")
                    p=passive(b,side)
                    lv=[(p,budget/max(p,D("0.001")))] if p is not None else []
                else:
                    lv=levels(b,"asks" if side=="Buy" else "bids")
                for p,q in lv:
                    f=ZERO if mode=="Maker" else fee(data["markets"][mid],p)
                    if f is None:
                        continue
                    # Each level is an LP variable; aggregate min order size across levels later.
                    actions.append(dict(mid=mid,token=t,name="YES" if k==0 else "NO",side=side,price=p,
                                        fee=f,cap=p+f if side=="Buy" else ZERO,
                                        revenue=p-f if side=="Sell" else ZERO,
                                        pay=payout if side=="Buy" else tuple(-v for v in payout),
                                        limit=q,minimum=minimum))
        # A split is useful only to collateralize available sales. Bound
        # its quantity by the largest actual sellable outcome depth.
        sell_depth=defaultdict(lambda:ZERO)
        for a in actions[start:]:
            if a["side"]=="Sell":
                sell_depth[a["token"]]+=a["limit"]
        limit=max(sell_depth.values(),default=ZERO)
        if budget is not None:
            limit=min(limit,budget)
        actions.append(dict(mid=mid,token="",name="полный набор",side="Split",price=D(1),fee=ZERO,cap=D(1),revenue=ZERO,
                            pay=(D(1),)*len(states),limit=limit,minimum=ZERO))
    return actions


@lru_cache(maxsize=1)
def solver_health():
    """Probe the actual interpreter and native HiGHS backend once per run."""
    info={"python":sys.executable,"python_version":sys.version.split()[0]}
    try:
        import numpy as np
        import scipy
        from scipy.optimize import linprog
        info.update(numpy=np.__version__,scipy=scipy.__version__)
        probe=linprog([-1.0],bounds=[(0.0,1.0)],method="highs",options={"time_limit":5.0})
        if not probe.success or abs(float(probe.x[0])-1.0)>1e-6:
            raise RuntimeError(f"HiGHS self-test: {probe.message}")
        info["ok"]=True
    except Exception as exc:
        info.update(ok=False,error=f"{type(exc).__name__}: {exc}")
    return info


def solve(actions, nstates, budget, diagnostic=None):
    """Maximize worst-case net profit at a configurable capital cap. LP relaxation
    then exact Decimal verification, with aggregate minimum order constraints
    enforced by dropping undersized actions and resolving."""
    import numpy as np
    from scipy.optimize import linprog
    from scipy.sparse import csr_matrix
    diagnostic=diagnostic if diagnostic is not None else {}
    def reject(reason,**details):
        diagnostic.update(reason=reason,**details)
        return None
    if not actions or not nstates:
        return reject("нет торговых инструментов/сценариев")
    n=len(actions)
    cap=[float(a["cap"]) for a in actions]
    constraints=[];rhs=[]
    if budget is not None:
        constraints.append(cap+[0.0]);rhs.append(float(budget))
    # z <= sale revenue + terminal payout - upfront capital in every state
    for j in range(nstates):
        constraints.append([float(a["cap"]-a["revenue"]-a["pay"][j]) for a in actions]+[1.0])
        rhs.append(0.0)
    # Each sale is covered by independently prefunded splits in its own market.
    split={a["mid"]:i for i,a in enumerate(actions) if a["side"]=="Split"}
    sales=defaultdict(list)
    for i,a in enumerate(actions):
        if a["side"]=="Sell":
            sales[(a["mid"],a["token"])].append(i)
    for (mid,_),ix in sales.items():
        row=[0.0]*(n+1)
        for i in ix:
            row[i]=1.0
        row[split[mid]]=-1.0
        constraints.append(row);rhs.append(0.0)
    bounds=[(0,float(a["limit"])) for a in actions]+[(None,None)]
    for _ in range(5):
        res=linprog([0.0]*n+[-1.0],A_ub=csr_matrix(constraints),b_ub=np.asarray(rhs),
                    bounds=bounds,method="highs",options={"time_limit":5.0})
        if not res.success:
            return reject("решатель не завершил модель",solver_code=int(res.status),solver_message=str(res.message))
        if res.x[-1]<=1e-7:
            return reject("нет положительного LP-решения",upper_bound=float(res.x[-1]))
        q=[min(a["limit"],max(ZERO,D(str(v)))).quantize(UNIT,rounding=ROUND_DOWN) for a,v in zip(actions,res.x)]
        totals=defaultdict(lambda:ZERO);mins={};indices=defaultdict(list)
        for i,a in enumerate(actions):
            if a["side"]=="Split":
                continue
            key=(a["mid"],a["token"],a["side"])
            totals[key]+=q[i];mins[key]=a["minimum"];indices[key].append(i)
        small=[k for k,v in totals.items() if ZERO<v<mins[k]]
        if small:
            for k in small:
                for i in indices[k]:
                    bounds[i]=(0,0)
            continue
        # rounding multiple sell levels down preserves collateral except when the
        # split was rounded down more; explicit verification is authoritative.
        for (mid,t),ix in sales.items():
            if sum(q[i] for i in ix)>q[split[mid]]:
                return reject("округление нарушило обеспечение")
        capital=sum(a["cap"]*v for a,v in zip(actions,q))
        revenue=sum(a["revenue"]*v for a,v in zip(actions,q))
        payouts=[sum(a["pay"][j]*v for a,v in zip(actions,q)) for j in range(nstates)]
        profit=min(payouts)+revenue-capital
        if capital<=0 or (budget is not None and capital>budget) or profit<=0 or min(payouts)<0:
            return reject("проверка Decimal не подтвердила прибыль",profit=str(profit),capital=str(capital))
        diagnostic.update(reason="положительное решение")
        return dict(actions=[dict(a,quantity=v) for a,v in zip(actions,q) if v],
                    capital=capital,revenue=revenue,payouts=payouts,profit=profit,roi=profit/capital*100)
    return reject("минимальный размер ордера не достигнут")


def write_report(data,out,refresh=False,budgets=(D(10),D(100),D(1000))):
    now=datetime.now(timezone.utc) if refresh else stamp(data["finished_at"])
    reports=[];review=[];checked=0;skipped=0
    pairs=market_pairs(data,now)
    try:
        import scipy
    except ImportError:
        (out/"multi_outcome.txt").write_text("Оптимизатор недоступен: установите зависимости из requirements.txt.",encoding="utf-8")
        return {"optimizer":"scipy missing"}
    pending=[]
    for g in groups(data,now):
        if not g["ids"]:
            review.append(g["label"]+": "+g["review"])
            continue
        if len(g["ids"])>40 or len(g["states"])>1024:
            skipped+=1;review.append(g["label"]+": слишком большая модель, не проверена.")
            continue
        checked+=1
        found=[]
        for mode in ("Taker","Maker"):
            for budget in budgets:
                a=instruments(g,data,data["books"],mode,budget,pairs)
                if len(a)>6000:
                    skipped+=1;review.append(g["label"]+": более 6000 уровней, оптимизация пропущена.")
                    continue
                r=solve(a,len(g["states"]),budget)
                if r:
                    found.append((mode,budget,r))
        if not found:
            continue
        pending.append((g,found))
    # Pack whole groups into shared batches, preserving simultaneity within
    # each group and minimizing repeated CLOB requests.
    jobs=[];batch=[];tokens=set();unverified=[]
    for g,found in pending:
        ids={t for m in g["ids"] for t in token_ids(data["markets"][m])}
        if not refresh or len(ids)>100:
            unverified.append((g,found,None));continue
        if len(tokens|ids)>100:
            jobs.append((batch,tokens));batch,tokens=[],set()
        batch.append((g,found));tokens.update(ids)
    if batch:
        jobs.append((batch,tokens))
    def request_group(job):
        entries,ids=job
        try:
            fresh,_,_=get_books(sorted(ids))
            return [(g,found,fresh) for g,found in entries]
        except (OSError,ValueError) as exc:
            return [(g,found,None) for g,found in entries]
    def checked_groups():
        yield from unverified
        with ThreadPoolExecutor(max_workers=6) as pool:
            for entries in pool.map(request_group,jobs):
                yield from entries
    for g,found,fresh in checked_groups():
        for mode,budget,r in found:
            reason=g["review"]
            if data.get("metadata_cache_hit"):
                reason+=" Метаданные из кэша; проверить статус и правила."
            rechecked=False
            if fresh is not None:
                new=solve(instruments(g,data,fresh,mode,budget,pairs),len(g["states"]),budget)
                if new:
                    r=new;rechecked=True
                else:
                    reason+=" Повторно не подтверждено."
            if not rechecked:
                reason+=" Свежий общий снимок не подтверждён."
            if rechecked:
                active={a["token"] for a in r["actions"] if a["token"]}
                stamps=[stamp(fresh.get(t,{}).get("book",{}).get("timestamp")) for t in active]
                recv=[stamp(fresh.get(t,{}).get("received_at")) for t in active]
                if not stamps or not all(stamps) or not all(recv) or (max(stamps)-min(stamps)).total_seconds()>5 or (max(recv)-min(recv)).total_seconds()>2:
                    reason+=" Разновременные метки стаканов."
                if any(end(data["markets"][m]) and end(data["markets"][m])<=datetime.now(timezone.utc) for m in g["ids"]):
                    reason+=" endDate наступил."
            if mode=="Maker":
                reason+=" Maker: условное исполнение всех заявок, глубина неизвестна."
            reports.append((r["roi"],mode,budget,g,r,reason.strip()))
    reports.sort(key=lambda x:(-x[0],-min(volume(data["markets"][m]) for m in x[3]["ids"]),min((end(data["markets"][m]).timestamp() for m in x[3]["ids"] if end(data["markets"][m])),default=float("inf"))))
    lines=["МУЛЬТИ-ИСХОДЫ — оптимизация максимальной минимальной прибыли при лимите капитала 10/100/1000 USD (исследовательские сценарии).",
           "Проверка всех смоделированных исходов, разные количества, покупки и продажи с предварительным Split; не используются заёмные позиции.",
           "LP с проверкой округления и минимальных ордеров; не исчерпывает все дискретные портфели. Комиссии оценочные, дополнительные расходы не учтены.",
           "Сначала чистая доходность; условный Maker и ручные гипотезы помечены. Сценарий полного исполнения не гарантирует реальное исполнение.\n"]
    paired={}
    for roi,mode,budget,g,r,reason in reports:
        key=(tuple(g["ids"]),tuple(g["states"]),g["review"],str(budget))
        item=paired.setdefault(key,dict(group=g,budget=budget,variants={}))
        item["variants"][mode]=(roi,r,reason)
    for i,item in enumerate(paired.values(),1):
        g,budget,variants=item["group"],item["budget"],item["variants"]
        dates=[end(data["markets"][m]) for m in g["ids"] if end(data["markets"][m])]
        date_label=min(dates).astimezone(ZONE).strftime("%d.%m %H:%M") if len(dates)==len(g["ids"]) else "неизвестно"
        lines.append(f"{i}. {g['label']} | объём от {min(volume(data['markets'][m]) for m in g['ids']):,.2f} USD | время по API {date_label} DE | бюджет {budget} USD")
        lines.append(f"  Проверено сценариев выплаты: {len(g['states'])}. Портфели Taker и Maker оптимизированы независимо и могут отличаться.")
        for mode in ("Taker","Maker"):
            lines.append("  "+mode+" — "+("рыночное исполнение" if mode=="Taker" else "пассивные лимитные заявки"))
            if mode not in variants:
                lines.append("  Положительный портфель не найден или недостаточно данных.")
                continue
            roi,r,reason=variants[mode]
            lines.append(f"  Доходность {roi:+.3f}%; капитал {r['capital']:.4f} USD; минимальная прибыль {r['profit']:.4f} USD.")
            lines.append("  "+(reason or "Модель стандартной Negative Risk группы; повторная проверка котировок выполнена."))
            for a in r["actions"]:
                m=data["markets"][a["mid"]]
                verb={"Buy":"Купить","Sell":"Продать","Split":"Создать через Split"}[a["side"]]
                lines.append(f"  {verb} {a['quantity']} × {a['name']} по {cents(a['price'])} | {m.get('question')} | {link(m)}")
            commission=sum(a["fee"]*a["quantity"] for a in r["actions"])
            lines.append(f"  Комиссия {commission:.4f} USD; выплата от {min(r['payouts']):.4f} до {max(r['payouts']):.4f} USD; поступления от продаж {r['revenue']:.4f} USD.")
        if g["review"]:
            for mid in g["ids"]:
                m=data["markets"][mid]
                lines.append(f"  Правила: {m.get('question')} — {m.get('description','')}")
        lines.append("")
    lines.append("\nОТДЕЛЬНАЯ РУЧНАЯ ПРОВЕРКА / ПРОПУСКИ\n"+"\n".join(review))
    (out/"multi_outcome.txt").write_text("\n".join(lines),encoding="utf-8")
    (out/"multi_review.txt").write_text("\n".join(review+[f"{g['label']} | {mode} | {reason}" for _,mode,_,g,_,reason in reports if g["review"]]),encoding="utf-8")
    return dict(groups_checked=checked,optimizer_scenarios=len(reports),optimizer_skipped=skipped,optimizer_manual=len(review))
