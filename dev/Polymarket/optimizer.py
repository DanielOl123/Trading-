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
from market_status import market_open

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


def groups(data, now):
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


