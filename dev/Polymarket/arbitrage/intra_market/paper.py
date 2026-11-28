"""Read-only follow-up on past arbitrage signals, never assumes actual fills."""
import hashlib
import json
from bisect import bisect_right
from collections import defaultdict
from datetime import datetime, timezone
from decimal import Decimal as D
from arbitrage.intra_market.dynamics import database
from arbitrage.intra_market.analyzer import cents, link, stamp

LIMIT=10000
WINDOW=900


def observe(plan, history, now):
    """Only later observations; missing coverage remains unknown."""
    start=plan["ts"];stop=min(start+WINDOW,plan.get("end") or start+WINDOW)
    if stop<=start:
        return "недостаточно времени",0,0
    candidates=[];observed=0
    for leg in plan["legs"]:
        rows=history.get(leg["token"],[])
        relevant=[r for r in rows if start<r[0]<=stop]
        if relevant:
            observed+=1
        # A later ask crossing the buy price is a proxy for a possible maker fill;
        # it is not evidence that the order was in the queue or executed.
        good=[r[0] for r in relevant if r[2]<=leg["price"] and r[4]>=plan["qty"]]
        candidates.append(good)
    found=sum(bool(x) for x in candidates)
    if plan["mode"]=="Taker" and found==len(candidates):
        # Aligned price/depth observations within 2 s, not atomic execution.
        first=candidates[0]
        for t in first:
            if all(any(abs(u-t)<=1 for u in xs) for xs in candidates[1:]):
                return "вся связка повторно наблюдалась в пределах 2 с",found,0
    if plan["mode"]=="Maker" and found==len(candidates):
        return "все лимиты пересечены (не факт исполнения)",found,0
    loss=sum(x["price"]*plan["qty"] for x,good in zip(plan["legs"],candidates) if good)
    if now<stop:
        return "окно наблюдения ещё открыто",found,loss
    if observed<len(candidates):
        return "неполные данные",found,loss
    return ("часть цен наблюдалась" if found else "цены не наблюдались"),found,loss


def report(data,out,rows,db_path):
    c=database(db_path)
    try:
        c.execute("CREATE TABLE IF NOT EXISTS arb_plans(id TEXT PRIMARY KEY, ts REAL NOT NULL, plan TEXT NOT NULL)")
        now=stamp(data["finished_at"]).timestamp()
        newest=c.execute("SELECT max(ts) FROM quotes").fetchone()[0]
        now=max(now,newest or now)
        existing=c.execute("SELECT plan FROM arb_plans WHERE ts>=? ORDER BY ts DESC LIMIT ?",(now-86400,LIMIT)).fetchall()
        history=defaultdict(list)
        for t,*r in c.execute("SELECT token,ts,bid,ask,bid_size,ask_size FROM quotes ORDER BY token,ts"):
            history[t].append(r)
        counts=defaultdict(int)
        lines=["АРБИТРАЖ — повторная наблюдаемость ранее опубликованных сигналов, а не сделки.",
               "Проверяются только покупки полного набора одного рынка из базового анализатора.",
               "Окно 15 минут после сигнала; для Taker нужны котировки в пределах 2 с, для Maker — пересечение каждой цены. Реальная очередь неизвестна.",
               "Сценарии со спорными правилами и продажи не моделируются; неполные данные выделены отдельно."]
        for (raw,) in existing:
            p=json.loads(raw)
            status,n,loss=observe(p,history,now);counts[status]+=1
            lines.append(f"{p['title']} | {p['mode']} | {status} | частей {n}/{len(p['legs'])} | условный капитал под риском частичного исполнения до {loss:.4f} USD | {p['link']}")
        risk=["РИСК НЕПОЛНОГО ИСПОЛНЕНИЯ — текущие положительные расчётные сценарии.",
              "Для покупки полного набора на одну единицу возможна потеря стоимости незахеджированной части; для Split/продажи требуется предварительное обеспечение. Это верхняя оценка затрат, не прогноз убытка."]
        new=[]
        for r in rows:
            if r["review"] or not r["rechecked"] or not r["received"]:
                continue
            markets=data["markets"]
            title=markets[r["legs"][0][0]].get("question","")
            url=link(markets[r["legs"][0][0]])
            for mode in ("Taker","Maker"):
                v=r[mode]
                if not v or v["roi"]<=0:
                    continue
                q=v["minimum"]
                if mode=="Taker" and v["qty"]<q:
                    continue
                if r["direction"]=="Buy":
                    max_leg=max(v["prices"])*q
                    # For multiple legs, all but one might execute. Use total
                    # prefunded cost as conservative upper bound including fees.
                    exposure=v["capital"]*q
                    risk.append(f"{title} | {mode} | {len(r['legs'])} частей | минимум {q} каждой | наибольшая одиночная заявка {max_leg:.4f} USD | общий капитал под риском до {exposure:.4f} USD | {url}")
                    plan=dict(title=title,link=url,mode=mode,ts=r["received"].timestamp(),
                              end=r["end"].timestamp() if r["end"] else None,qty=float(q),
                              legs=[dict(token=t,price=float(p)) for (_,t,_),p in zip(r["legs"],v["prices"])])
                    raw=json.dumps(plan,ensure_ascii=False,sort_keys=True)
                    new.append((hashlib.sha256(raw.encode()).hexdigest(),plan["ts"],raw))
                else:
                    risk.append(f"{title} | {mode} | продажа полного набора | предварительный Split {v['capital']*q:.4f} USD | {url}")
        c.executemany("INSERT OR IGNORE INTO arb_plans VALUES (?,?,?)",new)
        c.execute("DELETE FROM arb_plans WHERE ts<?",(now-86400,))
        c.execute("DELETE FROM arb_plans WHERE id IN (SELECT id FROM arb_plans ORDER BY ts DESC LIMIT -1 OFFSET ?)",(LIMIT,))
        c.commit()
        lines.insert(4,"Итого ранее зарегистрированных: "+str(len(existing))+"; "+str(dict(counts)))
        (out/"arbitrage_replay.txt").write_text("\n".join(lines),encoding="utf-8")
        (out/"risk_review.txt").write_text("\n".join(risk),encoding="utf-8")
        return {"arb_replay_previous":len(existing),"arb_replay_registered":len(new),"arb_replay_status":dict(counts)}
    finally:
        c.close()
