"""Independent arithmetic on frozen raw quotes, not the production analyzer."""
import json
import sys
import re
from collections import Counter
from decimal import Decimal as D
from datetime import datetime
from itertools import combinations
from pathlib import Path

def read_list(v):
    return json.loads(v) if isinstance(v,str) else v or []

def ts(x):
    try:
        return datetime.fromisoformat(str(x).replace("Z","+00:00"))
    except ValueError:
        return None

def fees(m,p):
    if m.get("feesEnabled") is False:
        return D(0)
    s=m.get("feeSchedule") or {}
    if m.get("feesEnabled") is not True or str(s.get("exponent")) not in ("1","1.0") or s.get("rate") is None:
        return None
    return D(str(s["rate"]))*p*(1-p)

def best(w,side):
    rows=[(D(str(x["price"])),D(str(x["size"]))) for x in w.get("book",{}).get(side,[])]
    rows=[(p,q) for p,q in rows if 0<p<1 and q>0]
    if not rows:return None
    p=(min if side=="asks" else max)(p for p,q in rows)
    return p,sum(q for x,q in rows if x==p)

def audit(data):
    now=ts(data["finished_at"])
    books={**data["books"],**data["final_book_overrides"]}
    for t in data["final_book_removed"]:books.pop(t,None)
    markets=data["markets"];resolved=set(data.get("resolved_tokens",[]))
    result=Counter();examples=[]
    pairs={};yn={}
    for mid,m in markets.items():
        t=read_list(m.get("clobTokenIds"));n=read_list(m.get("outcomes"))
        if m.get("closed") is not False or m.get("acceptingOrders") is not True or m.get("archived") is True or len(t)!=2 or len(n)!=2:
            continue
        if any(str(x) in resolved for x in t):continue
        expiry=ts(m.get("endDate"))
        if expiry and expiry.tzinfo and expiry<=now and not (m.get("gameId") or m.get("sportsMarketType") or m.get("gameStartTime")):continue
        if any(e.get("ended") is True for e in m.get("events") or [] if e.get("gameId")):continue
        t=list(map(str,t));pairs[mid]=t
        if {str(x).lower() for x in n}=={"yes","no"}:
            yn[mid]=dict(zip(map(lambda x:str(x).lower(),n),t))
    def check(kind,legs,payout,side):
        result[kind+"_total"]+=1
        values=[];sizes=[]
        for mid,t in legs:
            w=books.get(t,{})
            received=ts(w.get("received_at"))
            if not received or not 0<=(now-received).total_seconds()<=30:
                result[kind+"_stale_or_missing"]+=1;return
            quote=best(w,side)
            if not quote:
                result[kind+"_empty_side"]+=1;return
            p,q=quote;f=fees(markets[mid],p)
            if f is None:
                result[kind+"_unknown_fee"]+=1;return
            values.append(p+f if side=="asks" else p-f);sizes.append(q)
        result[kind+"_priced"]+=1
        profit=payout-sum(values) if side=="asks" else sum(values)-payout
        if profit>0:
            result[kind+"_positive_top"]+=1
            if len(examples)<20:examples.append({"kind":kind,"markets":[m for m,t in legs],"edge":str(profit),"top_depth":str(min(sizes))})
    for mid,t in pairs.items():
        for side in ("asks","bids"):
            check("binary_"+side,[(mid,x) for x in t],D(1),side)
    for eid,e in data["events"].items():
        ids=data["event_market_ids"].get(eid) or []
        gid=e.get("negRiskMarketID")
        if e.get("negRisk") is not True or e.get("negRiskAugmented") is not False or not gid or len(ids)<2 or len(set(ids))!=len(ids):continue
        valid=[mid for mid in ids if mid in yn and markets[mid].get("negRisk") is True and markets[mid].get("negRiskMarketID")==gid]
        if len(valid)<2:continue
        if len(valid)==len(ids):
            check("neg_risk_yes",[(m,yn[m]["yes"]) for m in valid],D(1),"asks")
        for subset in [valid]+(list(combinations(valid,2)) if len(valid)>2 else []):
            check("neg_risk_no",[(m,yn[m]["no"]) for m in subset],D(len(subset)-1),"asks")
    rows_report={}
    for name,rows in data["final_reports"].items():
        errors=[]
        for row in rows:
            if row.get("manual_only"):
                if name not in ("01_arbitrage.txt","03_late_entry.txt") or any(row.get(k) is not None for k in ("profit","capital","roi","fees")):
                    errors.append({"title":row["title"],"reason":"manual group incorrectly presented as calculated profit"})
                continue
            profit,capital,roi=map(D,(row["profit"],row["capital"],row["roi"]))
            if not (profit>0 and capital>0 and abs(roi-profit/capital*100)<D("0.000001")):
                errors.append({"title":row["title"],"reason":"ROI/capital/profit"})
            if name=="01_arbitrage.txt":continue
            mid=row["ids"][0];t=row["tokens"][0]
            m=markets[mid];qprice=best(books.get(t,{}),"asks")
            if name=="02_market_making.txt":
                bid=best(books.get(t,{}),"bids")
                tick=D(str(books.get(t,{}).get("book",{}).get("tick_size") or 0))
                buy,sell,q=map(D,(row["maker_buy"],row["maker_sell"],row["maker_qty"]))
                if not bid or not qprice or tick<=0 or buy!=bid[0]+tick or sell!=qprice[0]-tick or not buy<sell or q>min(bid[1],qprice[1]) or D(row["fees"])!=0 or capital!=q*buy or profit!=q*(sell-buy):
                    errors.append({"title":row["title"],"reason":"maker quote/depth/capital/profit"})
                continue
            match=re.search(r"Купить(?: сейчас)? ([0-9.]+) × .*? по ([0-9.]+)¢",row["lines"][0])
            if not match or not qprice:
                errors.append({"title":row["title"],"reason":"missing entry price"});continue
            q,p=D(match[1]),D(match[2])/100
            f=fees(m,p)
            if f is None or p!=qprice[0] or q>qprice[1] or abs(capital-q*(p+f))>D("0.000001"):
                errors.append({"title":row["title"],"reason":"entry price/depth/capital"})
            if name=="03_late_entry.txt":
                bid=best(books.get(t,{}),"bids")
                if not bid or not D(".90")<=(bid[0]+p)/2<=D(".98"):
                    errors.append({"title":row["title"],"reason":"pre-fee midpoint outside 90–98%"})
                if row.get("evidence_kind")!="fact" or D(row.get("probability","0"))!=1 or abs(profit-(q-capital))>D("0.000001"):
                    errors.append({"title":row["title"],"reason":"late payout"})
            else:
                exit_match=re.search(r"по ([0-9.]+)¢",row["lines"][1])
                if exit_match:
                    target=D(exit_match[1])/100;sf=fees(m,target)
                    if sf is None or abs(profit-(q*(target-sf)-capital))>D("0.000001"):
                        errors.append({"title":row["title"],"reason":"swing exit/profit"})
        rows_report[name]={"rows":len(rows),"errors":errors}
    return {"as_of":data["finished_at"],"scope":"independent binary and standard Negative Risk top-of-book on final fresh observations; not proof of simultaneous execution; no independent LP or exhaustive logical/maker ranking",
            "checks":dict(result),"positive_examples":examples,"published_rows":rows_report,"bot":data["arbitrage"]}

if __name__=="__main__":
    result=audit(json.loads(Path(sys.argv[1]).read_text(encoding="utf-8")))
    Path(sys.argv[2]).write_text(json.dumps(result,ensure_ascii=False,indent=2),encoding="utf-8")
    print(json.dumps({k:v for k,v in result.items() if k!="bot"},ensure_ascii=False),flush=True)
