"""Independent late-entry evidence. No private APIs, orders or downloaded code."""
import calendar
import json
import re
import time
from datetime import datetime, timedelta, timezone
from decimal import Decimal as D
from functools import lru_cache
from math import sqrt
from urllib.request import urlopen
from zoneinfo import ZoneInfo
from late_entry import is_game, game_state

URL="https://data-api.binance.vision/api/v3/klines"
ASSETS={"bitcoin":"BTC","ethereum":"ETH"}
ET=ZoneInfo("America/New_York")

def norm(value):
    return " ".join(str(value or "").split()).casefold()

def category(m):
    if is_game(m):
        return "sport"
    tags=[str(t.get("slug") or t.get("label") or "") for e in m.get("events") or [] for t in e.get("tags") or [] if isinstance(t,dict)]
    text=norm(" ".join([str(m.get("question") or ""),str(m.get("category") or ""),*tags]))
    for cat,words in (("crypto",r"\b(bitcoin|btc|ethereum|eth|solana|crypto|xrp|dogecoin)\b"),
                      ("weather",r"\b(weather|temperature|rain|snow|hurricane|storm)\b"),
                      ("economy",r"\b(inflation|gdp|cpi|unemployment|fed|interest rate|jobs)\b"),
                      ("politics",r"\b(election|president|vote|politics|parliament|senate)\b"),
                      ("finance",r"\b(stocks|stock|nasdaq|s&p|finance|shares|gold|oil)\b"),
                      ("science",r"\b(science|space|earthquake|launch)\b"),
                      ("entertainment",r"\b(movie|box office|music|oscars|entertainment)\b")):
        if re.search(words,text):
            return cat
    return "other"

def close_contract(m,now,expiry):
    """Only the fully recognized Binance noon ET close rule, including source and fallback."""
    q=norm(m.get("question"))
    hit=re.fullmatch(r"(?:will )?(bitcoin|ethereum) (?:be )?above \$?([0-9][0-9,.]*)(k)? on ([a-z]+) (\d{1,2})(?:,? (\d{4}))?\?",q)
    if not hit or not expiry:
        return None
    asset,amount,k,month,day,year=hit.groups()
    sym=ASSETS[asset];pair=sym+"/USDT";src="https://www.binance.com/en/trade/"+sym+"_USDT"
    rule=(f'This market will resolve to "Yes" if the Binance 1 minute candle for {pair} 12:00 in the ET timezone (noon) on the date specified in the title has a final "Close" price higher than the price specified in the title. Otherwise, this market will resolve to "No". '
          f'The resolution source for this market is Binance, specifically the {pair} "Close" prices currently available at {src} with "1m" and "Candles" selected on the top bar. '
          f'Please note that this market is about the price according to Binance {pair}, not according to other sources or spot markets. '
          'Price precision is determined by the number of decimal places in the source.')
    if norm(m.get("description"))!=norm(rule) or norm(m.get("resolutionSource")).rstrip("/")!=norm(src):
        return None
    try:
        # Use the actual deadline to disambiguate year; reject contradictory dates.
        month_index=[x.casefold() for x in calendar.month_name].index(month)
        local=expiry.astimezone(ET)
        target=datetime(int(year or local.year),month_index,int(day),12,tzinfo=ET).astimezone(timezone.utc)
        strike=D(amount.replace(",",""))*(1000 if k else 1)
        if not strike.is_finite() or strike<=0 or not target<=expiry<=target+timedelta(hours=12):
            return None
    except (ValueError,ArithmeticError):
        return None
    return sym+"USDT",strike,int(target.timestamp()*1000)

@lru_cache(maxsize=32)
def candles(symbol,minute):
    """One bounded public data request per asset/minute; reject gaps and partial bars."""
    if symbol not in {"BTCUSDT","ETHUSDT"}:
        return ()
    try:
        with urlopen(URL+"?symbol="+symbol+"&interval=1m&limit=1000",timeout=3) as response:
            rows=json.loads(response.read(400000))
        cutoff=minute*60000
        out=[]
        for r in rows:
            start,finish=int(r[0]),int(r[6])
            if start%60000 or finish!=start+59999:
                return ()
            if finish>=cutoff:
                continue
            close=D(str(r[4]))
            if not close.is_finite() or close<=0:
                return ()
            out.append((start,close))
        if not out or out[-1][0]!=cutoff-60000 or any(b[0]-a[0]!=60000 for a,b in zip(out,out[1:])):
            return ()
        return tuple(out)
    except Exception:
        return ()

def wilson_lower(wins,n):
    if n<=0:
        return 0.
    z=1.96;p=wins/n
    return (p+z*z/(2*n)-z*sqrt((p*(1-p)+z*z/(4*n))/n))/(1+z*z/n)

def historical_estimate(rows,horizon,strike,yes):
    """Disjoint historical returns, chronological split. Exploratory, not live-calibrated."""
    if horizon<1 or horizon>120 or len(rows)<2*horizon+1:
        return None
    close=rows[-1][1]
    threshold=strike/close
    outcomes=[]
    # No overlapping return windows and no use of market quotes.
    for i in range(0,len(rows)-horizon,horizon):
        ratio=rows[i+horizon][1]/rows[i][1]
        outcomes.append(int((ratio>threshold)==yes))
    cut=len(outcomes)//2
    train,test=outcomes[:cut],outcomes[cut:]
    if min(len(train),len(test))<100:
        return None
    p1=sum(train)/len(train);p2=sum(test)/len(test)
    lower=min(wilson_lower(sum(train),len(train)),wilson_lower(sum(test),len(test)))
    return p1,p2,lower,len(train),len(test)

def crypto_close(m,name,now,expiry):
    spec=close_contract(m,now,expiry)
    if not spec or norm(name) not in {"yes","no"}:
        return None
    symbol,strike,target=spec
    minute=int(now.timestamp()//60)
    # After the settlement candle is closed, no price forecast is needed.
    rows=candles(symbol,minute)
    src=URL+"?symbol="+symbol+"&interval=1m"
    if not rows:
        return {"category":"crypto","reason":"Binance недоступен или свечи неполные","source":src,"facts":[]}
    yes=norm(name)=="yes"
    target_close=next((v for t,v in rows if t==target),None)
    if target_close is not None and now.timestamp()*1000>=target+60000:
        won=(target_close>strike)==yes
        return {"category":"crypto","source":src,"facts":[f"Закрытая расчётная свеча {symbol}: {target_close}; порог {strike}; UTC {datetime.fromtimestamp(target/1000,timezone.utc).isoformat()}"],
                "probability":D(1) if won else D(0),"validated":True,"kind":"fact",
                "reason":"Условие проверено по точно распознанному правилу; официальная выплата ещё не гарантирована."}
    last,close=rows[-1]
    if last>=target:
        return {"category":"crypto","source":src,"facts":[],"reason":"Расчётная свеча отсутствует; прогноз запрещён."}
    horizon=(target-last)//60000
    facts=[f"Последняя закрытая свеча {symbol}: {close}; порог {strike}; до расчётной свечи {horizon} мин."]
    estimate=historical_estimate(rows,horizon,strike,yes)
    if estimate:
        p1,p2,lower,n1,n2=estimate
        facts.append(f"Экспериментальная частота исторических исходов: train {p1:.2%} (n={n1}), holdout {p2:.2%} (n={n2}), нижняя оценка {lower:.2%}. Это не калиброванная вероятность.")
    return {"category":"crypto","source":src,"facts":facts,"reason":"Статистическая модель ещё не валидирована на независимых реальных событиях; AUTO запрещён.","validated":False}

# Adapters can be added here after independent validation of their data and rules.
PROVIDERS=(crypto_close,)

def evaluate(m,name,now,expiry):
    for provider in PROVIDERS:
        try:
            result=provider(m,name,now,expiry)
        except Exception:
            continue
        if result is not None:
            return result
    cat=category(m)
    e=game_state(m) if cat=="sport" else {}
    facts=[]
    if e:
        facts.append("Gamma: счёт "+str(e.get("score") or "неизвестен")+"; период "+str(e.get("period") or "неизвестен")+"; таймер "+str(e.get("elapsed") or "неизвестен"))
    return {"category":cat,"source":str(m.get("resolutionSource") or "не указан"),"facts":facts,
            "reason":"Нет подтверждённого независимого адаптера для этих правил/исхода.","validated":False}
