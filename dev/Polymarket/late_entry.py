"""Late entry screening: market price is not calibrated probability."""
from decimal import Decimal as D
from datetime import datetime
import re

LOW=D(".90")
HIGH=D(".98")
MAX_MINUTES=120


def eligible(bid,ask,minutes):
    return 0<bid<ask<1 and LOW<=(bid+ask)/2<=HIGH and 0<minutes<=MAX_MINUTES


def stability(rows,asof,seconds=900):
    # Reject future observations; use midpoint, not ask, to judge stability.
    xs=sorted((r for r in rows if 0<=asof-r[0]<=seconds),key=lambda r:r[0])
    if len(xs)<3:
        return None
    span=xs[-1][0]-xs[0][0]
    gaps=[b[0]-a[0] for a,b in zip(xs,xs[1:])]
    # Observations at least every five minutes and at least 80% of the window.
    if span<.8*seconds or asof-xs[-1][0]>60 or max(gaps)>seconds/3:
        return None
    mids=[(r[1]+r[2])/2 for r in xs]
    peak=mids[0];drawdown=0
    for p in mids:
        peak=max(peak,p);drawdown=max(drawdown,peak-p)
    return dict(n=len(xs),span=span,minimum=min(mids),maximum=max(mids),
                fraction_high=sum(p>=float(LOW)-1e-10 for p in mids)/len(mids),
                drawdown=drawdown,change=mids[-1]-mids[0],max_gap=max(gaps))


def warnings(m,bid,ask,minimum,depth,history,quote_age):
    result=[]
    if bid<LOW:
        result.append("Bid ниже 90¢: высокая цена покупки не подтверждена встречным спросом")
    if ask-bid>D(".02"):
        result.append("широкий спред >2¢")
    if minimum is None or depth<minimum:
        result.append("недостаточная или неизвестная глубина минимальной заявки")
    if quote_age is None or quote_age>60 or quote_age<0:
        result.append("котировка старше 60 секунд или время неизвестно")
    if history is None:
        result.append("нет достаточной истории за 15 минут")
    elif history["minimum"]<float(LOW)-1e-10 or history["drawdown"]>.02+1e-10:
        result.append("высокая цена нестабильна")
    if m.get("sportsMarketType") or m.get("gameId") or m.get("gameStartTime"):
        result.append("спортивное событие: endDate может означать начало, а не конец")
    return result


# Gamma already exposes game state. No external scores or API keys are needed.
CLOCK_MAX_AGE=180
SOCCER_FINAL_MINUTE=75
CLOCK_FINAL_MINUTES=10

def parse_time(value):
    try:
        dt=datetime.fromisoformat(str(value).replace("Z","+00:00"))
        return dt if dt.tzinfo else None
    except (ValueError,TypeError):
        return None


def is_game(m):
    return bool(m.get("sportsMarketType") or m.get("gameId") or m.get("gameStartTime") or
                any(e.get("gameId") or e.get("startTime") and e.get("teams") for e in m.get("events") or []))


def game_state(m):
    events=[e for e in m.get("events") or [] if e.get("gameId") or e.get("startTime") and e.get("teams")]
    # Use the newest observation; when equal prefer an explicitly ended game.
    return max(events,key=lambda e:(str(e.get("updatedAt") or ""),e.get("ended") is True),default={})


def market_open(m,now,expiry):
    if m.get("closed") is not False or m.get("acceptingOrders") is not True or m.get("archived") is True:
        return False
    if is_game(m):
        e=game_state(m)
        if e.get("ended") is True:
            return False
        # The scheduled kickoff is not the closing time of an order book.
        # A match without status may still be tradable; late entry is stricter.
        if e.get("live") is True or parse_time(m.get("gameStartTime") or e.get("startTime")):
            return True
    return expiry is None or expiry>now


def late_window(m,now,expiry):
    """Return (minutes, label, status) or None; sports only verified live final phase.
    Remaining game clock is NOT elapsed wall time or guaranteed trading cutoff.
    """
    if not is_game(m):
        if expiry is None:
            return None
        minutes=(expiry-now).total_seconds()/60
        return (minutes,"до endDate","") if 0<minutes<=MAX_MINUTES else None
    e=game_state(m)
    start=parse_time(e.get("startTime") or m.get("gameStartTime"))
    updated=parse_time(e.get("updatedAt"))
    if e.get("live") is not True or e.get("ended") is True or not start or start>now or not updated:
        return None
    if not 0<=(now-updated).total_seconds()<=CLOCK_MAX_AGE:
        return None
    typ=str(m.get("sportsMarketType") or "").casefold()
    # User requests the end of the entire game, not a half, quarter or map.
    if re.search(r"(^|_)(first_half|second_half|halftime|q[1-4]|p[1-3]|quarter|period|map|set)(_|$)",typ):
        return None
    period=str(e.get("period") or "").strip().upper()
    elapsed=str(e.get("elapsed") or "").strip()
    sport=e.get("sport") or {}
    league=str(sport.get("sport") or "") if isinstance(sport,dict) else str(sport)
    tags={str(t.get("slug","")).casefold() for t in e.get("tags") or [] if isinstance(t,dict)}
    minutes=None
    if "soccer" in tags and period in {"2H","H2","2ND HALF"}:
        match=re.fullmatch(r"(\d{1,3})(?:\+(\d{1,2}))?'?",elapsed)
        if match:
            minute=int(match.group(1))
            if SOCCER_FINAL_MINUTE<=minute<90:
                minutes=90-minute
            # At 90+ added time is unknown; do not pretend zero means closing.
    elif league in {"nba","wnba","cbb","cwbb","nfl","cfb","nhl"}:
        final=(period in {"Q4","4Q"} if league in {"nba","wnba","cwbb","nfl","cfb"} else
               period in {"H2","2H"} if league=="cbb" else period in {"P3","3P"})
        clock=re.fullmatch(r"(\d{1,2}):([0-5]\d)",elapsed)
        if final and clock:
            minutes=int(clock.group(1))+int(clock.group(2))/60
            if not 0<minutes<=CLOCK_FINAL_MINUTES:
                minutes=None
    if minutes is None:
        return None
    status=f"{period}, таймер {elapsed}; счёт {e.get('score') or 'неизвестен'}; данные {updated.isoformat()}"
    return (minutes,"игровое время до конца основного времени",status)
