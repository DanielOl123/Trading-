"""Late entry screening: market price is not calibrated probability."""
from decimal import Decimal as D

LOW=D(".95")
HIGH=D(".999")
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
                fraction_high=sum(p>=.95-1e-10 for p in mids)/len(mids),
                drawdown=drawdown,change=mids[-1]-mids[0],max_gap=max(gaps))


def warnings(m,bid,ask,minimum,depth,history,quote_age):
    result=[]
    if bid<LOW:
        result.append("Bid ниже 95¢: высокая цена покупки не подтверждена встречным спросом")
    if ask-bid>D(".02"):
        result.append("широкий спред >2¢")
    if minimum is None or depth<minimum:
        result.append("недостаточная или неизвестная глубина минимальной заявки")
    if quote_age is None or quote_age>60 or quote_age<0:
        result.append("котировка старше 60 секунд или время неизвестно")
    if history is None:
        result.append("нет достаточной истории за 15 минут")
    elif history["minimum"]<.95-1e-10 or history["drawdown"]>.02+1e-10:
        result.append("высокая цена нестабильна")
    if m.get("sportsMarketType") or m.get("gameId") or m.get("gameStartTime"):
        result.append("спортивное событие: endDate может означать начало, а не конец")
    return result
