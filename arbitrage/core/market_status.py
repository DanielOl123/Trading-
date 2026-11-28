"""Market availability shared by all arbitrage strategies."""
from datetime import datetime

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

