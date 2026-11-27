"""Read-only daily Polymarket snapshot; no volume, margin or outcome filters."""
import argparse
import gzip
import json
import time
from datetime import date, datetime, time as wall_time, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import Request, urlopen
from zoneinfo import ZoneInfo

GAMMA = "https://gamma-api.polymarket.com"
CLOB = "https://clob.polymarket.com/books"
ZONE = ZoneInfo("Europe/Berlin")


def utc_now():
    return datetime.now(timezone.utc).isoformat()


def fetch(url, payload=None):
    headers = {"Accept": "application/json", "Accept-Encoding": "gzip",
               "User-Agent": "daily-market-research/1.0"}
    body = None
    if payload is not None:
        headers["Content-Type"] = "application/json"
        body = json.dumps(payload).encode()
    for attempt in range(5):
        try:
            with urlopen(Request(url, data=body, headers=headers), timeout=45) as res:
                raw = res.read()
                if res.headers.get("Content-Encoding") == "gzip":
                    raw = gzip.decompress(raw)
                return json.loads(raw)
        except HTTPError as exc:
            if exc.code not in (429, 500, 502, 503, 504) or attempt == 4:
                raise
            delay = exc.headers.get("Retry-After", "")
            time.sleep(min(60, int(delay)) if delay.isdigit() else 2 ** attempt)
        except (URLError, TimeoutError):
            if attempt == 4:
                raise
            time.sleep(2 ** attempt)


def pages(kind, params):
    params = dict(params, limit=100)
    seen = set()
    while True:
        response = fetch(f"{GAMMA}/{kind}/keyset?{urlencode(params, doseq=True)}")
        rows = response.get(kind)
        if not isinstance(rows, list):
            raise ValueError(f"Unexpected {kind} response")
        yield from rows
        cursor = response.get("next_cursor")
        if not cursor:
            return
        if cursor in seen:
            raise RuntimeError(f"Repeated {kind} cursor")
        seen.add(cursor)
        params["after_cursor"] = cursor


def local_day(raw):
    if not isinstance(raw, str):
        return None
    try:
        if len(raw) == 10:
            return date.fromisoformat(raw)
        stamp = datetime.fromisoformat(raw.replace("Z", "+00:00"))
        return stamp.astimezone(ZONE).date() if stamp.tzinfo else None
    except ValueError:
        return None


def token_ids(market):
    raw = market.get("clobTokenIds")
    if isinstance(raw, str):
        try:
            raw = json.loads(raw)
        except ValueError:
            return []
    return [str(t) for t in raw if str(t).isdigit()] if isinstance(raw, list) else []


def event_meta(event):
    return {k: v for k, v in event.items() if k != "markets"}


def collect_markets(today):
    start = datetime.combine(today, wall_time.min, ZONE)
    stop = datetime.combine(today + timedelta(days=1), wall_time.min, ZONE)
    window = {"end_date_min": (start - timedelta(days=1)).astimezone(timezone.utc).isoformat(),
              "end_date_max": (stop + timedelta(days=1)).astimezone(timezone.utc).isoformat()}
    markets, events, group_members, sources = {}, {}, {}, {}
    for status in ("false", "true"):
        count = 0
        for market in pages("markets", dict(window, closed=status, include_tag="true")):
            count += 1
            related = market.get("events") or []
            if local_day(market.get("endDate")) == today or (not market.get("endDate") and any(
                    local_day(e.get("endDate")) == today for e in related if isinstance(e, dict))):
                markets[str(market["id"])] = market
                for event in related:
                    if isinstance(event, dict) and event.get("id") is not None:
                        events[str(event["id"])] = event_meta(event)
        sources[f"markets_closed_{status}_window"] = count
    for event in pages("events", dict(window, closed="any")):
        eid = str(event["id"])
        nested = event.get("markets") or []
        selected = [m for m in nested if local_day(m.get("endDate") or event.get("endDate")) == today]
        if not selected:
            continue
        events[eid] = event_meta(event)
        group_members[eid] = [str(m["id"]) for m in nested]
        for market in selected:
            mid = str(market["id"])
            merged = {**market, **markets.get(mid, {})}
            related = {str(e["id"]): event_meta(e) for e in
                       (merged.get("events") or []) if isinstance(e, dict) and e.get("id") is not None}
            related[eid] = event_meta(event)
            merged["events"] = list(related.values())
            markets[mid] = merged
    missing_events = {str(e["id"]) for m in markets.values() for e in (m.get("events") or [])
                      if isinstance(e, dict) and e.get("id") is not None} - group_members.keys()
    ids = sorted(missing_events)
    for offset in range(0, len(ids), 50):
        for event in pages("events", {"id": ids[offset:offset+50], "closed": "any"}):
            eid = str(event["id"])
            events[eid] = event_meta(event)
            group_members[eid] = [str(m["id"]) for m in event.get("markets") or []]
    return markets, events, group_members, sources


def get_books(tokens):
    books, missing, errors = {}, [], []
    def batch(ids):
        stamp = utc_now()
        try:
            rows = fetch(CLOB, [{"token_id": t} for t in ids])
        except HTTPError as exc:
            if exc.code in (400, 404, 422):
                if len(ids) > 1:
                    n = len(ids) // 2
                    batch(ids[:n])
                    batch(ids[n:])
                else:
                    missing.append(ids[0])
                    errors.append({"token_id": ids[0], "http_status": exc.code})
                return
            raise
        if not isinstance(rows, list):
            raise ValueError("Unexpected CLOB response")
        wanted = set(ids)
        for book in rows:
            token = str(book.get("asset_id"))
            if token in wanted:
                books[token] = {"requested_at": stamp, "received_at": utc_now(), "book": book}
        missing.extend(t for t in ids if t not in books)
    for offset in range(0, len(tokens), 100):
        batch(tokens[offset:offset+100])
    return books, sorted(set(missing)), errors


def quote(book, side):
    rows = []
    for row in book.get(side, []):
        try:
            price, size = Decimal(str(row["price"])), Decimal(str(row["size"]))
            if price.is_finite() and size.is_finite() and 0 <= price <= 1 and size > 0:
                rows.append((price, size))
        except (ArithmeticError, KeyError, TypeError):
            continue
    if not rows:
        return None
    price = (min if side == "asks" else max)(p for p, _ in rows)
    return {"price": str(price), "size": str(sum(s for p, s in rows if p == price))}


def write_json(path, data):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(data, ensure_ascii=False, separators=(",", ":"), allow_nan=False),
                    encoding="utf-8")


def export(out):
    started = utc_now()
    today = datetime.now(ZONE).date()
    markets, events, memberships, sources = collect_markets(today)
    tokens = sorted({t for m in markets.values() for t in token_ids(m)})
    print(f"{today}: {len(markets)} markets, {len(tokens)} tokens", flush=True)
    books, missing, errors = get_books(tokens)
    if datetime.now(ZONE).date() != today:
        raise RuntimeError("Local date changed during collection; retry.")
    full = {"schema": 1, "date": today.isoformat(), "timezone": str(ZONE),
            "started_at": started, "finished_at": utc_now(), "sources": sources,
            "markets": markets, "events": events, "event_market_ids": memberships,
            "books": books, "missing_books": missing, "book_errors": errors}
    write_json(out / "snapshot.json", full)
    index = []
    for mid, market in sorted(markets.items()):
        related = [str(e["id"]) for e in market.get("events") or []
                   if isinstance(e, dict) and e.get("id") is not None]
        ids = token_ids(market)
        filename = f"markets/{mid}.json"
        if not mid.isdecimal():
            raise ValueError(f"Unexpected market id: {mid}")
        write_json(out / filename, {"market": market, "event_ids": related,
                                    "event_market_ids": {e: memberships.get(e) for e in related},
                                    "books": {t: books.get(t) for t in ids}})
        item = {k: market.get(k) for k in ("id", "question", "slug", "endDate", "closed",
                "active", "acceptingOrders", "outcomes", "volumeNum", "volume24hr",
                "liquidityNum", "negRisk", "negRiskMarketID", "sportsMarketType",
                "line", "gameId", "feesEnabled", "feeSchedule")}
        item.update({"event_ids": related, "path": filename, "quotes": [
            {"token_id": t, "bid": quote(books[t]["book"], "bids"),
             "ask": quote(books[t]["book"], "asks"),
             "timestamp": books[t]["book"].get("timestamp"),
             "min_order_size": books[t]["book"].get("min_order_size"),
             "received_at": books[t]["received_at"]}
            if t in books else {"token_id": t, "missing": True} for t in ids]})
        index.append(item)
    chunks = []
    for offset in range(0, len(index), 25):
        filename = f"index/{offset//25:04d}.json"
        write_json(out / filename, index[offset:offset+25])
        chunks.append(filename)
    for eid in sorted(events):
        if eid.isdecimal():
            write_json(out / f"events/{eid}.json",
                       {"event": events[eid], "market_ids": memberships.get(eid)})
    manifest = {k: full[k] for k in ("schema", "date", "timezone", "started_at",
                                     "finished_at", "sources")}
    manifest.update({"market_count": len(markets), "token_count": len(tokens),
                     "book_count": len(books), "missing_book_count": len(missing),
                     "index_files": chunks, "full_snapshot_artifact": "snapshot.json",
                     "market_date_rule": "market.endDate; event.endDate fallback; Europe/Berlin",
                     "snapshot_not_history": True})
    write_json(out / "manifest.json", manifest)
    print(json.dumps(manifest, ensure_ascii=False), flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, default=Path("polymarket-data"))
    args = parser.parse_args()
    export(args.output)


if __name__ == "__main__":
    main()
