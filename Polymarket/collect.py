#!/usr/bin/env python3
"""Read-only public Gamma API snapshot. No wallet or trading credentials."""
import collections
import datetime as dt
import json
import math
import pathlib
import tempfile
import time
import urllib.error
import urllib.parse
import urllib.request
from zoneinfo import ZoneInfo

ROOT = pathlib.Path(__file__).resolve().parent
API = "https://gamma-api.polymarket.com/markets/keyset"
TZ = ZoneInfo("Europe/Berlin")
UTC = dt.timezone.utc
MIN_LIQUIDITY_USD = 1000.0
MIN_VOLUME_USD = 1000.0
FIELDS = ("id", "conditionId", "slug", "question", "description", "resolutionSource",
          "endDate", "eventStartTime", "gameStartTime", "startDate", "active", "closed",
          "archived", "acceptingOrders", "outcomes", "outcomePrices", "volumeNum",
          "liquidityNum", "volume24hr", "bestBid", "bestAsk", "lastTradePrice",
          "updatedAt", "clobTokenIds", "feesEnabled", "category")

def utcstamp(value):
    return value.astimezone(UTC).isoformat().replace("+00:00", "Z")

def get(params):
    url = API + "?" + urllib.parse.urlencode(params)
    for attempt in range(4):
        try:
            req = urllib.request.Request(url, headers={"Accept": "application/json",
                                                        "User-Agent": "public-market-research/1.0"})
            with urllib.request.urlopen(req, timeout=25) as response:
                return json.load(response)
        except (urllib.error.URLError, TimeoutError) as exc:
            if isinstance(exc, urllib.error.HTTPError) and exc.code not in (429, 500, 502, 503, 504):
                raise
            if attempt == 3:
                raise
            time.sleep(2 ** attempt)

def pages(start, end, closed):
    params = {"limit": 100, "closed": str(closed).lower(), "include_tag": "true",
              "end_date_min": utcstamp(start), "end_date_max": utcstamp(end)}
    seen = set()
    while True:
        response = get(params)
        rows = response.get("markets")
        if not isinstance(rows, list):
            raise RuntimeError("Unexpected Gamma API response")
        yield rows
        cursor = response.get("next_cursor")
        if not cursor:
            return
        if cursor in seen:
            raise RuntimeError("Repeated pagination cursor; snapshot incomplete")
        seen.add(cursor)
        params["after_cursor"] = cursor

def decode_list(value):
    if isinstance(value, str):
        try:
            return json.loads(value)
        except ValueError:
            return value
    return value

def tags_of(obj):
    return [t.get("label") or t.get("slug") for t in (obj.get("tags") or [])
            if isinstance(t, dict) and (t.get("label") or t.get("slug"))]

def normalize(m):
    row = {key: m[key] for key in FIELDS if key in m}
    for key in ("outcomes", "outcomePrices", "clobTokenIds"):
        if key in row:
            row[key] = decode_list(row[key])
    events = m.get("events") or []
    row["events"] = [{k: e[k] for k in ("id", "slug", "title", "category", "endDate", "startTime")
                      if k in e} for e in events]
    row["tags"] = sorted(set(tags_of(m) + [t for e in events for t in tags_of(e)]))
    row["category"] = row.get("category") or next((e.get("category") for e in events
                                                    if e.get("category")), None)
    if events and events[0].get("slug"):
        row["url"] = "https://polymarket.com/event/" + events[0]["slug"]
    return row

def meets_minimum(value, minimum):
    try:
        number = float(value)
        return math.isfinite(number) and number >= minimum
    except (TypeError, ValueError):
        return False

def main():
    now = dt.datetime.now(TZ)
    request_path = ROOT / "request.json"
    request = json.loads(request_path.read_text(encoding="utf-8")) if request_path.exists() else {}
    first_day = dt.date.fromisoformat(request.get("date", now.date().isoformat()))
    days = int(request.get("days", 1))
    if not 1 <= days <= 8:
        raise ValueError("days must be in range 1..8")
    start = dt.datetime.combine(first_day, dt.time.min, TZ)
    end = dt.datetime.combine(first_day + dt.timedelta(days=days), dt.time.min, TZ)
    by_id = {}
    page_count = 0
    received = 0
    for closed in (False,):
        for page in pages(start, end, closed):
            page_count += 1
            received += len(page)
            for m in page:
                if m.get("closed") is not False:
                    continue
                if not m.get("id") or not m.get("endDate"):
                    raise RuntimeError("Market missing id/endDate")
                when = dt.datetime.fromisoformat(m["endDate"].replace("Z", "+00:00"))
                if start <= when < end:
                    row = normalize(m)
                    row["local_end_date"] = when.astimezone(TZ).date().isoformat()
                    by_id[str(m["id"])] = row
    # Deduplicate first, then apply sequential filters so counts reconcile.
    filter_counts = {"open_in_window": len(by_id)}
    by_id = {key: row for key, row in by_id.items()
             if row.get("acceptingOrders") is True}
    filter_counts["accepting_orders"] = len(by_id)
    by_id = {key: row for key, row in by_id.items()
             if meets_minimum(row.get("liquidityNum"), MIN_LIQUIDITY_USD)}
    filter_counts["liquidity_min"] = len(by_id)
    by_id = {key: row for key, row in by_id.items()
             if meets_minimum(row.get("volumeNum"), MIN_VOLUME_USD)}
    filter_counts["volume_min"] = len(by_id)
    groups = collections.defaultdict(list)
    for i in range(days):
        groups[(first_day + dt.timedelta(days=i)).isoformat()] = []
    for row in by_id.values():
        groups[row["local_end_date"]].append(row)
    data = ROOT / "data"
    with tempfile.TemporaryDirectory(dir=ROOT) as temp:
        stage = pathlib.Path(temp)
        manifest = {"fetched_at": utcstamp(dt.datetime.now(TZ)), "timezone": str(TZ),
                    "window_start": start.isoformat(), "window_end_exclusive": end.isoformat(),
                    "source": API, "market_filter": "closed=false, acceptingOrders=true, liquidityNum>=1000, volumeNum>=1000",
                    "filters": {"closed": False, "acceptingOrders": True,
                                "liquidity_min_usd": MIN_LIQUIDITY_USD,
                                "volume_total_min_usd": MIN_VOLUME_USD,
                                "missing_numeric_values": "excluded"},
                    "filter_counts": filter_counts, "request_id": request.get("request_id"), "date_basis": "market.endDate", "pagination_complete": True,
                    "pages": page_count, "received_rows": received, "unique_markets": len(by_id),
                    "days": {}}
        for day in sorted(groups):
            rows = sorted(groups[day], key=lambda r: (r.get("endDate", ""), str(r["id"])))
            files = []
            for i in range(0, len(rows), 100):
                name = f"{day}-{i // 100 + 1:04}.jsonl"
                (stage / name).write_text("".join(json.dumps(r, ensure_ascii=False) + "\n"
                                                  for r in rows[i:i+100]), encoding="utf-8")
                files.append(name)
            taxonomy = {
                "Crypto": {"crypto", "cryptocurrency", "cryptocurrencies"},
                "Esports": {"esports", "e-sports"},
                "Sports": {"sports", "sport"},
                "Weather": {"weather", "temperature"},
                "Politics": {"politics", "elections", "us politics"},
                "Geopolitics": {"geopolitics", "global politics"},
                "Economics": {"economy", "economics"},
                "Finance": {"finance", "financial markets"},
                "Technology": {"tech", "technology", "ai"},
                "Entertainment": {"entertainment", "pop culture", "culture"},
                "Science": {"science"},
            }
            def broad_category(r):
                values = {str(r.get("category") or "").strip().lower()}
                values.update(str(t).strip().lower() for t in r.get("tags", []))
                return next((name for name, labels in taxonomy.items() if values & labels),
                            r.get("category") or "Unclassified")
            counts = collections.Counter(broad_category(r) for r in rows)
            open_counts = collections.Counter(broad_category(r) for r in rows
                                               if r.get("closed") is False)
            accepting = collections.Counter(broad_category(r) for r in rows
                                            if r.get("acceptingOrders") is True)
            manifest["days"][day] = {"markets": len(rows), "categories": dict(counts),
                                      "accepting_orders": sum(accepting.values()),
                                      "accepting_orders_categories": dict(accepting),
                                      "open": sum(r.get("closed") is False for r in rows),
                                      "open_categories": dict(open_counts),
                                      "files": files}
        (stage / "manifest.json").write_text(json.dumps(manifest, ensure_ascii=False, indent=2)
                                             + "\n", encoding="utf-8")
        data.mkdir(exist_ok=True)
        for old in data.glob("*.jsonl"):
            old.unlink()
        for new in stage.iterdir():
            new.replace(data / new.name)
    print(json.dumps(manifest, ensure_ascii=False))

if __name__ == "__main__":
    main()
