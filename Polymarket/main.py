import argparse
import gzip
import json
import sys
from datetime import datetime, timezone
from decimal import Decimal
from io import TextIOWrapper
from urllib.parse import urlencode
from urllib.request import Request, urlopen

GAMMA = "https://gamma-api.polymarket.com/events/keyset"
CLOB = "https://clob.polymarket.com/books"
MIN_VOLUME = Decimal("10000")
MIN_EDGE = Decimal("0.02")


def fetch_json(url, payload=None):
    headers = {"Accept": "application/json", "Accept-Encoding": "gzip",
               "User-Agent": "polymarket-quotes/1.0"}
    body = None
    if payload is not None:
        headers["Content-Type"] = "application/json"
        body = json.dumps(payload).encode()
    with urlopen(Request(url, data=body, headers=headers), timeout=20) as response:
        data = response.read()
        if response.headers.get("Content-Encoding") == "gzip":
            data = gzip.decompress(data)
    return json.loads(data)


def load_events(slug, limit):
    params = {"closed": "false", "limit": 100}
    if slug:
        params["slug"] = slug
    events = []
    cursors = set()
    while True:
        if limit is not None:
            params["limit"] = min(100, limit - len(events))
        page = fetch_json(f"{GAMMA}?{urlencode(params)}")
        if not isinstance(page, dict) or not isinstance(page.get("events"), list):
            raise ValueError("Gamma вернула неожиданный ответ")
        events.extend(page["events"])
        cursor = page.get("next_cursor")
        if not cursor or (limit is not None and len(events) >= limit):
            return [event for event in events
                    if event.get("active") is True and event.get("archived") is not True]
        if cursor in cursors:
            raise ValueError("Gamma повторила курсор, обход событий не завершён")
        cursors.add(cursor)
        params["after_cursor"] = cursor


def trading_volume(market):
    try:
        raw_volume = market.get("volumeNum")
        if raw_volume is None:
            raw_volume = market.get("volume")
        volume = Decimal(str(raw_volume if raw_volume is not None else "0"))
        return volume if volume.is_finite() else Decimal(0)
    except ArithmeticError:
        return Decimal(0)


def decode_list(value):
    if isinstance(value, str):
        try:
            return json.loads(value)
        except ValueError:
            return value
    return value


def binary_tokens(market):
    if (market.get("closed") is not False or market.get("acceptingOrders") is not True
            or market.get("archived") is True or trading_volume(market) <= MIN_VOLUME):
        return None
    outcomes = decode_list(market.get("outcomes"))
    tokens = decode_list(market.get("clobTokenIds"))
    if not isinstance(outcomes, list) or not isinstance(tokens, list):
        return None
    if len(outcomes) != 2 or len(tokens) != 2 or not all(
        isinstance(token, str) and token.isdecimal() for token in tokens
    ) or tokens[0] == tokens[1]:
        return None
    mapping = dict(zip((str(outcome).lower() for outcome in outcomes), tokens))
    if mapping.keys() == {"yes", "no"}:
        return mapping["yes"], mapping["no"]
    return None


def best_level(book, side):
    levels = []
    for row in book.get(side, []):
        price, size = Decimal(row["price"]), Decimal(row["size"])
        if price.is_finite() and size.is_finite() and 0 < price < 1 and size > 0:
            levels.append((price, size))
    if not levels:
        return None
    best_price = (min if side == "asks" else max)(price for price, _ in levels)
    return best_price, sum(size for price, size in levels if price == best_price)


def negative_risk_group(event, markets):
    group_id = event.get("negRiskMarketID")
    return (
        event.get("negRisk") is True
        and event.get("negRiskAugmented") is False
        and bool(group_id)
        and len(markets) >= 2
        and len(markets) == len(event["markets"])
        and all(market.get("negRisk") is True and market.get("negRiskMarketID") == group_id
                for market, _ in markets)
        and len({token for _, pair in markets for token in pair}) == 2 * len(markets)
    )


def candidate(label, legs, books, levels, payout, min_edge):
    if any((token, side) not in levels for _, token, side in legs):
        return None
    prices_and_sizes = [levels[token, side] for _, token, side in legs]
    quantity = min(size for _, size in prices_and_sizes)
    minimums = [Decimal(books[token].get("min_order_size") or "0") for _, token, _ in legs]
    if any(not minimum.is_finite() or minimum < 0 for minimum in minimums):
        return None
    if quantity < max(minimums):
        return None
    total = sum(price for price, _ in prices_and_sizes)
    edge = Decimal(payout) - total
    if edge > 0 and edge >= min_edge:
        details = [(name, side, price) for (name, _, side), (price, _) in zip(legs, prices_and_sizes)]
        return edge, quantity, label, details
    return None


def cents(price):
    value = format(price * 100, "f")
    if "." in value:
        value = value.rstrip("0").rstrip(".")
    return value.replace(".", ",") + "¢"


def purchase_summary(yes_price, no_price):
    total = yes_price + no_price
    difference = 1 - total
    if difference > 0:
        result = f"прибыль {cents(difference)} на комплект"
    elif difference < 0:
        result = f"убыток {cents(-difference)} на комплект"
    else:
        result = "без прибыли"
    return f"YES {cents(yes_price)} + NO {cents(no_price)} = {cents(total)} → {result}"


def scan(events, books, min_edge):
    levels = {}
    for token, book in books.items():
        level = best_level(book, "asks")
        if level is not None:
            levels[token, "asks"] = level

    opportunities = []
    market_count = 0
    seen_pairs = set()

    def add(label, legs, payout, volume, summary=None):
        opportunity = candidate(label, legs, books, levels, payout, min_edge * payout)
        if opportunity is not None:
            opportunities.append((volume, summary, opportunity))

    for event in events:
        markets = []
        for market in event.get("markets") or []:
            pair = binary_tokens(market)
            if pair is None:
                continue
            markets.append((market, pair))
            if pair in seen_pairs:
                continue
            seen_pairs.add(pair)
            market_count += 1
            yes, no = pair
            title = market.get("question") or market["id"]
            yes_ask = levels.get((yes, "asks"))
            no_ask = levels.get((no, "asks"))
            if yes_ask is not None and no_ask is not None:
                add(title, [("YES", yes, "asks"), ("NO", no, "asks")], 1,
                    trading_volume(market), purchase_summary(yes_ask[0], no_ask[0]))

        if negative_risk_group(event, markets):
            title = event.get("title") or event["id"]
            for index, name, payout in ((0, "YES", 1), (1, "NO", len(markets) - 1)):
                legs = [(f"{name} · {market.get('question') or market['id']}", pair[index], "asks")
                        for market, pair in markets]
                add(f"Комбинаторная · покупка всех {name} · {title}", legs, payout,
                    min(trading_volume(market) for market, _ in markets))

    print(f"\nПроверено событий: {len(events)}, бинарных рынков: {market_count}, "
          f"стаканов: {len(books)}, найдено связок: {len(opportunities)}.")
    return sorted(opportunities, key=lambda row: (row[0], row[2][0]), reverse=True)


def main():
    parser = argparse.ArgumentParser(description="Снимок котировок и арбитражных связок Polymarket")
    parser.add_argument("--events", type=int, help="Ограничить число событий для быстрой проверки")
    parser.add_argument("--slug", help="Проверить одно событие по slug из ссылки Polymarket")
    parser.add_argument("--min-edge", type=Decimal, default=MIN_EDGE,
                        help="Минимальная доля от выплаты, например 0.02 для 2%%")
    args = parser.parse_args()
    if args.events is not None and args.events < 1:
        parser.error("--events должен быть положительным")
    if not args.min_edge.is_finite() or not MIN_EDGE <= args.min_edge <= 1:
        parser.error("--min-edge должен быть в диапазоне от 0.02 до 1")

    try:
        print("Загружаю открытые события Polymarket…", flush=True)
        events = load_events(args.slug, 1 if args.slug else args.events)
        tokens = list(dict.fromkeys(token for event in events for market in event.get("markets") or []
                                    for token in (binary_tokens(market) or ())))
        print(f"Активных событий: {len(events)}. Запрашиваю стаканы для {len(tokens)} токенов…",
              flush=True)
        books = {}
        started = datetime.now(timezone.utc)
        batch_size = 100
        for start in range(0, len(tokens), batch_size):
            batch = tokens[start:start + batch_size]
            requested = set(batch)
            response = fetch_json(CLOB, [{"token_id": token} for token in batch])
            if not isinstance(response, list):
                raise ValueError("CLOB вернул неожиданный ответ")
            books.update((book["asset_id"], book) for book in response if book.get("asset_id") in requested)
        finished = datetime.now(timezone.utc)
        print(f"Запросы стаканов UTC: {started:%H:%M:%S}–{finished:%H:%M:%S}")
        if len(books) != len(tokens):
            print(f"Стаканов без ответа: {len(tokens) - len(books)} из {len(tokens)}.")
        opportunities = scan(events, books, args.min_edge)
    except (OSError, ValueError, ArithmeticError, KeyError) as exc:
        print(f"Ошибка получения или обработки котировок: {exc}", file=sys.stderr)
        return 1

    print(f"\nПокупка · запас от {args.min_edge * 100:g}% выплаты · до комиссий")
    if not opportunities:
        print("Связок, проходящих оба фильтра, нет.")
    for volume, summary, (edge, quantity, label, details) in opportunities:
        if summary is not None:
            print(f"  {label} · {summary} · объём {volume:,.2f} USD · до {quantity:f} комплектов")
            continue
        print(f"  {label} · прибыль {cents(edge)} на комплект · до {quantity:f} комплектов "
              f"· минимальный объём рынка в корзине {volume:,.2f} USD")
        for name, _, price in details:
            print(f"    {name} @ {cents(price)}")
    return 0


if __name__ == "__main__":
    for stream in (sys.stdout, sys.stderr):
        if isinstance(stream, TextIOWrapper):
            stream.reconfigure(encoding="utf-8")
    raise SystemExit(main())
