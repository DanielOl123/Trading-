import argparse
import gzip
import json
import re
import sys
import time
from collections import defaultdict
from datetime import date, datetime, timezone
from itertools import combinations
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError
from decimal import Decimal
from io import TextIOWrapper
from urllib.parse import urlencode
from urllib.request import Request, urlopen

GAMMA = "https://gamma-api.polymarket.com/events/keyset"
CLOB = "https://clob.polymarket.com/books"
MIN_VOLUME = Decimal("5000")
MIN_EDGE = Decimal("0.005")
SCAN_INTERVAL = 30
TIMEZONE = "Europe/Berlin"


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


def expiry(market, event):
    """Use the market endDate, or the event endDate if absent."""
    raw = market.get("endDate") or event.get("endDate")
    if not isinstance(raw, str):
        return None
    try:
        if len(raw) == 10:
            return date.fromisoformat(raw)
        value = datetime.fromisoformat(raw.replace("Z", "+00:00"))
        return value.astimezone(timezone.utc) if value.tzinfo is not None else None
    except ValueError:
        return None


def market_on_day(market, event, today, zone):
    end = expiry(market, event)
    if isinstance(end, datetime):
        return end.astimezone(zone).date() == today
    return end == today


def eligible_pair(market, event, today, zone):
    return binary_tokens(market) if market_on_day(market, event, today, zone) else None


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


THRESHOLD = re.compile(
    r"(?P<op>\b(?:above|below|over|under|greater than|less than|more than|"
    r"at least|at most|higher than|lower than|exceed|reach)\s+)"
    r"(?P<number>\$?(?:\d{1,3}(?:,\d{3})+|\d+)(?:\.\d+)?[kmb]?)"
    r"(?!\w|[.,]\d)", re.IGNORECASE,
)
WIN_MARGIN = re.compile(r"^(will .+? win) by (?:more than|at least) (\d+(?:\.\d+)?) points\?$")


def normalized(value):
    return " ".join(str(value or "").casefold().split())


def threshold_spec(market, event):
    """Conservative text matching, not a proof of contract settlement."""
    question = normalized(market.get("question"))
    matches = list(THRESHOLD.finditer(question))
    if len(matches) != 1:
        return None
    match = matches[0]
    raw = match.group("number")
    number = raw.lstrip("$").replace(",", "")
    factor = {"k": 1000, "m": 1000000, "b": 1000000000}.get(number[-1], 1)
    if factor != 1:
        number = number[:-1]
    value = Decimal(number) * factor
    op = match.group("op").strip()
    direction = -1 if op in {"below", "under", "less than", "at most", "lower than"} else 1
    description = normalized(market.get("description"))
    end = expiry(market, event)
    if not description or end is None:
        return None
    # Require the full rules to match after masking the exact threshold.
    rule_pattern = r"(?<![\w$.,])" + re.escape(raw) + r"(?!\w|[.,]\d)"
    rules, count = re.subn(rule_pattern, "<threshold>", description)
    if not count:
        # Some official price ladders use identical settlement text and
        # explicitly reference the price specified in the title instead.
        title_threshold = re.search(
            r"\b(?:price|threshold|value|number|amount|level)\s+(?:specified|stated|given|indicated)\s+in\s+the\s+(?:market\s+)?(?:title|question)\b",
            description)
        if not title_threshold or not normalized(market.get("resolutionSource")):
            return None
        rules=description
    question_key = question[:match.start("number")] + "<threshold>" + question[match.end("number"):]
    key = (question_key, rules, normalized(market.get("resolutionSource")), end, raw.startswith("$"))
    return key, value, direction


def proven_threshold(market, event):
    """Recognize only explicit, identical settlement grammar; never infer from a title alone."""
    spec=threshold_spec(market,event)
    if spec is None or not normalized(market.get("resolutionSource")):
        return None
    if not isinstance(expiry(market,{}),datetime):
        return None
    question=normalized(market.get("question"))
    # Require explicit UTC settlement timestamp, an exact comparator, and a binary fallback.
    pattern=r'will (?P<asset>bitcoin|btc|ethereum|eth) be (?P<op>above|below) (?P<value>\$(?:\d{1,3}(?:,\d{3})+|\d+)(?:\.\d+)?) at (?P<when>\d{4}-\d{2}-\d{2} \d{2}:\d{2} utc)\?'
    match=re.fullmatch(pattern,question)
    if not match:
        return None
    asset,op,_,when=match.groups()
    try:
        datetime.strptime(when,"%Y-%m-%d %H:%M utc")
    except ValueError:
        return None
    # No extra clauses, cancellation exceptions, or unmatched wording are allowed.
    rules=f'this market resolves to "yes" if the price of {asset} at {when} is strictly {op} the price specified in the title. otherwise, this market resolves to "no".'
    if normalized(market.get("description"))!=rules:
        return None
    return spec


def proven_implication(broad,narrow):
    a=proven_threshold(broad,{})
    b=proven_threshold(narrow,{})
    return bool(a and b and a[0]==b[0] and a[2]==b[2] and
                ((a[1]<b[1]) if a[2]==1 else (a[1]>b[1])))


def implication_pairs(entries):
    """Yield (broader YES, narrower NO) candidates; all require manual rule review."""
    thresholds = defaultdict(list)
    winners = defaultdict(list)
    margins = []
    for market, pair, event in entries:
        spec = threshold_spec(market, event)
        if spec is not None:
            key, value, direction = spec
            thresholds[key].append((value, direction, market, pair))
        question = normalized(market.get("question"))
        end = expiry(market, event)
        if not event.get("id") or end is None or not normalized(market.get("description")):
            continue
        scope = (str(event["id"]), end, normalized(market.get("resolutionSource")))
        winners[scope, question].append((market, pair))
        match = WIN_MARGIN.fullmatch(question)
        if match and Decimal(match.group(2)) > 0:
            margins.append((scope, match.group(1) + "?", market, pair))

    seen = set()
    for group in thresholds.values():
        for left, right in combinations(group, 2):
            if left[0] == right[0]:
                continue
            low, high = sorted((left, right), key=lambda row: row[0])
            broad, narrow = (low, high) if low[1] == 1 else (high, low)
            key = broad[3][0], narrow[3][1]
            if broad[3] != narrow[3] and key not in seen:
                seen.add(key)
                yield broad[2], broad[3], narrow[2], narrow[3]
    for scope, question, narrow_market, narrow_pair in margins:
        for broad_market, broad_pair in winners.get((scope, question), []):
            key = broad_pair[0], narrow_pair[1]
            if broad_pair != narrow_pair and key not in seen:
                seen.add(key)
                yield broad_market, broad_pair, narrow_market, narrow_pair


def scan(events, books, min_edge, today, zone):
    levels = {}
    for token, book in books.items():
        level = best_level(book, "asks")
        if level is not None:
            levels[token, "asks"] = level

    opportunities = []
    market_count = 0
    seen_pairs = set()
    entries = []

    def add(label, legs, payout, volume, summary=None):
        opportunity = candidate(label, legs, books, levels, payout, min_edge * payout)
        if opportunity is not None:
            opportunities.append((volume, summary, opportunity))

    for event in events:
        markets = []
        for market in event.get("markets") or []:
            pair = eligible_pair(market, event, today, zone)
            if pair is None:
                continue
            markets.append((market, pair))
            if pair in seen_pairs:
                continue
            seen_pairs.add(pair)
            market_count += 1
            entries.append((market, pair, event))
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

    for broad, broad_pair, narrow, narrow_pair in implication_pairs(entries):
        broad_title = broad.get("question") or broad["id"]
        narrow_title = narrow.get("question") or narrow["id"]
        add("Комбинаторная · ПРЕДВАРИТЕЛЬНО (проверить правила расчёта)",
            [(f"YES · {broad_title}", broad_pair[0], "asks"),
             (f"NO · {narrow_title}", narrow_pair[1], "asks")],
            1, min(trading_volume(broad), trading_volume(narrow)))

    print(f"\nПроверено событий: {len(events)}, бинарных рынков: {market_count}, "
          f"стаканов: {len(books)}, найдено связок: {len(opportunities)}.")
    return sorted(opportunities, key=lambda row: (row[0], row[2][0]), reverse=True)


def main():
    parser = argparse.ArgumentParser(description="Снимок котировок и арбитражных связок Polymarket")
    parser.add_argument("--events", type=int, help="Ограничить число событий для быстрой проверки")
    parser.add_argument("--slug", help="Проверить одно событие по slug из ссылки Polymarket")
    parser.add_argument("--min-edge", type=Decimal, default=MIN_EDGE,
                        help="Минимальная доля от выплаты, например 0.005 для 0.5%%")
    parser.add_argument("--interval", type=int, default=SCAN_INTERVAL,
                        help="Пауза между сканированиями в секундах (по умолчанию 30)")
    parser.add_argument("--once", action="store_true", help="Выполнить один проход")
    args = parser.parse_args()
    if args.interval < 1:
        parser.error("--interval должен быть положительным")
    if args.events is not None and args.events < 1:
        parser.error("--events должен быть положительным")
    if not args.min_edge.is_finite() or not MIN_EDGE <= args.min_edge <= 1:
        parser.error("--min-edge должен быть в диапазоне от 0.005 до 1")

    try:
        zone = ZoneInfo(TIMEZONE)
    except ZoneInfoNotFoundError:
        print("Не найдена база часовых поясов. Установите: python -m pip install tzdata",
              file=sys.stderr)
        return 1

    try:
        while True:
            status = run_scan(args, zone)
            if args.once:
                return status
            print(f"\nСледующее сканирование через {args.interval} с. Ctrl+C для остановки.",
                  flush=True)
            time.sleep(args.interval)
    except KeyboardInterrupt:
        print("\nСканирование остановлено.")
        return 0


def run_scan(args, zone):
    today = datetime.now(zone).date()
    try:
        print(f"\nДата рынков: {today:%d.%m.%Y} ({TIMEZONE})", flush=True)
        print("Загружаю открытые события Polymarket…", flush=True)
        events = load_events(args.slug, 1 if args.slug else args.events)
        tokens = list(dict.fromkeys(token for event in events for market in event.get("markets") or []
                                    for token in (eligible_pair(market, event, today, zone) or ())))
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
        if datetime.now(zone).date() != today:
            print("Дата изменилась во время сканирования; снимок пропущен.")
            return 0
        opportunities = scan(events, books, args.min_edge, today, zone)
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
        print(f"  {label} · потенциальная валовая маржа {cents(edge)} на комплект · до {quantity:f} комплектов "
              f"· минимальный объём рынка в корзине {volume:,.2f} USD")
        for name, _, price in details:
            print(f"    {name} @ {cents(price)}")
    return 0


if __name__ == "__main__":
    for stream in (sys.stdout, sys.stderr):
        if isinstance(stream, TextIOWrapper):
            stream.reconfigure(encoding="utf-8")
    raise SystemExit(main())
