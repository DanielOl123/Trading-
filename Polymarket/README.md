# Polymarket — сбор данных для анализа

`main.py` собирает снимок рынков с endDate на сегодня по Europe/Berlin (если endDate рынка отсутствует, используется endDate события). Фильтры объёма, цены, маржи, количества исходов и открытости удалены из сборщика. Закрытые рынки сохраняются как метаданные; отсутствующие стаканы отмечаются явно. Это снимок текущего состояния, не полная история торгов с полуночи.

## GitHub Actions

Откройте Actions → Polymarket daily snapshot → Run workflow. Первый запуск также инициируется изменением сборщика в main. Периодическое расписание не задано. Workflow сохраняет полный `snapshot.json` как artifact на 7 дней и публикует читаемые через GitHub файлы в ветку `market-data`, папку `latest`.

Для анализа в ChatGPT попросите: «Проанализируй последнюю выгрузку Polymarket из GitHub». Начальная точка: `latest/manifest.json`, далее `latest/index/*.json`, правила и полные стаканы в `latest/markets/*.json`, состав групп в `latest/events/*.json`. Автоматической отправки в чат нет. Проверяйте дату, время и отсутствующие книги. Никаких ордеров или доступа к кошельку.

## Локальный запуск

```powershell
python -m pip install tzdata
python Polymarket/main.py --output polymarket-data
```

Старый сканер с порогами сохранён отдельно в `legacy_scanner.py` для сравнения. Тесты: `python -m unittest discover -s Polymarket -p 'test_*.py'`.

## Самостоятельный анализ без GPT API

Workflow запускает analyzer.py после сбора. В artifact polymarket-research-reports и ветке market-data/latest/reports публикуются taker.txt, maker.txt, review.txt (спорные связки с правилами), market_making.txt (условный спред), volatility.txt (TOP-50 за 5/15/60 мин), history.json и summary.json. Сортировка арбитража по доходности, объёму, endDate; оба варианта исполнения в каждой записи. Никаких кошельков, ордеров, ключей или стороннего API. Повторный запрос использует существующий CLOB /books. Волатильность — диапазон собственных замеров средних цен, не история сделок; требуется минимум три замера, охватывающие 80% окна. Workflow запускается вручную или при изменении кода; расписание не задано. Передача в чат автоматически не происходит: откройте review.txt или попросите ChatGPT прочитать его из GitHub.

Локально:
python Polymarket/analyzer.py --snapshot polymarket-data/snapshot.json --output polymarket-data/reports --history polymarket-data/reports/history.json --refresh

Поддерживаются полные бинарные наборы (покупка/продажа), полные нерасширенные Negative Risk группы (все YES/NO), текстовые гипотезы вложенности и эквивалентности. Произвольные семантические комбинации, автоматическое доказательство правил и WebSocket не реализованы. Комиссии по https://docs.polymarket.com/trading/fees; неизвестная ставка не принимается за ноль. Ребейты, округления и сетевые расходы не учтены.
