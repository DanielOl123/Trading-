# Polymarket — внутрирыночный арбитраж

Read-only scanner: no account credentials, orders or automated trading.

## Пользователь

Скачайте только папку `Polymarket/` или используйте ветку `user`, которая публикуется из main. Python 3.12 рекомендован.

```bash
python -m pip install -r requirements.txt
python main.py
```

Единственный публичный отчёт: `output/arbitrage.txt`. В нём только покупка полного набора исходов одного рынка и продажа после Split, с прежними критериями. AUTO означает проверенный расчёт выплат и совместно перепроверенные котировки, не гарантию исполнения.

По умолчанию полный цикл, затем обновление только найденных вариантов до Enter. Enter запускает новый поиск; Ctrl+C завершает работу. `--once` выполняет один цикл, `--continuous` включает автоматические циклы, `--output` задаёт другую папку. Технические файлы и архив прежних отчётов находятся в `output/_technical/`. Рынки выбираются по локальной дате Europe/Berlin; лимит отображения — 10 вариантов.

## Разработка

`dev/Polymarket/` — исходные модули, `tests/Polymarket/` — тесты, `.github/` — сборка и CI. Пользовательская сборка не требует этих папок.

```bash
python dev/build_polymarket.py
python dev/build_polymarket.py --check
PYTHONPATH=dev/Polymarket python -m unittest discover -s tests/Polymarket -p 'test_*.py'
```

Поиск использует публичные стаканы, комиссии, глубину, минимальный объём и совместную проверку котировок. Комбинаторный и мульти-исходный поиск отсутствуют. Сделки не исполняются.
