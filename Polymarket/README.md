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
