# Результати перевірки

Прогін через nginx на портативному стенді з PostgreSQL 16.13 та Redis 7.4.8.
Симулятор працював із тестовою затримкою 200–800 мс і без випадкових відмов; тимчасовий
503 запускався окремим сценарієм.

| Перевірка | Команда | Результат |
| --- | --- | --- |
| Автоматичні тести | `python -m pytest tests -q` | 22 passed |
| Контракт | `python -m openapi_spec_validator openapi.yaml` | OK |
| Наскрізні перевірки | `python scripts/check.py` | 34/34 PASS, зокрема 5 різних водіїв на 20 замовлень |
| Сумісність клієнта v1 | `python scripts/replay.py` | 5/5 PASS |
| Сумісність події v1 | `python scripts/replay.py --with-event` | `payment.requested` зі старим тілом → `succeeded` |
| Тимчасова недоступність | `python scripts/provider_down.py` | running → succeeded |
| Відновлення WebSocket | `python scripts/ws_recovery.py` | два шлюзи, 1012, дочитування без дубля, 1008 |
| Поступове оновлення | `python scripts/rolling.py` | 300/300 HTTP 200, 10,17 с, обидва `/ready` дали 503 під час заміни |

У цьому прогоні замінено процеси через `SIGTERM` на Windows. Конфігурація Compose
пройшла `docker compose config`; чистий запуск контейнерів і їх заміну ще не перевірено.

Деталі дослідів і керованих відмов — у розділах 7–8 [README](../README.md).
