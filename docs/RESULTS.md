# Результати перевірки

Короткий знімок останнього повного прогону на локальному стенді.

| Перевірка | Команда | Результат |
| --- | --- | --- |
| Автоматичні тести | `python -m pytest tests -q` | 19 passed |
| Контракт | `python -m openapi_spec_validator openapi.yaml` | OK |
| Наскрізні перевірки | `python scripts/check.py` | 33/33 PASS |
| Сумісність клієнта v1 | `python scripts/replay.py` | 5/5 PASS |
| Тимчасова недоступність | `python scripts/provider_down.py` | running → succeeded |
| Поступове оновлення | `python scripts/rolling.py` | 300 запитів, 0 технічних помилок |

Деталі дослідів і керованих відмов — у розділах 7–8 [README](../README.md).
