# Матриця перевірок

| Рівень | Що перевіряє | Команда | Очікування |
| --- | --- | --- | --- |
| Статичний | синтаксис, імпорти | `python -m compileall -q app simulator gateway client scripts tests` | без помилок |
| Модульний | правила та сумісність | `python -m pytest tests -q` | 19 passed |
| Контракт | OpenAPI 3.1 | `python -m openapi_spec_validator openapi.yaml` | OK |
| Наскрізний | усі пункти через nginx | `python scripts/check.py` | 33/33 PASS |
| Сумісність | запити клієнта v1 | `python scripts/replay.py` | 5/5 PASS |
| Відмова | тимчасовий 503 | `python scripts/provider_down.py` | running → succeeded |
| Навантаження | canary під трафіком | `python scripts/rolling.py` | 300 запитів, 0 технічних помилок |

Перед наскрізними перевірками стенд має бути запущений, а клієнтські запити йти лише
через `http://localhost:8080`. Прямі порти `8001/8002/8085/8086/8087` призначені для
діагностики й порівняння екземплярів.
