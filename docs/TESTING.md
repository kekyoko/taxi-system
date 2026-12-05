# Матриця перевірок

| Рівень | Що перевіряє | Команда | Очікування |
| --- | --- | --- | --- |
| Статичний | синтаксис, імпорти | `python -m compileall -q app simulator gateway client scripts tests` | без помилок |
| Модульний | правила та сумісність | `python -m pytest tests -q` | усі пройдено |
| Контракт | OpenAPI 3.1 | `python -m openapi_spec_validator openapi.yaml` | OK |
| Наскрізний | базові сценарії через nginx | `python scripts/check.py` | усі пройдено |
| Сумісність | запити клієнта v1 | `python scripts/replay.py` | 5/5 PASS |
| Відмова | тимчасовий 503 | `python scripts/provider_down.py` | running → succeeded |
| Відновлення | зупинка шлюзу й дочитування | `python scripts/ws_recovery.py` | 1012, відновлення без дублів, 1008 після виходу |
| Навантаження | послідовна заміна `app-a` та `app-b` | `python scripts/rolling.py` | щонайменше 300 запитів, не більш ніж 0,5 % технічних помилок |

Перед наскрізними перевірками стенд має бути запущений, а клієнтські запити йти лише
через `http://localhost:8080`. Прямі порти `8001/8002/8085/8086/8087` призначені для
діагностики й порівняння екземплярів.
