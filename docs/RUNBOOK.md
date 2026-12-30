# Експлуатаційний довідник

Короткі дії для запуску, перевірки й діагностики стенда.

## Запуск

```bash
docker compose up -d --build
docker compose ps
```

Ця команда піднімає і Web (`:8080`), і DPC (`:8095`) з одного `docker-compose.yml`.

Міграції та демодані виконуються сервісами `migrate` і `seed` автоматично. Вручну:

```bash
docker compose run --rm migrate
docker compose run --rm seed
```

## Перевірка готовності

```bash
curl -i http://localhost:8080/health
curl -i http://localhost:8080/ready
curl -I http://localhost:8080/web/
```

- `/health` — процес живий.
- `/ready` — 200, коли екземпляр готовий; 503 під час drain (поступове завершення).
- Клієнтські запити Web йдуть лише через `http://localhost:8080`; прямі порти
  `8001/8002/8085/8086/8087` — для діагностики та порівняння екземплярів.
- DPC API: `http://localhost:8095/health`; Spark UI: `http://localhost:8180`.

## Журнали

```bash
docker compose logs -f app-a app-b
docker compose logs -f publisher worker
docker compose logs -f gateway-a gateway-b
```

Записи мають поля `time`, `instance`, `route`, `status`, `duration_ms`. Керовані
відмови позначаються подією `fault.hit` із назвою прапорця.

## Зупинка

```bash
docker compose down
```

Дані зберігаються в томах. Повне очищення стану (знищує БД і демодані):

```bash
docker compose down -v
```

## Типові проблеми

| Симптом | Причина | Дія |
| --- | --- | --- |
| `port is already allocated` | зайнятий 8080/5432/6379/8095/8180/55432 або діагностичний порт | зупинити сторонній процес або старий проєкт `c14-taxi-dpc`, перевірити `docker compose ps` |
| `/ready` повертає 503 | екземпляр у drain або не завершив міграції | дочекатися, перевірити логи `app-*` |
| Події не доходять після рестарту Redis | вимкнено AOF | переконатися, що Redis запущено з `--appendonly yes` |
| Сповіщення дублюються | клієнт не застосовує `seq`/`id` | перевірити дедуплікацію в клієнті |
| Canary не перемикається | немає master-прапорця або env | перевірити `FEATURE_TARIFFS_V2` і `feature_flags.tariffs_v2` |
| Операція «зависла» в `running` | worker перезапускався | дочекатися `XAUTOCLAIM`, перевірити логи `worker` |

## Перед здачею

1. `python -m compileall -q app simulator gateway client scripts tests`
2. `python -m pytest tests -q`
3. `python -m openapi_spec_validator openapi.yaml`
4. `python scripts/check.py`
5. `python scripts/replay.py --with-event`
6. `python scripts/provider_down.py`
7. `python scripts/rolling.py`

Очікувані результати — [RESULTS.md](RESULTS.md) і [TESTING.md](TESTING.md).
