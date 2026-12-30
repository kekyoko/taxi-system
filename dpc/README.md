# C14 «Таксі» — DPC (Розподілені та паралельні обчислення)

**Статус:** навчальна реалізація, підготовлена для перевірки в Docker Desktop. Початкова Web-частина (архів `dadeb8c`) збережена; DPC — новий окремий модуль. Не вважайте локальні тести Python доказом виконання всіх інтеграційних дослідів: Docker/Ray/Spark/Kafka/etcd у середовищі підготовки не запускалися. Усі команди нижче мають бути фактично виконані на вашому ПК. Пункти ядра — ціль реалізації, а не вже виставлена оцінка. Результати не підставляйте вручну.

## 1. Швидкий старт (Windows, PowerShell)

1. Розпакуйте архів в **окрему папку**, відкрийте її у VS Code. Не замінюйте старий каталог Web і не видаляйте його томи. Запустіть Docker Desktop з Linux/WSL 2. Для повного набору компонентів рекомендовано 4–8 доступних CPU, 12–16 ГБ RAM для Docker і 20–30 ГБ вільного диска (орієнтовно; залежить від кешу та образів). Перший запуск потребує інтернету для Docker Hub, Quay, PyPI, Debian і Maven Central.
2. У корені, де лежать `docker-compose.yml` та `compose.dpc.yaml`, виконайте:

```powershell
python -m pip install requests psutil pytest
$env:DPC_FAULTS="on"
docker compose -f compose.dpc.yaml up -d --build api
```

3. Перевірте `docker compose -f compose.dpc.yaml ps`, відкрийте <http://localhost:8095/health> та <http://localhost:8095/docs>. Сервіс DPC використовує `Authorization: Bearer taxi-dpc-lab-token` (навчальне значення). У Swagger — кнопка Authorize, введіть лише `taxi-dpc-lab-token`.
4. Спочатку виконайте ЛР1 та ЛР2:

```powershell
python -m dpc.tools.check --lab 1
python -m dpc.tools.check --lab 2
python -m dpc.tools.benchmark --n 12000000 --trials 3
```

   Якщо медіана одного процесу <1 с, збільште `n` (не більше 50 млн). Профіль і вимірювання виконуються окремо. `benchmark` запускається на хості; для порівняння апаратного середовища з API можна виконати його в контейнері: `docker compose -f compose.dpc.yaml exec -T api python -m dpc.tools.benchmark --n 12000000 --trials 3`. Не змішуйте результати різних середовищ у таблиці прискорення.
5. Після цього підніміть решту сервісів. Початкове завантаження JAR Kafka-конектора відбувається при першому запуску stream; кеш зберігається в окремому томі. Зачекайте на готовність сервісів, перевірте `ps` і журнали.

```powershell
$env:DPC_FAULTS="on"
docker compose -f compose.dpc.yaml up -d --build
```

```powershell
docker compose -f compose.dpc.yaml ps -a
python -m dpc.tools.check --lab 3
python -m dpc.tools.check --lab 4
python -m dpc.tools.check --lab 5 --recovery
python -m dpc.tools.check --lab 6
```

   Кожен сценарій виводить фактичний JSON та `PASS`/`FAIL`. Зберігайте повний вивід у файл, наприклад `python -m dpc.tools.check --lab 3 2>&1 | Tee-Object dpc-lab3.log`. Усі HTTP-експерименти можна запустити `python -m dpc.tools.check --lab all` (чисельний benchmark окремо). Для діагностики використовуйте `docker compose -f compose.dpc.yaml logs --tail=100 api ray-head ray-worker` або відповідні `spark-runner`, `spark-worker-1`, `spark-worker-2`, `stream`, `kafka`, `etcd`, `coordinator-a`, `coordinator-b`. Після помилки не підставляйте вигаданий PASS; збережіть повідомлення.

Зупинка DPC без втрати результатів: `docker compose -f compose.dpc.yaml stop`. Видалення контейнерів без видалення томів: `docker compose -f compose.dpc.yaml down`. Не додавайте `-v`, якщо потрібні попередні експерименти. Запуск Web залишається за початковим README (`docker compose up -d --build`). Порти DPC: 8095 (API), 8180 (Spark UI), 55432 (тестовий PostgreSQL), усі прив'язані до localhost. Web за замовчуванням використовує свої попередні порти й томи.

## 2. Архітектура та інтеграція

```text
Dispatcher client -> DPC API -> bounded queue (Queue) -> local pool / Ray tasks
                                                 |              |
                                                 |         HTTP effect receiver
                                                 +--------------+
                                                                v
                                                      PostgreSQL (transaction)
                                                    drivers + rides + dpc_effects
History JSONL -> Spark batch (master + 2 workers) -> report -> DPC API
GPS generator -> Kafka -> Spark Structured Streaming -> checkpoint + SQL upsert
Coordinator A/B -> etcd lease/CAS -> registration of generation -> SQL fencing
```

Тема C14: одна машина не призначається двом активним поїздкам; геосервіс імітує час подачі 100–500 мс (детермінована затримка на основі адреси); запит диспетчерської лінії має ride_id, district, pickup. У спільному проєкті DPC записує розраховану вартість за ride_id, а списання оплати належить лише Web. Навчальний DPC використовує денний стандартний тариф для фіксованих тестових параметрів 2,5 км і 10 хв; реальна тарифікація Web та її оплата не дублюються. Інтеграл швидкості ЛР2 окремо визначає шлях.

За замовчуванням запускається **ізольована** база DPC, у яку PostgreSQL автоматично застосовує оригінальні міграції Web з `migrations/` при першій ініціалізації. Далі `dpc/db.py:init()` застосовує ідемпотентну DPC-схему `schema.sql` і додає навчальних водіїв. DPC призначає через ті самі таблиці `drivers` та `rides` і правило `FOR UPDATE SKIP LOCKED` з перевіркою активних поїздок. Нові поїздки мають користувача `u-dpc`, не існуючий логін пасажира. Для кожного автоматизованого експерименту створюється новий тестовий район `dpc-test-*`; попередні дані не видаляються. Небезпечна демонстрація гонки використовує лише `dpc_race_*`.

### Опційний спільний режим (після успішної перевірки окремої частини)

За п. 1.10 методички обидва канали повинні змінювати спільний ресурс атомарно. Для інтеграції можна підключити DPC до вже мігрованої **тестової копії** БД Web через `host.docker.internal` (Docker Desktop). Зробіть резервну копію; не використовуйте базу з потрібними незбереженими результатами. На першому етапі не потрібно вмикати цей режим.

```powershell
$env:DPC_DATABASE_URL="postgresql://taxi:taxi@host.docker.internal:5432/taxi"
$env:DPC_SEED_DRIVERS="0"
docker compose -f compose.dpc.yaml up -d --force-recreate api stream coordinator-a coordinator-b
```

Тестовий локальний PostgreSQL DPC залишається запущеним, але API/stream працюють із зазначеною БД Web. У спільній БД `dpc_*` — нові таблиці, `drivers`/`rides` — спільні. Обидва канали блокують ті самі рядки водіїв і перевіряють той самий предметний інваріант. DPC-приймач не створює платіжних операцій Web. Це початкова інтеграція: DPC не генерує повний Web outbox/notification для лінійних замовлень, історія Spark і GPS поки використовують генератор, а не реальні Web-поїздки. Спільний конкурентний сценарій Web+DPC не перевірено. Повернення до ізольованого режиму: `Remove-Item Env:DPC_DATABASE_URL, Env:DPC_SEED_DRIVERS -ErrorAction SilentlyContinue` і повторний `up -d --force-recreate` зазначених сервісів. Якщо змінюється БД, не використовуйте стару контрольну точку stream для нового приймача: створіть новий тестовий запуск за допомогою `--lab 5 --recovery`.

## 3. Відповідність лабораторним роботам

| Пункт | Реалізація | Як перевірити | Межі/стан |
|---|---|---|---|
| О1.1–О1.3 | `api.py`, `tasks.py`, `schema.sql`; queue.Queue, рівно WORKERS потоків; 202 Location, 429 Retry-After | `check --lab 1` | черга в пам'яті; після аварії API незавершені записи відновлюються як failed або збережене рішення |
| О1.4 | `db.apply_effect`, транзакційне блокування; `tools/race.py` | `check --lab 1` | безпечний/небезпечний дослід на окремих таблицях; точні показники визначає запуск |
| О1.5 | монотонні мітки, GET статусу, `/metrics` | `check --lab 1` | p95 HTTP /health окремо від повного часу; метрики монотонного часу в межах одного запуску |
| О2.1 | `compute.py`, `/v1/compute` | `check --lab 2` | midpoint, trapezoid, Simpson; допуск 1e-6 км для контрольного прикладу |
| О2.3–О2.4 | `tools/benchmark.py`, `compute.sum_modes` | `benchmark --n 12000000 --trials 3` | медіана/розкид/Sp/Ep; cold/warm pool, профіль; примусова втрата оновлень на спільному значенні |
| О3.1, О3.3, О3.4 | Ray `max_retries`, `tasks.py`, HTTP-приймач, SQL PK ride_id | `check --lab 3` | `DPC_FAULTS=on`; один запис ефекту, кількість спроб і факт відмови |
| О3.2 | семафор `IN_FLIGHT_LIMIT` | `/metrics` | обмеження незавершених Ray задач; частина запитів чекає в пулі потоків, а не лише в черзі — точне виконання цього розширення не заявлено |
| О4.2–О4.3 | `spark/batch.py`, `reference.py`, 2 Spark workers | `check --lab 4` | 200 відтворюваних рядків, DataFrame join/groupBy; порівняння за ключами |
| О5.2, О5.4, О5.5 | `spark/stream.py`, `tools/gps.py`, `reference.py` | `check --lab 5 --recovery` | контрольна точка і SQL upsert, однаковий базовий набір; два ізольовані топіки для повторюваності |
| О6.1–О6.2 | `coordinator.py`, `db.register_generation`, `db.fenced_assign` | `check --lab 6` | etcd lease 5 с, CAS, revision, відхилення старого й незареєстрованого покоління на ресурсі |

Не заявлено як виконані: повне дослідження похибки О2.2 (метод і еталон є, потрібні вимірювання n/2n і межі похибки), О4.1/О4.4/О4.5 (великі дані, skew, втрата executor), О5.1/О5.3 (вхідні дублікати і порівняння watermark), О6.3 (реальний сценарій pause старого власника, unsafe fencing). Додаткові пункти не є автоматично виконаними. ЛР1 graceful shutdown для локального режиму — часткова реалізація, окремий дослід не проведено; Ray при зупинці API може втратити доступ до приймача. Не вважайте приклади команд нижче результатами дослідів.

## 4. Відтворювані дані і сценарії

**ЛР1.** Початкові умови: 5 вільних водіїв у новому районі, 8 місць черги, 4 обробники, 48 одночасних клієнтів за замовчуванням, повільний виклик близько 500 мс. `check` фіксує 202/429, Retry-After, кінцеві стани, унікальність призначених водіїв, p95 `/health` (поріг 100 мс). Окремий дослід гонки — 2 потоки й одна тестова машина: без блокування очікується 2 призначення, з блокуванням 1. Фактичні числа залежать від ПК.

**ЛР2.** v(t)=v0+A sin(ωt), t у годинах, шлях у км. За замовчуванням v0=40, A=10, ω=2, a=0, b=1; еталон `v0*(b-a)+A/omega*(cos(omega*a)-cos(omega*b))`. Межі частин `j*n//p` і `(j+1)*n//p`; локальні суми процесів об'єднуються `math.fsum`. Simpson використовується на кожному інтервалі з серединою. Benchmark: 3 виміри для 1/2/4 процесів, cold pool включає запуск і завершення пулу та IPC, warm pool — той самий розрахунок без повторного запуску. Наявність прискорення не гарантується. Профіль одного локального сегмента показує витрати Python-циклу і sin, а не профіль усіх дочірніх процесів. Гіпотеза — вплив запуску пулу та IPC; порівняти медіани cold/warm. `physical_cpus_visible` — видимі фізичні CPU, не квота контейнера; вказати реальні налаштування Docker/WSL. Для дослідження точності можна викликати `/v1/compute` для n=100 і 200 та проаналізувати порядок збіжності (midpoint O(h²), Simpson O(h⁴)).

**ЛР3.** Сценарій сам створює `dpc/faults/after_effect_before_ack`; лише Ray worker із `FAULTS=on` споживає його після успішного HTTP приймання ефекту. Прапорець видаляється атомарно; worker записує `fault.hit` і аварійно завершується. Повторна задача використовує той самий ride_id. `GET /v1/effects/{ride_id}` містить рішення, спроби і fault_hits. PASS вимагає ≥2 спроб, одного ефекту, одного fault_hit, однієї зайнятої машини. Прапорець не слід створювати під час інших Ray-запитів. Для ручного підтвердження: `docker compose -f compose.dpc.yaml logs --tail=100 ray-worker` і SQL `SELECT * FROM dpc_fault_hits;`. API-відповідь сама по собі не доводить retry, тому перевіряються окремі спроби.

**ЛР4.** `data/history.jsonl` — 200 рядків, `districts.jsonl` — довідник; seed=14. `python -m dpc.tools.generate --data dpc/data --n 200 --seed 14` відтворює набір. Вокзал і аеропорт разом отримують приблизно 45% історії (виміряти фактичну частку, якщо виконується О4.1). Для факультативного Parquet: `$env:DPC_PARQUET="1"`, `docker compose -f compose.dpc.yaml up -d --force-recreate spark-runner`, `check --lab 4`. Звіт за районом і годиною: кількість, сума копійок, сума км; еталон — Python без Spark. `spark-runner` друкує фізичний план; Spark UI <http://localhost:8180>. Велике навантаження і відмову executor окремо не перевірено.

**ЛР5.** GPS: `event_id, car_id, district, speed_kmh, event_time` ISO UTC. 12 вимірювань за дві хвилини плюс 3 контрольні події для просування watermark; контрольні групи не видаються в панель. Фіксовані вікна 1 хв, watermark 30 с. Середнє = speed_sum/samples, цілі суми і лічильники порівнюються точно. `check --lab 5 --recovery` створює нові топіки `gps-base-...` та `gps-recovery-...` (та сама схема, одна партиція), запускає спочатку безперервну обробку, потім надсилає першу половину, перевіряє файл commits у checkpoint, зупиняє stream через SIGKILL, відновлює той самий контейнер з тим самим checkpoint і надсилає решту. SQL `dpc_panel` UPSERT за (run_id,district,window_start) не накопичує повторно мікропакет. Порівнюються результати baseline, recovery і незалежного batch. Для повторної перевірки без створення подій: `python -m dpc.tools.check --lab 5 --verify-only`. Для ручної роботи використовується топік `gps`; не надсилайте однаковий fixture двічі в один топік (дедуплікацію джерела не реалізовано). Якщо перший запуск stream довго стартує, перевірте завантаження Kafka JAR і журнали Spark.

**ЛР6.** Два процеси конкурують за `/c14/dispatcher` через etcd CAS, lease 5 с, keepalive 1 с; покоління — revision транзакції etcd. Ресурс приймає запис лише для поточного зареєстрованого owner+generation у транзакції з предметною зміною та історією. `check` зупиняє поточного власника, вимірює час від завершення `docker compose stop` до реєстрації нового, надсилає старий і незареєстрований generation (HTTP 409), новий (done) та запускає старого координатора знову. Старий запит відтворює клієнт тесту, а не реально призупинений процес (О6.3 не заявлено). Не видаляйте том etcd окремо від тестової БД: revision не повинен починатися з меншого значення. Проміжок до реєстрації нового покоління не усувається fencing; захист гарантується після реєстрації нового власника.

## 5. Контракт API та перевірка

Статичний контракт — `openapi.dpc.yaml`, актуальний runtime OpenAPI — <http://localhost:8095/openapi.json>. Вихідний Web `openapi.yaml` не змінено. Для методички маршрути предметної області зіставлено у `x-course` і таблиці вище. Структуру статичного YAML та наявність маршрутів перевірено, повноцінний валідатор/засіб check викладача ще не запускався. Локальний Swagger створюється FastAPI автоматично. При потребі експортуйте реальний runtime JSON `docker compose -f compose.dpc.yaml exec -T api python -m dpc.tools.export_openapi`.

Приклад виклику з PowerShell (спочатку запустити DPC API):

```powershell
$h = @{ Authorization = "Bearer taxi-dpc-lab-token"; "Idempotency-Key" = [guid]::NewGuid().ToString() }
$b = @{ ride_id = [guid]::NewGuid().ToString(); district = "central"; pickup = "Вокзал"; mode = "local" } | ConvertTo-Json
$r = Invoke-RestMethod http://localhost:8095/v1/ride-requests -Method Post -Headers $h -ContentType "application/json" -Body $b
Invoke-RestMethod "http://localhost:8095/v1/ride-requests/$($r.id)" -Headers $h
```

Пул Ray і Spark не є відмовостійким при втраті всього вузла; Kafka і etcd одновузлові для навчального стенда, доступ лише локальний, TLS/продукційна автентифікація відсутні. Автоматичне відновлення зіпсованого PostgreSQL не передбачено. Власний внесок кожного учасника в новий DPC-модуль потрібно уточнити після фактичного тестування і погодження з командою; старий розподіл внесків Web не переноситься автоматично. Початковий код Web — із наданого архіву команди, DPC — нова допоміжна реалізація, підготовлена за методичкою; її необхідно перевірити й розуміти перед захистом.
