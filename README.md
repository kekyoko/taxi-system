# C14. Таксі — лабораторний проект (Web, 2026)

## 1. Курс і тема

* Курс: «Обмін даними у Web-застосунках», лабораторні ЛР1–ЛР6.
* Тема: **C14. Таксі** (`x-course.topic: C14` у `openapi.yaml`).
* Команда: **Животченко, Стрілець, Лісойван, Кузь**.
* Репозиторій: `https://github.com/kekyoko/taxi-system`.

## 2. Проєкт

### Що робить система

Пасажир замовляє поїздку. Сервер в одній транзакції блокує вільного водія потрібного району
(`SELECT … FOR UPDATE SKIP LOCKED`), створює поїздку зі статусом `assigned`, фіксує події
та сповіщення. Диспетчер приймає поїздку, завершує її й пасажир може оплатити через
асинхронну операцію. Якщо строк прийняття сплив, сервер автоматично шукає іншого
водія. Пасажир бачить призначення водія, координати авто від симулятора та завершення
поїздки через WebSocket і через історію сповіщень.

### Ролі

| Роль | Можливості |
| --- | --- |
| `user` (пасажир) | створювати, читати, змінювати адресу, скасовувати свої поїздки, оплачувати, читати свої сповіщення |
| `staff` (диспетчер) | приймати/переназначати/завершувати поїздки, знімати водія з лінії, керувати прапорцями функцій |

### Стани та переходи

```mermaid
stateDiagram-v2
    [*] --> requested
    requested --> assigned: створити (атомарне призначення)
    assigned --> riding: dispatcher.accept до accept_deadline
    assigned --> requested: прострочено, немає заміни
    assigned --> assigned: прострочено, призначено іншого водія
    assigned --> cancelled: пасажир скасував
    requested --> cancelled: пасажир скасував
    riding --> finished: dispatcher.finish
    finished --> [*]
    cancelled --> [*]
```

Окремий стан оплати: `unpaid → pending → (paid | failed)`.

### Інваріанти й припущення

1. **Один водій — не більше однієї активної поїздки.** Читання вільного водія та його
   перевід у `busy` виконуються в одній транзакції з блокуванням рядка; два екземпляри
   не можуть видати одного водія двом пасажирам.
2. Головна операція ідемпотентна за `Idempotency-Key` (користувач + операція + ключ +
   канонічний відбиток тіла + стан + збережена відповідь в одній транзакції).
3. Зміна адреси — лише з поточним `ETag` (`If-Match`), перевірка й запис однією
   інструкцією `UPDATE … WHERE version = %s`.
4. Повторне скасування не звільняє водія вдруге.
5. Гроші — цілі копійки (`bigint`), валюта `UAH`; округлення `ROUND_HALF_UP` один раз.
6. Нічний тариф 23:00–06:00 у зоні `Europe/Kyiv` застосовується, якщо інтервал
   поїздки `[started, finished)` перетинає ніч, включно з переходом через північ.
7. Час подачі — 2 хвилини (`ACCEPT_DEADLINE_MINUTES`); квиток WebSocket живе 30 секунд.

Тестові дані: `passenger1 / pass123`, `passenger2 / pass123`, `dispatcher / pass123`;
водії `d-1 … d-5` у районі `central`, `d-6 … d-7` у `north`.

## 3. Архітектура

```mermaid
flowchart LR
    C[Клієнт: консоль / web] --> N[nginx :8080<br/>least_conn]
    N --> A[app-a :8000]
    N --> B[app-b :8000]
    A --> PG[(PostgreSQL)]
    B --> PG
    A --> IO[(outbox_events)]
    B --> IO
    P[publisher] --> IO
    P --> R[(Redis Streams<br/>domain-events, notifications)]
    W[worker] --> R
    W --> S[external-sim :8085]
    W --> PG
    G1[gateway-a :8086] --> R
    G2[gateway-b :8086] --> R
    N -->|WS /v1/ws| G1
    N -->|WS /v1/ws| G2
    G1 --> C
    G2 --> C
```

Чому Redis Streams, а не Kafka: методичка допускає інший брокер, що забезпечує ті самі
механізми. Streams дають окремі групи споживачів для `worker`, `gateway-a`, `gateway-b`,
`XAUTOCLAIM` після аварії та стабільні ідентифікатори подій — цього достатньо для
транзакційного outbox і доставки сповіщень без двох реалізацій брокера.

**Шлях головної операції.** `POST /v1/rides` → nginx → один з app → транзакція в
PostgreSQL: ідемпотентний запис → блокування водія → вставка `rides` → події в
`outbox_events` → сповіщення в `notifications` → `COMMIT` → `201 + Location + ETag`.
publisher вичитує outbox через `FOR UPDATE SKIP LOCKED`, публікує в Redis і лише після
цього позначає подію опублікованою.

**Шлях оплати.** `POST /v1/rides/{id}/payments` → `202 + Location: /v1/operations/{op}` →
outbox `payment.requested` → publisher → worker → `POST /sim/charge` з `key = operation_id`
→ одна локальна транзакція (стан операції, історія, сповіщення) → `XACK`.

**Шлях сповіщення.** Подія вихідної черги → `notifications` → кожен шлюз у власній групі
споживачів → тільки власні з'єднання користувача → клієнт. Історія доступна через
`GET /v1/me/notifications?after=`. Записи одного пасажира отримують `seq` під
транзакційним блокуванням, тому менша позиція не може зафіксуватися пізніше за більшу.
WebSocket-повідомлення дає клієнту межу читання; курсор просувається лише за впорядкованою
історією. Координати автомобіля симулюються в 10-секундних інтервалах під час поїздки.

## 4. Структура репозиторію

| Каталог / файл | Призначення |
| --- | --- |
| `app/main.py`, `app/routes/` | FastAPI-сервер, middleware, маршрути ЛР1–ЛР4 |
| `app/domain.py` | чисті правила тарифу, часу, курсору й відбитка тіла |
| `app/db.py`, `app/migrate.py`, `migrations/` | транзакції, outbox, версійні SQL-міграції |
| `app/publisher.py`, `app/worker.py`, `app/broker.py` | outbox publisher і обробник подій |
| `app/faults.py`, `faults/` | керовані точки відмов, спільний том для прапорців |
| `simulator/main.py` | симулятор платіжного шлюзу з `GET /effects` |
| `gateway/main.py` | WebSocket-шлюз (два екземпляри, Origin, квитки, 1008/1012) |
| `client/client.py`, `web/` | консольний і браузерний клієнти |
| `scripts/seed.py`, `scripts/check.py`, `scripts/replay.py`, `scripts/fault.sh` | демодані, перевірки, replay старого клієнта, керовані відмови |
| `scripts/rolling.py`, `scripts/provider_down.py` | відтворювані досліди О6.4 й О4.3 |
| `checks.yaml`, `docs/CHECKS.md` | метадані й інструкції для зовнішньої перевірки |
| `docs/compat-table.md`, `docs/client-v1.json`, `docs/ENVIRONMENT.md` | сумісність версій, збережені запити, середовище |
| `docs/RESULTS.md` | короткий знімок результатів останньої перевірки |
| `docs/ARCHITECTURE.md` | компоненти, потоки даних і межі гарантій |
| `docs/EVENTS.md` | потоки Redis, поля подій, типи й гарантії доставки |
| `docs/SECURITY.md` | автентифікація, авторизація, CORS і обробка секретів |
| `docs/RUNBOOK.md` | запуск, діагностика й типові проблеми |
| `nginx/nginx.conf` | least_conn, проксі WebSocket і симулятора |
| `openapi.yaml` | контракт OpenAPI 3.1 з прикладами та `x-course` |
| `docker-compose.yml`, `Dockerfile`, `.env.example` | запуск Web і DPC однією командою |
| `dpc/`, `openapi.dpc.yaml` | модуль розподілених обчислень: API, Ray, Spark, Kafka, etcd |
| `tests/` | юніт-тести чистих правил |

## 5. Збирання й запуск

Вимоги: Docker 24+, Docker Compose v2.24+, ~4 ГБ RAM лише для Web і 12–16 ГБ RAM
для повного стенда Web+DPC. Вільні порти **8080** (nginx — єдина адреса клієнта),
**5432** (PostgreSQL Web), **6379** (Redis); для діагностики також **8001/8002**
(app-a/app-b), **8085** (симулятор), **8086/8087** (шлюзи). DPC: **8095** (API),
**8180** (Spark UI), **55432** (окрема БД). Повний опис — [docs/ENVIRONMENT.md](docs/ENVIRONMENT.md).

Одна команда збирання й запуску Web і DPC з кореня репозиторію (файл `.env` необов'язковий):

```bash
docker compose up -d --build
```

Міграції та демодані застосовуються автоматично сервісами `migrate` і `seed` перед
запуском app. Вручну: `docker compose run --rm migrate`, `docker compose run --rm seed`.

Клієнт і сценарії перевірки запускаються на хості (не в Compose):

```bash
python -m pip install -r requirements.txt
python client/client.py login --login passenger1 --password pass123
python client/client.py ride --pickup "вул. Хрещатик, 1"
python client/client.py list
python scripts/check.py          # базові наскрізні перевірки через nginx
python scripts/replay.py --with-event  # старий клієнт і подія попередньої схеми в Compose
python scripts/provider_down.py  # тимчасовий 503 постачальника
python scripts/ws_recovery.py    # два шлюзи, зупинка, дочитування; потребує Compose
python scripts/rolling.py        # послідовна заміна контейнерів під навантаженням
python -m pytest tests -q
```

Метадані для зовнішнього засобу перевірки — `checks.yaml` і [docs/CHECKS.md](docs/CHECKS.md).
Для перевірки викладача підготовлено облікові записи `reader`, `reader2` і `staff`;
там само описано підготовку оплати, режим `FAULTS=on` та запуск з `--rolling ./scripts/rolling.sh`.
Зведена матриця команд і очікуваних результатів — [docs/TESTING.md](docs/TESTING.md).

Браузерний клієнт: <http://localhost:8080/web/>. Для перевірки CORS з іншого origin:

```bash
python -m http.server 8081 --directory web
# відкрити http://localhost:8081/cross-origin.html
```

Типові параметри `.env`: `FAULTS=0`, `FEATURE_TARIFFS_V2=0`, `ACCEPT_DEADLINE_MINUTES=2`,
`SIM_MIN_DELAY_MS=2000`, `SIM_MAX_DELAY_MS=8000`, `SIM_FAIL_RATE=0.10`,
`SIM_DECLINE_RATE=0.10`, `SIM_SEED=taxi-seed`, `SIM_UNAVAILABLE_SECONDS=0`, `CLIENT_ORIGIN=http://localhost:8080`,
`EXTRA_CLIENT_ORIGIN=http://localhost:8081`. Для короткого тестового прогону можна
зменшити затримку до 200–800 мс. Для досліду успішної оплати після керованого `503`
використайте `SIM_DECLINE_RATE=0` на демостенді.

## 6. Лабораторні роботи

### ЛР1. Контракт, модель і перша операція

Виконано: **О1.1** (модель, стани, інваріанти вище), **О1.2** (міграції `001…004`,
PK/FK/CHECK/UNIQUE, `timestamptz`, `numeric`, гроші в копійках), **О1.3**
(`openapi.yaml`, приклади, Problem Details; linter — див. команду нижче), **О1.4**
(головна операція в транзакції, 201 + `Location`, 400/404/409/422), **О1.5** (курсор
за парою `created_at, id`, limit 1–50, HMAC-підпис), **О1.6** (`/health`, `/ready`, X-Request-ID,
X-Instance, JSON-журнал із полями `time`, `instance`, `route`, `status`, `duration_ms`),
**О1.7** (консольний і веб-клієнт читають усі сторінки списку й показують Problem Details),
**Д1.1** (правила часу — чисті
функції), **Д1.5** (нічний тариф, копійки, межі часу).

Перевірка: `python scripts/check.py`, `python -m pytest tests -q`.

### ЛР2. Конкуренція та повторення запитів

Виконано: **О2.1** (`FOR UPDATE SKIP LOCKED` на `drivers`, дослід через обидва
екземпляри), **О2.2** (таблиця `idempotency_records`, канонічний відбиток, 400/409/422, очищення
прострочених ключів порціями з `SKIP LOCKED`),
**О2.3** (`after_commit_before_response`), **О2.4** (клієнт: backoff + jitter,
`Retry-After`, повтор 409 `key_in_use`, 4 спроби, 30 с, «результат невідомий»), **Д2.4** (`If-Match`/ETag),
**Д2.5** (повторне скасування).

Перевірка: `python client/client.py concurrency --orders 20 --workers 20`, потім
`python client/client.py drivers` з токеном диспетчера; `python scripts/check.py`.

### ЛР3. Вхід і доступ

Виконано: **О3.1** (непрозорі серверні сесії, 1 год, logout знищує запис у базі),
**О3.2** (власник перевіряється в SQL; чужий і відсутній об'єкт — однаковий 404;
спроба змінити `user_id`/`status`/`version` з тіла дає **422**; staff-маршрути — 403),
**О3.3** (CORS для `CLIENT_ORIGIN` та `EXTRA_CLIENT_ORIGIN`, без `*`, OPTIONS,
токен у `sessionStorage`, Origin перевіряється ще й шлюзом), **О3.4** (сценарії в обох
клієнтах). Заголовок `X-User-Id` більше не приймається.

Перевірка: створіть поїздку як `passenger1`, вийдіть, увійдіть як `passenger2` і
виконайте `python client/client.py get <ride-id>` (404) та `python client/client.py
offline d-6` (403). Дозволене та заборонене походження перевіряє браузерний Cross-Origin
приклад за командами в розділі 5.

### ЛР4. Довгі операції, події й зовнішня система

Виконано: **О4.1** (`operations`, 202 + `Location` + `Retry-After`, повтор ключа,
стани `pending → running → succeeded/failed`, версія й результат у відповіді),
**О4.2** (Transactional Outbox, publisher з `SKIP LOCKED`, стабільний `id`, поле
`message_key` = ідентифікатор сутності), **О4.3** (worker викликає симулятор із ключем
операції, розрізняє успіх, предметне відхилення й тимчасову недоступність (503 без ACK),
фіксує результат і сповіщення однією транзакцією, ACK після фіксації), **О4.4**
(обидві керовані відмови), **О4.5** (клієнт опитує операцію з урахуванням `Retry-After`).

Перевірка: `python client/client.py pay <ride-id>` і `python client/client.py effects`;
таблиця `processed_messages` гарантує «обробник + подія», а не глобальну позначку.

### ЛР5. Сповіщення через WebSocket

Виконано: **О5.1** (одноразовий квиток 30 с, обов'язковий Origin і перевірка живої
сесії перед `accept`, закриття 1008 після logout), **О5.2** (два шлюзи, окремі групи
споживачів, локальна дедуплікація за `notification_id`, heartbeat 10 с <
`proxy_read_timeout 60s`), **О5.3** (`/v1/me/notifications/head` + стрічка за `after`;
WS-повідомлення несуть той самий `seq`; клієнт спочатку підписується, потім читає межу
й історію, а накопичені WS-позиції задають наступну межу), **О5.4** (показ сповіщень у консолі та
веб-клієнті, повторне підключення з нового квитка й дочитування з останнього `seq`).

Перевірка: `python scripts/ws_recovery.py`. Сценарій перевіряє різні шлюзи, подію
між підпискою та читанням межі, закриття з `1012`, дочитування й `1008` після виходу.

### ЛР6. Зміна системи та поступове оновлення

Виконано: **О6.1** (міграція `003_tariffs.sql` розширює схему; нові тарифи `economy` і
`comfort` увімкнено прапорцем `tariffs_v2`; відкат — `enabled: false`, попередні
поїздки зберігають свій тариф), **О6.2** (`python scripts/replay.py --with-event`:
збережені запити `docs/client-v1.json` і `payment.requested` зі старим тілом;
[таблиця сумісності](docs/compat-table.md)),
**О6.3** (`/ready` та нові бізнес-запити повертають 503 під час drain; Uvicorn чекає
на активні запити до 15 с; шлюз закриває з'єднання кодом 1012; worker припиняє отримувати
нові повідомлення), **О6.4** (`python scripts/rolling.py`: `app-a` і `app-b`
замінюються по черзі під безперервним навантаженням через nginx; сценарій фіксує 503
на діагностичному `/ready`, технічні помилки клієнтів і відновлення сповіщень).

Перевірка:

```bash
python client/client.py login --login dispatcher --password pass123
python client/client.py flag tariffs_v2 true
python client/client.py ride --tariff comfort --distance 7.5
python client/client.py flag tariffs_v2 false
python client/client.py ride   # старий формат, стандартний тариф
python scripts/replay.py --with-event  # автоматична перевірка сумісності О6.2
```

Canary задається розгортанням, а не ім'ям у коді: `app-a` має `FEATURE_TARIFFS_V2=1`,
`app-b` — `0`; master-прапорець лежить у БД (`feature_flags.tariffs_v2`).

Відкат до межі: вимкнути прапорець; видаляти колонки не потрібно — значення
залишаються сумісними. Необоротних кроків до цієї межі немає.

### Таблиця відповідності пунктів

| Пункт | Де реалізовано | Як перевірити |
| --- | --- | --- |
| О1.1 | `README.md`, `app/domain.py` | `python -m pytest tests -q` |
| О1.2 | `migrations/001_init.sql` | `docker compose run --rm migrate` |
| О1.3 | `openapi.yaml` | `pip install openapi-spec-validator && openapi-spec-validator openapi.yaml` |
| О1.4 | `app/routes/rides.py:create_ride` | `python scripts/check.py` |
| О1.5 | `app/domain.py:encode_cursor`, `list_rides` | `python client/client.py list --limit 1` |
| О1.6 | `app/main.py:middleware` | `curl -i localhost:8080/health` |
| О1.7 | `client/client.py`, `web/index.html` | `python client/client.py ride` |
| О2.1 | `SELECT … FOR UPDATE SKIP LOCKED` | `python client/client.py concurrency` |
| О2.2 | `app/routes/rides.py:_claim_idempotency` | `python scripts/check.py` |
| О2.3 | `app/faults.py`, `after_commit_before_response` | розділ 8 |
| О2.4 | `client/client.py:ride` | перервати nginx під час запиту |
| О3.1–О3.4 | `app/routes/auth.py`, `app/main.py` (CORS) | `python scripts/check.py`, браузер |
| О4.1 | `app/routes/service.py:start_payment` | `python client/client.py pay <id>` |
| О4.2 | `app/db.py:insert_outbox`, `app/publisher.py` | `docker compose logs publisher` |
| О4.3 | `app/worker.py`, `simulator/main.py` | `python client/client.py effects` |
| О4.4 | `app/faults.py` | розділ 8 |
| О5.1–О5.4 | `gateway/main.py`, `app/routes/service.py` | `python client/client.py watch` |
| О6.1–О6.4 | `migrations/003_tariffs.sql`, `app/deps.py:feature_tariffs_enabled` | команди вище, `python scripts/replay.py` |
| Контракт для check | `openapi.yaml` (`x-course`), `checks.yaml` | `docs/CHECKS.md`, `python scripts/check.py` |

## 7. Досліди

Клієнтські запити йдуть через nginx `http://localhost:8080`. Рядки з попереднього прогону
на портативному стенді наведено як історичні результати; сценарії, що керують
контейнерами, потрібно прогнати в Docker Compose на чистому демостенді.

| Початкові дані | Параметри / команда | Очікуваний результат | Фактичний результат |
| --- | --- | --- | --- |
| 3 користувачі, 7 водіїв (5 у `central`, 2 у `north`), два екземпляри app | `python scripts/check.py`, 20 паралельних `POST /v1/rides` | 201 × 5 і 409 × 15; жоден водій не призначений двічі | **201 × 5, 409 × 15**, усі 5 водіїв різні; загалом **34/34 PASS** |
| Ключ ідемпотентності першого замовлення | повтор того самого `POST` із тим самим тілом; потім інше тіло з тим самим ключем | той самий `id`; 422 для іншого тіла | той самий `id`; **422 `key_body_mismatch`**, обидві перевірки PASS |
| Прапорець `after_commit_before_response`, вільний водій | `touch faults/after_commit_before_response`, `POST /v1/rides` із новим ключем, рестарт app | COMMIT збережено, відповідь втрачено (502); повтор ключа дає збережений 201; поїздка одна | `fault.hit` в `app-b` (502); після рестарту **201, той самий `ride_id`**, `rides_for_id = 1`, `fault_hits = 1` |
| Прапорець `publisher_before_send`, порожня черга outbox | `touch faults/publisher_before_send`, створити поїздку, рестарт publisher | рядки лишаються `published_at IS NULL`, публікуються з тим самим `id`; сповіщення не дублюється | `fault.hit` у publisher; після рестарту **2/2 опубліковано**, `pending = 0`, 1 унікальне `driver.assigned`, `fault_hits = 1` |
| Поїздку прийнято й завершено, платіж із новим ключем | `touch faults/after_external_before_commit`, `POST /payments`, рестарт worker | ефект шлюзу вже є, локального COMMIT/ACK немає; XAUTOCLAIM повторює виклик із тим самим ключем | `fault.hit` у worker; після рестарту **`succeeded`, version 2**, 1 ефект у `by_key`, 1 сповіщення, `fault_hits` +1 |
| Симулятор недоступний 6 секунд | `python scripts/provider_down.py` → `POST /sim/admin/unavailable?seconds=6` | проміжний стан `running`; 503 не закріплюється за ключем; після відновлення success без нового ефекту | **`running → succeeded`**, version 2, 1 ефект, `RESULT: PASS` |
| Два WebSocket-шлюзи, одноразовий квиток | `python scripts/check.py`, WS-повідомлення | 101 тільки з Origin і живою сесією; повідомлення несуть `seq` і не дублюються | upgrade PASS, **`seq = 434`** у повідомленні, відмова без Origin PASS, 50 позицій стрічки без дублів |
| Збережені запити клієнта v1 без поля `tariff` і подія оплати зі старим тілом | `python scripts/replay.py --with-event` | старі запити працюють; worker обробляє `payment.requested`, що містить тільки `operation_id` | **5/5 PASS**, стара подія → `succeeded`, версія 2 |
| Два запущені екземпляри API | `python scripts/rolling.py` — щонайменше 300 запитів, 10 потоків; заміна `app-a`, потім `app-b` | 503 на `/ready` під час завершення кожного екземпляра; не більш ніж 0,5 % технічних помилок через nginx, після заміни — відповіді обох екземплярів | Портативний стенд, заміна процесів: **300 × 200**, 0 технічних помилок, 10,17 с; обидва `/ready` дали 503 під час завершення. Прогін контейнерів ще не підтверджено |
| Два шлюзи, один пасажир | `python scripts/ws_recovery.py` | одна подія на різних шлюзах, межа без дубля, `1012` при зупинці, дочитування, `1008` при виході | Портативний стенд: доставка, `1012`, дочитування та `1008` підтверджені |

Порівняльні режими «без захисту інваріанта» не реалізовані: пункт **Д2.2** не обрано,
отже небезпечний режим не потрібен. Режим старого клієнта зберігається параметром
`--tariff` (поле просто не передається).

## 8. Межі гарантій і керовані відмови

Відмови в коді потребують `FAULTS=on` у `.env` і прапорця в `./faults` (том змонтовано у
відповідні процеси). Один прапорець спричиняє одну відмову, бо процес забирає файл перед
аварійним виходом (`os._exit(137)`), а запис `fault.hit` називає місце в журналі.
Redis запускається з `--appendonly yes`: потоки подій переживають рестарт брокера,
інакше подія, вже позначена `published_at`, була б втрачена.

| Місце | Увімкнення | Що видно в журналі | Відновлення |
| --- | --- | --- | --- |
| після `COMMIT`, до відповіді | `bash scripts/fault.sh after_commit_before_response`, потім створити поїздку | `{"event":"fault.hit","name":"after_commit_before_response"}` | `docker compose restart app-a`; повторити запит із тим самим `Idempotency-Key` через app-b — повернеться збережений 201, поїздка одна |
| після вибірки outbox, до публікації | `bash scripts/fault.sh publisher_before_send`, потім створити поїздку | `fault.hit` у `publisher` | `docker compose restart publisher`; рядок усе ще `published_at IS NULL`, буде опубліковано з тим самим `id` |
| після симулятора, до локальної фіксації | `bash scripts/fault.sh after_external_before_commit`, потім оплатити поїздку | `fault.hit` у `worker` | `docker compose restart worker`; `XAUTOCLAIM` (сумісний із redis-py 5) повертає повідомлення, симулятор за тим самим ключем повертає збережений ефект, `GET /sim/effects` показує 1 ефект і 1 сповіщення |

Межі: гарантії не поширюються на реальні мапи/маршрути (поза обсягом картки),
справжні платежі, багатомашинний Swarm/K8s (Д6.4 не обрано), довільні збої диску й
втрату всієї бази. Історія сповіщень не має обмеження строку зберігання (Д5.8 не
обрано), тому застарілий курсор завжди читається. Симулятор зберігає ефекти в
окремій схемі тієї самої PostgreSQL — для навчального стенда цього достатньо.

## 9. Внесок учасників

| Учасник | Внесок |
| --- | --- |
| **Животченко** | Предметна модель C14, стани/переходи/інваріанти, схема й міграції `001_init.sql`, контракт `openapi.yaml`, головна операція `POST /v1/rides`, розрахунок тарифу й нічного тарифу, список із курсором. |
| **Стрілець** | Конкуренція й ідемпотентність (`FOR UPDATE SKIP LOCKED`, `idempotency_records`), `If-Match`/ETag, повторне скасування, авторизація/сесії, перевірка власника в SQL, CORS і захист маршрутів персоналу, керована відмова `after_commit_before_response`. |
| **Лісойван** | Асинхронна операція оплати, Transactional Outbox, publisher і worker (дедуплікація «обробник + подія», XAUTOCLAIM), симулятор платіжного шлюзу з `GET /effects`, відмови `publisher_before_send` та `after_external_before_commit`, опис подій. |
| **Кузь** | Два WebSocket-шлюзи (квитки, Origin, власні групи, 1008/1012, heartbeat), історія сповіщень і відновлення за курсором, консольний і браузерний клієнти, nginx least_conn, feature flag тарифів v2 і відкат, сценарії `check.py`/`fault.sh`, README. |

---

## Друга дисципліна — Розподілені та паралельні обчислення (DPC)

Модуль C14 лежить у `dpc/`, контракт — `openapi.dpc.yaml`. Web і DPC описані в одному `docker-compose.yml` і стартують командою `docker compose up -d --build`. DPC використовує окрему БД `dpc-postgres`, щоб не змінювати дані Web. Детальні інструкції: [dpc/README.md](dpc/README.md).
