# Налаштування зовнішньої перевірки (`checks.yaml`)

Засіб викладача звертається до запущеного стенда як зовнішній клієнт. Він читає
`openapi.yaml` (маршрути, `x-course`, іменовані приклади `normal`, `scarce`, `missing`,
`forbidden`) і `checks.yaml` (те, чого контракт не каже).

* `items` — виконані пункти поза ядром; ядро перевіряється завжди.
* `instances`, `gateways` — діагностичні порти з `docker-compose.yml`. Клієнтські запити
  йдуть тільки через nginx `http://localhost:8080`; прямі адреси потрібні, щоб порівняти
  два екземпляри й перевірити canary.
* `services.broker: redis` — Redis Streams виступає брокером (псевдонім `broker` у Compose).
* `log_fields` — names полів JSON-рядку в `app/main.py` (`time`, `instance`, `route`,
  `status`, `duration_ms`), X-Request-ID повертається в заголовку кожної відповіді.
* `heartbeat_s: 10` — на з'єднанні без подій heartbeat надходить раніше, ніж мине 20 с.
* `users` — `reader` і `reader2` (роль `user`), `staff` (роль `staff`), пароль `pass123`.
  Вхід приймає JSON із `login` або `username`; використовуйте `access_token` як
  `Authorization: Bearer …`. Поле `token` лишається для наявних клієнтів.
* `scarce` у `POST /v1/rides` обирає окремий район з одним водієм. Після скасування
  `reader` поїздки `reader2` може зайняти водія, а повтор скасування його не звільняє.
* `simulator_down` — маршрут `POST /sim/admin/unavailable?seconds=N` робить симулятор
  тимчасово недоступним (503 не закріплюється за ключем).

Збережені запити клієнта попередньої версії лежать у [client-v1.json](client-v1.json);
їх надсилає перевірка сумісності О6.2. Таблиця поєднань версій — у [compat-table.md](compat-table.md).

Для О4.1 `staff` приймає й завершує створену поїздку через `/accept` та `/finish`,
після чого її власник запускає `/payments`. На чистому стенді також доступна завершена
`demo-payable-ride` власника `reader`. Для сценаріїв із відмовами запустіть Compose з
`FAULTS=on`. Для О6.4 використайте `--rolling ./scripts/rolling.sh` у засобі викладача:
цей сценарій лише замінює екземпляри, навантаження генерує перевірка.

Локальна команда перевірки (після `docker compose up -d --build`):

```bash
python -m pip install -r requirements.txt
python scripts/check.py          # базові наскрізні перевірки через nginx
python -m pytest tests -q        # автоматичні тести сумісності
python scripts/rolling.py        # сумісність v1, поступове оновлення й відновлення WS
```
