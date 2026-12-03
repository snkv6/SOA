# HW6 — Smart Warehouse

```
docker-compose up --build
```

Cassandra-кластер поднимается по одной ноде (cassandra-2 ждёт cassandra-1, cassandra-3 ждёт cassandra-2), поэтому старт занимает несколько минут.

| Сервис | Адрес |
|---|---|
| producer (WMS) | http://localhost:8080 |
| consumer | http://localhost:8090 (`/health`, `/metrics`) |
| schema registry | http://localhost:8081 |
| prometheus | http://localhost:9090 |
| grafana | http://localhost:3000 (admin / admin) |

## Архитектура

- `producer` — WMS Service. Регистрирует схемы в Schema Registry, принимает события через `POST /events` и раз в секунду генерирует случайные события для товаров `GEN-SKU-*` в зонах `GEN-ZONE-*` (выключается `GENERATOR_ENABLED=false`). Ключ сообщения — `product_id` (для заказов `order_id`), так что события одного товара попадают в одну партицию.
- `kafka` + `kafka-init` — брокер, топики `warehouse-events` (3 партиции) и `warehouse-events-dlq`.
- `schema-registry` — Avro-схемы, по одной на тип события.
- `cassandra-1..3` — кластер, `cassandra-migrations` применяет `cassandra/migrations/*.cql` по порядку при старте.
- `consumer` — читает `warehouse-events` в группе `warehouse-state-consumer`, пишет состояние в Cassandra, проблемные события — в `warehouse-events-dlq`.
- `prometheus` + `grafana` — метрики consumer-а, алерт и дашборд.

## Модель данных

Keyspace `warehouse`, `NetworkTopologyStrategy`, `datacenter1: 3`.

| Таблица | Ключ | Запрос |
|---|---|---|
| `inventory_by_product_zone` | `PRIMARY KEY ((product_id, zone_id))` | остаток товара в конкретной зоне |
| `inventory_by_product` | `PRIMARY KEY (product_id)` | остаток товара в целом (сумма по всем зонам) |
| `inventory_by_zone` | `PRIMARY KEY ((zone_id), product_id)` | все товары в зоне |
| `orders` | `PRIMARY KEY (order_id)` | заказ по id (нужен при `ORDER_COMPLETED`) |
| `events_by_product` | `PRIMARY KEY ((product_id), event_at, event_id, zone_id)` | история изменений товара, новые сверху |
| `processed_events` | `PRIMARY KEY (event_id)` | было ли событие уже обработано |

Почему так:

- `inventory_by_product_zone` — запрос всегда идёт по паре товар+зона, поэтому оба поля в составном partition key. Каждая строка — отдельная маленькая партиция, чтение одной строкой по ключу. Тут же хранится `last_event_at` для отсева старых событий.
- `inventory_by_product` — агрегат по всем зонам лежит готовым числом, а не считается на чтении. Partition key `product_id`.
- `inventory_by_zone` — partition key `zone_id`, чтобы все товары зоны лежали в одной партиции и читались одним запросом, clustering key `product_id` — сортировка и уникальность строки внутри зоны. Зон немного, товаров в зоне ограниченное количество (зона — физическая ячейка), так что партиция не разрастается.
- `events_by_product` — партиция по товару, clustering по `event_at DESC`, чтобы последние события читались первыми. `event_id` и `zone_id` в clustering key, чтобы строки не перетирали друг друга (одно перемещение меняет две зоны).
- Одни и те же остатки лежат в трёх таблицах — это денормализация под три разных запроса, JOIN-ов нет.

`inventory_by_product` хранит `total_available` / `total_reserved`, остальные таблицы — `available_quantity` / `reserved_quantity`.

## Обработка событий

| Событие | Изменение |
|---|---|
| `PRODUCT_RECEIVED` | `available += quantity` |
| `PRODUCT_SHIPPED` | `available -= quantity` |
| `PRODUCT_MOVED` | `available -= quantity` в `from_zone_id`, `+= quantity` в `to_zone_id` |
| `PRODUCT_RESERVED` | `available -= quantity`, `reserved += quantity` |
| `PRODUCT_RELEASED` | `reserved -= quantity`, `available += quantity` |
| `INVENTORY_COUNTED` | `available = counted_quantity` |
| `ORDER_CREATED` | заказ со статусом `CREATED` + резерв по каждой позиции |
| `ORDER_COMPLETED` | статус `COMPLETED`, `reserved -= quantity` по позициям заказа |

Позиция заказа — `product_id`, `zone_id`, `quantity` (резерв всегда в конкретной зоне).

Порядок обработки одного сообщения (`consumer/app/processor.py`):

1. Если `event_id` есть в `processed_events` — событие пропускается (`result=duplicate`).
2. Валидация: `quantity > 0`, `counted_quantity >= 0`, заказ для `ORDER_COMPLETED` существует. Ошибка — событие уходит в DLQ.
3. Читаются текущие строки `inventory_by_product_zone` для всех затронутых пар товар+зона. Если хотя бы у одной `last_event_at` новее `timestamp` события — событие игнорируется (`result=outdated`).
4. Считаются новые остатки по зонам и итог по товару.
5. Всё пишется одним **logged batch**: `inventory_by_product_zone`, `inventory_by_zone`, `inventory_by_product`, `events_by_product`, `orders`, `processed_events`.
6. Только после успешного batch коммитится offset.

### At-least-once

`enable.auto.commit=false`, offset коммитится синхронно (`consumer.commit(message=msg, asynchronous=False)`) после записи в Cassandra либо после отправки в DLQ. При падении между записью и коммитом событие придёт ещё раз и отсеется по `processed_events`. После рестарта чтение продолжается с закоммиченного offset. В логе на каждое событие: `event_id`, `event_type`, `partition`, `offset`, `result`.

### Идемпотентность

Отметка в `processed_events` пишется в том же logged batch, что и изменение остатков, поэтому не бывает ситуации «остатки изменились, а отметки нет» и наоборот. Повтор (тот же `event_id`) не меняет состояние.

### Консистентность таблиц

Logged batch в Cassandra атомарен: либо применяются все statement-ы, либо ни один (batchlog доиграет batch при падении координатора). Поэтому `inventory_by_zone` не может обновиться без `inventory_by_product`.

### События вне порядка

Подход — timestamp с проверкой. У каждой пары товар+зона хранится `last_event_at`, событие со старшим `timestamp` игнорируется. Сравнение строгое (`>`), события с одинаковым временем применяются, от повторов защищает `processed_events`.

### DLQ

Невалидное событие (или событие, которое не получилось обработать за 3 попытки) уходит в `warehouse-events-dlq` в JSON:

```json
{
  "original_event": {"event_id": "...", "event_type": "PRODUCT_SHIPPED", "quantity": -5, "...": "..."},
  "error_reason": "Invalid quantity: -5 (must be positive)",
  "error_code": "VALIDATION_ERROR",
  "stacktrace": "Traceback ...",
  "failed_at": "2026-12-03T12:00:00+00:00",
  "kafka_metadata": {"topic": "warehouse-events", "partition": 2, "offset": 12345}
}
```

`error_code`: `VALIDATION_ERROR` — событие невалидно, `PROCESSING_ERROR` — всё остальное. Если сообщение не удалось даже десериализовать, в `original_event` кладётся исходное значение в base64. После отправки в DLQ offset коммитится и consumer идёт дальше.

## Consistency levels

- Запись — `QUORUM` (2 из 3 реплик).
- Чтение — тоже `QUORUM`.

Почему чтение `QUORUM`, а не `ONE`: consumer делает read-modify-write — читает текущий остаток, прибавляет и пишет абсолютное значение. При `W = QUORUM` и `R = QUORUM` получается `R + W = 4 > RF = 3`, кворумы чтения и записи всегда пересекаются, и чтение гарантированно видит последнюю запись. С `ONE` можно прочитать отстающую реплику, посчитать остаток от старого значения и записать неверное число — на складе это хуже, чем лишние миллисекунды. Проверка идемпотентности по `processed_events` с `ONE` тоже могла бы не увидеть уже записанную отметку.

При одной упавшей ноде `QUORUM` всё ещё собирается (2 из 3), поэтому система продолжает работать. `ALL` при упавшей ноде не работает.

## Мониторинг

`GET /metrics` у consumer-а:

- `consumer_lag{partition}` — latest offset минус committed offset группы, считается через AdminClient раз в 5 секунд;
- `events_processed_total{event_type}`;
- `event_processing_duration_seconds` — histogram;
- `cassandra_write_errors_total`.

`GET /health` — 200, если consumer подключён к Kafka и Cassandra отвечает, иначе 503.

Чтобы показать рост лага, consumer можно остановить без остановки контейнера (иначе метрики некому отдавать): `POST /consumer/stop` и `POST /consumer/start`. Пока consumer остановлен, `/health` отвечает 503, а лаг растёт за счёт генератора.

Алерт `ConsumerLagHigh` (`prometheus/alerts.yml`): `sum(consumer_lag) > 20` в течение 15 секунд. Смотреть на http://localhost:9090/alerts.

Дашборд в Grafana «Warehouse Consumer»: лаг по партициям, throughput, ошибки записи в Cassandra.

## Schema evolution

У каждого типа события своя Avro-схема (`schemas/`), в одном топике они живут благодаря `TopicRecordNameStrategy`: subject = `warehouse-events-<namespace>.<record>`, например `warehouse-events-warehouse.events.ProductReceived`.

Стратегия совместимости — **BACKWARD**: новая схема должна уметь читать данные, записанные старой. Поэтому новое поле обязательно с default (`["null", "string"]`, `default: null`).

`ProductReceived`:
- v1 — `product_id`, `zone_id`, `quantity` (`schemas/product_received_v1.avsc`);
- v2 — плюс `supplier_id` (`schemas/product_received_v2.avsc`).

Producer при старте ставит subject-у `BACKWARD`, проверяет v2 на совместимость (`test_compatibility`, результат в логе) и регистрирует обе версии. `POST /events` с `supplier_id` отправляется схемой v2, без него — v1.

Consumer десериализует сообщение той схемой, которой оно было записано (id схемы лежит в самом сообщении), так что v1 и v2 спокойно читаются из одного топика. В `processor.py` версия определяется явно (`product_received_version`): у v2 есть поле `supplier_id`, оно пишется в `events_by_product.supplier_id`, у v1 туда пишется `null`. Колонка добавлена миграцией `002_add_supplier_id.cql`.

Как добавить новую версию события:

1. Скопировать текущую схему в новый файл (`schemas/<event>_v3.avsc`) и добавить поле с `default`. Удалять поля без default нельзя — это сломает backward-совместимость.
2. Если поле нужно хранить — добавить миграцию `cassandra/migrations/00N_*.cql` с `ALTER TABLE ... ADD IF NOT EXISTS`.
3. В `producer/app/kafka_producer.py` научить `schema_name` выбирать новую версию.
4. В `consumer/app/processor.py` добавить обработку новой версии (старые продолжают обрабатываться как раньше).
5. Перезапустить сервисы: producer проверит совместимость и зарегистрирует новую версию, несовместимую схему Schema Registry отклонит.

## E2E-сценарии

Вспомогательные команды:

```bash
send() { curl -s -X POST localhost:8080/events -H 'Content-Type: application/json' -d "$1"; echo; }
cql() { docker exec cassandra-1 cqlsh -e "$1"; }
```

### 1. Базовый цикл

```bash
send '{"event_type": "PRODUCT_RECEIVED", "product_id": "SKU-001", "zone_id": "ZONE-A", "quantity": 100}'
cql "SELECT * FROM warehouse.inventory_by_product_zone WHERE product_id = 'SKU-001' AND zone_id = 'ZONE-A'"
cql "SELECT * FROM warehouse.inventory_by_product WHERE product_id = 'SKU-001'"

send '{"event_type": "PRODUCT_RESERVED", "product_id": "SKU-001", "zone_id": "ZONE-A", "quantity": 30}'
send '{"event_type": "PRODUCT_MOVED", "product_id": "SKU-001", "from_zone_id": "ZONE-A", "to_zone_id": "ZONE-B", "quantity": 20}'
cql "SELECT * FROM warehouse.inventory_by_product_zone WHERE product_id = 'SKU-001' AND zone_id IN ('ZONE-A', 'ZONE-B')"

send '{"event_type": "PRODUCT_SHIPPED", "product_id": "SKU-001", "zone_id": "ZONE-A", "quantity": 10}'
send '{"event_type": "ORDER_CREATED", "order_id": "ORDER-1", "items": [{"product_id": "SKU-001", "zone_id": "ZONE-A", "quantity": 15}]}'
send '{"event_type": "ORDER_COMPLETED", "order_id": "ORDER-1"}'
cql "SELECT * FROM warehouse.orders WHERE order_id = 'ORDER-1'"
```

Ожидание: 100 → 70/30 → ZONE-A 50, ZONE-B 20 → ZONE-A 40 → reserved 45 → reserved 30.

### 2. Идемпотентность

```bash
send '{"event_id": "dup-1", "event_type": "PRODUCT_RECEIVED", "product_id": "SKU-002", "zone_id": "ZONE-A", "quantity": 50}'
send '{"event_id": "dup-1", "event_type": "PRODUCT_RECEIVED", "product_id": "SKU-002", "zone_id": "ZONE-A", "quantity": 50}'
cql "SELECT * FROM warehouse.inventory_by_product_zone WHERE product_id = 'SKU-002' AND zone_id = 'ZONE-A'"
docker compose logs consumer | grep dup-1
```

available = 50, в логе второе событие с `result=duplicate`.

### 3. Консистентность таблиц

```bash
send '{"event_type": "PRODUCT_RECEIVED", "product_id": "SKU-003", "zone_id": "ZONE-A", "quantity": 100}'
cql "SELECT * FROM warehouse.inventory_by_product_zone WHERE product_id = 'SKU-003' AND zone_id = 'ZONE-A'"
cql "SELECT * FROM warehouse.inventory_by_product WHERE product_id = 'SKU-003'"
cql "SELECT * FROM warehouse.inventory_by_zone WHERE zone_id = 'ZONE-A'"
```

### 4. События вне порядка

```bash
send '{"event_type": "PRODUCT_RECEIVED", "product_id": "SKU-004", "zone_id": "ZONE-A", "quantity": 100, "timestamp": "2026-12-03T12:00:00Z"}'
send '{"event_type": "PRODUCT_SHIPPED", "product_id": "SKU-004", "zone_id": "ZONE-A", "quantity": 20, "timestamp": "2026-12-03T12:05:00Z"}'
send '{"event_type": "PRODUCT_RECEIVED", "product_id": "SKU-004", "zone_id": "ZONE-A", "quantity": 50, "timestamp": "2026-12-03T12:02:00Z"}'
cql "SELECT * FROM warehouse.inventory_by_product_zone WHERE product_id = 'SKU-004' AND zone_id = 'ZONE-A'"
```

available = 80, третье событие в логе с `result=outdated`.

### 5. DLQ

```bash
send '{"event_type": "PRODUCT_SHIPPED", "product_id": "SKU-005", "zone_id": "ZONE-A", "quantity": -5}'
docker compose exec kafka kafka-console-consumer --bootstrap-server kafka:9092 --topic warehouse-events-dlq --from-beginning --timeout-ms 5000
send '{"event_type": "PRODUCT_RECEIVED", "product_id": "SKU-005", "zone_id": "ZONE-A", "quantity": 10}'
cql "SELECT * FROM warehouse.inventory_by_product_zone WHERE product_id = 'SKU-005' AND zone_id = 'ZONE-A'"
curl localhost:8090/health
```

### 6. Кластер и отказоустойчивость

```bash
docker exec cassandra-1 nodetool status
send '{"event_type": "PRODUCT_RECEIVED", "product_id": "SKU-006", "zone_id": "ZONE-A", "quantity": 200}'
docker stop cassandra-2
send '{"event_type": "PRODUCT_SHIPPED", "product_id": "SKU-006", "zone_id": "ZONE-A", "quantity": 50}'
cql "SELECT * FROM warehouse.inventory_by_product_zone WHERE product_id = 'SKU-006' AND zone_id = 'ZONE-A'"
```

Разница CL при упавшей ноде:

```bash
docker exec -it cassandra-1 cqlsh
```

```sql
CONSISTENCY ONE;
SELECT * FROM warehouse.inventory_by_product WHERE product_id = 'SKU-006';
CONSISTENCY QUORUM;
SELECT * FROM warehouse.inventory_by_product WHERE product_id = 'SKU-006';
CONSISTENCY ALL;
SELECT * FROM warehouse.inventory_by_product WHERE product_id = 'SKU-006';
```

`ONE` и `QUORUM` отвечают, `ALL` падает с `Unavailable` / `Cannot achieve consistency level ALL` (нужны все 3 реплики, живы 2).

```bash
docker start cassandra-2
docker exec cassandra-1 nodetool status
```

### 7. Мониторинг

```bash
curl -i localhost:8090/health
curl localhost:8090/metrics | grep -E "consumer_lag|events_processed_total|cassandra_write_errors_total"
curl -X POST localhost:8090/consumer/stop
curl -i localhost:8090/health
```

Подождать ~40 секунд (генератор шлёт событие в секунду): `consumer_lag` растёт в Grafana, алерт `ConsumerLagHigh` переходит в firing на http://localhost:9090/alerts.

```bash
curl -X POST localhost:8090/consumer/start
```

Лаг падает до нуля.

### 8. Schema evolution

```bash
send '{"event_id": "v1-event", "event_type": "PRODUCT_RECEIVED", "product_id": "SKU-008", "zone_id": "ZONE-A", "quantity": 10}'
send '{"event_id": "v2-event", "event_type": "PRODUCT_RECEIVED", "product_id": "SKU-008", "zone_id": "ZONE-A", "quantity": 10, "supplier_id": "SUP-001"}'
cql "SELECT event_id, event_type, supplier_id FROM warehouse.events_by_product WHERE product_id = 'SKU-008'"
curl localhost:8081/subjects/warehouse-events-warehouse.events.ProductReceived/versions
curl localhost:8081/subjects/warehouse-events-warehouse.events.ProductReceived/versions/2
curl localhost:8081/config/warehouse-events-warehouse.events.ProductReceived
```

У `v1-event` `supplier_id = null`, у `v2-event` — `SUP-001`. В реестре версии `[1, 2]`, compatibility `BACKWARD`.
