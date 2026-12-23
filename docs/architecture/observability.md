# Наблюдаемость CDC-пайплайна (метрики и логи)

Локальный стек наблюдаемости поднимается вместе с проектом через `docker compose up -d`:

| Компонент | Назначение | URL / порт |
|-----------|-----------|------------|
| **Prometheus** `v3.17.0` | Сбор метрик (scrape каждые 15 с, retention 7d) | http://localhost:9090 |
| **Grafana** `13.3.3` | Дашборды и визуализация (admin / admin) | http://localhost:3000 |
| **Loki** `3.7.11` | Хранилище логов (single-binary, filesystem, retention 168h) | http://localhost:3100 |
| **Grafana Alloy** `v1.23.0` | Сбор логов Docker-контейнеров проекта и отправка в Loki | внутри сети, UI `:12345` |
| **kafka-exporter** `v1.12.0` | Метрики Kafka и consumer lag | http://localhost:9308/metrics |
| **.NET-сервисы** | Эндпоинт `/metrics` (prometheus-net) | `http://<service>:9464/metrics` внутри `cdc-network` |

```
┌──────────────────────┐   scrape /metrics (15s)   ┌────────────┐
│ prime-cdc-router     │◄──────────────────────────│ Prometheus │◄── Grafana (datasource "prometheus")
│ kafka-db-sink-router │                           └────────────┘
│ aggregate-event-     │                                 ▲
│   publisher          │                           ┌─────┴──────────┐
│ load-generator       │                           │ kafka-exporter │
└──────────────────────┘                           └────────────────┘
┌──────────────────────┐  docker.sock  ┌────────┐  push   ┌──────┐
│ Docker containers    │──────────────►│ Alloy  │────────►│ Loki │◄── Grafana (datasource "loki")
│ (project containers) │               └────────┘         └──────┘
└──────────────────────┘
```

Конфигурация стека лежит в [`observability/`](../../observability):

- `observability/prometheus/prometheus.yml` — scrape-конфигурация (6 job'ов: `prometheus`, `prime-cdc-router`, `kafka-db-sink-router`, `aggregate-event-publisher`, `load-generator`, `kafka-exporter`).
- `observability/loki/loki-config.yml` — конфигурация Loki.
- `observability/alloy/config.alloy` — конвейер сбора и обработки логов.
- `observability/grafana/provisioning/datasources/datasources.yml` — datasource'ы `prometheus` (default) и `loki`.
- `observability/grafana/provisioning/dashboards/dashboards.yml` — провайдер дашбордов (папка `CDC`).
- `observability/grafana/dashboards/cdc-pipeline.json` — дашборд **CDC Pipeline (Postgres → Kafka → Integration DB)**, uid `cdc-pipeline`.

---

## 1. Метрики .NET-сервисов

Инструментация реализована в общем классе [`CdcMetrics`](../../src/Shared/Observability/CdcMetrics.cs) (namespace `Shared.Observability`, пакет `prometheus-net 8.2.1`). В `Program.cs` каждого сервиса регистрируется singleton `new CdcMetrics("<service>")` и запускается HTTP-эндпоинт `/metrics` через [`MetricsServerHost`](../../src/Shared/Observability/MetricsServerHost.cs):

- порт берётся из конфигурации `Metrics:Port` (переменная окружения `Metrics__Port`, в `docker-compose.yml` — `9464`), по умолчанию `9464`;
- при некорректном значении — warning в лог и порт по умолчанию;
- ошибка запуска сервера метрик логируется и **не роняет** сервис (метрики просто недоступны).

Имена сервисов в label `service`:

| Сервис | `service` |
|--------|-----------|
| PrimeCdcRouter | `prime-cdc-router` |
| KafkaDbSinkRouter | `kafka-db-sink-router` |
| AggregateEventPublisher | `aggregate-event-publisher` |
| LoadGenerator | `load-generator` |

Все метрики — в стандартном реестре prometheus-net (default registry), поэтому вместе с ними на `/metrics` отдаются встроенные метрики процесса и .NET: `process_cpu_seconds_total`, `process_working_set_bytes`, `process_private_memory_bytes`, `process_virtual_memory_bytes`, `process_open_handles`, `process_num_threads`, `process_start_time_seconds`, `dotnet_total_memory_bytes`, `dotnet_collection_count_total`, `system_runtime_*` и др.

### 1.1. Собственные метрики CDC

| Метрика | Тип | Labels | Где инкрементируется | Смысл |
|---------|-----|--------|----------------------|-------|
| `cdc_consumer_messages_total` | counter | `service`, `topic`, `outcome` | `CdcConsumerService` (sink и AEP) | Итог обработки сообщения Kafka. `outcome`: `processed` — успешно; `dlq` — отправлено в DLQ; `skipped` — намеренно пропущено (нет данных строки или сущность не в `relations`); `error` — необработанная ошибка (offset не закоммичен, сообщение будет повторено) |
| `cdc_message_processing_seconds` | histogram | `service`, `topic` | `CdcConsumerService` (sink и AEP) | Время обработки сообщения (в батчевом режиме AEP — от начала обработки элемента батча до его завершения; бакеты 1 мс × 2^0..2^13) |
| `cdc_dlq_published_total` | counter | `service`, `reason` | `CdcConsumerService` (sink и AEP) | Сообщения, успешно отправленные в DLQ. `reason`: `deserialization`, `db_write` (sink), `missing_aggregate_id`, `processing` (AEP) |
| `cdc_dlq_publish_errors_total` | counter | `service`, `dlq_topic` | `KafkaDeadLetterPublisher` | Ошибки публикации самого сообщения в DLQ |
| `cdc_kafka_consume_errors_total` | counter | `service`, `type` | `CdcConsumerService` (sink и AEP) | Ошибки чтения/коммита Kafka. `type`: `consume` (`ConsumeException`), `kafka` (`KafkaException`), `commit` (ошибка коммита offset) |
| `cdc_kafka_publish_errors_total` | counter | `service`, `topic` | `KafkaPublisher` (router), `EventPublisher` (AEP) | Ошибки публикации в Kafka (`ProduceException`) |
| `cdc_kafka_publish_seconds` | histogram | `service`, `topic` | `KafkaPublisher` (router), `EventPublisher` (AEP) | Время публикации сообщения в Kafka |
| `cdc_sink_writes_total` | counter | `service`, `entity`, `op`, `result` | `IntegrationWriter` (sink) | Записи CDC-событий в Integration DB. `entity` = `{Product}.{Entity}` (например, `prime.contracts`), `op` = `INSERT`/`UPDATE`/`DELETE`/`UNKNOWN`, `result` = `ok`/`skipped`/`error` |
| `cdc_sink_write_seconds` | histogram | `service`, `entity`, `op` | `IntegrationWriter` (sink) | Длительность записи в Integration DB (`ok` и `error`) |
| `cdc_outbox_enqueued_total` | counter | `service`, `entity`, `op` | `IntegrationWriter` (sink) | Записи outbox, созданные в одной транзакции с применением CDC-изменения в Integration DB |
| `cdc_outbox_published_total` | counter | `service`, `aggregate_type`, `event_type` | `OutboxPublisher` (sink) | Записи outbox, успешно опубликованные в `prime.synced` |
| `cdc_outbox_failed_total` | counter | `service`, `dead` | `OutboxPublisher` (sink) | Неудачные попытки публикации outbox (`dead="true"` — попытки исчерпаны) |
| `cdc_outbox_pending` | gauge | `service` | `OutboxPublisher` (sink) | Количество записей outbox, ожидающих публикации |
| `cdc_outbox_dead` | gauge | `service` | `OutboxPublisher` (sink) | Количество записей outbox, исчерпавших попытки публикации |
| `cdc_events_published_total` | counter | `service`, `aggregate_type`, `event_type` | `EventPublisher` (AEP) | Опубликованные события агрегатов (`event_type` = операция CDC) |
| `cdc_wal_events_total` | counter | `service`, `op`, `topic` | `KafkaPublisher` (router) | CDC-сообщения, опубликованные из WAL в Kafka |
| `cdc_wal_skipped_total` | counter | `service`, `reason`, `table` | `WalReader` (router) | Изменения WAL, пропущенные без публикации. `reason`: `no_mapping` (таблицы нет в маппинге), `unknown_relation` (relation ещё не получен), `delete_without_key` (DELETE без данных ключа); `table` = `schema.table` или `unknown` |
| `cdc_wal_errors_total` | counter | `service`, `stage` | `CdcRouterHostedService` (router) | Ошибки чтения WAL / hosted-сервиса. `stage`: `reader` |

Нормализация меток: `op` и `event_type` приводятся к `INSERT`/`UPDATE`/`DELETE`/`UNKNOWN` (`CdcMetrics.NormalizeOp`), пустые значения заменяются на `unknown`; длительности неотрицательны.

В батчевом режиме AEP метрики считаются по каждому сообщению (как и при обработке по одному), а offset'ы коммитятся одним вызовом на батч. При сбое элемента батча метрика `outcome="error"` инкрементируется для упавшего сообщения; его offset и offset'ы последующих сообщений не коммитятся (сообщения перечитываются).

### 1.2. Метрики генератора нагрузки (LoadGenerator)

`load-generator` циклически выполняет в `prime_db` серии INSERT → UPDATE → DELETE (таблицы `prime.contracts`, `prime.accounts`, `prime.payments`), чтобы непрерывно генерировать поток CDC-событий и проверять пайплайн под нагрузкой. Метрики определены в [`LoadGeneratorMetrics`](../../src/LoadGenerator/LoadGeneratorMetrics.cs), label `service="load-generator"`:

| Метрика | Тип | Labels | Смысл |
|---------|-----|--------|-------|
| `load_generator_rows_total` | counter | `service`, `op`, `result` | Количество строк, затронутых фазами INSERT/UPDATE/DELETE (`result`: `ok`/`error`) |
| `load_generator_operations_total` | counter | `service`, `op`, `result` | Количество выполненных фаз (`INSERT`/`UPDATE`/`DELETE`) |
| `load_generator_operation_seconds` | histogram | `service`, `op` | Длительность фазы (бакеты от 1 мс) |
| `load_generator_cycles_total` | counter | `service`, `result` | Количество завершённых циклов INSERT → UPDATE → DELETE (`ok`/`error`) |

Параметры нагрузки задаются секцией `LoadGenerator` (переменные окружения `LoadGenerator__*`): `RowsPerPhase` (договоров за фазу, на каждый создаются счёт и платёж), `Cycles` (0 — бесконечно), `PauseBetweenPhasesMs`, `PauseBetweenCyclesMs`, `ProductCode`. В `docker-compose.yml` их можно переопределить переменными `LOAD_ROWS_PER_PHASE`, `LOAD_CYCLES`, `LOAD_PAUSE_PHASES_MS`, `LOAD_PAUSE_CYCLES_MS`. Каждый цикл помечает строки уникальным `product_code`-маркером `{ProductCode}_{runId}_{cycle}`, поэтому строки разных циклов и запусков не пересекаются.

### 1.3. Метрики Kafka (kafka-exporter)

`kafka-exporter` (`--kafka.server=kafka:9092`, порт `9308`) отдаёт стандартные метрики Kafka, в том числе:

- `kafka_consumergroup_lag{consumergroup, topic, partition}` — отставание consumer group (`kafka-db-sink-router`, `aggregate-event-publisher`);
- `kafka_topic_partition_current_offset{topic, partition}` — текущие offset'ы топиков (включая `prime.cdc.dlq`);
- `kafka_topic_partitions`, `kafka_brokers`, метрики реплик и т.д.

---

## 2. Логи (Grafana Alloy → Loki)

Alloy подключается к Docker daemon через `/var/run/docker.sock` (read-only) и собирает stdout/stderr всех контейнеров проекта:

1. `discovery.docker` — обнаруживает контейнеры (`refresh_interval = "10s"`, чтобы новые контейнеры быстро попадали в сбор).
2. `discovery.relabel` — оставляет только контейнеры с label `com.docker.compose.project=postgrescdcplatform`, формирует метки:
   - `container` — имя контейнера (без ведущего `/`, например `kafka-db-sink-router`);
   - `service` — имя сервиса compose (`com.docker.compose.service`);
   - `stream` — `stdout`/`stderr`.
3. `loki.source.docker` — читает логи и добавляет метку `project="postgrescdcplatform"`.
4. `loki.process`:
   - `stage.docker` — разбирает docker-формат строк (время, stream, partial-флаги);
   - `stage.match` для .NET-сервисов (`service=~"prime-cdc-router|kafka-db-sink-router|aggregate-event-publisher|load-generator"`):
     - `stage.json` разбирает JSON-запись консольного JSON-форматтера (`Timestamp`, `LogLevel`, `Category`, `Message`, `State`, `Scopes`) и извлекает уровень, категорию, сообщение и поля шаблона сообщения из `State` (`Product`, `Entity`, `Op`, `EntityKey`, `Before`, `After`, счётчики, `Topic`/`Partition`/`Offset`, `Type`/`Id`/`EventType`, `Reason`, а для LoadGenerator — `Marker`, `Rows`, `Cycle`, `Success`, `DurationMs`);
     - `stage.template` переводит `LogLevel` в короткое имя метки `level` (`info`/`warn`/`fail`/`crit`/`dbug`/`trce`);
     - `stage.labels` добавляет метку `level`;
     - `stage.structured_metadata` добавляет извлечённые поля как structured metadata Loki: `category`, `product`, `entity`, `op`, `key`, `before`, `after`, `beforeCount`, `afterCount`, `keyCount`, `topic`, `partition`, `offset`, `aggregateType`, `aggregateId`, `eventType`, `reason`, `marker`, `rows`, `cycle`, `success`, `durationMs`;
   - прочие контейнеры и не-JSON строки (например, `Console.Error` при ошибках конфигурации) проходят без изменений.
5. `loki.write` — отправляет записи в `http://loki:3100/loki/api/v1/push`.

Итоговые метки streams в Loki: `project`, `service`, `container`, `stream` (если присутствует в docker-логе), `level` (для логов .NET-сервисов). Поля каждого .NET-лога (`product`, `entity`, `op`, `key`, `before`, `after`, ...) хранятся как **structured metadata** — в Loki 3.x они доступны в фильтрах LogQL (`| entity="contracts"`), но не создают новых streams (в отличие от меток). Собираются логи **всех** контейнеров проекта, не только .NET-сервисов.

Примеры запросов LogQL:

```logql
# Все логи проекта
{project="postgrescdcplatform"}

# Логи конкретного сервиса
{project="postgrescdcplatform", service="kafka-db-sink-router"}

# Предупреждения и ошибки .NET-сервисов
{project="postgrescdcplatform", service=~"prime-cdc-router|kafka-db-sink-router|aggregate-event-publisher", level=~"warn|fail|crit"}

# Ошибки с текстом
{project="postgrescdcplatform", level="fail"} |= "Failed to"

# Логи синхронизации конкретной сущности (фильтры по structured metadata)
{project="postgrescdcplatform", service="kafka-db-sink-router"} | entity="contracts" | op="UPDATE"

# Debug-логи CDC-сервисов с полем product
{project="postgrescdcplatform", service=~"prime-cdc-router|kafka-db-sink-router", level="dbug"} | product="prime"
```

> .NET-сервисы пишут через встроенный `Microsoft.Extensions.Logging` с JSON-консольным форматтером (`builder.Logging.AddJsonConsole(...)` в `Program.cs` каждого сервиса): одна JSON-строка на запись, свойства шаблона сообщения (`_logger.LogDebug("... entity={Entity}", ...)`) — в объекте `State` (аналог `WithField` в Go-логгерах), области видимости — в `Scopes`. `Serilog` в проекте не используется; Alloy разбирает JSON и переносит поля `State` в structured metadata Loki.

---

## 3. Дашборд Grafana

Дашборд **«CDC Pipeline (Postgres → Kafka → Integration DB)»** (`uid: cdc-pipeline`) автоматически провижинится в папку **CDC**:

- Grafana → http://localhost:3000 (`admin` / `admin`) → Dashboards → **CDC** → **CDC Pipeline (Postgres → Kafka → Integration DB)**;
- автообновление каждые 10 с, окно по умолчанию — последние 15 минут.

Панели:

| № | Панель | Источник | Что показывает |
|---|--------|----------|----------------|
| 1 | Сервисы (up) | Prometheus | `up` по job'ам четырёх .NET-сервисов и `kafka-exporter` (1 = доступен, 0 = нет) |
| 2 | Обработано сообщений / с | Prometheus | `sum(rate(cdc_consumer_messages_total{outcome="processed"}[1m]))` |
| 3 | Отправлено в DLQ / с | Prometheus | `sum(rate(cdc_dlq_published_total[1m]))` (подсвечивается красным при > 0) |
| 4 | Поток сообщений по сервисам и исходам | Prometheus | `rate` по `service`, `outcome` (processed/dlq/skipped/error) |
| 5 | DLQ: отправлено по причинам и ошибки публикации | Prometheus | `cdc_dlq_published_total` по `service`/`reason` + `cdc_dlq_publish_errors_total` |
| 6 | Kafka consumer lag | Prometheus | `kafka_consumergroup_lag` по `consumergroup`/`topic` |
| 7 | Время обработки сообщения (p95 / p99 / avg) | Prometheus | `cdc_message_processing_seconds` |
| 8 | KafkaDbSinkRouter: записи в Integration DB | Prometheus | `cdc_sink_writes_total` по `service`/`entity`/`op`/`result` |
| 9 | KafkaDbSinkRouter: длительность записи (p95) | Prometheus | `cdc_sink_write_seconds` |
| 10 | AggregateEventPublisher: события агрегатов | Prometheus | `cdc_events_published_total` |
| 11 | Ошибки Kafka: публикация, чтение, коммит | Prometheus | `cdc_kafka_publish_errors_total` + `cdc_kafka_consume_errors_total` |
| 12 | PrimeCdcRouter: WAL события по операциям | Prometheus | `cdc_wal_events_total` по `op`/`topic` |
| 13 | PrimeCdcRouter: пропуски и ошибки WAL | Prometheus | `cdc_wal_skipped_total` по `reason`/`table` + `cdc_wal_errors_total` |
| 14 | Kafka publish latency (p95) | Prometheus | `cdc_kafka_publish_seconds` |
| 15 | Kafka: offsets по топикам (в т.ч. prime.cdc.dlq) | Prometheus | `kafka_topic_partition_current_offset` |
| 16 | .NET процессы: CPU (s/s) | Prometheus | `rate(process_cpu_seconds_total[1m])` по сервисам (включая `load-generator`) |
| 17 | .NET процессы: рабочее множество (память) | Prometheus | `process_working_set_bytes` (включая `load-generator`) |
| 18 | Логи: предупреждения и ошибки (Loki) | Loki | `{project="postgrescdcplatform", level=~"warn|fail|crit"}` |
| 19 | Логи CDC-сервисов (Loki) | Loki | `{project="postgrescdcplatform", service=~"prime-cdc-router|kafka-db-sink-router|aggregate-event-publisher"}` |
| 20 | LoadGenerator: строки в секунду по операциям | Prometheus | `rate(load_generator_rows_total{service="load-generator"}[1m])` по `op`/`result` |
| 21 | LoadGenerator: длительность фаз p95 | Prometheus | `histogram_quantile(0.95, ...load_generator_operation_seconds_bucket...)` по `op` |
| 22 | LoadGenerator: логи (Loki) | Loki | `{project="postgrescdcplatform", service="load-generator"}` |

Datasource'ы провижинятся с фиксированными uid: `prometheus` (default) и `loki` — панели ссылаются на них напрямую.

---

## 4. Запуск и проверка

```bash
# Поднять весь стек (инфраструктура + сервисы + наблюдаемость)
docker compose up -d
docker compose ps

# Проверить, что все цели Prometheus в состоянии up
curl -s http://localhost:9090/api/v1/targets
# или в UI: http://localhost:9090/targets

# Метрики конкретного сервиса изнутри сети
docker exec prometheus wget -qO- http://kafka-db-sink-router:9464/metrics | Select-String '^cdc_'
docker exec prometheus wget -qO- http://load-generator:9464/metrics | Select-String '^load_generator_'

# Логи генератора нагрузки
docker compose logs -f load-generator

# Метрики kafka-exporter
curl -s http://localhost:9308/metrics | findstr kafka_consumergroup_lag

# Loki готов и содержит метки project/service/container/level
curl -s http://localhost:3100/ready
curl -s http://localhost:3100/loki/api/v1/labels

# Grafana
curl -s http://localhost:3000/api/health
```

Пример запроса Prometheus API:

```bash
curl -s "http://localhost:9090/api/v1/query?query=sum%20by%20(service,outcome)%20(cdc_consumer_messages_total)"
```

> Эндпоинты `/metrics` .NET-сервисов не опубликованы на хост (порт `9464` доступен только внутри `cdc-network`); Prometheus скрейпит их по именам сервисов. Для локального запуска сервисов на хосте (`dotnet run`) эндпоинт доступен на `http://localhost:9464/metrics` (порт задаётся `Metrics__Port`).

### Проверка после e2e

После прогона `scripts/e2e-test.ps1` (INSERT + UPDATE + DELETE договора, плюс очистка) счётчики должны вырасти:

- `prime-cdc-router`: `cdc_wal_events_total` — INSERT +3, UPDATE +1, DELETE +3 (INSERT/UPDATE/DELETE тестовых записей и очистка);
- `kafka-db-sink-router`: `cdc_consumer_messages_total{outcome="processed"}` +7, `cdc_sink_writes_total{result="ok"}` — INSERT +3, UPDATE +1, DELETE +3;
- `aggregate-event-publisher`: `cdc_consumer_messages_total{outcome="processed"}` +7, `cdc_events_published_total{aggregate_type="contract"}` — INSERT +3, UPDATE +1, DELETE +3;
- `kafka_consumergroup_lag` для `kafka-db-sink-router` и `aggregate-event-publisher` возвращается к 0.

> `load-generator` работает в фоне (если не задан `LOAD_CYCLES`), поэтому его метрики `load_generator_rows_total`, `load_generator_operations_total`, `load_generator_cycles_total` растут независимо от e2e-скрипта; при `LOAD_CYCLES=0` он генерирует циклы INSERT → UPDATE → DELETE в `prime_db` до остановки контейнера.

---

## 5. План алертов (пока не реализованы)

Алерты планируется добавить в Prometheus (`rule_files` + Alertmanager либо Grafana Alerting) отдельным этапом:

| Алерт | Условие (эскиз) | Приоритет | Смысл |
|-------|-----------------|-----------|-------|
| Сервис недоступен | `up{job=~"prime-cdc-router|kafka-db-sink-router|aggregate-event-publisher"} == 0` в течение 2m | critical | Сервис упал или не отдаёт `/metrics` |
| Рост DLQ | `increase(cdc_dlq_published_total[5m]) > 0` | warning | Сообщения уходят в DLQ (смотреть панель 5 по причинам и логи) |
| Ошибки публикации в DLQ | `increase(cdc_dlq_publish_errors_total[5m]) > 0` | critical | DLQ недоступна — проблемные сообщения теряются или блокируют consumer |
| Consumer lag | `max by (consumergroup) (kafka_consumergroup_lag) > 1000` в течение 5m | warning | Consumer не успевает за потоком |
| Ошибки чтения/коммита Kafka | `increase(cdc_kafka_consume_errors_total[5m]) > 0` | warning | Проблемы с брокером или коммитом offset |
| Ошибки публикации в Kafka | `increase(cdc_kafka_publish_errors_total[5m]) > 0` | warning | Router/AEP не может писать в Kafka |
| Ошибки записи в Integration DB | `increase(cdc_sink_writes_total{result="error"}[5m]) > 0` | warning | Ошибки записи в целевую БД (параллельно с DLQ) |
| Ошибки WAL-ридера | `increase(cdc_wal_errors_total[5m]) > 0` | critical | Упало чтение WAL / hosted-сервис router |
| Ошибки генератора нагрузки | `increase(load_generator_operations_total{result="error"}[5m]) > 0` | warning | Фазы INSERT/UPDATE/DELETE в LoadGenerator падают (проблемы с `prime_db` или нагрузкой) |
| Пропуски WAL | `increase(cdc_wal_skipped_total{reason=~"unknown_relation|delete_without_key"}[15m]) > 0` или устойчивый рост `reason="no_mapping"` | warning | Изменения теряются без публикации (нет маппинга, DELETE без ключа, неизвестный relation) |
| Сообщения с исходом error | `increase(cdc_consumer_messages_total{outcome="error"}[5m]) > 0` | warning | Сообщение не обработано, offset не закоммичен (возможен «затык» партиции) |
| Высокая задержка обработки | `histogram_quantile(0.95, sum by (le, service) (rate(cdc_message_processing_seconds_bucket[5m]))) > 1` | info | Деградация производительности consumer'а |
| Логи уровня fail/crit | Loki: `count_over_time({project="postgrescdcplatform", level=~"fail|crit"}[5m]) > 0` | warning | Ошибки в логах сервисов (Grafana Alerting по Loki) |
