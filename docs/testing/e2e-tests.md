# E2E Тесты CDC Платформы

## Обзор

E2E (End-to-End) тесты проверяют полный путь данных через всю CDC платформу:

```
PostgreSQL (prime_db)
    → WAL (Change Data Capture, pgoutput)
        → PrimeCdcRouter
            → Kafka (prime.cdc)
                → KafkaDbSinkRouter
                    → IntegrationDB (MSSQL)

    → AggregateEventPublisher
        → contract.events
```

Проблемные сообщения обоих consumer'ов попадают в DLQ-топик `prime.cdc.dlq`.

## Запуск

### 1. Запуск сервисов

```bash
# Запустить инфраструктуру и .NET-сервисы (PostgreSQL, MSSQL, Kafka, Kafka UI, init-сервисы,
# PrimeCdcRouter, KafkaDbSinkRouter, AggregateEventPublisher)
docker compose up -d

# Проверить статус (prime-init, integration-init и kafka-init должны завершиться с кодом 0,
# четыре .NET-сервиса — быть Up)
docker compose ps

# Наблюдать логи сервисов в реальном времени
docker compose logs -f prime-cdc-router kafka-db-sink-router aggregate-event-publisher load-generator
```

Если образы .NET-сервисов ещё не собраны или код менялся, сначала выполните `.\scripts\build-services.ps1` (публикация на хосте в `artifacts/publish/` + `docker compose build`).

One-shot сервисы `prime-init`, `integration-init`, `integration-postgres-init` и `kafka-init` создают:

- prime-db: схему `prime`, таблицы `prime.contracts`/`prime.accounts`/`prime.payments`, publication `prime_pub`, slot `prime_slot`, пользователей `prime_user`/`cdc_reader`; демо-данные (`04-seed.sql` — 2 договора, 2 счёта, 3 платежа) добавляются, только если `prime.contracts` пуста
- БД `integration` (MSSQL), схема `prime`, таблицы `prime.contracts`/`prime.accounts`/`prime.payments`
- БД `integration_db` (PostgreSQL, `integration-postgres`, порт `5435`) — та же схема `prime` для `Provider=Postgres`
- топики `prime.cdc`, `flex.cdc`, `legacy.cdc`, `contract.events`, `prime.cdc.dlq`

Все init-скрипты идемпотентны и применяются на каждом `docker compose up` (в том числе на существующих volumes), поэтому ручной запуск SQL-скриптов не нужен. Демо-данные (`Prime.Family`, `Prime.Extended`, `PAY-SEED-*`) не мешают E2E-тестам: тесты используют собственные `product_code` с префиксом `E2E_` и чистят только их.

.NET-сервисы стартуют автоматически после успешного завершения init-сервисов (`depends_on: condition: service_completed_successfully`). Альтернативно их можно запустить из VS Code через `dotnet run` — тогда контейнеры с сервисами нужно остановить (`docker compose stop prime-cdc-router kafka-db-sink-router aggregate-event-publisher`), а `appsettings.json` используют `localhost:5434`/`localhost:9094`.

Для ручного добавления/изменения данных в `prime_db` используйте [`scripts/add-prime-data.ps1`](../../scripts/add-prime-data.ps1) (договор+счёт+платёж, отдельные операции, `SetStatus`, `Delete`, `List`) и наблюдайте изменения в логах `docker compose logs -f`.

### 2. Запуск E2E тестов (PowerShell)

```powershell
# Запустить все тесты
.\scripts\e2e-test.ps1

# Запустить только INSERT тест
.\scripts\e2e-test.ps1 -Tests Insert

# Запустить без очистки после тестов
.\scripts\e2e-test.ps1 -SkipCleanup
```

Скрипт ожидает propagation с retry: 15 попыток по 2 секунды (до 30 секунд на операцию).

## Тесты

### INSERT Test

1. Вставляет запись в `prime.contracts` (PostgreSQL)
2. Ожидает CDC propagation (с retry до 30 секунд)
3. Проверяет, что данные появились в IntegrationDB (MSSQL, `prime.contracts`)

### UPDATE Test

1. Вставляет запись со статусом `pending`
2. Обновляет статус на `active`
3. Ожидает CDC propagation (с retry до 30 секунд)
4. Проверяет, что обновление применилось в IntegrationDB (`status='active'`)

### DELETE Test

1. Вставляет запись
2. Дожидается, что INSERT дошёл до IntegrationDB (`COUNT(*) > 0`) — иначе DELETE мог бы прийти раньше INSERT
3. Удаляет запись в PostgreSQL
4. Ожидает CDC propagation (с retry до 30 секунд) и проверяет, что `COUNT(*) = 0` в IntegrationDB

## Требования

- **Docker Desktop** — запущен
- **.NET SDK** — для сборки сервисов (`scripts/build-services.ps1`) и локального запуска

## Connection Strings и порты

| Сервис | Host | Port | Database | User |
|--------|------|------|----------|------|
| prime-db | localhost | 5434 | prime_db | prime_user |
| kafka (с хоста / для локального запуска .NET-сервисов) | localhost | 9094 | - | - |
| kafka (внутри Docker-сети / для сервисов в compose) | kafka | 9092 | - | - |
| kafka-ui | localhost | 8080 | - | - |
| integration-db | localhost | 1433 | integration | sa |
| grafana | localhost | 3000 | - | admin / admin |
| prometheus | localhost | 9090 | - | - |
| loki | localhost | 3100 | - | - |
| kafka-exporter | localhost | 9308 | - | - |
| `/metrics` .NET-сервисов (внутри сети) | prime-cdc-router / kafka-db-sink-router / aggregate-event-publisher / load-generator | 9464 | - | - |

> `PLAINTEXT_HOST` слушает `127.0.0.1:9094` (для сервисов на хосте), `PLAINTEXT` — `kafka:9092` (для контейнеров и `kafka-init`).
>
> `prime-db` опубликован на порту `5434` (а не `5433`), чтобы не конфликтовать с локальным PostgreSQL на `5433` (например, от КОМПАС-3D).
>
> `integration-postgres` (PostgreSQL-вариант интеграционной БД, `Provider=Postgres`) — `localhost:5435`, БД `integration_db`, пользователь `integration_user` / `integration_pass`.

## Проверка Postgres-провайдера

`scripts/e2e-test.ps1` проверяет запись через MSSQL (`integration-db`). Для Postgres-провайдера (`Provider=Postgres`) направьте sink в `integration-postgres` (см. раздел «Запись CDC в PostgreSQL» в [readme.md](../../readme.md)) и проверяйте данные напрямую:

```bash
docker exec integration-postgres psql -U integration_user -d integration_db \
  -c "SELECT contract_id, product_code, status FROM prime.contracts ORDER BY contract_id;"
```

Ожидаемый результат прогона `e2e-test.ps1` при работающем Postgres-sink: INSERT/UPDATE/DELETE договора синхронизируются в `integration-postgres` так же, как в MSSQL (в логах sink — `CDC synced: product=prime entity=contracts key=contract_id=... op=... before={...} after={...}`); записи серии `E2E_*` в конце удаляются и из PostgreSQL-цели через CDC.

## Проверка метрик и логов после прогона

После прогона `e2e-test.ps1` (3/3 Passed) стек наблюдаемости должен показать рост счётчиков и записи в логах:

```bash
# Prometheus: метрики CDC-сервисов
curl -s "http://localhost:9090/api/v1/query?query=sum%20by%20(service,outcome)%20(cdc_consumer_messages_total)"
curl -s "http://localhost:9090/api/v1/query?query=sum%20by%20(service,op)%20(cdc_wal_events_total)"
curl -s "http://localhost:9090/api/v1/query?query=sum%20by%20(result)%20(cdc_sink_writes_total)"

# Метрики сервиса изнутри сети
docker exec prometheus wget -qO- http://prime-cdc-router:9464/metrics

# Loki: последние логи CDC-сервисов
curl -s "http://localhost:3100/loki/api/v1/label/service/values"
```

Ожидаемые изменения за один полный прогон INSERT + UPDATE + DELETE (с учётом очистки):

| Сервис | Метрика | Прирост |
|--------|---------|---------|
| `prime-cdc-router` | `cdc_wal_events_total` | INSERT +3, UPDATE +1, DELETE +3 (топик `prime.cdc`) |
| `kafka-db-sink-router` | `cdc_consumer_messages_total{outcome="processed"}` | +7 |
| `kafka-db-sink-router` | `cdc_sink_writes_total{result="ok"}` | INSERT +3, UPDATE +1, DELETE +3 (`entity="prime.contracts"`) |
| `aggregate-event-publisher` | `cdc_consumer_messages_total{outcome="processed"}` | +7 |
| `aggregate-event-publisher` | `cdc_events_published_total` | `aggregate_type="contract"`: INSERT +3, UPDATE +1, DELETE +3 |
| kafka-exporter | `kafka_consumergroup_lag` | возвращается к 0 для `kafka-db-sink-router` и `aggregate-event-publisher` |

В Loki при этом появляются JSON-записи с метками `project="postgrescdcplatform"`, `service`, `container`, `level="info"` (например, от sink — запись с `Message`: `CDC synced: product=prime entity=contracts ... before={...} after={...}`; поля `product`, `entity`, `op`, `key`, `before`, `after` доступны как structured metadata: `{service="kafka-db-sink-router"} | entity="contracts" | op="UPDATE"`). Предупреждений и ошибок при штатном прогоне нет — запрос `{project="postgrescdcplatform", level=~"warn|fail|crit"}` возвращает пусто.

Подробнее о метриках и логах: [docs/architecture/observability.md](../architecture/observability.md).

## Очистка

Тестовые данные автоматически очищаются после выполнения (`DELETE FROM prime.contracts WHERE product_code LIKE 'E2E_%'`). Чтобы отключить очистку:

```powershell
.\scripts\e2e-test.ps1 -SkipCleanup
```

## Устранение проблем

### Сервисы не запускаются

```bash
# Остановить и удалить все контейнеры
docker compose down

# Удалить volumes (внимание: данные будут удалены!)
docker compose down -v

# Запустить заново
docker compose up -d
```

### Тесты не находят данные в IntegrationDB

- Убедитесь, что все сервисы запущены: `docker compose ps`
- Проверьте логи: `docker compose logs`
- Проверьте, что CDC-сервисы (PrimeCdcRouter, KafkaDbSinkRouter) запущены
- Проверьте DLQ-топик `prime.cdc.dlq` (в Kafka UI на http://localhost:8080) на наличие ошибок обработки
- Проверьте закоммиченные offset'ы consumer group `kafka-db-sink-router` (`docker exec kafka kafka-consumer-groups --bootstrap-server localhost:9092 --describe --group kafka-db-sink-router`)

### Ошибки подключения к PostgreSQL

```bash
# Проверить, что PostgreSQL готов
docker exec prime-db pg_isready -U prime_user -d prime_db
```

### Ошибки подключения к MSSQL

```bash
# Проверить, что MSSQL готов
docker exec integration-db /opt/mssql-tools18/bin/sqlcmd -S localhost -U sa -P 'IntegrationPass123!' -Q 'SELECT 1' -C
```
