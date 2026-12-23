# CDC Architecture for Prime Platform

## Оглавление
1. Введение
2. Архитектурный обзор
3. Домены платформы
4. CDC‑сервисы
5. Поток данных
6. Kafka‑топики
7. Формат CDC‑сообщений
8. YAML‑маппинг таблиц
9. Domain Relation Map (DRM)
10. Структура .NET‑проектов
11. Конфигурация сервисов
12. KafkaDbSinkRouter
13. Integration Database
14. Запуск и логи
15. Тестирование
16. Наблюдаемость (метрики и логи)

👉 Подробная структура репозитория: [docs/repository-structure.md](docs/repository-structure.md)
👉 Формат CDC-сообщений: [docs/architecture/cdc-message-format.md](docs/architecture/cdc-message-format.md)
👉 Relations Lookup (SQL JOIN): [docs/architecture/relations-lookup.md](docs/architecture/relations-lookup.md)
👉 AggregateEventPublisher: [docs/architecture/aggregate-event-publisher.md](docs/architecture/aggregate-event-publisher.md)
👉 KafkaDbSinkRouter: [docs/architecture/kafka-db-sink-router.md](docs/architecture/kafka-db-sink-router.md)
👉 Наблюдаемость (метрики и логи): [docs/architecture/observability.md](docs/architecture/observability.md)
👉 Команды проверки БД: [docs/operations/prime-db-commands.md](docs/operations/prime-db-commands.md)

---

# 1. Введение

Платформа Prime использует CDC (Change Data Capture) для синхронизации данных между доменной PostgreSQL‑базой и интеграционным шлюзом.

CDC обеспечивает:

- отсутствие polling
- отсутствие changeDate
- минимальную задержку
- идемпотентность
- независимость доменов
- чистую DDD‑структуру

---

# 2. Архитектурный обзор

Архитектура состоит из:

- доменной PostgreSQL‑базы Prime
- CDC‑роутера (PrimeCdcRouter)
- Kafka как транспортного слоя
- KafkaDbSinkRouter как универсального Sink‑сервиса
- AggregateEventPublisher для публикации доменных событий
- интеграционного шлюза

```
PostgreSQL (Prime)  ──► PrimeCdcRouter  ──► prime.cdc ──► KafkaDbSinkRouter ──► IntegrationDB (prime.outbox)
                                                                                            │ OutboxPublisher
                                                                                            ▼
                                                                                   prime.synced ──► AggregateEventPublisher ──► contract.events
```

---

# 3. Домены платформы

## Prime
Первый продуктовый домен.

Таблицы домена (`db/init/prime/01-init.sql`):
- `prime.contracts` — договоры
- `prime.accounts` — счета
- `prime.payments` — платежи

Таблицы, publication `prime_pub`, replication slot `prime_slot` и пользователи создаются автоматически и идемпотентно one-shot сервисом `prime-init` на каждом `docker compose up`. Демо-данные (`db/init/prime/04-seed.sql`) добавляются только если таблица `prime.contracts` пуста:

- 2 договора (`Prime.Family`, `Prime.Extended`), 2 счёта (`settlement`), 3 платежа (`PAY-SEED-001`..`003`)

Поддерживает продуктовые линии:
- Prime.Family
- Prime.Extended
- Prime.Partners

---

# 4. CDC‑сервисы

```
PrimeCdcRouter
AggregateEventPublisher
KafkaDbSinkRouter
```

**PrimeCdcRouter:**

- подключается к своей базе
- использует свой replication slot
- читает WAL через **pgoutput** (logical decoding output plugin)
- преобразует изменения в CDC‑сообщения
- маршрутизирует таблицы в **один топик продукта**
- публикует в Kafka

> **Примечание:** Используется плагин `pgoutput` (встроен в PostgreSQL), а не `wal2json` или `test_decoding`.
> Преимущества: нативная поддержка в Npgsql, бинарный формат, типизированные сообщения.

**AggregateEventPublisher:**

- читает `prime.synced` — конверт `SyncedCdcEnvelope` с готовым `aggregateId` (outbox, записанный в одной транзакции с Integration DB)
- для сырых `CdcMessage` (без поля `cdc`) использует Domain Relation Map (DRM) для нахождения `contract_id`
- пропускает изменения таблиц, которых нет в секции `relations` конфигурации (без публикации и без DLQ)
- публикует события в `contract.events` для внешней системы
- проблемные сообщения отправляет в DLQ `prime.cdc.dlq`
- коммитит offset вручную (только после успешной обработки или отправки в DLQ); повторная обработка безопасна
- поддерживает опциональную батчевую обработку (`BatchSize > 1`): чтение батча из Kafka, батчевый поиск `contract_id` одним `NpgsqlBatch`, один коммит offset'ов на батч с безопасным коммитом только успешного префикса и перечитыванием упавших сообщений

**KafkaDbSinkRouter:**

- читает `prime.cdc`
- записывает данные в Integration Database (MSSQL или PostgreSQL — выбор через `Provider`)
- в той же транзакции пишет запись в `prime.outbox`; `OutboxPublisher` публикует конверт синхронизированного события в `prime.synced` (событие не попадает в Kafka раньше записи в Integration DB)
- использует схему `[product].[entity]` для таблиц
- идемпотентно применяет INSERT/UPDATE/DELETE (повторная обработка безопасна, отдельный журнал offset'ов не ведётся)
- проблемные сообщения отправляет в DLQ `prime.cdc.dlq`
- коммитит offset вручную (только после успешной обработки)

**LoadGenerator** (генератор нагрузки, не CDC-сервис):

- циклически пишет в `prime_db` серии INSERT → пауза → UPDATE → пауза → DELETE по таблицам `prime.contracts`, `prime.accounts`, `prime.payments`
- каждый цикл помечает строки уникальным `product_code`-маркером `{ProductCode}_{runId}_{cycle}`
- настраивается секцией `LoadGenerator` (`RowsPerPhase`, `Cycles`, паузы, `ProductCode`); `Cycles=0` — бесконечно
- публикует метрики `load_generator_*` на `/metrics` и структурированные JSON-логи

---

# 5. Поток данных

```
┌──────────────┐     WAL     ┌────────────────┐     CDC     ┌──────────────┐
│ PostgreSQL    │ ──────────► │ CdcRouter (.NET)│ ──────────► │ Kafka         │
└──────────────┘              └────────────────┘              └──────────────┘
                                                                     │
                                                                     ▼
                                                             ┌──────────────┐
                                                             │ Sink (.NET)  │
                                                             └──────────────┘
                                                                     │
                                                                     ▼
                                                             ┌──────────────┐
                                                             │ IntegrationDB │
                                                             └──────────────┘
```

---

# 6. Kafka‑топики

| Топик | Назначение |
|-------|------------|
| `prime.cdc` | CDC-события продуктового домена Prime (1 партиция — порядок изменений) |
| `prime.synced` | Синхронизированные CDC-события из outbox Integration DB (1 партиция) |
| `contract.events` | События агрегатов для внешних систем |
| `prime.cdc.dlq` | Dead Letter Queue для сообщений, не прошедших обработку |

`docker-compose.yml` создаёт топики `prime.cdc` (1 партиция), `prime.synced` (1 партиция), `flex.cdc`, `legacy.cdc`, `contract.events`, `prime.cdc.dlq` (сообщения `flex.cdc` и `legacy.cdc` пока не используются: mapping настроен только для `prime`).

---

# 7. Формат CDC‑сообщений

👉 Подробное описание формата: [docs/architecture/cdc-message-format.md](docs/architecture/cdc-message-format.md)

Каждое значение колонки — объект `CdcField` вида `{"value": ..., "type": "..."}`, где `type` — имя типа PostgreSQL из pgoutput. Поля `column_types` нет.

```json
{
  "product": "prime",
  "entity": "payments",
  "op": "INSERT",
  "key": {
    "payment_id": { "value": "123", "type": "bigint" }
  },
  "before": null,
  "after": {
    "payment_id": { "value": "123", "type": "bigint" },
    "account_id": { "value": "45", "type": "bigint" },
    "amount": { "value": "1000.00", "type": "numeric" },
    "received_at": { "value": "2026-06-01 16:05:00.123456+03", "type": "timestamp with time zone" }
  },
  "ts_ms": 1715012345678
}
```

Особенности:

- `entity` — каноническое JSON-поле (в C# у `CdcMessage` есть `[JsonIgnore]`-алиас `Table`)
- значения из pgoutput передаются как строки в `value` (тип — в `type`)
- SQL `NULL` → `{"value": null, "type": "..."}`
- unchanged TOAST-значения пропускаются
- колонки из `exclude` в YAML-маппинге в сообщение не попадают
- timestamp-поля (например, `created_at`/`received_at`) конвертируются в нативные типы downstream-сервисами по `type`

---

# 8. YAML‑маппинг таблиц

Актуальный маппинг из [`prime.mapping.yaml`](src/PrimeCdcRouter/Mapping/prime.mapping.yaml):

```yaml
mapping:
  prime:
    defaultTopic: ["prime.cdc"]

    tables:
      contracts:
        topic: [ ]
        key: [ "contract_id" ]
        exclude: [ ]

      accounts:
        topic: [ ]
        key: [ "account_id" ]
        exclude: [ ]

      payments:
        topic: [ ]
        key: [ "payment_id" ]
        exclude: [ ]
```

Правила разрешения топика (`MappingResolver`):

1. `tables.<table>.topic`, если список не пуст
2. иначе `defaultTopic` схемы
3. иначе fallback `schema.table` (например, `prime.events`)

Маппинг загружается при старте, resolved-копии предвычисляются в конструкторе `MappingResolver`; исходная конфигурация не мутируется.

---

# 9. Domain Relation Map (DRM)

DRM описывает связи между таблицами, позволяя **AggregateEventPublisher**:

- по любой таблице
- по любой записи
- **найти корневой агрегат (например, contract_id)**

DRM используется в AggregateEventPublisher, а не в CDC‑роутерах.

👉 Подробное описание механизма поиска contract_id: [docs/architecture/relations-lookup.md](docs/architecture/relations-lookup.md)

Пример:

```yaml
relations:
  payments:
    contract_id_column: "contract_id"
    pk_column: "payment_id"
    joins:
      - table: "accounts"
        alias: "a"
        on: "a.account_id = payments.account_id"
        where: "payments.payment_id = {id}"
```

`WHERE` собирается из условий `where` всех JOIN'ов через `AND`; если ни один JOIN не задаёт `where`, используется fallback `<entity>.<pk_column> = @id`.

---

# 10. Структура .NET‑проектов

```
/src
  /PrimeCdcRouter
  /AggregateEventPublisher
  /KafkaDbSinkRouter
  /LoadGenerator
  /Shared
```

---

# 11. Конфигурация сервисов

**PrimeCdcRouter** (`src/PrimeCdcRouter/appsettings.json`):

```json
{
  "connectionStrings": {
    "postgres": "Host=127.0.0.1;Port=5434;Database=prime_db;Username=cdc_reader;Password=cdc_reader_pass;"
  },
  "kafka": {
    "bootstrapServers": "127.0.0.1:9094"
  },
  "replication": {
    "slotName": "prime_slot",
    "publicationName": "prime_pub",
    "plugin": "pgoutput"
  },
  "mappingFilePath": "Mapping/prime.mapping.yaml"
}
```

- `CdcSettings` биндится из `appsettings.json` (`builder.Configuration.Bind(cdcSettings)`).
- `MappingLoader` читает YAML по `MappingFilePath` (абсолютный путь или относительно каталога приложения).
- `Program.cs` валидирует connection string, Kafka, параметры репликации (`plugin` должен быть `pgoutput`) и наличие файла маппинга; при ошибке — `Console.Error` и `Environment.ExitCode = 1`.

**AggregateEventPublisher** (`appsettings.yaml` + `appsettings.json`):

- `appsettings.yaml` (underscore naming): секции `aggregate` (`type`, `id_column`) и `relations`.
- `appsettings.json`: `AggregateEventPublisher:ConnectionString`, `AggregateEventPublisher:Schema`, `AggregateEventPublisher:Kafka` (`BootstrapServers`, `GroupId`, `Topics`, `OutputTopic`, `DlqTopic`, `BatchSize` — 0/1 отключает батчи, `BatchTimeoutMs`).
- `Program.cs` валидирует YAML (`aggregate`, `relations`) и Kafka/connection string; при ошибке — `Environment.ExitCode = 1`.

**KafkaDbSinkRouter** (`appsettings.json`):

- `Provider` (`Mssql` по умолчанию или `Postgres`), `ConnectionString` (MSSQL или PostgreSQL в зависимости от `Provider`), `Kafka` (`BootstrapServers`, `GroupId`, `Topics`, `DlqTopic`).
- `Program.cs` валидирует настройки (включая `Provider`); при ошибке — `Environment.ExitCode = 1`.

**LoadGenerator** (`appsettings.json`, секция `LoadGenerator`):

- `ConnectionString` — подключение к `prime_db` (в compose — `prime_user`), `ProductCode` (по умолчанию `LOAD`), `RowsPerPhase` (по умолчанию `100`, максимум `10000`), `Cycles` (`0` — бесконечно), `PauseBetweenPhasesMs` (`1000`), `PauseBetweenCyclesMs` (`3000`).
- `Program.cs` валидирует настройки (`LoadSettingsValidator`); при ошибке — `Environment.ExitCode = 1`.
- В `docker-compose.yml` параметры можно переопределить переменными `LOAD_ROWS_PER_PHASE`, `LOAD_CYCLES`, `LOAD_PAUSE_PHASES_MS`, `LOAD_PAUSE_CYCLES_MS`.

---

# 12. KafkaDbSinkRouter

KafkaDbSinkRouter — универсальный Sink-сервис для синхронизации CDC-событий в Integration Database. Провайдер целевой БД выбирается настройкой `Provider`: `Mssql` (по умолчанию) или `Postgres`.

**Архитектура:**
- Один consumer подписан на топик `prime.cdc`
- Использует `IIntegrationRepository` для записи в БД: MSSQL-реализация с Dapper (`IntegrationRepository`) или PostgreSQL-реализация на Npgsql (`PostgresIntegrationRepository`)
- Таблицы создаются по схеме `[product].[entity]` (MSSQL) / `"product"."entity"` (PostgreSQL) — например: `prime.contracts`, `prime.accounts`, `prime.payments`
- Идемпотентность: `INSERT ... SELECT ... WHERE NOT EXISTS` (MSSQL) / `INSERT ... ON CONFLICT (...) DO NOTHING` (PostgreSQL), `UPDATE` с fallback на `INSERT` при 0 затронутых строк, идемпотентный `DELETE`
- Идентификаторы (схема, таблица, колонка) валидируются regex `^[A-Za-z_][A-Za-z0-9_]*$` (до 128 символов); значения передаются только через параметры
- Ошибки десериализации/обработки → DLQ `prime.cdc.dlq`
- Ручной коммит offset (`EnableAutoCommit = false`)
- Отдельного журнала обработанных сообщений нет: прогресс — закоммиченные offset'ы consumer group, защита от дублей — идемпотентность записи

**Репозиторий:**
- [`IIntegrationRepository`](src/KafkaDbSinkRouter/Repositories/IIntegrationRepository.cs) — интерфейс
- [`CdcFieldConverter`](src/KafkaDbSinkRouter/Repositories/CdcFieldConverter.cs) — общая валидация идентификаторов и конвертация pgoutput-значений
- [`IntegrationRepository`](src/KafkaDbSinkRouter/Repositories/IntegrationRepository.cs) — MSSQL-провайдер
- [`PostgresIntegrationRepository`](src/KafkaDbSinkRouter/Repositories/PostgresIntegrationRepository.cs) — PostgreSQL-провайдер

**Структура IntegrationDB (по схемам):**
- `prime.contracts`, `prime.accounts`, `prime.payments`

👉 Подробное описание KafkaDbSinkRouter: [docs/architecture/kafka-db-sink-router.md](docs/architecture/kafka-db-sink-router.md)

---

# 13. Integration Database

Integration Database хранит данные из домена Prime. Основной вариант — MSSQL (`integration-db`, порт `1433`); для провайдера `Postgres` в `docker-compose.yml` добавлена альтернативная целевая БД `integration-postgres` (PostgreSQL 16, порт `5435`, БД `integration_db`, пользователь `integration_user`).

**Структура:**
- Таблицы разделены по схемам: `[product].[entity]` (`prime.contracts`, `prime.accounts`, `prime.payments`)
- Foreign keys и индексы для производительности

MSSQL-схема создаётся `db/init/integration/01-init.sql` (сервис `integration-init`), PostgreSQL-схема — `db/init/integration-postgres/01-init.sql` (сервис `integration-postgres-init`).

---

# 14. Запуск и логи

## Все сервисы в Docker Compose

Инфраструктура и четыре .NET-сервиса (`PrimeCdcRouter`, `KafkaDbSinkRouter`, `AggregateEventPublisher`, `LoadGenerator`) запускаются одной командой `docker compose up -d`. One-shot сервисы `prime-init`, `integration-init`, `integration-postgres-init`, `kafka-init` выполняются первыми и должны завершиться с кодом 0; .NET-сервисы стартуют после них. `load-generator` генерирует фоновую нагрузку INSERT → UPDATE → DELETE в `prime_db` (число циклов задаётся `LOAD_CYCLES`: по умолчанию `0` — бесконечно, например `LOAD_CYCLES=1` — один цикл).

Сборка Docker-образов .NET-сервисов (публикует сервисы на хосте в `artifacts/publish/` и собирает образы; нужно после первого клонирования и после изменений кода сервисов):

```powershell
# Все четыре сервиса
.\scripts\build-services.ps1

# Только один сервис
.\scripts\build-services.ps1 -Service PrimeCdcRouter
.\scripts\build-services.ps1 -Service LoadGenerator
```

Запуск и проверка статуса:

```bash
docker compose up -d
docker compose ps
```

После `docker compose up -d` база `prime_db` уже содержит схему и демо-данные — ручной запуск SQL-скриптов не требуется. `prime-init` идемпотентен и применяет `00-user.sql`, `01-init.sql`, `02-cdc-user.sql`, `04-seed.sql` на каждом запуске (в том числе на существующих volumes).

> `prime-db` доступен с хоста на `localhost:5434` (порт `5433` не используется, чтобы не конфликтовать с локальным PostgreSQL, например от КОМПАС-3D). `integration-postgres` (альтернативный Postgres-sink) — на `localhost:5435`. `appsettings.json` сервисов `PrimeCdcRouter` и `AggregateEventPublisher` уже настроены на `5434`.
>
> Внутри Docker-сети сервисы подключаются по именам сервисов (`prime-db:5432`, `integration-db:1433`, `integration-postgres:5432`, `kafka:9092`) через переменные окружения в `docker-compose.yml`.

### Запись CDC в PostgreSQL (`Provider=Postgres`)

По умолчанию `kafka-db-sink-router` пишет в MSSQL. Чтобы направить его в `integration-postgres`:

```powershell
# Остановить контейнерный sink и запустить сервис с Postgres-провайдером и своей consumer group
docker compose stop kafka-db-sink-router
$env:Provider = "Postgres"
$env:ConnectionString = "Host=localhost;Port=5435;Database=integration_db;Username=integration_user;Password=integration_pass;GSS Encryption Mode=Disable"
$env:Kafka__BootstrapServers = "127.0.0.1:9094"
$env:Kafka__GroupId = "kafka-db-sink-router-pg"
dotnet run --project src/KafkaDbSinkRouter/KafkaDbSinkRouter.csproj
```

Либо в `docker-compose.yml` в `environment` сервиса `kafka-db-sink-router` заменить `Provider`/`ConnectionString` на закомментированные значения для `integration-postgres` (и сменить `Kafka__GroupId`, если оба sink работают одновременно). Проверка данных: `docker exec integration-postgres psql -U integration_user -d integration_db -c "SELECT * FROM prime.contracts;"`.

> При старте новой consumer group (`AutoOffsetReset = Earliest`) sink воспроизводит всю историю топика (повторная запись безопасна благодаря идемпотентности). `prime.cdc` создаётся с одной партицией: это сохраняет порядок CDC-изменений (включая порядок FK-зависимостей `contracts` → `accounts` → `payments`). Если топик уже существовал с несколькими партициями, `kafka-init` выведет предупреждение — топик нужно пересоздать вручную (см. лог `kafka-init`).

## Логи сервисов

```bash
# Логи всех .NET-сервисов в реальном времени (с префиксом сервиса)
docker compose logs -f prime-cdc-router kafka-db-sink-router aggregate-event-publisher load-generator

# Последние 100 строк каждого сервиса и далее в реальном времени
docker compose logs -f --tail 100 prime-cdc-router kafka-db-sink-router aggregate-event-publisher load-generator

# Логи только одного сервиса
docker compose logs -f aggregate-event-publisher

# Логи всех контейнеров, включая инфраструктуру
docker compose logs -f
```

> Логи всех контейнеров проекта также собираются в Loki и доступны в Grafana (дашборд «CDC Pipeline» или Explore) — см. раздел [16. Наблюдаемость](#16-наблюдаемость-метрики-и-логи).

Что видно в логах при прохождении CDC-потока:

`.NET`-сервисы пишут логи в JSON (structured logging через встроенный `Microsoft.Extensions.Logging`, `AddJsonConsole`): поля шаблона сообщения лежат в `State` и в Loki доступны как structured metadata (`| product="prime"`, `| entity="contracts"`, `| op="UPDATE"`). В таблице — сообщения из поля `Message`:

| Сервис | Сообщения |
|--------|-----------|
| `prime-cdc-router` | `Starting WAL reader (pgoutput)...`, `CDC INSERT/UPDATE/DELETE prime.{table} → prime.cdc`, `Published CDC message to prime.cdc: table=..., op=..., partition=[..], offset=...` |
| `kafka-db-sink-router` | `CDC synced: product=prime entity=... key=... op=... before={...} after={...}` (значения полей до/после изменения в JSON; поля `product`, `entity`, `op`, `key`, `before`, `after` также в `State`) |
| `aggregate-event-publisher` | `Published aggregate event: aggregateType=contract, aggregateId=..., eventType=..., partition=[..], offset=...` |
| `load-generator` | `Load phase completed: op=INSERT/UPDATE/DELETE, marker=..., cycle=..., rows=..., durationMs=...`, `Load cycle completed: cycle=..., success=..., durationMs=..., marker=...` |

Уровни логирования заданы в `appsettings.json` сервисов: `Default: Information` и `Debug` для `PrimeCdcRouter.WAL.WalReader`, `PrimeCdcRouter.Kafka.KafkaPublisher`, `AggregateEventPublisher.EventPublisher`. Ошибки и предупреждения видны в тех же JSON-логах (`"LogLevel":"Warning"`/`"Error"`; в Loki — метка `level="warn"`/`"fail"`).

Чтобы наблюдать поток в реальном времени, запустите логи в одном терминале, а данные добавляйте/меняйте в другом.

Добавить/изменить данные в `prime_db` вручную:

```powershell
# Договор + счёт + платёж одной командой (параметры по умолчанию)
.\scripts\add-prime-data.ps1

# Свои значения
.\scripts\add-prime-data.ps1 -ProductCode Prime.Family -ParticipantId 2001 -Amount 750.00

# Отдельные операции и просмотр
.\scripts\add-prime-data.ps1 -Action Contract -ProductCode Prime.Partners -ParticipantId 2002
.\scripts\add-prime-data.ps1 -Action Account -ContractId <id>
.\scripts\add-prime-data.ps1 -Action Payment -AccountId <id> -Amount 100.00 -ExternalRef MANUAL-001
.\scripts\add-prime-data.ps1 -Action SetStatus -ContractId <id> -Status active
.\scripts\add-prime-data.ps1 -Action Delete -ContractId <id>
.\scripts\add-prime-data.ps1 -Action List
```

Все изменения через этот скрипт проходят через CDC так же, как и любые другие. Если PowerShell блокирует запуск локальных `.ps1` (ExecutionPolicy), выполните `Set-ExecutionPolicy -Scope CurrentUser RemoteSigned` или запускайте так: `powershell -ExecutionPolicy Bypass -File .\scripts\add-prime-data.ps1`.

## Локальный запуск без Docker (из VS Code)

Сервисы можно запускать и на хосте через `dotnet run` (используют `appsettings.json` с `localhost:5434`, `localhost:9094`, `localhost:1433`). При этом контейнеры с теми же сервисами из `docker compose` должны быть остановлены (`docker compose stop prime-cdc-router kafka-db-sink-router aggregate-event-publisher`), иначе два экземпляра будут конкурировать за consumer group Kafka.

Запуск каждого сервиса в отдельном терминале:

```bash
cd src/PrimeCdcRouter
dotnet run
```

```bash
cd src/AggregateEventPublisher
dotnet run
```

```bash
cd src/KafkaDbSinkRouter
dotnet run
```

```bash
cd src/LoadGenerator
dotnet run
```

---

# 15. Тестирование

Платформа имеет полное покрытие тестами — **283 unit-теста** в 4 проектах и **5 интеграционных тестов**.

## Unit тесты (283 теста, все проходят)

| Проект | Тесты | Описание |
|--------|-------|----------|
| [`PrimeCdcRouter.Tests`](tests/PrimeCdcRouter.Tests/) | 47 | Маппинг таблиц (`MappingResolver`), маппинг строк pgoutput (`WalRowMapper`), сериализация CDC, Kafka publisher, наблюдаемость (`CdcMetrics`, `MetricsServerHost`) |
| [`AggregateEventPublisher.Tests`](tests/AggregateEventPublisher.Tests/) | 80 | Consumer (DLQ, ручной коммит, пропуск неконфигурируемых таблиц, батчевый режим: батчевый lookup, коммит префикса, `Seek` при сбое, отключение батчей, `NormalizeAggregateId`), relations lookup (`IsConfigured`, `LookupIdsAsync`, `BuildSql`, конвертация типов), event publishing |
| [`KafkaDbSinkRouter.Tests`](tests/KafkaDbSinkRouter.Tests/) | 124 | Integration writer (включая логирование `before`/`after`), repository MSSQL и PostgreSQL (валидация идентификаторов, SQL-диалекты, конвертация значений), `PostgresTimestampParser` |
| [`LoadGenerator.Tests`](tests/LoadGenerator.Tests/) | 32 | Валидатор настроек, маркер цикла и циклы INSERT → UPDATE → DELETE (ошибки, отмена, очистка, `Cycles=0`), метрики `load_generator_*` |

## Integration тесты (5 тестов)

| Проект | Тесты | Описание |
|--------|-------|----------|
| [`IntegrationTests`](tests/IntegrationTests/) | 5 | Взаимодействие с Docker-контейнерами PostgreSQL и Kafka |

### Сценарии интеграционных тестов

1. **Создание базы данных и таблиц** — `CreateDatabaseAndTable_ShouldSucceed`: схема `prime`, таблицы `contracts`/`payments`, вставка и чтение
2. **Создание publication для CDC** — `CdcPublication_ShouldBeCreated`: проверка создания `PUBLICATION`
3. **Сериализация CDC сообщений** — `CdcMessageSerialization_ShouldWork`: формат JSON с `CdcField` (`{"value": ..., "type": ...}`)
4. **Kafka Producer/Consumer** — `KafkaProducerConsumer_ShouldWork`: отправка и подтверждение доставки
5. **Полный поток CDC (pgoutput)** — `FullCdcFlow_ShouldCaptureInsert`: publication → slot → INSERT → чтение `InsertMessage` через `LogicalReplicationConnection`

👉 Подробное описание: [docs/testing/integration-tests.md](docs/testing/integration-tests.md)

### Запуск тестов

```bash
# Unit тесты по проектам
dotnet test tests/PrimeCdcRouter.Tests/PrimeCdcRouter.Tests.csproj
dotnet test tests/AggregateEventPublisher.Tests/AggregateEventPublisher.Tests.csproj
dotnet test tests/KafkaDbSinkRouter.Tests/KafkaDbSinkRouter.Tests.csproj
dotnet test tests/LoadGenerator.Tests/LoadGenerator.Tests.csproj

# Интеграционные тесты (требует Docker)
dotnet test tests/IntegrationTests/IntegrationTests.csproj
```

---

# 16. Наблюдаемость (метрики и логи)

В `docker-compose.yml` проекта поднимается локальный стек наблюдаемости:

| Компонент | URL | Назначение |
|-----------|-----|------------|
| Grafana (`13.3.3`) | http://localhost:3000 (`admin` / `admin`) | Дашборд **CDC Pipeline (Postgres → Kafka → Integration DB)** в папке **CDC** |
| Prometheus (`v3.17.0`) | http://localhost:9090 | Сбор метрик (scrape 15s, retention 7d) |
| Loki (`3.7.11`) | http://localhost:3100 | Хранение логов (retention 168h) |
| Alloy (`v1.23.0`) | внутри сети (UI `:12345`) | Сбор Docker-логов проекта → Loki |
| kafka-exporter (`v1.12.0`) | http://localhost:9308/metrics | Метрики Kafka и consumer lag |

Метрики всех четырёх .NET-сервисов (`PrimeCdcRouter`, `KafkaDbSinkRouter`, `AggregateEventPublisher`, `LoadGenerator`) публикуются на `/metrics` (порт `Metrics:Port` / `Metrics__Port`, по умолчанию `9464`) через `prometheus-net`; общая инструментация — в [`src/Shared/Observability/`](src/Shared/Observability/) (`CdcMetrics`, `MetricsServerHost`), метрики нагрузки — в [`src/LoadGenerator/LoadGeneratorMetrics.cs`](src/LoadGenerator/LoadGeneratorMetrics.cs). В конфигурации compose порт задан переменной `Metrics__Port: "9464"`, наружу порт не публикуется — Prometheus скрейпит сервисы по именам внутри `cdc-network`.

Проверка:

```bash
# Все цели Prometheus в состоянии up (UI: http://localhost:9090/targets)
curl -s http://localhost:9090/api/v1/targets

# Метрики сервиса изнутри сети
docker exec prometheus wget -qO- http://kafka-db-sink-router:9464/metrics

# Метрики kafka-exporter
curl -s http://localhost:9308/metrics

# Loki: метки (project, service, container, level, ...) и готовность
curl -s http://localhost:3100/loki/api/v1/labels
curl -s http://localhost:3100/ready
```

Ключевые метрики:

- `cdc_consumer_messages_total{service,topic,outcome}` — обработанные сообщения Kafka (`processed`/`dlq`/`skipped`/`error`);
- `cdc_message_processing_seconds` — время обработки сообщения (histogram);
- `cdc_dlq_published_total{service,reason}`, `cdc_dlq_publish_errors_total` — DLQ;
- `cdc_sink_writes_total{service,entity,op,result}`, `cdc_sink_write_seconds` — запись в Integration DB;
- `cdc_events_published_total{aggregate_type,event_type}` — AggregateEventPublisher;
- `cdc_wal_events_total{service,op,topic}`, `cdc_wal_skipped_total{service,reason,table}`, `cdc_wal_errors_total` — PrimeCdcRouter;
- `cdc_kafka_publish_errors_total`, `cdc_kafka_consume_errors_total`, `cdc_kafka_publish_seconds` — ошибки и задержки Kafka;
- `load_generator_rows_total{service,op,result}`, `load_generator_operations_total{service,op,result}`, `load_generator_operation_seconds{service,op}`, `load_generator_cycles_total{service,result}` — генератор нагрузки (`service="load-generator"`);
- встроенные `process_*` / `dotnet_*` / `system_runtime_*` и `kafka_consumergroup_lag`, `kafka_topic_partition_current_offset` от kafka-exporter.

Логи всех контейнеров проекта собираются Alloy (`observability/alloy/config.alloy`): Docker discovery с фильтром по `com.docker.compose.project=postgrescdcplatform`. JSON-логи .NET-сервисов разбираются в поля, уровень извлекается в метку `level`, а поля сообщений (`product`, `entity`, `op`, `key`, `before`, `after`, `marker`, `rows`, `cycle`, `success`, `durationMs`, ...) становятся structured metadata Loki (фильтры вида `| entity="contracts"`). В Grafana доступны панели логов («предупреждения и ошибки», «логи CDC-сервисов», «логи LoadGenerator»), а также Explore → Loki.

👉 Полное описание метрик, логов, панелей дашборда и план алертов: [docs/architecture/observability.md](docs/architecture/observability.md)
