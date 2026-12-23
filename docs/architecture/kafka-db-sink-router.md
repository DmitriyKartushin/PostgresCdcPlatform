# KafkaDbSinkRouter — Sink-сервис для Integration Database

## Обзор

KafkaDbSinkRouter — универсальный Sink-сервис, который читает CDC-события из Kafka и записывает их в Integration Database. Провайдер целевой БД выбирается настройкой `Provider`:

| `Provider` | Целевая БД | Классы |
|------------|------------|--------|
| `Mssql` (по умолчанию) | Microsoft SQL Server | [`IntegrationRepository`](../../src/KafkaDbSinkRouter/Repositories/IntegrationRepository.cs) |
| `Postgres` | PostgreSQL (Npgsql) | [`PostgresIntegrationRepository`](../../src/KafkaDbSinkRouter/Repositories/PostgresIntegrationRepository.cs) |

Сервис обеспечивает:

- **транзакционный outbox** (`prime.outbox` в Integration DB) — запись изменения строки и события для публикации в `prime.synced` выполняются в одной транзакции (см. раздел «Outbox» ниже)
- **идемпотентную запись** (`INSERT ... WHERE NOT EXISTS` для MSSQL / `INSERT ... ON CONFLICT ... DO NOTHING` для PostgreSQL, `UPDATE` с fallback на `INSERT`, идемпотентный `DELETE`) — повторная обработка сообщения безопасна без отдельного журнала обработанных offset'ов
- **ручной коммит offset** (`EnableAutoCommit = false`) — только после успешной обработки (или отправки сообщения в DLQ)
- **DLQ** `prime.cdc.dlq` для сообщений, которые не удалось десериализовать или записать
- **защиту от SQL-инъекций** — идентификаторы (схема, таблица, колонка) валидируются, значения передаются только через параметры

## Архитектура

```
┌─────────────┐     ┌──────────────┐     ┌─────────────────┐     ┌──────────────────┐
│  prime.cdc  │────▶│    Kafka     │────▶│ CdcConsumer     │────▶│ IntegrationWriter│
└─────────────┘     │   Consumer   │     │ Service         │     │                  │
                    │ (manual      │     │                 │     └────────┬─────────┘
                    │  commit)     │     └────────┬────────┘              │
                    └──────────────┘              │                       ▼
                                                  │            ┌──────────────────────────────────┐
                                                  ▼            │ IntegrationRepository (MSSQL)    │
                                       ┌────────────────────┐  │ PostgresIntegrationRepository    │
                                       │ Kafka DLQ          │  │ (PostgreSQL)                     │
                                       │ prime.cdc.dlq      │  └────────────────┬─────────────────┘
                                       └────────────────────┘                   ▼
                                                                      IntegrationDB (MSSQL/PostgreSQL)
```

## Компоненты

### CdcConsumerService

[`CdcConsumerService.cs`](../../src/KafkaDbSinkRouter/CdcConsumerService.cs) — `BackgroundService`, который:

1. Подписывается на входные топики (`Kafka:Topics`, по умолчанию `prime.cdc`) в группе `kafka-db-sink-router`
2. Работает с **ручным коммитом offset** (`EnableAutoCommit = false`, `AutoOffsetReset = Earliest`)
3. Десериализует JSON в [`CdcMessage`](../../src/Shared/CdcMessage.cs)
4. Вызывает `IntegrationWriter.WriteAsync`
5. После успешной обработки (включая отправку в DLQ) коммитит offset (`CommitSafely`)
6. Если обработка завершилась ошибкой — сообщение отправляется в DLQ, offset **не** коммитится, и оно может быть обработано повторно (повторная запись безопасна за счёт идемпотентности репозитория)
7. `ConsumeException` и `KafkaException` при чтении логируются, цикл продолжается

Отдельного журнала обработанных сообщений sink **не использует**: source-of-truth о прогрессе — закоммиченные offset'ы consumer group в Kafka, а от дублей защищает идемпотентность записи (`INSERT ... DO NOTHING` / `UPDATE` / `DELETE`).

**DLQ:** ошибки десериализации (`JsonException`), `null` после десериализации и любые исключения обработки отправляются в топик `Kafka:DlqTopic` (`prime.cdc.dlq`) через `IDeadLetterPublisher` ([`KafkaDeadLetterPublisher`](../../src/Shared/KafkaDeadLetterPublisher.cs)). Формат DLQ-сообщения:

```json
{
  "original_topic": "prime.cdc",
  "original_key": "contract_id=123",
  "original_value": "<исходный JSON>",
  "error": "Deserialization failed: ...",
  "timestamp_ms": 1715012345678
}
```

### IntegrationWriter

[`IntegrationWriter.cs`](../../src/KafkaDbSinkRouter/Writers/IntegrationWriter.cs) — применяет CDC-событие к IntegrationDB:

| `op` | Действие | Fallback / особенности |
|------|----------|------------------------|
| `INSERT` | `InsertAsync(Product, Entity, After ?? Before, Key)` | если строки нет — вставляет; если есть — `WHERE NOT EXISTS` пропускает |
| `UPDATE` | `UpdateAsync(Product, Entity, After ?? Before, Key)` | если `UPDATE` затронул 0 строк — выполняет `INSERT` (данные `After` + недостающие ключевые колонки) |
| `DELETE` | `DeleteAsync(Product, Entity, Key)` | отсутствие строки не является ошибкой |
| неизвестная | пропуск с warning | |

- Если для `INSERT`/`UPDATE` нет данных строки (`After` и `Before` пусты) — сообщение пропускается с warning.
- Схема берётся из `Product`, таблица — из `Entity` (в JSON — `entity`).
- После успешного применения логируется `CDC synced: product=... entity=... key=... op=... before={...} after={...}` — значения полей строки до (`before`) и после (`after`) изменения в компактном JSON (без типов; отсутствующая строка — `null`). Эти же значения вынесены в отдельные поля JSON-лога (`State` → structured metadata Loki: `| entity="contracts" | op="UPDATE"`). При `REPLICA IDENTITY = default` (PK) PostgreSQL не присылает `before` для `UPDATE`/`DELETE`, поэтому там будет `before=null`; для получения `before` включите `REPLICA IDENTITY FULL` на таблице (`ALTER TABLE prime.<table> REPLICA IDENTITY FULL;`).

### Outbox (транзакционная публикация в `prime.synced`)

Инвариант: событие агрегата не попадает в Kafka, пока изменение строки не записано в Integration DB.

1. `IntegrationWriter.WriteAsync` получает `CdcSourcePosition` (топик/партицию/offset из `prime.cdc`) и вызывает `IIntegrationRepository.ApplyAsync`.
2. `ApplyAsync` в одной транзакции:
   - резолвит ID агрегата **до** изменения строки (из `After`/`Before`/`Key` или SQL-запросом по `Outbox:Relations`; для `DELETE` это позволяет найти `contract_id` до удаления), а если ID не найден и операция не `DELETE` (например, `payments INSERT` — строка появляется только сейчас) — повторяет поиск **после** изменения в той же транзакции;
   - выполняет `INSERT`/`UPDATE`/`DELETE` целевой строки;
   - вставляет запись в `prime.outbox` (идемпотентно по `(source_topic, source_partition, source_offset)`) с JSON-конвертом [`SyncedCdcEnvelope`](../../src/Shared/SyncedCdcEnvelope.cs) (`aggregateType`, `aggregateId`, `cdc`, `sourceTopic/Partition/Offset`).
3. `OutboxPublisher` (hosted service в KafkaDbSinkRouter) забирает батч записей (`ClaimAsync`: `UPDATE ... OUTPUT` в MSSQL / `FOR UPDATE SKIP LOCKED` в PostgreSQL, увеличивает `attempts`, ставит lease 30 с), публикует конверт в `Outbox:Topic` (`prime.synced`) с ключом `aggregateId` и помечает `processed_at`.
4. При ошибке публикации `MarkFailedAsync` сохраняет `last_error`, откладывает `next_attempt_at` с экспоненциальным backoff (`1s × 2^(attempts-1)`, максимум 5 минут) и при `attempts >= MaxAttempts` ставит `dead_at`.
5. `AggregateEventPublisher` читает `prime.synced`: если в сообщении есть `cdc`, берёт `aggregateId` и `aggregateType` из конверта (lookup не нужен), для сырого `CdcMessage` из `prime.cdc` сохраняется прежний путь через `RelationsLookup`.

Топик `prime.synced` и `prime.cdc` в `docker-compose.yml` создаются с **1 партицией** — это сохраняет порядок CDC-изменений (FK-зависимости в Integration DB) и порядок публикации событий агрегатов.

### IntegrationRepository (MSSQL, `Provider=Mssql`)

[`IntegrationRepository.cs`](../../src/KafkaDbSinkRouter/Repositories/IntegrationRepository.cs) — доступ к MSSQL через `Microsoft.Data.SqlClient` + Dapper.

**Валидация идентификаторов** и **конвертация значений** вынесены в общий [`CdcFieldConverter`](../../src/KafkaDbSinkRouter/Repositories/CdcFieldConverter.cs) (см. ниже); `IntegrationRepository.ValidateIdentifier` / `IntegrationRepository.ConvertFieldValue` оставлены как `internal static`-делегаты для обратной совместимости тестов.

- непустые, длина не более 128 символов
- соответствуют regex `^[A-Za-z_][A-Za-z0-9_]*$`
- ключ (`key`) обязан содержать хотя бы одну колонку
- при нарушении выбрасывается `ArgumentException`

**SQL (параметризованный, идентификаторы в `[...]`):**

```sql
-- INSERT (идемпотентный)
INSERT INTO [prime].[payments] ([payment_id], [account_id], [amount])
SELECT @payment_id, @account_id, @amount
WHERE NOT EXISTS (
    SELECT 1 FROM [prime].[payments]
    WHERE [payment_id] = @payment_id
)

-- UPDATE
UPDATE [prime].[payments]
SET [payment_id] = @payment_id, [account_id] = @account_id, [amount] = @amount
WHERE [payment_id] = @payment_id

-- DELETE (идемпотентный)
DELETE FROM [prime].[payments] WHERE [payment_id] = @payment_id
```

Методы `BuildInsertSql`, `BuildUpdateSql`, `BuildDeleteSql` — `internal static` и покрыты unit-тестами.

### PostgresIntegrationRepository (PostgreSQL, `Provider=Postgres`)

[`PostgresIntegrationRepository.cs`](../../src/KafkaDbSinkRouter/Repositories/PostgresIntegrationRepository.cs) — доступ к PostgreSQL через `Npgsql` (`NpgsqlCommand` + `AddWithValue`, `null` передаётся как `DBNull.Value`).

**SQL (параметризованный, идентификаторы в `"..."`):**

```sql
-- INSERT (идемпотентный; ключ должен совпадать с PRIMARY KEY / UNIQUE-ограничением)
INSERT INTO "prime"."payments" ("payment_id", "account_id", "amount")
VALUES (@payment_id, @account_id, @amount)
ON CONFLICT ("payment_id") DO NOTHING

-- UPDATE
UPDATE "prime"."payments"
SET "payment_id" = @payment_id, "account_id" = @account_id, "amount" = @amount
WHERE "payment_id" = @payment_id

-- DELETE (идемпотентный)
DELETE FROM "prime"."payments" WHERE "payment_id" = @payment_id
```

Семантика `INSERT`/`UPDATE`/`DELETE`, fallback `UPDATE → INSERT` и валидация идентификаторов — те же, что у MSSQL-провайдера. Отличие только в диалекте: `ON CONFLICT (...) DO NOTHING` вместо `WHERE NOT EXISTS` (для составного ключа перечисляются все ключевые колонки: `ON CONFLICT ("payment_id", "account_id") DO NOTHING`).

### CdcFieldConverter (общая логика)

[`CdcFieldConverter.cs`](../../src/KafkaDbSinkRouter/Repositories/CdcFieldConverter.cs) — `internal static class`, общая для обоих провайдеров:

- `ValidateIdentifier`, `ValidateTable`, `ValidateColumns`, `ValidateKey` — валидация идентификаторов (`^[A-Za-z_][A-Za-z0-9_]*$`, до 128 символов, ключ непустой);
- `ConvertFieldValue(value, pgType)` — конвертация строковых значений pgoutput в нативные .NET-типы;
- `ConvertValues` / `ConvertKeyValues` — конвертация строки и ключа (NULL в ключе недопустим — `InvalidOperationException`);
- `BuildParameters` — построение `DynamicParameters` для Dapper (MSSQL-провайдер).

**Конвертация значений:** `ConvertFieldValue(value, pgType)` приводит строковые значения pgoutput к нативному .NET-типу:

| `type` (PostgreSQL) | .NET-тип | Примечание |
|---------------------|----------|------------|
| `boolean` | `bool` | `t`/`true`/`1`/`y`/`yes` и `f`/`false`/`0`/`n`/`no` |
| `bytea` | `byte[]` | формат `\x...` (hex) |
| `bigint` / `integer` / `smallint` | `long` / `int` / `short` | InvariantCulture |
| `numeric` | `decimal` | InvariantCulture |
| `real` / `double precision` | `float` / `double` | InvariantCulture |
| `timestamp with time zone`, `timestamp without time zone`, `date` | `DateTime` | через [`PostgresTimestampParser`](../../src/Shared/PostgresTimestampParser.cs) |

Если тип неизвестен или значение не парсится — возвращается исходная строка. Для `INSERT`/`UPDATE` при `FormatException`/`OverflowException` значение заменяется на `null` с warning-логом. `JsonElement` (после десериализации) разворачивается в нативное значение. `NULL`-значения ключа недопустимы (`InvalidOperationException`).

## Конфигурация

[`appsettings.json`](../../src/KafkaDbSinkRouter/appsettings.json):

```json
{
  "Provider": "Mssql",
  "ConnectionString": "Server=localhost;Database=integration;User Id=sa;Password=IntegrationPass123!;TrustServerCertificate=True;Encrypt=False",
  "Kafka": {
    "bootstrapServers": "127.0.0.1:9094",
    "groupId": "kafka-db-sink-router",
    "topics": ["prime.cdc"],
    "dlqTopic": "prime.cdc.dlq"
  },
  "Outbox": {
    "Enabled": true,
    "Product": "prime",
    "AggregateType": "contract",
    "AggregateIdColumn": "contract_id",
    "Topic": "prime.synced",
    "BatchSize": 100,
    "PollIntervalMs": 500,
    "MaxAttempts": 10,
    "Relations": {
      "contracts": { "PkColumn": "contract_id" },
      "accounts": { "PkColumn": "account_id" },
      "payments": {
        "PkColumn": "payment_id",
        "Joins": [
          { "Table": "accounts", "Alias": "a", "On": "a.account_id = payments.account_id", "Where": "payments.payment_id = {id}" }
        ]
      }
    }
  }
}
```

`Outbox:Enabled=false` отключает запись в outbox и фоновый публикатор (сохраняется совместимость со старым потоком `prime.cdc` → AEP). `Outbox:Relations` повторяет правила `relations` из `appsettings.yaml` AEP (плейсхолдер `{id}` — PK изменяемой строки).

`Provider` — `"Mssql"` (по умолчанию) или `"Postgres"` (регистр не важен, пробелы по краям обрезаются). `Program.cs` валидирует настройки при старте (непустые `ConnectionString`, `Kafka:BootstrapServers`, `Kafka:GroupId`, непустой `Kafka:Topics`, `Kafka:DlqTopic`, допустимый `Provider`, а при `Outbox:Enabled` — непустые `AggregateType`, `AggregateIdColumn`, `Topic` и положительные `BatchSize`, `PollIntervalMs`, `MaxAttempts`); при ошибке выводит сообщение в `Console.Error` (например, `Invalid configuration: Provider must be 'Mssql' or 'Postgres' (actual: '...')`) и устанавливает `Environment.ExitCode = 1`. После старта в лог пишется `Target database provider: ...`.

Переключение на PostgreSQL без правки файлов (переменные окружения):

```powershell
$env:Provider = "Postgres"
$env:ConnectionString = "Host=localhost;Port=5435;Database=integration_db;Username=integration_user;Password=integration_pass;GSS Encryption Mode=Disable"
dotnet run --project src/KafkaDbSinkRouter/KafkaDbSinkRouter.csproj
```

В Docker Compose `kafka-db-sink-router` по умолчанию пишет в MSSQL (`integration-db`); в `docker-compose.yml` (секция `environment`) указан закомментированный вариант `Provider: "Postgres"` + строка подключения к `integration-postgres`.

## Структура IntegrationDB

MSSQL-таблицы создаются миграцией [`db/init/integration/01-init.sql`](../../db/init/integration/01-init.sql) (сервис `integration-init`), PostgreSQL-таблицы — [`db/init/integration-postgres/01-init.sql`](../../db/init/integration-postgres/01-init.sql) (сервис `integration-postgres-init`):

| Таблица | Описание | Ключевые колонки |
|---------|----------|------------------|
| `prime.contracts` | Договоры | `contract_id` |
| `prime.accounts` | Счета | `account_id` |
| `prime.payments` | Платежи | `payment_id` |
| `prime.outbox` | Транзакционный outbox для публикации в `prime.synced` | `outbox_id`, уникальный `(source_topic, source_partition, source_offset)` |

Все первичные ключи бизнес-таблиц — без `IDENTITY`/автогенерации: источник истины — PostgreSQL (`prime_db`), ID приходят через CDC. `prime.outbox` — служебная таблица (в MSSQL `outbox_id BIGINT IDENTITY`, в PostgreSQL `BIGSERIAL`).

PostgreSQL-цель (БД `integration_db`, `integration-postgres:5432`, с хоста — `localhost:5435`) содержит ту же схему без IDENTITY, что и MSSQL-цель.

### Именование таблиц

Каждое CDC-событие содержит `product` (домен) и `entity` (имя сущности).
Таблицы в IntegrationDB адресуются по схеме `[product].[entity]` (MSSQL) / `"product"."entity"` (PostgreSQL):

- `product=prime, entity=contracts` → `prime.contracts`
- `product=prime, entity=payments` → `prime.payments`

## Запуск

```bash
cd src/KafkaDbSinkRouter
dotnet run
```

## Структура проекта

```
src/KafkaDbSinkRouter/
├── KafkaDbSinkRouter.csproj
├── appsettings.json
├── Program.cs
├── CdcConsumerService.cs
├── Config/
│   ├── AppSettings.cs
│   └── OutboxSettings.cs
├── Outbox/
│   ├── CdcSourcePosition.cs
│   ├── IOutboxStore.cs
│   ├── OutboxBackoff.cs
│   ├── OutboxMessage.cs
│   └── OutboxPublisher.cs             # Фоновая публикация prime.outbox → prime.synced
├── Repositories/
│   ├── IIntegrationRepository.cs
│   ├── CdcFieldConverter.cs          # Общая валидация идентификаторов и конвертация pgoutput-значений
│   ├── OutboxResolver.cs             # Поиск ID агрегата и сериализация SyncedCdcEnvelope
│   ├── IntegrationRepository.cs      # MSSQL-провайдер (Dapper)
│   └── PostgresIntegrationRepository.cs  # PostgreSQL-провайдер (Npgsql)
└── Writers/
    └── IntegrationWriter.cs
```

## Тестирование

Unit-тесты проекта `KafkaDbSinkRouter.Tests` (124 теста):

| Файл | Описание |
|------|----------|
| [`IntegrationRepositoryTests.cs`](../../tests/KafkaDbSinkRouter.Tests/IntegrationRepositoryTests.cs) | Валидация идентификаторов, генерация SQL (MSSQL), `ConvertFieldValue`, обработка ключей и ошибок |
| [`PostgresIntegrationRepositoryTests.cs`](../../tests/KafkaDbSinkRouter.Tests/PostgresIntegrationRepositoryTests.cs) | SQL-диалект PostgreSQL (кавычки, `ON CONFLICT ... DO NOTHING`), составной ключ, валидация, конвертация значений |
| [`IntegrationWriterTests.cs`](../../tests/KafkaDbSinkRouter.Tests/IntegrationWriterTests.cs) | Маршрутизация `INSERT`/`UPDATE`/`DELETE`, пропуск пустых данных, логирование (включая `before`/`after`) |
| [`PgTypeMappingTests.cs`](../../tests/KafkaDbSinkRouter.Tests/PgTypeMappingTests.cs) | `PostgresTimestampParser`: `IsDateTimeType`, `TryParse`, `Normalize` |
| [`OutboxTests.cs`](../../tests/KafkaDbSinkRouter.Tests/OutboxTests.cs) | Outbox: backoff, резолв ID агрегата, SQL outbox (MSSQL/PostgreSQL), публикация и обработка ошибок `OutboxPublisher` |

Сквозная проверка Postgres-провайдера: `integration-postgres` + `integration-postgres-init` в `docker-compose.yml`, запуск `KafkaDbSinkRouter` с `Provider=Postgres` и отдельной consumer group (например, `Kafka__GroupId=kafka-db-sink-router-pg`) от хоста или из контейнера — детали в [`docs/testing/e2e-tests.md`](../testing/e2e-tests.md).
