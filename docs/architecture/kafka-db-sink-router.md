# KafkaDbSinkRouter — Sink-сервис для Integration Database

## Обзор

KafkaDbSinkRouter — универсальный Sink-сервис, который читает CDC-события из Kafka и записывает их в Integration Database. Провайдер целевой БД выбирается настройкой `Provider`:

| `Provider` | Целевая БД | Классы |
|------------|------------|--------|
| `Mssql` (по умолчанию) | Microsoft SQL Server | [`IntegrationRepository`](../../src/KafkaDbSinkRouter/Repositories/IntegrationRepository.cs), [`DeduplicationStore`](../../src/KafkaDbSinkRouter/Repositories/DeduplicationStore.cs) |
| `Postgres` | PostgreSQL (Npgsql) | [`PostgresIntegrationRepository`](../../src/KafkaDbSinkRouter/Repositories/PostgresIntegrationRepository.cs), [`PostgresDeduplicationStore`](../../src/KafkaDbSinkRouter/Repositories/PostgresDeduplicationStore.cs) |

Сервис обеспечивает:

- **идемпотентную запись** (`INSERT ... WHERE NOT EXISTS` для MSSQL / `INSERT ... ON CONFLICT ... DO NOTHING` для PostgreSQL, `UPDATE` с fallback на `INSERT`, идемпотентный `DELETE`)
- **дедупликацию** сообщений по `(topic, partition, offset)` в таблице `cdc.processed_messages`
- **ручной коммит offset** (`EnableAutoCommit = false`) — только после успешной обработки или пропуска дубликата
- **DLQ** `prime.cdc.dlq` для сообщений, которые не удалось десериализовать или записать
- **защиту от SQL-инъекций** — идентификаторы (схема, таблица, колонка) валидируются, значения передаются только через параметры

## Архитектура

```
┌─────────────┐     ┌──────────────┐     ┌─────────────────┐     ┌──────────────────┐
│  prime.cdc  │────▶│    Kafka     │────▶│ CdcConsumer     │────▶│ IntegrationWriter│
└─────────────┘     │   Consumer   │     │ Service         │     │                  │
                    │ (manual      │     │                 │     └────────┬─────────┘
                    │  commit)     │     └───┬─────────┬───┘              │
                    └──────────────┘         │         │                  ▼
                                             │         │        ┌──────────────────────┐
                                             │         │        │ IntegrationRepository│
                                             ▼         ▼        │      (MSSQL)         │
                                  ┌────────────────┐ ┌────────┐ └──────────┬───────────┘
                                  │ cdc.processed_ │ │ Kafka  │            │
                                  │ messages (MSSQL)│ │ DLQ    │            ▼
                                  └────────────────┘ │prime.cdc│   IntegrationDB
                                                     │ .dlq   │   (MSSQL)
                                                     └────────┘
```

## Компоненты

### CdcConsumerService

[`CdcConsumerService.cs`](../../src/KafkaDbSinkRouter/CdcConsumerService.cs) — `BackgroundService`, который:

1. Подписывается на входные топики (`Kafka:Topics`, по умолчанию `prime.cdc`) в группе `kafka-db-sink-router`
2. Работает с **ручным коммитом offset** (`EnableAutoCommit = false`, `AutoOffsetReset = Earliest`)
3. Проверяет `IDeduplicationStore.IsProcessedAsync(topic, partition, offset)`. Если сообщение уже обработано — логирует debug, коммитит offset и пропускает сообщение
4. Десериализует JSON в [`CdcMessage`](../../src/Shared/CdcMessage.cs)
5. Вызывает `IntegrationWriter.WriteAsync`
6. После успешной обработки (включая отправку в DLQ) вызывает `IDeduplicationStore.MarkProcessedAsync` и коммитит offset (`CommitSafely`)
7. Если обработка или публикация в DLQ завершились ошибкой — offset **не** помечается и **не** коммитится, сообщение будет обработано повторно
8. `ConsumeException` и `KafkaException` при чтении логируются, цикл продолжается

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
- После успешного применения логируется `CDC synced: product=... entity=... key=... op=...`.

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

### DeduplicationStore (MSSQL, `Provider=Mssql`)

[`DeduplicationStore.cs`](../../src/KafkaDbSinkRouter/Repositories/DeduplicationStore.cs) реализует [`IDeduplicationStore`](../../src/Shared/IDeduplicationStore.cs) поверх MSSQL-таблицы `cdc.processed_messages`:

```sql
CREATE TABLE cdc.processed_messages (
    topic NVARCHAR(255) NOT NULL,
    partition_id INT NOT NULL,
    kafka_offset BIGINT NOT NULL,
    processed_at DATETIME2 NOT NULL DEFAULT SYSUTCDATETIME(),
    CONSTRAINT PK_cdc_processed_messages PRIMARY KEY (topic, partition_id, kafka_offset)
);
```

- `IsProcessedAsync` — `SELECT CASE WHEN EXISTS(...) THEN 1 ELSE 0 END`
- `MarkProcessedAsync` — `INSERT ... SELECT ... WHERE NOT EXISTS`

Таблица создаётся миграцией [`db/init/integration/02-processed-messages.sql`](../../db/init/integration/02-processed-messages.sql), которая применяется one-shot сервисом `integration-init` из `docker-compose.yml`.

### PostgresDeduplicationStore (PostgreSQL, `Provider=Postgres`)

[`PostgresDeduplicationStore.cs`](../../src/KafkaDbSinkRouter/Repositories/PostgresDeduplicationStore.cs) реализует тот же интерфейс поверх PostgreSQL-таблицы `cdc.processed_messages`:

```sql
CREATE TABLE cdc.processed_messages (
    topic TEXT NOT NULL,
    partition_id INTEGER NOT NULL,
    kafka_offset BIGINT NOT NULL,
    processed_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT NOW(),
    PRIMARY KEY (topic, partition_id, kafka_offset)
);
```

- `IsProcessedAsync` — `SELECT EXISTS (...)`
- `MarkProcessedAsync` — `INSERT ... ON CONFLICT (topic, partition_id, kafka_offset) DO NOTHING`

Схема и таблица создаются идемпотентными скриптами [`db/init/integration-postgres/01-init.sql`](../../db/init/integration-postgres/01-init.sql) и [`02-processed-messages.sql`](../../db/init/integration-postgres/02-processed-messages.sql), которые применяются one-shot сервисом `integration-postgres-init` из `docker-compose.yml` к БД `integration_db` (`integration-postgres:5432`, с хоста — `localhost:5435`). Та же схема без IDENTITY, что и в MSSQL: ID приходят из `prime_db` через CDC.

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
  }
}
```

`Provider` — `"Mssql"` (по умолчанию) или `"Postgres"` (регистр не важен, пробелы по краям обрезаются). `Program.cs` валидирует настройки при старте (непустые `ConnectionString`, `Kafka:BootstrapServers`, `Kafka:GroupId`, непустой `Kafka:Topics`, `Kafka:DlqTopic`, допустимый `Provider`); при ошибке выводит сообщение в `Console.Error` (например, `Invalid configuration: Provider must be 'Mssql' or 'Postgres' (actual: '...')`) и устанавливает `Environment.ExitCode = 1`. После старта в лог пишется `Target database provider: ...`.

Переключение на PostgreSQL без правки файлов (переменные окружения):

```powershell
$env:Provider = "Postgres"
$env:ConnectionString = "Host=localhost;Port=5435;Database=integration_db;Username=integration_user;Password=integration_pass;GSS Encryption Mode=Disable"
dotnet run --project src/KafkaDbSinkRouter/KafkaDbSinkRouter.csproj
```

В Docker Compose `kafka-db-sink-router` по умолчанию пишет в MSSQL (`integration-db`); в `docker-compose.yml` (секция `environment`) указан закомментированный вариант `Provider: "Postgres"` + строка подключения к `integration-postgres`.

## Структура IntegrationDB

MSSQL-таблицы создаются миграциями [`db/init/integration/01-init.sql`](../../db/init/integration/01-init.sql) и [`02-processed-messages.sql`](../../db/init/integration/02-processed-messages.sql), PostgreSQL-таблицы — [`db/init/integration-postgres/01-init.sql`](../../db/init/integration-postgres/01-init.sql) и [`02-processed-messages.sql`](../../db/init/integration-postgres/02-processed-messages.sql):

| Таблица | Описание | Ключевые колонки |
|---------|----------|------------------|
| `prime.contracts` | Договоры | `contract_id` |
| `prime.accounts` | Счета | `account_id` |
| `prime.payments` | Платежи | `payment_id` |
| `cdc.processed_messages` | Дедупликация Kafka-сообщений | `(topic, partition_id, kafka_offset)` |

Все первичные ключи — без `IDENTITY`/автогенерации: источник истины — PostgreSQL (`prime_db`), ID приходят через CDC.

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
│   └── AppSettings.cs
├── Repositories/
│   ├── IIntegrationRepository.cs
│   ├── CdcFieldConverter.cs          # Общая валидация идентификаторов и конвертация pgoutput-значений
│   ├── IntegrationRepository.cs      # MSSQL-провайдер (Dapper)
│   ├── DeduplicationStore.cs         # MSSQL-дедупликация
│   ├── PostgresIntegrationRepository.cs  # PostgreSQL-провайдер (Npgsql)
│   └── PostgresDeduplicationStore.cs     # PostgreSQL-дедупликация
└── Writers/
    └── IntegrationWriter.cs
```

## Тестирование

Unit-тесты проекта `KafkaDbSinkRouter.Tests` (120 тестов):

| Файл | Описание |
|------|----------|
| [`IntegrationRepositoryTests.cs`](../../tests/KafkaDbSinkRouter.Tests/IntegrationRepositoryTests.cs) | Валидация идентификаторов, генерация SQL (MSSQL), `ConvertFieldValue`, обработка ключей и ошибок |
| [`PostgresIntegrationRepositoryTests.cs`](../../tests/KafkaDbSinkRouter.Tests/PostgresIntegrationRepositoryTests.cs) | SQL-диалект PostgreSQL (кавычки, `ON CONFLICT ... DO NOTHING`), составной ключ, валидация, конвертация значений |
| [`IntegrationWriterTests.cs`](../../tests/KafkaDbSinkRouter.Tests/IntegrationWriterTests.cs) | Маршрутизация `INSERT`/`UPDATE`/`DELETE`, пропуск пустых данных, логирование |
| [`PgTypeMappingTests.cs`](../../tests/KafkaDbSinkRouter.Tests/PgTypeMappingTests.cs) | `PostgresTimestampParser`: `IsDateTimeType`, `TryParse`, `Normalize` |

Сквозная проверка Postgres-провайдера: `integration-postgres` + `integration-postgres-init` в `docker-compose.yml`, запуск `KafkaDbSinkRouter` с `Provider=Postgres` и отдельной consumer group (например, `Kafka__GroupId=kafka-db-sink-router-pg`) от хоста или из контейнера — детали в [`docs/testing/e2e-tests.md`](../testing/e2e-tests.md).
