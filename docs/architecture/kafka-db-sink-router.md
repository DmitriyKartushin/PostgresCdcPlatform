# KafkaDbSinkRouter — Sink-сервис для Integration Database

## Обзор

KafkaDbSinkRouter — универсальный Sink-сервис, который читает CDC-события из Kafka и записывает их в Integration Database (MSSQL).

Сервис обеспечивает:

- **идемпотентную запись** (`INSERT ... SELECT ... WHERE NOT EXISTS`, `UPDATE` с fallback на `INSERT`, идемпотентный `DELETE`)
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

### IntegrationRepository

[`IntegrationRepository.cs`](../../src/KafkaDbSinkRouter/Repositories/IntegrationRepository.cs) — доступ к MSSQL через `Microsoft.Data.SqlClient` + Dapper.

**Валидация идентификаторов:** схема, таблица и имена колонок проверяются `ValidateIdentifier`:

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

**Конвертация значений:** `ConvertFieldValue(value, pgType)` (`internal static`) приводит строковые значения pgoutput к нативному .NET-типу:

| `type` (PostgreSQL) | .NET-тип | Примечание |
|---------------------|----------|------------|
| `boolean` | `bool` | `t`/`true`/`1`/`y`/`yes` и `f`/`false`/`0`/`n`/`no` |
| `bytea` | `byte[]` | формат `\x...` (hex) |
| `bigint` / `integer` / `smallint` | `long` / `int` / `short` | InvariantCulture |
| `numeric` | `decimal` | InvariantCulture |
| `real` / `double precision` | `float` / `double` | InvariantCulture |
| `timestamp with time zone`, `timestamp without time zone`, `date` | `DateTime` | через [`PostgresTimestampParser`](../../src/Shared/PostgresTimestampParser.cs) |

Если тип неизвестен или значение не парсится — возвращается исходная строка. Для `INSERT`/`UPDATE` при `FormatException`/`OverflowException` значение заменяется на `null` с warning-логом. `JsonElement` (после десериализации) разворачивается в нативное значение. `NULL`-значения ключа недопустимы (`InvalidOperationException`).

### DeduplicationStore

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

## Конфигурация

[`appsettings.json`](../../src/KafkaDbSinkRouter/appsettings.json):

```json
{
  "ConnectionString": "Server=localhost;Database=integration;User Id=sa;Password=IntegrationPass123!;TrustServerCertificate=True;Encrypt=False",
  "Kafka": {
    "bootstrapServers": "127.0.0.1:9094",
    "groupId": "kafka-db-sink-router",
    "topics": ["prime.cdc"],
    "dlqTopic": "prime.cdc.dlq"
  }
}
```

`Program.cs` валидирует настройки при старте (непустые `ConnectionString`, `Kafka:BootstrapServers`, `Kafka:GroupId`, непустой `Kafka:Topics`, `Kafka:DlqTopic`); при ошибке выводит сообщение в `Console.Error` и устанавливает `Environment.ExitCode = 1`.

## Структура IntegrationDB

Таблицы создаются миграциями [`db/init/integration/01-init.sql`](../../db/init/integration/01-init.sql) и [`02-processed-messages.sql`](../../db/init/integration/02-processed-messages.sql):

| Таблица | Описание | Ключевые колонки |
|---------|----------|------------------|
| `prime.contracts` | Договоры | `contract_id` |
| `prime.accounts` | Счета | `account_id` |
| `prime.payments` | Платежи | `payment_id` |
| `cdc.processed_messages` | Дедупликация Kafka-сообщений | `(topic, partition_id, kafka_offset)` |

Все первичные ключи в MSSQL — `BIGINT NOT NULL` без `IDENTITY`: источник истины — PostgreSQL, ID приходят через CDC.

### Именование таблиц

Каждое CDC-событие содержит `product` (домен) и `entity` (имя сущности).
Таблицы в IntegrationDB адресуются по схеме `[product].[entity]`:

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
│   ├── IntegrationRepository.cs
│   └── DeduplicationStore.cs
└── Writers/
    └── IntegrationWriter.cs
```

## Тестирование

Unit-тесты проекта `KafkaDbSinkRouter.Tests` (97 тестов):

| Файл | Описание |
|------|----------|
| [`IntegrationRepositoryTests.cs`](../../tests/KafkaDbSinkRouter.Tests/IntegrationRepositoryTests.cs) | Валидация идентификаторов, генерация SQL, `ConvertFieldValue`, обработка ключей и ошибок |
| [`IntegrationWriterTests.cs`](../../tests/KafkaDbSinkRouter.Tests/IntegrationWriterTests.cs) | Маршрутизация `INSERT`/`UPDATE`/`DELETE`, пропуск пустых данных, логирование |
| [`PgTypeMappingTests.cs`](../../tests/KafkaDbSinkRouter.Tests/PgTypeMappingTests.cs) | `PostgresTimestampParser`: `IsDateTimeType`, `TryParse`, `Normalize` |
