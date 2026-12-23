# AggregateEventPublisher

## Назначение

**AggregateEventPublisher** — сервис-потребитель CDC-событий, который преобразует низкоуровневые изменения строк из Kafka в **доменные события агрегатов** и публикует их в выходной топик `contract.events`.

CDC-пайплайн (`PrimeCdcRouter`) публикует изменения на уровне строк таблиц. Внешним системам неинтересно знать, что изменилась строка в `payments` — им нужно знать, что **по контракту №123 поступил платёж**. `AggregateEventPublisher` решает эту проблему, находя `contract_id` для каждого изменения через SQL JOIN'ы.

## Архитектура

```
┌──────────────┐     ┌──────────────────┐     ┌─────────────────┐     ┌──────────────────┐
│  Kafka       │────▶│  CdcConsumer     │────▶│  RelationsLookup│────▶│  EventPublisher  │
│  prime.cdc   │     │  Service         │     │  (SQL + JOIN)   │     │  → contract.events│
└──────────────┘     └──────────────────┘     └─────────────────┘     └──────────────────┘
                            │     │                    │
                            │     │                    ▼
                            │     │              ┌─────────────────┐
                            ▼     ▼              │  PostgreSQL     │
                     ┌──────────────┐            │  (prime_db)     │
                     │ Kafka DLQ     │            └─────────────────┘
                     │ prime.cdc.dlq │
                     └───────────────┘
        └── Deserializes CdcMessage (Shared.CdcMessage)
```

## Компоненты

### 1. CdcConsumerService

[`CdcConsumerService.cs`](../../src/AggregateEventPublisher/CdcConsumerService.cs) — `BackgroundService`, который:

- Подписывается на Kafka-топики (например, `prime.cdc`) в группе `aggregate-event-publisher`
- Работает с **ручным коммитом offset** (`EnableAutoCommit = false`, `AutoOffsetReset = Earliest`)
- Поддерживает **опциональную батчевую обработку** (`BatchSize > 1`, см. ниже); при `BatchSize` = 0 или 1 сообщения обрабатываются по одному, как раньше
- Десериализует сообщение в [`CdcMessage`](../../src/Shared/CdcMessage.cs)
- Если сущность (`entity`) отсутствует в секции `relations` (`IRelationsLookup.IsConfigured`) — изменение **пропускается** (`outcome=skipped`, без публикации и без DLQ), offset коммитится
- Извлекает текущую строку: `After ?? Before ?? Key` (для `INSERT`/`UPDATE` — `After`, для `DELETE` с `FullDeleteMessage` — `Before`, для `KeyDeleteMessage` — `Key`)
- Вызывает `RelationsLookup.LookupIdAsync(entity, currentRow, aggregateIdColumn)`
- Нормализует ID агрегата через `NormalizeAggregateId` (`int`/`short`/`byte`/строка-целое/целый `decimal` → `long`)
- Если ID найден — формирует [`AggregateEvent`](../../src/AggregateEventPublisher/EventPublisher.cs) и публикует через `IEventPublisher`
- Проблемные сообщения (ошибка десериализации, отсутствие ID агрегата для сконфигурированной сущности, исключение обработки) отправляет в DLQ (`prime.cdc.dlq`)
- После успешной обработки (включая отправку в DLQ) коммитит offset
- Если обработка или публикация в DLQ завершились ошибкой — offset **не** коммитится, сообщение будет обработано повторно (событие не дедуплицируется: повторная публикация возможна и безопасна на стороне потребителя)
- `ConsumeException` и `KafkaException` при чтении логируются, цикл продолжается
- `CommitSafely` ловит `KafkaException` при коммите и логирует ошибку

> **Важно (outbox):** в рабочем пайплайне AEP читает топик `prime.synced`, куда `OutboxPublisher` (в `KafkaDbSinkRouter`) публикует конверт [`SyncedCdcEnvelope`](../../src/Shared/SyncedCdcEnvelope.cs) (`aggregateType`, `aggregateId`, `cdc`, `sourceTopic/Partition/Offset`). Если в JSON есть поле `cdc`, AEP берёт `aggregateId` и `aggregateType` из конверта и **не выполняет** `RelationsLookup` (ID уже найден в sink до изменения строки, включая `DELETE`). Сообщения без `cdc` (сырой `CdcMessage`, например из `prime.cdc`) обрабатываются прежним путём через lookup. Это гарантирует, что событие агрегата публикуется только после записи изменения в Integration DB.

**Важно:** Если в сообщении нет ни `After`, ни `Before`, ни `Key` (пустая строка), обработка пропускается с debug-логом, offset коммитится.

#### Батчевая обработка

Включается настройкой `AggregateEventPublisher:Kafka:BatchSize` (значение больше 1; `0` или `1` — отключено, поведение по одному сообщению). `BatchTimeoutMs` задаёт максимальное время ожидания заполнения батча после получения первого сообщения.

Одна итерация батчевого режима:

1. **Чтение батча** — первое сообщение читается блокирующе (`Consume(CancellationToken)`), затем до `BatchSize` сообщений добираются через `Consume(TimeSpan)` не дольше `BatchTimeoutMs` после первого. Если сообщений меньше `BatchSize`, батч обрабатывается по таймауту.
2. **Подготовка** — для каждого сообщения: десериализация, `IsConfigured`, выбор строки `After ?? Before ?? Key`. Терминальные исходы (`DLQ` за ошибку десериализации, `skipped` для неконфигурируемых таблиц/пустой строки) фиксируются без SQL.
3. **Батчевый lookup** — для всех сообщений, которым нужен `contract_id`, вызывается `IRelationsLookup.LookupIdsAsync` один раз: одно подключение к PostgreSQL, транзакция `RepeatableRead` и один `NpgsqlBatch` (один round-trip) вместо отдельного подключения на каждое сообщение.
4. **Обработка по порядку** — публикация в `contract.events` или DLQ; ошибка публикации события, как и в одиночном режиме, отправляет исходное сообщение в DLQ.
5. **Коммит offset'ов** — один вызов `Commit(IEnumerable<TopicPartitionOffset>)` на батч: для каждой партиции коммитится последний успешно обработанный offset + 1.

Безопасность при ошибках:

- При сбое обработки элемента батча коммитится **только успешный префикс** батча; упавшее сообщение и все последующие возвращаются consumer'у через `Seek` к первому необработанному offset'у по каждой партиции и будут перечитаны (сообщения не теряются; повторная публикация уже обработанных безопасна на стороне потребителя). После сбоя — пауза `500 ms` перед повторным чтением.
- При ошибке батчевого lookup (например, недоступна БД) весь батч перечитывается без коммита.
- Если `Seek` не удался (например, партиция отозвана при ребалансе), сервис останавливается с ошибкой, чтобы не потерять сообщение; после перезапуска чтение продолжится с закоммиченного offset'а.
- При остановке сервиса посреди батча коммитится уже обработанный префикс.

#### NormalizeAggregateId

`internal static object? NormalizeAggregateId(object? aggregateId)`:

- `null` / `DBNull` → `null`
- `JsonElement` разворачивается в нативное значение
- `string` с целым числом (`NumberStyles.Integer`, InvariantCulture) → `long`
- `int`, `short`, `byte`, `long` → `long`
- `decimal` без дробной части в диапазоне `long` → `long`
- прочие значения (дробный `decimal`, нечисловая строка) возвращаются как есть

### 2. RelationsLookup

[`RelationsLookup`](../../src/AggregateEventPublisher/RelationJoin.cs) — сервис для поиска `contract_id` через SQL-запросы с JOIN'ами.

**Конфигурация** задаётся в YAML (секция `relations`):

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

**Как работает `BuildSql`:**

1. **Без JOIN'ов** — простой SELECT с WHERE по PK (для `contracts`):
   ```sql
   SELECT contract_id FROM prime.contracts WHERE contracts.contract_id = @id
   ```

2. **С JOIN'ами** — FROM из исходной таблицы, все JOIN'ы добавляются последовательно, WHERE собирается из `where` **всех** JOIN'ов через `AND`; если ни один JOIN не задаёт `where` — используется fallback `<entity>.<pk_column> = @id`:
   ```sql
   SELECT contract_id FROM prime.payments
   JOIN prime.accounts AS a ON a.account_id = payments.account_id
   WHERE payments.payment_id = @id
   ```

**Параметризация:** SQL-запрос использует параметр `@id` (NpgsqlParameter) с явным указанием `NpgsqlDbType` на основе типа колонки из `CdcField.Type`; значение конвертируется в нативный .NET-тип (`ConvertToNativeType`). Подробнее — [relations-lookup.md](relations-lookup.md).

**Батчевый поиск:** [`LookupIdsAsync`](../../src/AggregateEventPublisher/RelationJoin.cs) разрешает значения, уже присутствующие в строке, без SQL, а остальные запросы выполняет одним `NpgsqlBatch` в одной транзакции `RepeatableRead` (один round-trip к PostgreSQL). При ошибке батчевого запроса выполняется fallback на построчный `LookupIdAsync`.

### 3. EventPublisher

[`EventPublisher.cs`](../../src/AggregateEventPublisher/EventPublisher.cs) — Kafka-продюсер с идемпотентностью (`EnableIdempotence = true`, `Acks = All`, `MessageTimeoutMs = 5000`).

Публикует [`AggregateEvent`](../../src/AggregateEventPublisher/EventPublisher.cs) в топик `contract.events`:

```csharp
public class AggregateEvent
{
    [JsonPropertyName("aggregateType")]  public string AggregateType { get; set; }  // "contract"
    [JsonPropertyName("aggregateId")]    public object AggregateId { get; set; }    // contract_id (обычно long)
    [JsonPropertyName("eventType")]      public string EventType { get; set; }      // "INSERT", "UPDATE", "DELETE"
    [JsonPropertyName("sourceEntity")]   public string SourceEntity { get; set; }   // исходная таблица
    [JsonPropertyName("sourceOp")]       public string SourceOp { get; set; }       // операция CDC
    [JsonPropertyName("data")]           public Dictionary<string, object?>? Data { get; set; }
    [JsonPropertyName("tsMs")]           public long TsMs { get; set; }
}
```

- JSON сериализуется в **camelCase** (`aggregateType`, `aggregateId`, `eventType`, `sourceEntity`, `sourceOp`, `data`, `tsMs`); `EventPublisher.Serialize` доступен для тестов.
- Ключ сообщения — `AggregateId?.ToString() ?? string.Empty`, значение — JSON-сериализованный `AggregateEvent`.

### 4. DLQ

- [`KafkaDeadLetterPublisher`](../../src/Shared/KafkaDeadLetterPublisher.cs) — публикует сообщение в DLQ-топик (`prime.cdc.dlq`) в формате:

  ```json
  {
    "original_topic": "prime.cdc",
    "original_key": "contract_id=123",
    "original_value": "<исходный JSON>",
    "error": "Deserialization failed: ...",
    "timestamp_ms": 1715012345678
  }
  ```

  Ключ DLQ-сообщения = исходный ключ. Продюсер: `Acks = All`, `EnableIdempotence = true`, `MessageTimeoutMs = 5000`.

### 5. Program.cs

[`Program.cs`](../../src/AggregateEventPublisher/Program.cs) — точка входа:

- Загружает и валидирует YAML-конфигурацию `appsettings.yaml` (`aggregate.type`, `aggregate.id_column`, непустая секция `relations`, у каждой записи — `contract_id_column`, `pk_column`, у JOIN'ов — `table`, `on`)
- Загружает инфраструктурные настройки из `appsettings.json` (`AggregateEventPublisher:ConnectionString`, `Schema`, `Kafka:*`), валидирует connection string и Kafka (`BootstrapServers`, `GroupId`, непустые `Topics`, `OutputTopic`, `DlqTopic`, `BatchSize` в диапазоне 0..10000, неотрицательный `BatchTimeoutMs`)
- При ошибке конфигурации выводит сообщение в `Console.Error` и устанавливает `Environment.ExitCode = 1`
- Регистрирует `IRelationsLookup`, `IEventPublisher`, `IDeadLetterPublisher`, `CdcConsumerService` в DI-контейнере
- Запускает `CdcConsumerService` как `HostedService`

## Конфигурация

[`appsettings.yaml`](../../src/AggregateEventPublisher/appsettings.yaml):

```yaml
aggregate:
  type: "contract"
  id_column: "contract_id"

relations:
  contracts:
    contract_id_column: "contract_id"
    pk_column: "contract_id"

  accounts:
    contract_id_column: "contract_id"
    pk_column: "account_id"

  payments:
    contract_id_column: "contract_id"
    pk_column: "payment_id"
    joins:
      - table: "accounts"
        alias: "a"
        on: "a.account_id = payments.account_id"
        where: "payments.payment_id = {id}"
```

[`appsettings.json`](../../src/AggregateEventPublisher/appsettings.json):

```json
{
  "AggregateEventPublisher": {
    "ConnectionString": "Host=127.0.0.1;Port=5434;Database=prime_db;Username=prime_user;Password=prime_pass",
    "Schema": "prime",
    "Kafka": {
      "BootstrapServers": "127.0.0.1:9094",
      "GroupId": "aggregate-event-publisher",
      "Topics": [ "prime.cdc" ],
      "OutputTopic": "contract.events",
      "DlqTopic": "prime.cdc.dlq",
      "BatchSize": 100,
      "BatchTimeoutMs": 200
    }
  }
}
```

`BatchSize` — размер батча (`0` или `1` отключает батчевую обработку, сообщения обрабатываются по одному); `BatchTimeoutMs` — максимальное ожидание заполнения батча после первого сообщения.

## Развёртывание

| Параметр | Значение |
|----------|----------|
| Schema | `prime` |
| PostgreSQL Port | 5434 |
| Kafka Consumer Topic | `prime.cdc` |
| Consumer Group | `aggregate-event-publisher` |
| Output Topic | `contract.events` |
| DLQ Topic | `prime.cdc.dlq` |

## Тестирование

Проект содержит unit-тесты:

| Файл | Описание |
|------|----------|
| [`RelationsLookupTests.cs`](../../tests/AggregateEventPublisher.Tests/RelationsLookupTests.cs) | `IsConfigured`, `BuildSql` (JOIN'ы, несколько WHERE через AND, fallback), `LookupIdAsync`, `LookupIdsAsync` (батч, fallback), `ConvertToNativeType`, `ResolveNpgsqlDbType` |
| [`EventPublisherTests.cs`](../../tests/AggregateEventPublisher.Tests/EventPublisherTests.cs) | Сериализация `AggregateEvent` в camelCase, `Dispose` |
| [`CdcConsumerServiceTests.cs`](../../tests/AggregateEventPublisher.Tests/CdcConsumerServiceTests.cs) | Обработка сообщений, DLQ, ручной коммит, батчевый режим (батчевый lookup, коммит префикса, `Seek` при сбое, отключение батчей), `NormalizeAggregateId`, валидация конструктора |

## Поток данных (sequence diagram)

```mermaid
sequenceDiagram
    participant PG as PostgreSQL (prime_db)
    participant WAL as WalReader
    participant KafkaCDC as Kafka (prime.cdc)
    participant AEP as AggregateEventPublisher
    participant KafkaEV as Kafka (contract.events)
    participant DLQ as Kafka (prime.cdc.dlq)
    participant Consumer as Внешняя система

    PG->>WAL: Изменение в payments
    WAL->>KafkaCDC: Публикация CdcMessage
    KafkaCDC->>AEP: Consume CdcMessage
    AEP->>AEP: Десериализация
    alt ошибка / нет contract_id
        AEP->>DLQ: PublishAsync
    else успех
        AEP->>PG: SQL JOIN → поиск contract_id
        PG-->>AEP: contract_id = 987
        AEP->>AEP: Формирование AggregateEvent
        AEP->>KafkaEV: Публикация в contract.events
        KafkaEV->>Consumer: Доменное событие
    end
    AEP->>KafkaCDC: Commit offset
```

## Схема данных

```
contracts (1) ──→ accounts (N) ──→ payments (N)
```

- `contracts` — contract_id есть напрямую в данных
- `accounts` — contract_id есть напрямую в данных (accounts.contract_id)
- `payments` — contract_id находится через SQL JOIN `payments → accounts`
