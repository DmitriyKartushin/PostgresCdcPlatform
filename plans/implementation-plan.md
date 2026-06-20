# План реализации: гарантия доставки и идемпотентность

## Общая стратегия

Цель: **at-least-once delivery + идемпотентная обработка = exactly-once processing**

## P1: INSERT с WHERE NOT EXISTS в IntegrationRepository.cs (Критично)

### Проблема
[`IntegrationRepository.InsertAsync`](src/KafkaDbSinkRouter/Repositories/IntegrationRepository.cs:20) выполняет прямой `INSERT INTO`. При дубликате сообщения (повторный INSERT с тем же PK) — `SqlException` с PK violation.

**Важно:** INSERT **динамический** — колонки формируются из `Dictionary<string, CdcField>`. Мы не знаем заранее, какие колонки и какие ключи будут в каждом INSERT'е. Поэтому триггер с жёсткими именами колонок **не подходит**.

### Решение: `INSERT ... WHERE NOT EXISTS` в коде

Меняем SQL в `InsertAsync` с простого INSERT на INSERT с проверкой существования по ключу:

```sql
-- Было (PK violation при дубликате):
INSERT INTO [prime].[payments] (payment_id, amount, ...) VALUES (@payment_id, @amount, ...)

-- Стало (безопасно при дубликате):
INSERT INTO [prime].[payments] (payment_id, amount, ...)
SELECT @payment_id, @amount, ...
WHERE NOT EXISTS (
    SELECT 1 FROM [prime].[payments]
    WHERE payment_id = @payment_id
)
```

**Почему `INSERT ... WHERE NOT EXISTS`, а не `MERGE`:**
- CDC-сценарий: дубликаты — редкое исключение (0.1%), а не норма
- `MERGE` на больших таблицах значительно медленнее из-за полного сканирования для MATCHED
- `INSERT ... WHERE NOT EXISTS` использует только поиск по PK — быстро
- При дубликате данные уже есть в БД — обновлять их не нужно (они идентичны)
- `MERGE` также известен багами с параллелизмом в MSSQL

### Что меняем в IntegrationRepository.cs

**Файл: [`src/KafkaDbSinkRouter/Repositories/IntegrationRepository.cs`](src/KafkaDbSinkRouter/Repositories/IntegrationRepository.cs)**

**Метод `InsertAsync` (строки 20-54):**

```csharp
public async Task InsertAsync(string schema, string tableName, Dictionary<string, CdcField> data, Dictionary<string, CdcField> key, CancellationToken ct = default)
{
    var fullTableName = $"[{schema}].[{tableName}]";
    
    if (data == null || data.Count == 0) return;

    var convertedData = ConvertValues(schema, tableName, data);
    var convertedKey = ConvertKeyValues(key);

    var columns = convertedData.Keys.ToList();
    var columnList = string.Join(", ", columns.Select(c => $"[{c}]"));
    var paramList = string.Join(", ", columns.Select(c => $"@{c}"));

    // Формируем условие WHERE NOT EXISTS по ключевым колонкам
    var keyColumns = convertedKey.Keys.ToList();
    var keyCondition = keyColumns.Select(k => $"[{k}] = @{k}");
    var keyConditionStr = string.Join(" AND ", keyCondition);

    using var conn = new SqlConnection(_connectionString);
    await conn.OpenAsync(ct);

    var parameters = new DynamicParameters();
    foreach (var kvp in convertedData)
    {
        parameters.Add(kvp.Key, kvp.Value ?? DBNull.Value);
    }
    // Добавляем параметры из key для WHERE NOT EXISTS
    foreach (var kvp in convertedKey)
    {
        parameters.Add(kvp.Key, kvp.Value ?? DBNull.Value);
    }

    var sql = $@"
        INSERT INTO {fullTableName} ({columnList})
        SELECT {paramList}
        WHERE NOT EXISTS (
            SELECT 1 FROM {fullTableName}
            WHERE {keyConditionStr}
        )";
    
    await conn.ExecuteAsync(sql, parameters);
}
```

**Ключевые изменения:**
1. Добавлено использование `key` для WHERE NOT EXISTS (аналогично `UpdateAsync`)
2. `VALUES (...)` заменён на `SELECT ... WHERE NOT EXISTS (...)`
3. Параметры из `key` добавлены в `DynamicParameters`

### Важно: UPDATE и DELETE

- **UPDATE** — идемпотентен по своей природе (SET тех же значений). Менять не нужно.
- **DELETE** — идемпотентен (DELETE несуществующей строки — успех). Менять не нужно.
- **INSERT** — единственная операция, требующая защиты.

---

## P2: Ручной коммит offset в обоих CdcConsumerService

### Файл: [`src/AggregateEventPublisher/CdcConsumerService.cs`](src/AggregateEventPublisher/CdcConsumerService.cs)

**Что меняем:**
1. Строка 60: `EnableAutoCommit = true` → `EnableAutoCommit = false`
2. Строка 90: после `await ProcessMessageAsync(result.Message, stoppingToken)` добавляем `_consumer.Commit(result)`
3. Оборачиваем Commit в try/catch — ошибка коммита не должна прерывать обработку

**Затрагиваемые строки:** 55-61 (конфиг), 87-91 (цикл потребления)

### Файл: [`src/KafkaDbSinkRouter/CdcConsumerService.cs`](src/KafkaDbSinkRouter/CdcConsumerService.cs)

**Что меняем:**
1. Строка 40: `EnableAutoCommit = true` → `EnableAutoCommit = false`
2. Строка 69: после `await ProcessMessageAsync(result.Message, stoppingToken)` добавляем `_consumer.Commit(result)`

**Затрагиваемые строки:** 35-41 (конфиг), 66-70 (цикл потребления)

---

## P3: Таблица processed_messages для deduplication

### 3.1 Новая SQL-миграция для MSSQL (KafkaDbSinkRouter)

**Файл: `db/init/integration/02-processed-messages.sql`**

```sql
-- Таблица для отслеживания обработанных сообщений Kafka
-- Используется для идемпотентной обработки (deduplication)
CREATE SCHEMA IF NOT EXISTS [cdc];

CREATE TABLE [cdc].[processed_messages] (
    [topic] NVARCHAR(255) NOT NULL,
    [partition] INT NOT NULL,
    [offset] BIGINT NOT NULL,
    [processed_at] DATETIME2 NOT NULL DEFAULT GETUTCDATE(),
    CONSTRAINT [PK_cdc_processed_messages] PRIMARY KEY CLUSTERED ([topic], [partition], [offset])
);
```

### 3.2 Новая SQL-миграция для PostgreSQL (AggregateEventPublisher)

**Файл: `db/init/prime/03-processed-messages.sql`**

```sql
-- Таблица для отслеживания обработанных сообщений Kafka
CREATE SCHEMA IF NOT EXISTS cdc;

CREATE TABLE cdc.processed_messages (
    topic TEXT NOT NULL,
    partition INT NOT NULL,
    offset BIGINT NOT NULL,
    processed_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (topic, partition, offset)
);
```

### 3.3 Новый интерфейс и реализация для KafkaDbSinkRouter

**Файл: `src/KafkaDbSinkRouter/Repositories/IDeduplicationStore.cs`**

```csharp
namespace KafkaDbSinkRouter.Repositories;

/// <summary>
/// Хранилище для отслеживания обработанных сообщений Kafka.
/// </summary>
public interface IDeduplicationStore
{
    /// <summary>
    /// Проверяет, было ли сообщение уже обработано.
    /// Если нет — атомарно помечает как обработанное.
    /// </summary>
    Task<bool> TryMarkProcessedAsync(string topic, int partition, long offset, CancellationToken ct);
}
```

**Файл: `src/KafkaDbSinkRouter/Repositories/DeduplicationStore.cs`**

```csharp
namespace KafkaDbSinkRouter.Repositories;

public class DeduplicationStore : IDeduplicationStore
{
    private readonly string _connectionString;
    private readonly ILogger<DeduplicationStore> _logger;

    public DeduplicationStore(string connectionString, ILogger<DeduplicationStore> logger)
    {
        _connectionString = connectionString;
        _logger = logger;
    }

    public async Task<bool> TryMarkProcessedAsync(string topic, int partition, long offset, CancellationToken ct)
    {
        try
        {
            using var conn = new SqlConnection(_connectionString);
            await conn.OpenAsync(ct);

            // Попытка вставки — если запись уже есть, будет ошибка дубликата ключа
            var sql = @"
                INSERT INTO [cdc].[processed_messages] ([topic], [partition], [offset])
                VALUES (@topic, @partition, @offset)";

            await conn.ExecuteAsync(sql, new { topic, partition, offset });
            return true; // Сообщение обработано впервые
        }
        catch (SqlException ex) when (ex.Number == 2627) // Primary key violation
        {
            _logger.LogDebug("Duplicate message detected: topic={Topic}, partition={Partition}, offset={Offset}",
                topic, partition, offset);
            return false; // Уже было обработано
        }
    }
}
```

### 3.4 Интеграция в KafkaDbSinkRouter CdcConsumerService

**Файл: [`src/KafkaDbSinkRouter/CdcConsumerService.cs`](src/KafkaDbSinkRouter/CdcConsumerService.cs)**

**Что меняем:**
1. Добавляем поле `_deduplicationStore`
2. В конструктор добавляем параметр `IDeduplicationStore deduplicationStore`
3. В `ProcessMessageAsync` перед обработкой вызываем `TryMarkProcessedAsync`
4. Если `false` — пропускаем (лог + continue)

**Затрагиваемые строки:** 20-22 (поля), 24-29 (конструктор), 87-119 (ProcessMessageAsync)

### 3.5 Интеграция в AggregateEventPublisher CdcConsumerService

**Файл: [`src/AggregateEventPublisher/CdcConsumerService.cs`](src/AggregateEventPublisher/CdcConsumerService.cs)**

Аналогично KafkaDbSinkRouter, но:
- Используем PostgreSQL (Npgsql) вместо MSSQL
- Таблица `cdc.processed_messages` в prime_db
- Вставка в той же транзакции, что и SQL JOIN (если нужно)

**Затрагиваемые строки:** 19-25 (поля), 27-36 (конструктор), 108-156 (ProcessMessageAsync)

---

## P4: Dead Letter Queue

### 4.1 Новый интерфейс для DLQ

**Файл: `src/Shared/IDeadLetterPublisher.cs`**

```csharp
namespace Shared;

public interface IDeadLetterPublisher
{
    Task PublishAsync(string originalTopic, string key, string value, string error, CancellationToken ct);
}
```

### 4.2 Реализация DLQ для KafkaDbSinkRouter

**Файл: `src/KafkaDbSinkRouter/Writers/DeadLetterPublisher.cs`**

```csharp
namespace KafkaDbSinkRouter.Writers;

public class DeadLetterPublisher : IDeadLetterPublisher, IDisposable
{
    private readonly IProducer<string, string> _producer;
    private readonly string _dlqTopic;
    private readonly ILogger<DeadLetterPublisher> _logger;

    public DeadLetterPublisher(string bootstrapServers, string dlqTopic, ILogger<DeadLetterPublisher> logger)
    {
        _dlqTopic = dlqTopic;
        _logger = logger;

        var config = new ProducerConfig
        {
            BootstrapServers = bootstrapServers,
            EnableIdempotence = true,
            Acks = Acks.All
        };

        _producer = new ProducerBuilder<string, string>(config).Build();
    }

    public async Task PublishAsync(string originalTopic, string key, string value, string error, CancellationToken ct)
    {
        var dlqMessage = new Message<string, string>
        {
            Key = key,
            Value = JsonSerializer.Serialize(new
            {
                original_topic = originalTopic,
                original_key = key,
                original_value = value,
                error = error,
                timestamp = DateTimeOffset.UtcNow
            })
        };

        await _producer.ProduceAsync(_dlqTopic, dlqMessage, ct);
        _logger.LogWarning("Message sent to DLQ: topic={DlqTopic}, originalTopic={OriginalTopic}, key={Key}",
            _dlqTopic, originalTopic, key);
    }

    public void Dispose() => _producer?.Dispose();
}
```

### 4.3 Интеграция DLQ в CdcConsumerService

**Файл: [`src/KafkaDbSinkRouter/CdcConsumerService.cs`](src/KafkaDbSinkRouter/CdcConsumerService.cs)**

В `catch (Exception ex)` блоке (строка 115-118):
```csharp
catch (Exception ex)
{
    _logger.LogError(ex, "Failed to process message: {Key}", message.Key);
    await _deadLetterPublisher.PublishAsync(
        _topics.FirstOrDefault() ?? "unknown",
        message.Key,
        message.Value,
        ex.ToString(),
        cancellationToken);
}
```

---

## P5: Регистрация новых сервисов в DI

### Файл: [`src/KafkaDbSinkRouter/Program.cs`](src/KafkaDbSinkRouter/Program.cs)

Добавить регистрации:
```csharp
builder.Services.AddSingleton<IDeduplicationStore>(sp =>
{
    var logger = sp.GetRequiredService<ILogger<DeduplicationStore>>();
    return new DeduplicationStore(appSettings.ConnectionString, logger);
});

builder.Services.AddSingleton<IDeadLetterPublisher>(sp =>
{
    var logger = sp.GetRequiredService<ILogger<DeadLetterPublisher>>();
    return new DeadLetterPublisher(appSettings.Kafka.BootstrapServers, "contract.events.dlq", logger);
});
```

### Файл: [`src/AggregateEventPublisher/Program.cs`](src/AggregateEventPublisher/Program.cs)

Аналогично, но с PostgreSQL-реализацией DeduplicationStore.

---

## P6: Обновление конфигурации

### Файл: [`src/KafkaDbSinkRouter/appsettings.json`](src/KafkaDbSinkRouter/appsettings.json)

Добавить:
```json
{
  "DlqTopic": "contract.events.dlq",
  ...
}
```

### Файл: [`src/AggregateEventPublisher/appsettings.json`](src/AggregateEventPublisher/appsettings.json)

Добавить:
```json
{
  "DlqTopic": "prime.cdc.dlq",
  ...
}
```

---

## Порядок реализации

```mermaid
flowchart LR
    P1[P1: INSERT WHERE NOT EXISTS\nв IntegrationRepository.cs] --> P2
    P2[P2: Ручной коммит offset] --> P3
    P3[P3: SQL миграции\nprocessed_messages] --> P4
    P4[P4: DeduplicationStore\nреализация] --> P5
    P5[P5: DLQ реализация] --> P6
    P6[P6: DI регистрация\n+ конфиги] --> P7
    P7[P7: Тесты]

    style P1 fill:#ff4444,color:white
    style P2 fill:#ff8844,color:white
    style P3 fill:#ffaa44,color:white
    style P4 fill:#88cc44,color:white
    style P5 fill:#44aaff,color:white
    style P6 fill:#44aaff,color:white
    style P7 fill:#44ffaa,color:white
```

## Сводка изменений по файлам

| Файл | Изменения | Приоритет |
|------|-----------|-----------|
| `src/KafkaDbSinkRouter/Repositories/IntegrationRepository.cs` | `INSERT` → `INSERT ... WHERE NOT EXISTS` с динамическим ключом | P1 |
| `src/AggregateEventPublisher/CdcConsumerService.cs` | Ручной коммит + dedup + DLQ | P2, P3, P4 |
| `src/KafkaDbSinkRouter/CdcConsumerService.cs` | Ручной коммит + dedup + DLQ | P2, P3, P4 |
| `db/init/integration/02-processed-messages.sql` | Новая таблица | P3 |
| `db/init/prime/03-processed-messages.sql` | Новая таблица | P3 |
| `src/KafkaDbSinkRouter/Repositories/IDeduplicationStore.cs` | Новый интерфейс | P3 |
| `src/KafkaDbSinkRouter/Repositories/DeduplicationStore.cs` | Новая реализация (MSSQL) | P3 |
| `src/Shared/IDeadLetterPublisher.cs` | Новый интерфейс | P4 |
| `src/KafkaDbSinkRouter/Writers/DeadLetterPublisher.cs` | Новая реализация | P4 |
| `src/KafkaDbSinkRouter/Program.cs` | DI регистрации | P5 |
| `src/AggregateEventPublisher/Program.cs` | DI регистрации | P5 |
| `src/KafkaDbSinkRouter/appsettings.json` | DlqTopic | P5 |
| `src/AggregateEventPublisher/appsettings.json` | DlqTopic | P5 |