# План рефакторинга: CDC пайплайн — типы, сериализация, баги

## Приоритет: Критические (баги в продакшне)

### 1. `RelationsLookup` — JsonElement как SQL-параметр
**Файл:** [`src/AggregateEventPublisher/RelationJoin.cs`](src/AggregateEventPublisher/RelationJoin.cs:77)
**Проблема:** `pkValue` — это `JsonElement`. `NpgsqlParameter` с `JsonElement` вызывает `ToString()`, который для строки даёт `"\"value\""` (с кавычками).
**Исправление:** Извлекать значение из `JsonElement` перед передачей в SQL:
```csharp
var pkValue = pkField.Value;
if (pkValue is JsonElement je)
{
    pkValue = je.ValueKind switch
    {
        JsonValueKind.String => je.GetString(),
        JsonValueKind.Number => je.TryGetInt64(out var l) ? l : je.GetDouble(),
        _ => je.GetRawText()
    };
}
cmd.Parameters.AddWithValue("@id", pkValue);
```

### 2. `KafkaPublisher.BuildKey` — неверный ключ сообщения
**Файл:** [`src/PrimeCdcRouter/Services/Kafka/KafkaPublisher.cs`](src/PrimeCdcRouter/Services/Kafka/KafkaPublisher.cs:69)
**Проблема:** `kvp.Value` — это `CdcField`, а не его значение. `ToString()` даст имя типа.
**Исправление:** 
```csharp
var keyParts = message.Key.Select(kvp => $"{kvp.Key}={kvp.Value?.Value}");
```

### 3. `AggregateEventPublisher.CdcConsumerService` — дефолтные JsonSerializerOptions
**Файл:** [`src/AggregateEventPublisher/CdcConsumerService.cs`](src/AggregateEventPublisher/CdcConsumerService.cs:106)
**Проблема:** `JsonSerializer.Deserialize<CdcMessage>(message.Value)` без `PropertyNameCaseInsensitive = true`. Если JSON приходит с camelCase (как в `CdcSerializer`), десериализация может не сработать.
**Исправление:** Добавить `JsonSerializerOptions` с `PropertyNameCaseInsensitive = true` и `PropertyNamingPolicy = CamelCase`.

## Приоритет: Архитектурные (упрощение кода)

### 4. Кастомный `JsonConverter<CdcField>` — устранение JsonElement
**Файлы:** `src/Shared/CdcField.cs` (новый конвертер), `src/KafkaDbSinkRouter/Repositories/IntegrationRepository.cs` (упрощение)
**Проблема:** `object?` в `CdcField.Value` при десериализации становится `JsonElement`. Весь `IntegrationRepository` забит костылями для разбора `JsonElement`.
**Решение:** Создать `CdcFieldJsonConverter : JsonConverter<CdcField>`, который:
- При сериализации: пишет `value` как нативный JSON-тип (string, number, bool, null)
- При десериализации: читает `value` как `object?` через `JsonElement` и конвертирует в конкретные типы:
  - `JsonValueKind.String` → `string`
  - `JsonValueKind.Number` → `long` или `double`
  - `JsonValueKind.True` / `False` → `bool`
  - `JsonValueKind.Null` → `null`
  - `JsonValueKind.Object` / `Array` → `JsonElement` (как fallback)

**После этого:**
- Убрать из `IntegrationRepository`:
  - `ConvertValue()` — больше не нужен, `CdcField.Value` уже нормальный тип
  - `ExtractJsonValue()` — не нужен
  - `ConvertJsonString()` — не нужен
  - `TryParsePostgresTimestamp()` — перенести в отдельный утилитарный класс
  - `NormalizeTimestamp()` — перенести туда же
  - `IsDateTimeType()` — перенести туда же
  - `DateTimeTypes` — перенести туда же
- `ConvertValues()` упрощается до:
  ```csharp
  result[kvp.Key] = field?.Value;
  ```
- `AggregateEventPublisher.CdcConsumerService`:
  - `Data = currentRow.ToDictionary(kvp => kvp.Key, kvp => kvp.Value?.Value)` — теперь даёт нормальные типы
- `RelationsLookup`:
  - `pkField.Value` — теперь нормальный тип, не `JsonElement`

### 5. `KafkaPublisher` — включить идемпотентность
**Файл:** [`src/PrimeCdcRouter/Services/Kafka/KafkaPublisher.cs`](src/PrimeCdcRouter/Services/Kafka/KafkaPublisher.cs:19-20)
**Проблема:** `Acks = Leader`, `EnableIdempotence = false` — возможна дупликация сообщений.
**Исправление:** 
```csharp
Acks = Acks.All,
EnableIdempotence = true,
```

## Приоритет: Оптимизационные

### 6. Выделить PostgresTimestampParser в отдельный класс
**Файл:** `src/Shared/PostgresTimestampParser.cs` (новый)
**Проблема:** `TryParsePostgresTimestamp`, `NormalizeTimestamp`, `IsDateTimeType`, `DateTimeTypes` живут в `IntegrationRepository`, хотя не имеют отношения к MSSQL.
**Решение:** Вынести в `Shared` проект как `internal static` класс. Использовать в `IntegrationRepository` и потенциально в других местах.

### 7. Проверить актуальность `NormalizeTimestamp`
**Файл:** [`src/KafkaDbSinkRouter/Repositories/IntegrationRepository.cs`](src/KafkaDbSinkRouter/Repositories/IntegrationRepository.cs:276)
**Проблема:** Npgsql 10.x может уже отдавать timestamp в ISO-8601 формате. Ручная нормализация может быть избыточна.
**Действие:** Написать тест, который проверяет реальный формат timestamp из pgoutput. Если Npgsql уже отдаёт ISO-8601 — упростить или убрать `NormalizeTimestamp`.

### 8. CBOR — рассмотреть после исправления архитектуры
**Когда:** После пунктов 1-6.
**Что нужно:**
- Заменить `string` на `byte[]` в Kafka value
- `ISerializer<byte[]>` / `IDeserializer<byte[]>` для Confluent.Kafka
- `JsonSerializer.SerializeToUtf8Bytes` с `JsonSerializerOptions` с `JsonObjectCreationHandling.Populate`
- Или использовать `System.Text.Json` с `JsonSerializer.Serialize(document, JsonSerializerOptions.Default)` для CBOR

**Вердикт:** CBOR даёт ~30-50% экономии размера, но усложняет отладку. Рекомендуется только если размер сообщений критичен.

## Порядок выполнения

```mermaid
flowchart LR
    A["1. RelationsLookup<br/>баг с JsonElement"] --> B["2. BuildKey<br/>неверный ключ"]
    B --> C["3. JsonSerializerOptions<br/>AggregateEventPublisher"]
    C --> D["4. JsonConverter<CdcField><br/>устранение JsonElement"]
    D --> E["5. KafkaPublisher<br/>идемпотентность"]
    E --> F["6. TimestampParser<br/>выделение в Shared"]
    F --> G["7. Проверить NormalizeTimestamp"]
    G --> H["8. CBOR<br/>опционально"]
    
    style A fill:#f99,stroke:#f00
    style B fill:#f99,stroke:#f00
    style C fill:#f99,stroke:#f00
    style D fill:#ff9,stroke:#f90
    style E fill:#ff9,stroke:#f90
    style F fill:#9f9,stroke:#090
    style G fill:#9f9,stroke:#090
    style H fill:#99f,stroke:#009
```

## Сводка изменений по файлам

| Файл | Изменения |
|------|-----------|
| `src/Shared/CdcField.cs` | Добавить `[JsonConverter(typeof(CdcFieldJsonConverter))]` |
| `src/Shared/CdcFieldJsonConverter.cs` | **Новый файл** — кастомный конвертер |
| `src/Shared/PostgresTimestampParser.cs` | **Новый файл** — вынести парсинг timestamp |
| `src/AggregateEventPublisher/RelationJoin.cs` | Исправить извлечение `JsonElement` → нормальный тип |
| `src/AggregateEventPublisher/CdcConsumerService.cs` | Добавить `JsonSerializerOptions` |
| `src/PrimeCdcRouter/Services/Kafka/KafkaPublisher.cs` | Исправить `BuildKey`, включить идемпотентность |
| `src/KafkaDbSinkRouter/Repositories/IntegrationRepository.cs` | Упростить `ConvertValues`, убрать `ConvertValue/ExtractJsonValue/ConvertJsonString` |
| `tests/KafkaDbSinkRouter.Tests/PgTypeMappingTests.cs` | Обновить тесты |
| `tests/AggregateEventPublisher.Tests/RelationsLookupTests.cs` | Обновить тесты |