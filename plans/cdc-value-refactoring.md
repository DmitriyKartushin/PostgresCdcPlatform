# Рефакторинг CdcMessage: объединение значения и типа колонки в CdcField

## Мотивация

Сейчас `Before`/`After` хранят только значения (`Dictionary<string, object?>`), а типы колонок — в отдельном словаре `ColumnTypes` (`Dictionary<string, string>?`). Это приводит к:
- Необходимости синхронизации двух словарей
- Дополнительным проверкам на null для `ColumnTypes`
- Избыточной структуре JSON
- Усложнению кода в `IntegrationRepository.ConvertValues`

**Решение:** Создать тип `CdcField`, который хранит значение + тип вместе.

---

## 1. Новый тип `CdcField` в Shared

**Файл:** `src/Shared/CdcField.cs` (новый)

```csharp
namespace Shared;

/// <summary>
/// Значение колонки из CDC-события с информацией о типе PostgreSQL.
/// </summary>
public class CdcField
{
    /// <summary>Значение колонки (может быть null).</summary>
    public object? Value { get; set; }

    /// <summary>Тип колонки в PostgreSQL (например, "numeric", "text", "timestamp with time zone").</summary>
    public string? Type { get; set; }
}
```

---

## 2. Изменение CdcMessage

**Файл:** `src/Shared/CdcMessage.cs`

**Изменения:**
- `Before`: `Dictionary<string, object?>?` → `Dictionary<string, CdcField>?`
- `After`: `Dictionary<string, object?>?` → `Dictionary<string, CdcField>?`
- `Key`: `Dictionary<string, object?>` → `Dictionary<string, CdcField>`
- `ColumnTypes`: **удаляется** (тип теперь встроен в `CdcField.Type`)

**Новый JSON-формат:**
```json
{
  "product": "prime",
  "table": "payments",
  "op": "INSERT",
  "key": {
    "payment_id": { "value": 123, "type": "int8" }
  },
  "after": {
    "payment_id": { "value": 123, "type": "int8" },
    "account_id": { "value": 456, "type": "int8" },
    "amount": { "value": "200.0", "type": "numeric" },
    "created_at": { "value": "2026-06-01 16:05:00.123456+03", "type": "timestamp with time zone" }
  },
  "ts_ms": 1717171200000
}
```

---

## 3. Изменение WalReader.ExtractRowAsync

**Файл:** `src/PrimeCdcRouter/Services/WAL/WalReader.cs`

**Текущий возврат:** `(Dictionary<string, object?> Data, Dictionary<string, string> ColumnTypes)`
**Новый возврат:** `Dictionary<string, CdcField>`

Логика: для каждой колонки создаём `CdcField { Value = ..., Type = ... }` из `col.DataTypeId`.

---

## 4. Изменение WalReader.ExtractKey

**Файл:** `src/PrimeCdcRouter/Services/WAL/WalReader.cs`

**Текущий возврат:** `Dictionary<string, object?>`
**Новый возврат:** `Dictionary<string, CdcField>`

Аналогично `ExtractRowAsync` — каждая ключевая колонка получает `CdcField` с типом.

---

## 5. Изменение WalReader.HandleInsert/Update/Delete

**Файл:** `src/PrimeCdcRouter/Services/WAL/WalReader.cs`

Адаптировать под новый тип возврата `ExtractRowAsync` и `ExtractKey`. Присвоение в `CdcMessage.Before`/`After`/`Key` теперь работает с `Dictionary<string, CdcField>`.

---

## 6. Изменение CdcSerializer

**Файл:** `src/PrimeCdcRouter/Serialization/CdcSerializer.cs`

Проверить, что сериализация/десериализация `CdcField` работает корректно. `System.Text.Json` должен корректно сериализовать вложенную структуру `{"value": ..., "type": ...}`.

---

## 7. Изменение IRelationsLookup + RelationsLookup

**Файлы:** `src/AggregateEventPublisher/IRelationsLookup.cs`, `src/AggregateEventPublisher/RelationJoin.cs`

**Сигнатура `LookupIdAsync`:**
```csharp
Task<object?> LookupIdAsync(
    string entity,
    Dictionary<string, CdcField> currentRow,  // было Dictionary<string, object?>
    string aggregateIdColumn,
    CancellationToken cancellationToken = default);
```

Внутри метода при доступе к `currentRow[col]` нужно брать `.Value`.

---

## 8. Изменение AggregateEventPublisher CdcConsumerService

**Файл:** `src/AggregateEventPublisher/CdcConsumerService.cs`

Строка `var currentRow = cdcMessage.After ?? cdcMessage.Before;` теперь возвращает `Dictionary<string, CdcField>?`. Передаётся в `LookupIdAsync` с новым типом.

---

## 9. Изменение IIntegrationRepository

**Файл:** `src/KafkaDbSinkRouter/Repositories/IIntegrationRepository.cs`

**Новые сигнатуры:**
```csharp
Task InsertAsync(string schema, string tableName, Dictionary<string, CdcField> data, Dictionary<string, CdcField> key, CancellationToken ct = default);
Task UpdateAsync(string schema, string tableName, Dictionary<string, CdcField> data, Dictionary<string, CdcField> key, CancellationToken ct = default);
Task DeleteAsync(string schema, string tableName, Dictionary<string, CdcField> key, CancellationToken ct = default);
```

Параметр `columnTypes` удаляется — тип теперь в `CdcField.Type`.

---

## 10. Изменение IntegrationRepository

**Файл:** `src/KafkaDbSinkRouter/Repositories/IntegrationRepository.cs`

- `ConvertValues` больше не принимает `columnTypes` — тип берётся из `CdcField.Type`
- `ConvertKeyValues` аналогично
- `ConvertValue` принимает `string? pgType` вместо `Dictionary<string, string>? columnTypes`

---

## 11. Изменение IntegrationWriter

**Файл:** `src/KafkaDbSinkRouter/Writers/IntegrationWriter.cs`

Убрать передачу `message.ColumnTypes` в вызовы `InsertAsync`/`UpdateAsync`. Тип теперь встроен в `data` (`Dictionary<string, CdcField>`).

---

## 12. Изменение KafkaDbSinkRouter CdcConsumerService

**Файл:** `src/KafkaDbSinkRouter/CdcConsumerService.cs`

Логирование `After` теперь работает с `CdcField` — нужно логировать `.Value`.

---

## 13. Обновление тестов

### PrimeCdcRouter.Tests
- `CdcSerializerTests.cs` — создание `Before`/`After` с `CdcField`
- `WalReaderParsingTests.cs` — создание `Before`/`After` с `CdcField`

### AggregateEventPublisher.Tests
- `RelationsLookupTests.cs` — `currentRow` теперь `Dictionary<string, CdcField>`
- `CdcConsumerServiceTests.cs` — если есть, обновить

### KafkaDbSinkRouter.Tests
- `IntegrationWriterTests.cs` — `data`/`key` теперь `Dictionary<string, CdcField>`
- `PgTypeMappingTests.cs` — `ConvertJsonString` теперь принимает `string? pgType` вместо `Dictionary`

---

## Порядок выполнения

```mermaid
flowchart LR
    A["1. CdcField.cs"] --> B["2. CdcMessage.cs"]
    B --> C["3. WalReader.cs"]
    C --> D["4. CdcSerializer.cs"]
    D --> E["5. IRelationsLookup + RelationsLookup"]
    E --> F["6. AEP CdcConsumerService"]
    F --> G["7. IIntegrationRepository"]
    G --> H["8. IntegrationRepository"]
    H --> I["9. IntegrationWriter"]
    I --> J["10. KDSR CdcConsumerService"]
    J --> K["11. Тесты PrimeCdcRouter"]
    K --> L["12. Тесты AEP"]
    L --> M["13. Тесты KDSR"]
```

**Легенда:** AEP = AggregateEventPublisher, KDSR = KafkaDbSinkRouter

---

## Риски и замечания

1. **Обратная совместимость:** Старые сообщения в Kafka с плоским `{"after": {"col": "val"}}` не десериализуются в новый формат. При перезапуске пайплайна нужно убедиться, что старые сообщения уже обработаны или сбросить offset.

2. **JSON-сериализация:** `System.Text.Json` по умолчанию сериализует `object?` правильно. `CdcField` с полями `Value` и `Type` будет сериализоваться как `{"value": ..., "type": "..."}`.

3. **Nullable:** `CdcField.Value` может быть `null` (например, `notes` column). `CdcField.Type` может быть `null` для обратной совместимости, но в новом коде всегда заполняется.