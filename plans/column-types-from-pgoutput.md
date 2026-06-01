# План: Типы колонок из PostgreSQL pgoutput (Вариант B)

## Проблема

Текущий `ColumnTypeProvider` загружает информацию о типах колонок из MSSQL `INFORMATION_SCHEMA.COLUMNS`. Это концептуально неверно, поскольку:

1. **PostgreSQL — источник истины**, а MSSQL — целевая система (sink)
2. Если в PostgreSQL появятся новые таблицы, которых ещё нет в MSSQL — `ColumnTypeProvider` не сработает
3. Решение не переносимо на другой целевой сторадж

## Решение: типы в CdcMessage

Добавить в `CdcMessage` поле `ColumnTypes: Dictionary<string, string>`, которое WalReader заполняет из `RelationMessage.Columns[i].ColumnType` при чтении WAL.

### Маппинг типов PostgreSQL → MSSQL

| PostgreSQL (pgoutput) | .NET тип | MSSQL | Действие в KafkaDbSinkRouter |
|---|---|---|---|
| `timestamp with time zone` | `string` → парсим `DateTime` | `DATETIME2` | Парсить через `TryParsePostgresTimestamp` |
| `timestamp without time zone` | `string` → парсим `DateTime` | `DATETIME2` | Парсить через `TryParsePostgresTimestamp` |
| `date` | `string` → парсим `DateTime` | `DATE` | Парсить через `TryParsePostgresTimestamp` |
| `bigint` | `string` → `long` | `BIGINT` | `long.TryParse()` |
| `numeric` | `string` → `decimal` | `DECIMAL` | `decimal.TryParse()` |
| `boolean` | `string` → `bool` | `BIT` | `bool.TryParse()` |
| `character varying`, `text`, `jsonb` | `string` | `NVARCHAR`/`VARCHAR` | Оставить как строку |

### Формат pgoutput для datetime

pgoutput отдаёт `timestamptz` в формате: `"2026-06-01 16:05:00.123456+03"`
- Пробел вместо `T` между датой и временем
- Timezone offset без двоеточия: `+03` вместо `+03:00`
- До 6 знаков микросекунд

## План реализации

### Шаг 1: CdcMessage — добавить ColumnTypes

**Файл**: `src/Shared/CdcMessage.cs`

Добавить поле:
```csharp
[JsonPropertyName("column_types")]
public Dictionary<string, string>? ColumnTypes { get; set; }
```

Это словарь `column_name → pg_type_name`, например:
```json
"column_types": {
  "created_at": "timestamp with time zone",
  "birth_date": "date",
  "amount": "numeric"
}
```

Поле nullable для обратной совместимости — старые сообщения без `column_types` будут работать (KafkaDbSinkRouter будет обрабатывать все строки как есть, без парсинга datetime).

### Шаг 2: WalReader — заполнять ColumnTypes

**Файл**: `src/PrimeCdcRouter/Services/WAL/WalReader.cs`

Изменить `ExtractRowAsync`:
- Принимать `out Dictionary<string, string> columnTypes`
- Для каждой колонки читать `col.ColumnType` (свойство `RelationMessageColumn` из Npgsql)
- Возвращать словарь типов

Изменить `HandleInsert`, `HandleUpdate`:
- Передавать `columnTypes` в `CdcMessage.ColumnTypes`

**Важно**: `RelationMessageColumn` из Npgsql pgoutput содержит свойство `ColumnType` типа `string`, которое возвращает название типа PostgreSQL (например, `"timestamp with time zone"`, `"bigint"`, `"numeric"`, `"date"`, `"character varying"`).

### Шаг 3: CdcSerializer — без изменений

**Файл**: `src/PrimeCdcRouter/Serialization/CdcSerializer.cs`

`System.Text.Json` автоматически сериализует `Dictionary<string, string>?` в JSON-объект. Никаких изменений не требуется.

### Шаг 4: Удалить ColumnTypeProvider

**Файл**: `src/KafkaDbSinkRouter/Services/ColumnTypeProvider.cs`

Удалить файл целиком. Он больше не нужен.

### Шаг 5: IntegrationRepository — использовать ColumnTypes из CdcMessage

**Файл**: `src/KafkaDbSinkRouter/Repositories/IntegrationRepository.cs`

Изменить:
1. Убрать `ColumnTypeProvider` из конструктора
2. Методы `InsertAsync`, `UpdateAsync`, `DeleteAsync` теперь принимают `Dictionary<string, string>? columnTypes` — типы колонок из CdcMessage
3. `ConvertValues` принимает `columnTypes` и передаёт в `ConvertJsonString`
4. `ConvertJsonString` проверяет: если колонка есть в `columnTypes` и её тип — datetime-тип PostgreSQL → парсим через `TryParsePostgresTimestamp`
5. Для ключей (`ConvertKeyValues`) — `columnTypes` не передаётся, ключи всегда строки/числа

**Новая сигнатура методов**:
```csharp
public async Task InsertAsync(string schema, string tableName, 
    Dictionary<string, object?> data, Dictionary<string, object> key, 
    Dictionary<string, string>? columnTypes, CancellationToken ct = default)
```

**Логика ConvertJsonString**:
```csharp
private object ConvertJsonString(string value, string? schema, string? table, 
    string? column, Dictionary<string, string>? columnTypes)
{
    if (column == null || columnTypes == null || !columnTypes.TryGetValue(column, out var pgType))
        return value;
    
    if (!IsDateTimeType(pgType))
        return value;
    
    if (TryParsePostgresTimestamp(value, out var parsed))
        return parsed;
    
    return value;
}

private static bool IsDateTimeType(string pgType) => pgType switch
{
    "timestamp with time zone" => true,
    "timestamp without time zone" => true,
    "date" => true,
    _ => false
};
```

### Шаг 6: IntegrationWriter — передавать ColumnTypes

**Файл**: `src/KafkaDbSinkRouter/Writers/IntegrationWriter.cs`

Изменить `InsertAsync` и `UpdateAsync`:
- Извлекать `message.ColumnTypes` из CdcMessage
- Передавать в `_repository.InsertAsync(...)` и `_repository.UpdateAsync(...)`

### Шаг 7: Program.cs — убрать ColumnTypeProvider

**Файл**: `src/KafkaDbSinkRouter/Program.cs`

- Убрать регистрацию `ColumnTypeProvider`
- Убрать вызов `columnTypeProvider.LoadAsync()`
- `IntegrationRepository` теперь не требует `ColumnTypeProvider` в конструкторе

### Шаг 8: Тесты ColumnTypeProvider → переписать

**Файл**: `tests/KafkaDbSinkRouter.Tests/ColumnTypeProviderTests.cs`

Переименовать в `PgTypeMappingTests.cs`:
- Тестировать `IsDateTimeType()` — новый статический метод
- Тестировать `TryParsePostgresTimestamp()` — через `InternalsVisibleTo` или сделать `internal`
- Тестировать `ConvertJsonString()` с разными типами колонок

### Шаг 9: Тесты IntegrationRepository

**Файл**: `tests/KafkaDbSinkRouter.Tests/IntegrationRepositoryTests.cs` (новый)

- Тестировать `InsertAsync` с `columnTypes` содержащим datetime-колонки
- Тестировать `UpdateAsync` с datetime-колонками
- Тестировать, что строки без `columnTypes` не парсятся как даты
- Тестировать, что не-datetime типы не парсятся

### Шаг 10: Обновить документацию

**Файл**: `docs/architecture/cdc-message-format.md`

- Добавить описание поля `column_types`
- Описать маппинг типов PostgreSQL → MSSQL

## Диаграмма потока данных

```mermaid
flowchart LR
    PG[PostgreSQL WAL\npgoutput] -->|RelationMessage\nс типами колонок| WR[WalReader]
    WR -->|ExtractRowAsync\nчитает ColumnType\nиз каждой колонки| CM[CdcMessage\n+ column_types]
    CM -->|JSON в Kafka| KS[KafkaDbSinkRouter]
    KS -->|Извлекает\ncolumn_types| IR[IntegrationRepository]
    IR -->|ConvertJsonString\nпроверяет pg_type| DT{datetime?}
    DT -->|Да| PARSE[TryParsePostgresTimestamp\n→ DateTime]
    DT -->|Нет| STRING[Оставить строкой]
    PARSE --> DAPPER[Dapper → MSSQL]
    STRING --> DAPPER
```

## Обратная совместимость

- `ColumnTypes` nullable → старые сообщения без этого поля работают
- Если `column_types` нет → все строки вставляются как есть (без парсинга datetime)
- Это безопасно для переходного периода