# Логическая репликация PostgreSQL через Npgsql

> **Назначение:** Документ описывает, как проект PostgresCdcPlatform использует `Npgsql.Replication` для захвата изменений данных (CDC) из PostgreSQL через протокол логической репликации с плагином `pgoutput`.

---

## 1. Обзор

`PrimeCdcRouter` — единственный сервис в платформе, который напрямую работает с WAL PostgreSQL. Он подключается к базе `prime_db` через `LogicalReplicationConnection`, стартует репликацию из слота `prime_slot` с публикацией `prime_pub` и обрабатывает входящие сообщения от `pgoutput`.

Поток данных:

```
PostgreSQL WAL → pgoutput → Npgsql.Replication → WalReader → WalRowMapper → CdcMessage → Kafka
```

---

## 2. Почему pgoutput?

В PostgreSQL существует несколько плагинов logical decoding. Проект использует **pgoutput** — встроенный плагин, который является частью ядра PostgreSQL.

| Критерий | `pgoutput` | `wal2json` | `test_decoding` |
|----------|:----------:|:----------:|:---------------:|
| Встроен в PostgreSQL | ✅ | ❌ | ✅ |
| Нативная поддержка Npgsql | ✅ | ❌ | ✅ |
| Бинарный формат | ✅ | ❌ | ❌ |
| Типизированные сообщения | ✅ | ❌ | ❌ |
| Streaming mode | ✅ | ⚠️ | ❌ |
| Production-ready | ✅ | ✅ | ❌ |

**Почему выбран pgoutput:**

1. **Встроен в PostgreSQL** — не требует установки дополнительных пакетов или расширений. Доступен в любой стандартной сборке PostgreSQL.
2. **Нативная поддержка в Npgsql 10.x** — библиотека `Npgsql.Replication` предоставляет типизированные классы для всех сообщений pgoutput: `RelationMessage`, `InsertMessage`, `UpdateMessage`, `DeleteMessage` и их варианты.
3. **Бинарный формат** — данные передаются в нативном бинарном формате PostgreSQL, что даёт прирост производительности по сравнению с текстовыми форматами (wal2json, test_decoding).
4. **Типизированные сообщения** — каждое сообщение имеет строгую структуру с известными полями. Это позволяет компилятору проверять корректность обработки на этапе компиляции, а не в рантайме.
5. **Streaming mode** — pgoutput поддерживает потоковую передачу больших транзакций без буферизации в памяти.

**Почему НЕ wal2json:**
- Требует установки расширения (не встроен)
- Возвращает JSON-строку, которую нужно парсить — теряется типизация
- Нет нативной поддержки в Npgsql — пришлось бы работать через `pg_logical_slot_get_changes` с raw SQL
- Медленнее бинарного формата pgoutput

**Почему НЕ test_decoding:**
- Предназначен для тестирования, не для production
- Текстовый формат, сложный для парсинга
- Нет streaming mode

---

## 3. Npgsql.Replication API

### 3.1 LogicalReplicationConnection

[`LogicalReplicationConnection`](https://www.npgsql.org/doc/replication.html) — специализированное подключение к PostgreSQL для логической репликации. В отличие от обычного `NpgsqlConnection`, оно использует протокол репликации PostgreSQL.

```csharp
// WalReader.cs:56-57
_conn = new LogicalReplicationConnection(_connectionString);
await _conn.Open(cancellationToken);
```

**Особенности:**
- Требует права `REPLICATION` у пользователя PostgreSQL
- Использует отдельный WAL-sender процесс на стороне сервера
- Не поддерживает обычные SQL-запросы — только репликацию
- После `Open()` соединение готово к старту репликации

### 3.2 PgOutputReplicationSlot

[`PgOutputReplicationSlot`](https://www.npgsql.org/doc/replication.html#logical-replication) — представляет replication slot, созданный с плагином `pgoutput`. Слот должен быть предварительно создан в PostgreSQL:

```sql
SELECT pg_create_logical_replication_slot('prime_slot', 'pgoutput');
```

```csharp
// WalReader.cs:59
var slot = new PgOutputReplicationSlot(_replicationSettings.SlotName);
```

### 3.3 PgOutputReplicationOptions

Настройки для старта репликации:

```csharp
// WalReader.cs:60-62
var options = new PgOutputReplicationOptions(
    publicationName: _replicationSettings.PublicationName,
    protocolVersion: PgOutputProtocolVersion.V1);
```

**Параметры:**
- `publicationName` — имя публикации (`prime_pub`), которая определяет набор таблиц для репликации
- `protocolVersion` — версия протокола pgoutput (`PgOutputProtocolVersion.V1` — базовая; `V2` добавит stream mode и 2PC)

### 3.4 StartReplication

Главный метод, который запускает асинхронный цикл получения сообщений:

```csharp
// WalReader.cs:64-73
await foreach (var msg in _conn.StartReplication(slot, options, cancellationToken))
{
    _logger.LogDebug("WAL MSG: {Type}", msg.GetType().Name);

    await ProcessMessageAsync(msg, cancellationToken);

    // Подтверждаем только начало обработанного сообщения:
    // так гарантируется at-least-once и не теряются ещё не обработанные сообщения.
    _conn.SetReplicationStatus(msg.WalStart);
}
```

**Важно:** `StartReplication` возвращает `IAsyncEnumerable<PgOutputReplicationMessage>`. Цикл работает до отмены `cancellationToken`. После обработки каждого сообщения вызывается `SetReplicationStatus(msg.WalStart)` — подтверждается только начало обработанного сообщения, чтобы при сбое гарантировать at-least-once и не потерять ещё не обработанные сообщения (ранее использовался `msg.WalEnd`, что подтверждало позицию до фактической обработки).

---

## 4. Типы сообщений pgoutput

Все сообщения наследуются от базового класса [`PgOutputReplicationMessage`](https://www.npgsql.org/api/Npgsql.Replication.PgOutput.Messages.PgOutputReplicationMessage.html). Обработка происходит в [`ProcessMessageAsync`](../../src/PrimeCdcRouter/Services/WAL/WalReader.cs) (строка 76) через `switch` по типам; данные строк преобразуются в `CdcField` чистыми функциями [`WalRowMapper`](../../src/PrimeCdcRouter/Services/WAL/WalRowMapper.cs) (выделены для юнит-тестирования).

```csharp
// WalReader.cs:76-102
private async Task ProcessMessageAsync(PgOutputReplicationMessage msg, CancellationToken ct)
{
    switch (msg)
    {
        case RelationMessage rel:
            _logger.LogDebug("Relation: {Schema}.{Table} (RelId={Id})",
                rel.Namespace, rel.RelationName, rel.RelationId);
            _relationCache[rel.RelationId] = rel;
            break;

        case InsertMessage ins:
            await HandleInsertAsync(ins, ct);
            break;

        case UpdateMessage upd:
            await HandleUpdateAsync(upd, ct);
            break;

        case DeleteMessage del:
            await HandleDeleteAsync(del, ct);
            break;
    }
}
```

### 4.1 RelationMessage

**Роль:** Содержит метаданные о таблице, которая будет изменяться. Приходит **перед** данными (Insert/Update/Delete) и кэшируется для последующего использования.

```csharp
// WalReader.cs:80-85
case RelationMessage rel:
    _logger.LogDebug("Relation: {Schema}.{Table} (RelId={Id})",
        rel.Namespace, rel.RelationName, rel.RelationId);

    _relationCache[rel.RelationId] = rel;
    break;
```

**Поля `RelationMessage`:**
| Поле | Описание | Пример |
|------|----------|--------|
| `RelationId` | Уникальный идентификатор отношения (OID) | `16384` |
| `Namespace` | Схема таблицы | `"prime"` |
| `RelationName` | Имя таблицы | `"contracts"` |
| `Columns` | Список колонок (`RelationColumn`) | см. ниже |

**`RelationColumn`:**
| Поле | Описание |
|------|----------|
| `ColumnName` | Имя колонки |
| `DataTypeId` | OID типа PostgreSQL (например, `23` для `integer`) |
| `TypeQualifier` | Квалификатор типа (для numeric — precision/scale) |

**Почему RelationMessage критичен:**
- Без него невозможно интерпретировать бинарные данные из `ReplicationTuple`
- `DataTypeId` используется для определения типа PostgreSQL через словарь [`WalRowMapper.PgTypeNames`](../../src/PrimeCdcRouter/Services/WAL/WalRowMapper.cs)
- `Columns` определяет порядок колонок в `ReplicationTuple`

**Кэширование:** RelationMessage приходит один раз на таблицу (при первом изменении после старта репликации) и кэшируется в `_relationCache` на всё время жизни соединения. Если схема таблицы меняется, PostgreSQL пришлёт новый RelationMessage с обновлёнными колонками.

### 4.2 InsertMessage

Сообщение о вставке новой строки.

```csharp
// WalReader.cs:104-133
private async Task HandleInsertAsync(InsertMessage msg, CancellationToken ct)
{
    if (!_relationCache.TryGetValue(msg.Relation.RelationId, out var rel))
    {
        _logger.LogWarning("INSERT received for unknown relation {RelationId}", msg.Relation.RelationId);
        return;
    }

    var mapping = _resolver.Resolve(rel.Namespace, rel.RelationName);
    if (mapping == null)
        return;

    var after = await ExtractRowAsync(rel, msg.NewRow, mapping.Exclude, ct);

    var cdc = new CdcMessage
    {
        Product = rel.Namespace,
        Table = rel.RelationName,
        Op = "INSERT",
        Key = ExtractKey(mapping, after),
        Before = null,
        After = after,
        TsMs = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds()
    };

    await _kafkaPublisher.PublishAsync(cdc, mapping.Topic, ct);
}
```

`Table` — `[JsonIgnore]`-алиас на каноническое `Entity`; в JSON сериализуется как `entity`.

**Поля:**
- `Relation` — ссылка на RelationMessage (содержит RelationId, Namespace, RelationName)
- `NewRow` — [`ReplicationTuple`](https://www.npgsql.org/api/Npgsql.Replication.PgOutput.ReplicationTuple.html) с новыми значениями строки

### 4.3 UpdateMessage

Сообщение об обновлении строки. Может быть трёх подтипов в зависимости от `REPLICA IDENTITY`:

```csharp
// WalReader.cs:135-173
private async Task HandleUpdateAsync(UpdateMessage msg, CancellationToken ct)
{
    if (!_relationCache.TryGetValue(msg.Relation.RelationId, out var rel))
    {
        _logger.LogWarning("UPDATE received for unknown relation {RelationId}", msg.Relation.RelationId);
        return;
    }

    var mapping = _resolver.Resolve(rel.Namespace, rel.RelationName);
    if (mapping == null)
        return;

    var after = await ExtractRowAsync(rel, msg.NewRow, mapping.Exclude, ct);

    // OldRow доступен только в FullUpdateMessage (REPLICA IDENTITY = FULL).
    Dictionary<string, CdcField>? before = null;
    if (msg is FullUpdateMessage fullMsg)
    {
        before = await ExtractRowAsync(rel, fullMsg.OldRow, mapping.Exclude, ct);
    }

    var cdc = new CdcMessage
    {
        Product = rel.Namespace,
        Table = rel.RelationName,
        Op = "UPDATE",
        Key = ExtractKey(mapping, after),
        Before = before,
        After = after,
        TsMs = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds()
    };

    await _kafkaPublisher.PublishAsync(cdc, mapping.Topic, ct);
}
```

**Подтипы UpdateMessage:**

| Тип | Условие | OldRow доступен? |
|-----|---------|-----------------|
| `DefaultUpdateMessage` (базовый) | REPLICA IDENTITY = default (PK) | ❌ |
| `FullUpdateMessage` | REPLICA IDENTITY = FULL | ✅ (все колонки) |
| `IndexUpdateMessage` | REPLICA IDENTITY = INDEX | ❌ |

**Поля:**
- `NewRow` — новые значения строки (всегда доступны)
- `OldRow` — старые значения (только в `FullUpdateMessage`)

### 4.4 DeleteMessage

Сообщение об удалении строки. Три подтипа:

```csharp
// WalReader.cs:175-234 (фрагмент)
private async Task HandleDeleteAsync(DeleteMessage msg, CancellationToken ct)
{
    // ... проверка кэша и маппинга ...

    Dictionary<string, CdcField> key;
    Dictionary<string, CdcField>? before;

    switch (msg)
    {
        case FullDeleteMessage full:
            before = await ExtractRowAsync(rel, full.OldRow, mapping.Exclude, ct);
            key = ExtractKey(mapping, before);
            break;

        case KeyDeleteMessage keyMsg:
            before = null;
            var columns = BuildRelationColumns(rel);
            var values = new List<WalColumnValue>(columns.Count);
            await foreach (var value in keyMsg.Key.WithCancellation(ct))
            {
                values.Add(await ReadValueAsync(value, ct));
            }
            key = WalRowMapper.BuildKey(columns, values, mapping.Key);
            break;

        default:
            _logger.LogWarning("DELETE received without key data for {Schema}.{Table} (msg type: {MsgType})",
                rel.Namespace, rel.RelationName, msg.GetType().Name);
            return;
    }

    var cdc = new CdcMessage
    {
        Product = rel.Namespace,
        Table = rel.RelationName,
        Op = "DELETE",
        Key = key,
        Before = before,
        After = null,
        TsMs = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds()
    };

    await _kafkaPublisher.PublishAsync(cdc, mapping.Topic, ct);
}
```

**Подтипы DeleteMessage:**

| Тип | Условие | Данные |
|-----|---------|--------|
| `FullDeleteMessage` | REPLICA IDENTITY = FULL | `OldRow` — полная строка до удаления |
| `KeyDeleteMessage` | REPLICA IDENTITY = default (PK) или INDEX | `Key` — только значения ключевых колонок |
| `DeleteMessage` (базовый) | REPLICA IDENTITY = NOTHING | Нет данных |

**Обработка `KeyDeleteMessage`:**

`KeyDeleteMessage.Key` — это `ReplicationTuple`, содержащий значения только ключевых колонок (порядок соответствует определению ключа в REPLICA IDENTITY). `WalReader` читает кортеж в `List<WalColumnValue>` и передаёт его в `WalRowMapper.BuildKey`:

```csharp
// WalRowMapper.cs:117-145
public static Dictionary<string, CdcField> BuildKey(
    IReadOnlyList<RelationColumn> columns,
    IReadOnlyList<WalColumnValue> values,
    IReadOnlyCollection<string> keyColumns)
{
    EnsureColumnCount(columns, values);

    var keySet = keyColumns as ISet<string> ?? new HashSet<string>(keyColumns, StringComparer.Ordinal);
    var result = new Dictionary<string, CdcField>();

    for (var index = 0; index < columns.Count; index++)
    {
        var column = columns[index];
        if (!keySet.Contains(column.Name))
            continue;

        var value = values[index];
        if (value.Kind != WalValueKind.Value)
            continue;

        result[column.Name] = new CdcField
        {
            Value = value.Text,
            Type = ResolveTypeName(column.DataTypeId)
        };
    }

    return result;
}
```

`BuildKey` оставляет только колонки из `mapping.Key`; `NULL` и unchanged TOAST в ключ не попадают.

---

## 5. ReplicationTuple, ReadValueAsync и WalRowMapper

[`ReplicationTuple`](https://www.npgsql.org/api/Npgsql.Replication.PgOutput.ReplicationTuple.html) — представляет строку данных из WAL. Это `IAsyncEnumerable<ReplicationValue>`, где каждый элемент — значение одной колонки.

Чтение кортежа разделено на два уровня:

1. `WalReader.ReadValueAsync` (строки 255-265) — читает `ReplicationValue` и определяет вид значения (`Value`, `Null`, `UnchangedToast`):

```csharp
private static async Task<WalColumnValue> ReadValueAsync(ReplicationValue value, CancellationToken ct)
{
    if (value.IsUnchangedToastedValue)
        return new WalColumnValue(WalValueKind.UnchangedToast, null);

    if (value.IsDBNull)
        return new WalColumnValue(WalValueKind.Null, null);

    var text = await value.Get<string?>(ct);
    return new WalColumnValue(WalValueKind.Value, text);
}
```

2. `WalReader.ExtractRowAsync` (строки 267-282) — собирает колонки и значения и вызывает чистую функцию `WalRowMapper.BuildRow`:

```csharp
private static async Task<Dictionary<string, CdcField>> ExtractRowAsync(
    RelationMessage rel,
    ReplicationTuple tuple,
    IReadOnlyCollection<string> excludeColumns,
    CancellationToken ct)
{
    var columns = BuildRelationColumns(rel);
    var values = new List<WalColumnValue>(columns.Count);

    await foreach (var value in tuple.WithCancellation(ct))
    {
        values.Add(await ReadValueAsync(value, ct));
    }

    return WalRowMapper.BuildRow(columns, values, excludeColumns);
}
```

3. `WalRowMapper.BuildRow` ([`WalRowMapper.cs`](../../src/PrimeCdcRouter/Services/WAL/WalRowMapper.cs), строки 78-106):

```csharp
public static Dictionary<string, CdcField> BuildRow(
    IReadOnlyList<RelationColumn> columns,
    IReadOnlyList<WalColumnValue> values,
    IReadOnlyCollection<string> excludeColumns)
{
    EnsureColumnCount(columns, values);

    var result = new Dictionary<string, CdcField>(columns.Count);
    var excluded = excludeColumns as ISet<string> ?? new HashSet<string>(excludeColumns, StringComparer.Ordinal);

    for (var index = 0; index < columns.Count; index++)
    {
        var column = columns[index];
        if (excluded.Contains(column.Name))
            continue;

        var value = values[index];
        if (value.Kind == WalValueKind.UnchangedToast)
            continue;

        result[column.Name] = new CdcField
        {
            Value = value.Kind == WalValueKind.Null ? null : value.Text,
            Type = ResolveTypeName(column.DataTypeId)
        };
    }

    return result;
}
```

**Ключевые моменты:**

1. **Порядок колонок** — `ReplicationTuple` итерируется в том же порядке, что и `rel.Columns`. Индекс `index` используется для сопоставления значения с именем колонки; при расхождении количества значений и колонок выбрасывается `InvalidOperationException`.

2. **`value.Get<string?>(ct)`** — метод расширения Npgsql, который читает значение из потока и конвертирует в `string`. Все значения приводятся к строке для унификации; `ValueTask` обязательно `await`-ится.

3. **Пропуск колонок** — колонки из `mapping.Exclude` не включаются в результат.

4. **SQL NULL** — сохраняется в payload как `CdcField` с `Value = null` (`{"value": null, "type": "..."}`), чтобы отличать NULL от отсутствующей колонки.

5. **Unchanged TOAST** — колонка пропускается (её значение не изменилось с предыдущей версии строки и не передано в потоке).

6. **Определение типа** — `WalRowMapper.ResolveTypeName(col.DataTypeId)` ищет OID в словаре `PgTypeNames`; если OID неизвестен, тип записывается как `"unknown-oid-{OID}"`.

---

## 6. Почему значения хранятся как string + отдельный тип

В [`CdcField`](../../src/Shared/CdcField.cs) значение хранится как `object?`, но фактически все значения из pgoutput приводятся к `string`:

```csharp
result[column.ColumnName] = new CdcField
{
    Value = value.Kind == WalValueKind.Null ? null : value.Text,  // string или null
    Type = ResolveTypeName(column.DataTypeId)                     // "integer", "text", "numeric" и т.д.
};
```

**Причины такого решения:**

1. **Универсальность** — JSON не имеет нативных типов для `numeric`, `timestamp with time zone`, `jsonb` и других PostgreSQL-типов. Хранение всего как `string` гарантирует, что ни один тип не потеряется при сериализации.

2. **Downstream сервисы сами решают, как парсить** — [`KafkaDbSinkRouter`](../architecture/kafka-db-sink-router.md) и [`RelationsLookup`](../architecture/relations-lookup.md) используют поле `Type` для определения, как конвертировать значение обратно в нужный .NET-тип. Например, `RelationsLookup` использует `NpgsqlDbType` на основе `Type` для параметризации SQL-запросов.

3. **Обратная совместимость** — если в будущем добавится новый тип PostgreSQL, не нужно менять формат сообщения — достаточно добавить OID в словарь `WalRowMapper.PgTypeNames`.

4. **Простота отладки** — в JSON-логах все значения читаемы как строки.

**Альтернатива (Debezium-подход):** Debezium конвертирует каждый тип PostgreSQL в соответствующий JSON-тип (числа как числа, булевы как булевы). Это приводит к потере точности для `numeric` и проблемам с `timestamp`. Кастомный формат с `value` + `type` решает эти проблемы.

---

## 7. REPLICA IDENTITY и его влияние

`REPLICA IDENTITY` — настройка PostgreSQL, которая определяет, какая информация записывается в WAL для старых строк (при UPDATE и DELETE).

### Типы REPLICA IDENTITY

| Значение | Описание | UPDATE OldRow | DELETE данные |
|----------|----------|:------------:|:-------------:|
| `default` (PK) | Используется первичный ключ | ❌ | ✅ (только PK) |
| `full` | Все колонки | ✅ | ✅ (все колонки) |
| `index` | Указанный индекс | ❌ | ✅ (только колонки индекса) |
| `nothing` | Ничего | ❌ | ❌ |

### Что используется в проекте

В проекте для всех таблиц используется **`default` (PK)**:

```sql
-- Проверка REPLICA IDENTITY таблиц
SELECT relreplident FROM pg_class WHERE relname = 'contracts';
-- 'd' = default (PK)
```

**Почему default, а не full:**

1. **Производительность** — `REPLICA IDENTITY FULL` записывает в WAL все колонки для каждой UPDATE/DELETE операции, что увеличивает объём WAL в 2-3 раза.
2. **Достаточность ключа** — для downstream сервисов (`AggregateEventPublisher`, `KafkaDbSinkRouter`) достаточно знать, какая строка изменилась (ключ), чтобы выполнить соответствующую операцию.
3. **Before-данные не критичны** — в текущей архитектуре `Before` используется только для аудита. Если потребуется полная картина изменений, можно переключить конкретную таблицу на `FULL`.

**Следствия:**
- При UPDATE `OldRow` недоступен (кроме `FullUpdateMessage`, который не приходит при `default`)
- При DELETE приходит `KeyDeleteMessage` с ключом, а не `FullDeleteMessage` с полной строкой
- Ключ извлекается из `KeyDeleteMessage.Key` через итерацию по `ReplicationTuple` и `WalRowMapper.BuildKey`
- При `DeleteMessage` без данных (REPLICA IDENTITY = NOTHING) сообщение пропускается с warning-логом

---

## 8. Маппинг OID → имя типа PostgreSQL

Словарь [`WalRowMapper.PgTypeNames`](../../src/PrimeCdcRouter/Services/WAL/WalRowMapper.cs) (строки 43-60) содержит маппинг OID (Object Identifier) в человекочитаемые имена типов PostgreSQL:

```csharp
public static readonly IReadOnlyDictionary<uint, string> PgTypeNames = new Dictionary<uint, string>
{
    { 16, "boolean" },
    { 17, "bytea" },
    { 20, "bigint" },
    { 21, "smallint" },
    { 23, "integer" },
    { 25, "text" },
    { 700, "real" },
    { 701, "double precision" },
    { 1043, "character varying" },
    { 1082, "date" },
    { 1114, "timestamp without time zone" },
    { 1184, "timestamp with time zone" },
    { 1700, "numeric" },
    { 3802, "jsonb" },
    { 114, "json" },
};
```

**Назначение:**
- OID приходит в `RelationColumn.DataTypeId` от pgoutput
- `ResolveTypeName` возвращает человекочитаемое имя типа, которое передаётся в `CdcField.Type`
- Downstream сервисы используют `Type` для корректной обработки (например, `RelationsLookup.ResolveNpgsqlDbType`, `IntegrationRepository.ConvertFieldValue`)

**Почему не все OID:**
- Словарь содержит только те типы, которые реально используются в таблицах домена `prime`
- При появлении нового типа OID будет записан как `"unknown-oid-{OID}"` — это сигнал для разработчика добавить маппинг

---

## 9. PostgresTimestampParser

pgoutput возвращает timestamp в нестандартном формате:

```
"2026-06-01 16:05:00.123456+03"
```

Вместо ISO 8601:
```
"2026-06-01T16:05:00.123456+03:00"
```

[`PostgresTimestampParser`](../../src/Shared/PostgresTimestampParser.cs) решает две задачи:

1. **Замена пробела на T** — `"2026-06-01 16:05:00"` → `"2026-06-01T16:05:00"`
2. **Нормализация timezone offset** — `"+03"` → `"+03:00"`, `"+0300"` → `"+03:00"`

Используется в `KafkaDbSinkRouter` (`IntegrationRepository.ConvertFieldValue`) и `RelationsLookup` (`ConvertToNativeType`) для парсинга timestamp-значений перед записью в MSSQL или использованием в SQL-запросах.

---

## 10. CdcFieldJsonConverter

[`CdcFieldJsonConverter`](../../src/Shared/CdcFieldJsonConverter.cs) — кастомный JSON-конвертер для `System.Text.Json`, который обеспечивает нативную сериализацию значений и подключён через `[JsonConverter(typeof(CdcFieldJsonConverter))]` на [`CdcField`](../../src/Shared/CdcField.cs).

**Проблема:** Без кастомного конвертера `object? Value` сериализуется как `{}` (пустой объект), потому что `System.Text.Json` не знает, как сериализовать `object`.

**Решение:** Конвертер проверяет реальный тип значения и пишет его в соответствующем JSON-формате:

| .NET тип | JSON |
|----------|------|
| `null` | `null` |
| `string` | `"value"` |
| `int`, `long`, `short`, `byte` | `123` |
| `float`, `double`, `decimal` | `123.45` |
| `bool` | `true` / `false` |
| `JsonElement` | копируется как есть (для jsonb/массивов) |

При чтении `value` превращается в `string`, `long`, `double`, `bool`, `null` или `JsonElement` (объекты/массивы); неизвестные свойства пропускаются; если токен не является объектом — возвращается `null`.

**Результат:**
```json
{
  "value": "2026-06-01 16:05:00.123456+03",
  "type": "timestamp with time zone"
}
```

---

## 11. Поток обработки сообщения (пошагово)

```
1. PostgreSQL COMMIT → WAL запись
2. pgoutput декодирует WAL → бинарное сообщение
3. Npgsql десериализует → типизированное C# сообщение
4. WalReader.ProcessMessageAsync → switch по типу
5. RelationMessage → кэширование в _relationCache
6. InsertMessage/UpdateMessage/DeleteMessage:
   a. Извлечение RelationMessage из кэша (если нет — warning и return)
   b. Разрешение маппинга (MappingResolver.Resolve)
   c. Чтение кортежа (ReadValueAsync) и маппинг (WalRowMapper.BuildRow / BuildKey)
   d. Создание CdcMessage
   e. Публикация в Kafka (KafkaPublisher.PublishAsync)
7. SetReplicationStatus(msg.WalStart) — подтверждение начала обработанного сообщения
```

---

## 12. Сравнение с Debezium

| Аспект | Debezium + wal2json | Кастомный Npgsql + pgoutput |
|--------|:------------------:|:--------------------------:|
| Зависимости | Debezium, Kafka Connect, wal2json | Npgsql.Replication (один NuGet) |
| Сложность | Высокая (отдельный кластер Connect) | Низкая (встроено в сервис) |
| Формат сообщений | Сложный, много вложенности | Простой CdcMessage |
| Типы данных | Потеря точности (numeric → string) | Сохранение типа + значения |
| Контроль | Чёрный ящик | Полный контроль над кодом |
| Производительность | Накладные расходы на JSON | Бинарный протокол |

**Почему не Debezium:**
- Проект не требует сложной схемы эволюции и управления схемами (Schema Registry)
- Один домен (prime) — нет необходимости в маршрутизации между разными БД
- Кастомный формат `CdcMessage` проще и легче для downstream сервисов
- Полный контроль над обработкой ошибок и логированием

---

## 13. Ссылки

- [Npgsql Replication Documentation](https://www.npgsql.org/doc/replication.html)
- [PostgreSQL Logical Replication](https://www.postgresql.org/docs/current/logical-replication.html)
- [pgoutput plugin](https://www.postgresql.org/docs/current/protocol-logical-replication.html)
- [WalReader.cs — основной код обработки](../../src/PrimeCdcRouter/Services/WAL/WalReader.cs)
- [WalRowMapper.cs — чистый маппинг кортежей pgoutput](../../src/PrimeCdcRouter/Services/WAL/WalRowMapper.cs)
- [CdcMessage — формат сообщения](../../src/Shared/CdcMessage.cs)
- [CdcField — значение с типом](../../src/Shared/CdcField.cs)
- [CdcFieldJsonConverter — кастомный JSON-конвертер](../../src/Shared/CdcFieldJsonConverter.cs)
- [PostgresTimestampParser — парсинг timestamp](../../src/Shared/PostgresTimestampParser.cs)
- [MappingResolver — разрешение маппинга](../../src/PrimeCdcRouter/Mapping/MappingResolver.cs)
- [prime.mapping.yaml — конфигурация маппинга](../../src/PrimeCdcRouter/Mapping/prime.mapping.yaml)
- [prime-db-commands.md — команды для проверки](../operations/prime-db-commands.md)
