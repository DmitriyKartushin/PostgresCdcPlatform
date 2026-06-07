# Логическая репликация PostgreSQL через Npgsql

> **Назначение:** Документ описывает, как проект PostgresCdcPlatform использует `Npgsql.Replication` для захвата изменений данных (CDC) из PostgreSQL через протокол логической репликации с плагином `pgoutput`.

---

## 1. Обзор

`PrimeCdcRouter` — единственный сервис в платформе, который напрямую работает с WAL PostgreSQL. Он подключается к базе `prime_db` через `LogicalReplicationConnection`, стартует репликацию из слота `prime_slot` с публикацией `prime_pub` и обрабатывает входящие сообщения от `pgoutput`.

Поток данных:

```
PostgreSQL WAL → pgoutput → Npgsql.Replication → WalReader → CdcMessage → Kafka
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
// WalReader.cs:39
_conn = new LogicalReplicationConnection(_connectionString);
await _conn.Open(cancellationToken);
```

**Особенности:**
- Требует права `REPLICATION` у пользователя PostgreSQL
- Использует отдельный WAL-сender процесс на стороне сервера
- Не поддерживает обычные SQL-запросы — только репликацию
- После `Open()` соединение готово к старту репликации

### 3.2 PgOutputReplicationSlot

[`PgOutputReplicationSlot`](https://www.npgsql.org/doc/replication.html#logical-replication) — представляет replication slot, созданный с плагином `pgoutput`. Слот должен быть предварительно создан в PostgreSQL:

```sql
SELECT pg_create_logical_replication_slot('prime_slot', 'pgoutput');
```

```csharp
// WalReader.cs:42
var slot = new PgOutputReplicationSlot(_replicationSettings.SlotName);
```

### 3.3 PgOutputReplicationOptions

Настройки для старта репликации:

```csharp
// WalReader.cs:43-45
var options = new PgOutputReplicationOptions(
    publicationName: _replicationSettings.PublicationName,
    protocolVersion: 1);
```

**Параметры:**
- `publicationName` — имя публикации (`prime_pub`), которая определяет набор таблиц для репликации
- `protocolVersion` — версия протокола pgoutput (1 — базовая, 2 — добавит stream mode и 2PC)

### 3.4 StartReplication

Главный метод, который запускает асинхронный цикл получения сообщений:

```csharp
// WalReader.cs:47-53
await foreach (var msg in _conn.StartReplication(slot, options, cancellationToken))
{
    _logger.LogDebug("WAL MSG: {Type}", msg.GetType().Name);
    await ProcessMessageAsync(msg, cancellationToken);
    _conn.SetReplicationStatus(msg.WalEnd);
}
```

**Важно:** `StartReplication` возвращает `IAsyncEnumerable<PgOutputReplicationMessage>`. Цикл работает до отмены `cancellationToken`. После обработки каждого сообщения необходимо вызвать `SetReplicationStatus()`, чтобы подтвердить обработку WAL-позиции.

---

## 4. Типы сообщений pgoutput

Все сообщения наследуются от базового класса [`PgOutputReplicationMessage`](https://www.npgsql.org/api/Npgsql.Replication.PgOutput.Messages.PgOutputReplicationMessage.html). Обработка происходит в [`ProcessMessageAsync`](src/PrimeCdcRouter/Services/WAL/WalReader.cs:56) через `switch` по типам.

### 4.1 RelationMessage

**Роль:** Содержит метаданные о таблице, которая будет изменяться. Приходит **перед** данными (Insert/Update/Delete) и кэшируется для последующего использования.

```csharp
// WalReader.cs:60-64
case RelationMessage rel:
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
- `DataTypeId` используется для определения типа PostgreSQL через словарь [`PgTypeNames`](src/PrimeCdcRouter/Services/WAL/WalReader.cs:236)
- `Columns` определяет порядок колонок в `ReplicationTuple`

**Кэширование:** RelationMessage приходит один раз на таблицу (при первом изменении после старта репликации) и кэшируется в `_relationCache` на всё время жизни соединения. Если схема таблицы меняется, PostgreSQL пришлёт новый RelationMessage с обновлёнными колонками.

### 4.2 InsertMessage

Сообщение о вставке новой строки.

```csharp
// WalReader.cs:84-110
private async Task HandleInsert(InsertMessage msg, CancellationToken ct)
{
    var rel = _relationCache[msg.Relation.RelationId];
    var after = await ExtractRowAsync(rel, msg.NewRow, ct, mapping.Exclude);
    // ... создание CdcMessage с Op = "INSERT"
}
```

**Поля:**
- `Relation` — ссылка на RelationMessage (содержит RelationId, Namespace, RelationName)
- `NewRow` — [`ReplicationTuple`](https://www.npgsql.org/api/Npgsql.Replication.PgOutput.ReplicationTuple.html) с новыми значениями строки

### 4.3 UpdateMessage

Сообщение об обновлении строки. Может быть трёх подтипов в зависимости от `REPLICA IDENTITY`:

```csharp
// WalReader.cs:112-147
private async Task HandleUpdate(UpdateMessage msg, CancellationToken ct)
{
    var after = await ExtractRowAsync(rel, msg.NewRow, ct, mapping.Exclude);

    Dictionary<string, CdcField>? before = null;
    if (msg is FullUpdateMessage fullMsg)
    {
        before = await ExtractRowAsync(rel, fullMsg.OldRow, ct, mapping.Exclude);
    }
    // ... создание CdcMessage с Op = "UPDATE"
}
```

**Подтипы UpdateMessage:**

| Тип | Условие | OldRow доступен? |
|-----|---------|-----------------|
| `UpdateMessage` (базовый) | REPLICA IDENTITY = default (PK) | ❌ |
| `FullUpdateMessage` | REPLICA IDENTITY = FULL | ✅ (все колонки) |
| `IndexUpdateMessage` | REPLICA IDENTITY = INDEX | ❌ |

**Поля:**
- `NewRow` — новые значения строки (всегда доступны)
- `OldRow` — старые значения (только в `FullUpdateMessage`)

### 4.4 DeleteMessage

Сообщение об удалении строки. Три подтипа:

```csharp
// WalReader.cs:149-220
private async Task HandleDelete(DeleteMessage msg, CancellationToken ct)
{
    switch (msg)
    {
        case FullDeleteMessage full:
            before = await ExtractRowAsync(rel, full.OldRow, ct, mapping.Exclude);
            key = ExtractKey(mapping, before);
            break;

        case KeyDeleteMessage keyMsg:
            before = null;
            key = ExtractKeyFromTuple(keyMsg.Key, rel, mapping);
            break;

        default:
            // Нет данных для ключа — пропускаем
            return;
    }
}
```

**Подтипы DeleteMessage:**

| Тип | Условие | Данные |
|-----|---------|--------|
| `FullDeleteMessage` | REPLICA IDENTITY = FULL | `OldRow` — полная строка до удаления |
| `KeyDeleteMessage` | REPLICA IDENTITY = default (PK) или INDEX | `Key` — только значения ключевых колонок |
| `DeleteMessage` (базовый) | REPLICA IDENTITY = NOTHING | Нет данных |

**Обработка `KeyDeleteMessage`:**

```csharp
// WalReader.cs:176-197
case KeyDeleteMessage keyMsg:
    before = null;
    key = new Dictionary<string, CdcField>();
    var keyIndex = 0;
    await foreach (var value in keyMsg.Key.WithCancellation(ct))
    {
        var col = rel.Columns[keyIndex];
        if (mapping.Key.Contains(col.ColumnName))
        {
            key[col.ColumnName] = new CdcField
            {
                Value = await value.Get<string?>(),
                Type = PgTypeNames.TryGetValue(col.DataTypeId, out var name) ? name : $"unknown-oid-{col.DataTypeId}"
            };
        }
        keyIndex++;
    }
    break;
```

`KeyDeleteMessage.Key` — это `ReplicationTuple`, который содержит значения только для ключевых колонок (порядок соответствует определению ключа в REPLICA IDENTITY). Код итерируется по `Key` и извлекает только те колонки, которые указаны в `mapping.Key`.

---

## 5. ReplicationTuple и ExtractRowAsync

[`ReplicationTuple`](https://www.npgsql.org/api/Npgsql.Replication.PgOutput.ReplicationTuple.html) — представляет строку данных из WAL. Это `IAsyncEnumerable<ReplicationValue>`, где каждый элемент — значение одной колонки.

```csharp
// WalReader.cs:255-291
private static async Task<Dictionary<string, CdcField>> ExtractRowAsync(
    RelationMessage rel,
    ReplicationTuple tuple,
    CancellationToken ct,
    List<string> excludeColumns)
{
    var result = new Dictionary<string, CdcField>();
    var index = 0;

    await foreach (var value in tuple.WithCancellation(ct))
    {
        var col = rel.Columns[index];

        if (excludeColumns.Contains(col.ColumnName))
        {
            index++;
            continue;
        }

        var typeName = PgTypeNames.TryGetValue(col.DataTypeId, out var name)
            ? name
            : $"unknown-oid-{col.DataTypeId}";

        result[col.ColumnName] = new CdcField
        {
            Value = await value.Get<string?>(),
            Type = typeName
        };

        index++;
    }

    return result;
}
```

**Ключевые моменты:**

1. **Порядок колонок** — `ReplicationTuple` итерируется в том же порядке, что и `rel.Columns`. Индекс `index` используется для сопоставления значения с именем колонки.

2. **`value.Get<string?>()`** — метод расширения Npgsql, который читает значение из бинарного потока и конвертирует в указанный тип. Все значения приводятся к `string` для унификации. Это упрощает сериализацию в JSON и обработку в downstream сервисах.

3. **Пропуск колонок** — колонки из `mapping.Exclude` пропускаются (не включаются в результат).

4. **Определение типа** — тип PostgreSQL определяется через OID колонки (`col.DataTypeId`) по словарю [`PgTypeNames`](src/PrimeCdcRouter/Services/WAL/WalReader.cs:236). Если OID неизвестен, тип записывается как `"unknown-oid-{OID}"`.

5. **ValueTask** — `value.Get<string?>()` возвращает `ValueTask<string?>`, который **обязательно** должен быть `await`'нут. Без `await` ValueTask сериализуется как объект со служебными свойствами.

---

## 6. Почему значения хранятся как string + отдельный тип

В [`CdcField`](src/Shared/CdcField.cs) значение хранится как `object?`, но фактически все значения из pgoutput приводятся к `string`:

```csharp
result[col.ColumnName] = new CdcField
{
    Value = await value.Get<string?>(),  // всегда string
    Type = typeName                       // "integer", "text", "numeric" и т.д.
};
```

**Причины такого решения:**

1. **Универсальность** — JSON не имеет нативных типов для `numeric`, `timestamp with time zone`, `jsonb` и других PostgreSQL-типов. Хранение всего как `string` гарантирует, что ни один тип не потеряется при сериализации.

2. **Downstream сервисы сами решают, как парсить** — [`KafkaDbSinkRouter`](docs/architecture/kafka-db-sink-router.md) и [`RelationsLookup`](docs/architecture/relations-lookup.md) используют поле `Type` для определения, как конвертировать значение обратно в нужный .NET-тип. Например, `RelationsLookup` использует `NpgsqlDbType` на основе `Type` для параметризации SQL-запросов.

3. **Обратная совместимость** — если в будущем добавится новый тип PostgreSQL, не нужно менять формат сообщения — достаточно добавить OID в словарь `PgTypeNames`.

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
- Ключ извлекается из `KeyDeleteMessage.Key` через итерацию по `ReplicationTuple`

---

## 8. Маппинг OID → имя типа PostgreSQL

Словарь [`PgTypeNames`](src/PrimeCdcRouter/Services/WAL/WalReader.cs:236) содержит маппинг OID (Object Identifier) в человекочитаемые имена типов PostgreSQL:

```csharp
private static readonly Dictionary<uint, string> PgTypeNames = new()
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
- Человекочитаемое имя типа передаётся в `CdcField.Type`
- Downstream сервисы используют `Type` для корректной обработки (например, `RelationsLookup.ResolveNpgsqlDbType`)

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

[`PostgresTimestampParser`](src/Shared/PostgresTimestampParser.cs) решает две задачи:

1. **Замена пробела на T** — `"2026-06-01 16:05:00"` → `"2026-06-01T16:05:00"`
2. **Нормализация timezone offset** — `"+03"` → `"+03:00"`, `"+0300"` → `"+03:00"`

Используется в `KafkaDbSinkRouter` и `RelationsLookup` для парсинга timestamp-значений перед записью в MSSQL или использованием в SQL-запросах.

---

## 10. CdcFieldJsonConverter

[`CdcFieldJsonConverter`](src/Shared/CdcFieldJsonConverter.cs) — кастомный JSON-конвертер для `System.Text.Json`, который обеспечивает нативную сериализацию значений.

**Проблема:** Без кастомного конвертера `object? Value` сериализуется как `{}` (пустой объект), потому что `System.Text.Json` не знает, как сериализовать `object`.

**Решение:** Конвертер проверяет реальный тип значения и пишет его в соответствующем JSON-формате:

| .NET тип | JSON |
|----------|------|
| `null` | `null` |
| `string` | `"value"` |
| `int`, `long` | `123` |
| `double`, `decimal` | `123.45` |
| `bool` | `true` / `false` |
| `JsonElement` | копируется как есть (для jsonb) |

**Результат:**
```json
{
  "value": "2026-06-01T16:05:00",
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
   a. Извлечение RelationMessage из кэша
   b. Разрешение маппинга (MappingResolver.Resolve)
   c. Извлечение данных (ExtractRowAsync / ExtractKey)
   d. Создание CdcMessage
   e. Публикация в Kafka (KafkaPublisher.PublishAsync)
7. SetReplicationStatus — подтверждение WAL-позиции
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
- [WalReader.cs — основной код обработки](src/PrimeCdcRouter/Services/WAL/WalReader.cs)
- [CdcMessage — формат сообщения](src/Shared/CdcMessage.cs)
- [CdcField — значение с типом](src/Shared/CdcField.cs)
- [CdcFieldJsonConverter — кастомный JSON-конвертер](src/Shared/CdcFieldJsonConverter.cs)
- [PostgresTimestampParser — парсинг timestamp](src/Shared/PostgresTimestampParser.cs)
- [MappingResolver — разрешение маппинга](src/PrimeCdcRouter/Mapping/MappingResolver.cs)
- [prime.mapping.yaml — конфигурация маппинга](src/PrimeCdcRouter/Mapping/prime.mapping.yaml)
- [prime-db-commands.md — команды для проверки](docs/operations/prime-db-commands.md)