# CDC Message Format

## Обзор

PrimeCdcRouter использует **кастомный формат CDC-сообщений**, разработанный специально для архитектуры с единой Integration Database.

Сообщение сериализуется в JSON (camelCase) и состоит из метаданных события и строк `key` / `before` / `after`, где каждое значение колонки — объект [`CdcField`](../../src/Shared/CdcField.cs) с полями `value` и `type`.

## Формат сообщения

```json
{
  "product": "prime",
  "entity": "payments",
  "op": "INSERT",
  "key": {
    "payment_id": { "value": "123", "type": "bigint" }
  },
  "before": null,
  "after": {
    "payment_id": { "value": "123", "type": "bigint" },
    "account_id": { "value": "45", "type": "bigint" },
    "external_ref": { "value": "REF-001", "type": "character varying" },
    "amount": { "value": "1000.00", "type": "numeric" },
    "received_at": { "value": "2026-06-01 16:05:00.123456+03", "type": "timestamp with time zone" }
  },
  "ts_ms": 1715012345678
}
```

## Поля сообщения

| Поле | Тип | Описание | Источник |
|------|-----|----------|----------|
| `product` | string | Идентификатор домена (схема PostgreSQL) | `RelationMessage.Namespace` |
| `entity` | string | Логическое имя сущности (имя таблицы) | `RelationMessage.RelationName` |
| `op` | string | Тип операции: `INSERT`, `UPDATE`, `DELETE` | WAL |
| `key` | object | Бизнес-ключ записи: `имя_колонки → CdcField` | YAML-маппинг (`key`) |
| `before` | object \| null | Состояние до изменения: `имя_колонки → CdcField` | WAL (`OldRow` для `FullUpdateMessage`/`FullDeleteMessage`), иначе `null` |
| `after` | object \| null | Состояние после изменения: `имя_колонки → CdcField` | WAL (`NewRow`), для `DELETE` — `null` |
| `ts_ms` | number | Временная метка (Unix ms, UTC) | Генерируется роутером |

> **Важно:** в C# у `CdcMessage` свойство называется `Entity`. Свойство `Table` оставлено как `[JsonIgnore]`-алиас на `Entity` для удобства существующего кода и **в JSON не сериализуется**. В JSON всегда используется поле `entity`.

## CdcField: значение + тип

```json
{ "value": "1000.00", "type": "numeric" }
```

| Поле | Описание |
|------|----------|
| `value` | Значение колонки. Из pgoutput приходит как `string` или `null`; после десериализации может быть `string`, `long`, `double`, `bool`, `null` или `JsonElement` (для `jsonb`/`json`) |
| `type` | Имя типа PostgreSQL, полученное из OID колонки в `RelationMessage` (например, `bigint`, `numeric`, `text`, `character varying`, `timestamp with time zone`, `jsonb`) |

### Маппинг OID → имя типа

Выполняется в [`WalRowMapper`](../../src/PrimeCdcRouter/Services/WAL/WalRowMapper.cs):

| OID | Имя типа | Примечание |
|-----|----------|-----------|
| 16 | `boolean` | |
| 17 | `bytea` | |
| 20 | `bigint` | |
| 21 | `smallint` | |
| 23 | `integer` | |
| 25 | `text` | |
| 114 | `json` | |
| 700 | `real` | |
| 701 | `double precision` | |
| 1043 | `character varying` | |
| 1082 | `date` | |
| 1114 | `timestamp without time zone` | |
| 1184 | `timestamp with time zone` | формат pgoutput: `2026-06-01 16:05:00.123456+03` |
| 1700 | `numeric` | |
| 3802 | `jsonb` | |

Для неизвестного OID тип записывается как `unknown-oid-{OID}` — это сигнал добавить маппинг.

### NULL, TOAST и exclude

- **SQL NULL** → поле присутствует в JSON как `{"value": null, "type": "<тип>"}`
- **Unchanged TOAST** (`IsUnchangedToastedValue`) → колонка в сообщение не попадает (значение не изменилось с предыдущей версии строки)
- **Колонки из `exclude`** (YAML-маппинг) → в `after`/`before` не попадают
- **`key`** строится только из колонок, перечисленных в `key` маппинга; NULL и unchanged TOAST в ключ не попадают

### JSON-конвертер

[`CdcFieldJsonConverter`](../../src/Shared/CdcFieldJsonConverter.cs) (подключён через `[JsonConverter(typeof(CdcFieldJsonConverter))]` на `CdcField`) отвечает за:

- запись: `{"value": ..., "type": "..."}` (значения `null`, `string`, целых, `float`/`double`/`decimal`, `bool`, `JsonElement` пишутся нативно)
- чтение: `value` превращается в `string`, `long`, `double`, `bool`, `null` или `JsonElement` (объекты/массивы, например `jsonb`); неизвестные свойства пропускаются

`column_types` в формате **отсутствует**: тип хранится рядом со значением в каждом `CdcField`.

## Использование `type` в downstream-сервисах

Поскольку pgoutput передаёт значения как строки, потребители используют `CdcField.Type` для точной конвертации:

- **RelationsLookup** ([`RelationJoin.cs`](../../src/AggregateEventPublisher/RelationJoin.cs)): `ResolveNpgsqlDbType` определяет `NpgsqlDbType` по имени типа, `ConvertToNativeType` приводит строку к нативному .NET-типу для параметра `@id`.
- **KafkaDbSinkRouter** ([`IntegrationRepository.cs`](../../src/KafkaDbSinkRouter/Repositories/IntegrationRepository.cs)): `ConvertFieldValue` конвертирует `boolean` (`t`/`true`/`1`/`y`/`yes`), `bytea` (`\x...`), целые и дробные числа, а также `timestamp`/`date` через [`PostgresTimestampParser`](../../src/Shared/PostgresTimestampParser.cs). Если тип не распознан или значение не парсится — возвращается исходная строка.

Это надёжнее эвристик по формату строки: например, артикул `"2026-01-01-AB"` никогда не будет ошибочно интерпретирован как дата, потому что его `type` — `text`/`character varying`, а не `date`.

## Почему не Debezium?

Мы рассмотрели стандарт Debezium, но выбрали кастомный формат по следующим причинам:

### Минусы Debezium для нашей архитектуры

1. **Избыточность** — schema/payload обёртка дублирует метаданные
2. **Сложность парсинга** — consumer'ам нужно обрабатывать вложенную структуру
3. **Однобуквенные коды операций** — `c/u/d/r` менее читаемы, чем `INSERT/UPDATE/DELETE`
4. **Лишние поля** — `source.version`, `source.connector`, `snapshot` не нужны для нашей задачи

### Плюсы кастомного формата

1. **Компактность** — только необходимые поля
2. **Читаемость** — `INSERT` понятнее, чем `c`
3. **Явная доменная модель** — `product` выражает DDD-концепции

## Поля, не связанные с БД

Поля `product` и `entity` **не являются колонками в базе данных**:

- **`product`** — концепция домена. Определяется тем, какой роутер обрабатывает изменения (PrimeCdcRouter → `"prime"`).
- **`entity`** — логическое имя из YAML-маппинга. Может не совпадать с именем таблицы.

Эти поля нужны для:

1. **Маршрутизации** — consumer понимает, из какого домена пришло событие
2. **Абстракции** — внешние системы работают с `entity`, а не с именами таблиц
3. **Фильтрации** — можно подписаться только на определённые домены или сущности

## Kafka-топики

| Топик | Назначение |
|-------|------------|
| `prime.cdc` | CDC-события продуктового домена Prime |
| `contract.events` | События агрегатов для внешних систем (JSON в camelCase) |
| `prime.cdc.dlq` | Dead Letter Queue для необработанных сообщений |

## Сериализация

Сообщения сериализуются в JSON с использованием `System.Text.Json` (camelCase):

```csharp
// CdcSerializer.cs
private static readonly JsonSerializerOptions JsonOptions = new()
{
    PropertyNamingPolicy = JsonNamingPolicy.CamelCase,
    WriteIndented = false
};
```

Ключ Kafka-сообщения строится из `key` как `колонка=значение` через запятую (например, `contract_id=123`); если ключ пуст — пустая строка.

## Примеры сообщений

### INSERT

```json
{
  "product": "prime",
  "entity": "contracts",
  "op": "INSERT",
  "key": {
    "contract_id": { "value": "1", "type": "bigint" }
  },
  "before": null,
  "after": {
    "contract_id": { "value": "1", "type": "bigint" },
    "product_code": { "value": "Prime.Family", "type": "character varying" },
    "participant_id": { "value": "100", "type": "bigint" },
    "status": { "value": "active", "type": "character varying" },
    "created_at": { "value": "2026-06-01 16:05:00.123456+03", "type": "timestamp with time zone" }
  },
  "ts_ms": 1715012345678
}
```

### UPDATE

При `REPLICA IDENTITY = default` (PK) `before` будет `null`; при `FULL` — заполнен полной строкой:

```json
{
  "product": "prime",
  "entity": "payments",
  "op": "UPDATE",
  "key": {
    "payment_id": { "value": "5", "type": "bigint" }
  },
  "before": {
    "payment_id": { "value": "5", "type": "bigint" },
    "account_id": { "value": "3", "type": "bigint" },
    "amount": { "value": "100.00", "type": "numeric" }
  },
  "after": {
    "payment_id": { "value": "5", "type": "bigint" },
    "account_id": { "value": "3", "type": "bigint" },
    "amount": { "value": "100.50", "type": "numeric" }
  },
  "ts_ms": 1715012345678
}
```

### DELETE

При `REPLICA IDENTITY = default` приходит `KeyDeleteMessage`: `key` содержит ключевые колонки, `before` = `null`, `after` = `null`:

```json
{
  "product": "prime",
  "entity": "contracts",
  "op": "DELETE",
  "key": {
    "contract_id": { "value": "42", "type": "bigint" }
  },
  "before": null,
  "after": null,
  "ts_ms": 1715012345678
}
```

При `FULL` приходит `FullDeleteMessage`: `before` содержит полную строку, `key` извлекается из неё.
