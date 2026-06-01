# CDC Message Format

## Обзор

PrimeCdcRouter использует **кастомный формат CDC-сообщений**, разработанный специально для архитектуры с тремя независимыми доменами (Prime, Flex, Legacy) и единой Integration Database.

## Формат сообщения

```json
{
  "product": "prime",
  "entity": "payments",
  "op": "INSERT",
  "key": { "payment_id": 123 },
  "before": {
    "payment_id": 123,
    "amount": 1000.00,
    "status": "pending"
  },
  "after": {
    "payment_id": 123,
    "amount": 1000.00,
    "status": "completed"
  },
  "column_types": {
    "payment_id": "integer",
    "amount": "numeric",
    "status": "text",
    "created_at": "timestamp with time zone"
  },
  "ts_ms": 1715012345678
}
```

## Поля сообщения

| Поле | Тип | Описание | Источник |
|------|-----|----------|----------|
| `product` | string | Идентификатор домена | Определяется роутером |
| `entity` | string | Логическое имя сущности | YAML-маппинг |
| `op` | string | Тип операции: `INSERT`, `UPDATE`, `DELETE` | WAL |
| `key` | object | Бизнес-ключ записи | YAML-маппинг |
| `before` | object | Состояние до изменения | WAL |
| `after` | object | Состояние после изменения | WAL |
| `column_types` | object | Маппинг имён колонок → типы PostgreSQL | WAL (RelationMessage) |
| `ts_ms` | number | Временная метка (Unix ms) | Генерируется роутером |

## Поле column_types

Поле `column_types` содержит маппинг имён колонок на их типы PostgreSQL, полученные из `RelationMessage` pgoutput.

### Назначение

KafkaDbSinkRouter использует `column_types` для точного определения, какие колонки содержат datetime-значения. Это необходимо, потому что pgoutput передаёт **все значения как строки**, а Dapper (MSSQL) требует явного типа `DateTime` для параметров `DATETIME2`, `DATE` и т.д.

Без `column_types` пришлось бы использовать эвристики (проверять формат строки), что ненадёжно — например, артикул `"2026-01-01-AB"` ошибочно интерпретировался бы как дата.

### Источник данных

Типы колонок заполняются в [`WalReader.ExtractRowAsync`](src/PrimeCdcRouter/Services/WAL/WalReader.cs:202) из `RelationMessage.Columns[i].DataTypeId` (OID PostgreSQL):

| OID | Имя типа | DateTime? |
|-----|----------|-----------|
| 16 | `boolean` | Нет |
| 20 | `bigint` | Нет |
| 23 | `integer` | Нет |
| 25 | `text` | Нет |
| 1043 | `character varying` | Нет |
| 1082 | `date` | **Да** |
| 1114 | `timestamp without time zone` | **Да** |
| 1184 | `timestamp with time zone` | **Да** |
| 1700 | `numeric` | Нет |
| 3802 | `jsonb` | Нет |

### Использование в KafkaDbSinkRouter

В [`IntegrationRepository.ConvertJsonString`](src/KafkaDbSinkRouter/Repositories/IntegrationRepository.cs:176):

1. Проверяется `column_types.TryGetValue(column, out var pgType)`
2. Если тип найден и является datetime (`timestamp with time zone`, `timestamp without time zone`, `date`) — строка парсится в `DateTime`
3. Парсинг использует [`TryParsePostgresTimestamp`](src/KafkaDbSinkRouter/Repositories/IntegrationRepository.cs:215) с форматами pgoutput и `DateTimeStyles.AdjustToUniversal`
4. Если парсинг не удался — возвращается исходная строка с warning-логированием

### Обратная совместимость

Поле `column_types` опционально (`Dictionary<string, string>?`). Если сообщение не содержит `column_types` (например, от старой версии роутера), KafkaDbSinkRouter обрабатывает все значения как строки без datetime-конвертации.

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

Каждый домен публикует в свой топик:

| Домен | Топик |
|-------|-------|
| Prime | `prime.cdc` |
| Flex | `flex.cdc` |
| Legacy | `legacy.cdc` |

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

## Примеры сообщений

### INSERT
```json
{
  "product": "prime",
  "entity": "contracts",
  "op": "INSERT",
  "key": { "contract_id": 1 },
  "before": null,
  "after": {
    "contract_id": 1,
    "product_code": "Prime.Family",
    "participant_id": 100,
    "status": "active",
    "created_at": "2026-06-01 16:05:00.123456+03"
  },
  "column_types": {
    "contract_id": "integer",
    "product_code": "character varying",
    "participant_id": "integer",
    "status": "text",
    "created_at": "timestamp with time zone"
  },
  "ts_ms": 1715012345678
}
```

### UPDATE
```json
{
  "product": "prime",
  "entity": "contract_statuses",
  "op": "UPDATE",
  "key": { "status_id": 5 },
  "before": {
    "status_id": 5,
    "contract_id": 1,
    "status": "pending",
    "changed_at": "2026-05-01 10:00:00+03"
  },
  "after": {
    "status_id": 5,
    "contract_id": 1,
    "status": "active",
    "changed_at": "2026-06-01 15:30:00+03"
  },
  "column_types": {
    "status_id": "integer",
    "contract_id": "integer",
    "status": "text",
    "changed_at": "timestamp with time zone"
  },
  "ts_ms": 1715012345678
}
```

### DELETE
```json
{
  "product": "prime",
  "entity": "beneficiaries",
  "op": "DELETE",
  "key": { "beneficiary_id": 42 },
  "before": {
    "beneficiary_id": 42,
    "participant_id": 100,
    "relation_type": "spouse"
  },
  "after": null,
  "column_types": {
    "beneficiary_id": "integer",
    "participant_id": "integer",
    "relation_type": "text"
  },
  "ts_ms": 1715012345678
}
```
