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
  "aggregate": {
    "type": "contract",
    "id": 98765
  },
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
| `aggregate` | object | Корневой агрегат | YAML-маппинг |
| `aggregate.type` | string | Тип агрегата | YAML-маппинг |
| `aggregate.id` | any | ID агрегата | WAL |
| `before` | object | Состояние до изменения | WAL |
| `after` | object | Состояние после изменения | WAL |
| `ts_ms` | number | Временная метка (Unix ms) | Генерируется роутером |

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
3. **Явная доменная модель** — `product` и `aggregate` выражают DDD-концепции
4. **Cross-Aggregate Reactions** — `aggregate.type` и `aggregate.id` позволяют найти связанный агрегат без дополнительных запросов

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
  "aggregate": { "type": "contract", "id": 1 },
  "before": null,
  "after": {
    "contract_id": 1,
    "product_code": "Prime.Family",
    "participant_id": 100,
    "status": "active"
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
  "aggregate": { "type": "contract", "id": 1 },
  "before": {
    "status_id": 5,
    "contract_id": 1,
    "status": "pending",
    "changed_at": "2024-01-01T10:00:00Z"
  },
  "after": {
    "status_id": 5,
    "contract_id": 1,
    "status": "active",
    "changed_at": "2024-01-02T15:30:00Z"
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
  "aggregate": { "type": "participant", "id": 100 },
  "before": {
    "beneficiary_id": 42,
    "participant_id": 100,
    "relation_type": "spouse"
  },
  "after": null,
  "ts_ms": 1715012345678
}
```
