# Relations Lookup — Поиск contract_id через SQL JOIN'ы

## Обзор

`RelationsLookup` — сервис, который находит `contract_id` для любой CDC-записи, выполняя **один SQL-запрос с JOIN'ами** к базе данных.

## Архитектура

```
CDC-сообщение (payments, payment_id=123)
         │
         ▼
┌─────────────────────────┐
│   RelationsLookup       │
│   (appsettings.yaml)    │
│                         │
│   relations:            │
│     payments:           │
│       joins: [...]      │
│       contract_id_col:  │
│       pk_column:        │
└─────────────────────────┘
         │
         ▼
┌─────────────────────────┐
│   SQL Query Builder     │
│                         │
│   SELECT a.contract_id  │
│   FROM prime.payments   │
│   JOIN prime.accounts a │
│   WHERE p.payment_id=@id│
└─────────────────────────┘
         │
         ▼
┌─────────────────────────┐
│   Npgsql Execution      │
│   → contract_id = 98765 │
└─────────────────────────┘
```

## Конфигурация

Конфигурация задаётся в [`appsettings.yaml`](src/AggregateEventPublisher/appsettings.yaml):

```yaml
connection_string: "Host=localhost;Port=5433;Database=prime_db;Username=prime_user;Password=prime_pass"
schema: "prime"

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

### Поля конфигурации

| Поле | Описание |
|------|----------|
| `contract_id_column` | Целевая колонка, содержащая contract_id (маппится в `TargetColumn`) |
| `pk_column` | Первичный ключ исходной таблицы |
| `joins` | Список JOIN'ов для построения запроса |

### Поля JOIN

| Поле | Описание |
|------|----------|
| `table` | Имя таблицы для JOIN |
| `alias` | Алиас таблицы (опционально) |
| `on` | Условие JOIN |
| `where` | Условие WHERE с плейсхолдером `{id}` |

## Примеры конфигурации

### Прямой запрос (contracts)

```yaml
contracts:
  contract_id_column: "contract_id"
  pk_column: "contract_id"
```

Генерируемый SQL:
```sql
SELECT prime.contract_id FROM prime.contracts WHERE prime.contracts.contract_id = @id
```

### Один JOIN (payments → accounts)

```yaml
payments:
  contract_id_column: "contract_id"
  pk_column: "payment_id"
  joins:
    - table: "accounts"
      alias: "a"
      on: "a.account_id = payments.account_id"
      where: "payments.payment_id = {id}"
```

Генерируемый SQL:
```sql
SELECT prime.contract_id 
FROM prime.payments
JOIN prime.accounts AS a ON a.account_id = payments.account_id
WHERE payments.payment_id = @id
```

## Параметризация SQL

SQL-запросы используют **параметризованные команды** Npgsql. Плейсхолдер `{id}` в YAML-конфигурации заменяется на именованный параметр `@id`:

```yaml
where: "payments.payment_id = {id}"  # → WHERE payments.payment_id = @id
```

Значение PK передаётся через `NpgsqlCommand.Parameters.AddWithValue("@id", dbType, value)` с явным указанием `NpgsqlDbType` на основе типа колонки из `CdcField.Type`, что предотвращает SQL-инъекции и обеспечивает корректную передачу типов.

## Логика BuildSql

Метод [`BuildSql`](src/AggregateEventPublisher/RelationJoin.cs:202) строит SQL-запрос по следующей логике:

1. **Без JOIN'ов** — простой SELECT с WHERE по PK:
   ```sql
   SELECT prime.contract_id FROM prime.contracts WHERE prime.contracts.contract_id = @id
   ```

2. **С JOIN'ами** — FROM из исходной таблицы, JOIN'ы добавляются последовательно:
   - WHERE берётся из последнего JOIN, у которого есть `Where`
   - Если ни у одного JOIN нет `Where` — WHERE формируется из `On` первого JOIN с заменой `{id}` → `@id`
   ```sql
   SELECT prime.contract_id FROM prime.payments
   JOIN prime.accounts AS a ON a.account_id = payments.account_id
   WHERE payments.payment_id = @id
   ```

## Разрешение имён колонок

Метод [`ResolveCondition`](src/AggregateEventPublisher/RelationJoin.cs:255) заменяет плейсхолдер `{id}` на `@id` в условиях ON/WHERE.

## Код

### RelationsLookup

[`RelationsLookup`](src/AggregateEventPublisher/RelationJoin.cs) — полный исходный код сервиса.

Ключевые методы:
- [`LookupIdAsync`](src/AggregateEventPublisher/RelationJoin.cs:68) — точка входа, `virtual` для тестирования
- [`BuildSql`](src/AggregateEventPublisher/RelationJoin.cs:202) — построение SQL из конфигурации
- [`ResolveNpgsqlDbType`](src/AggregateEventPublisher/RelationJoin.cs:147) — определение NpgsqlDbType по типу PostgreSQL
- [`ConvertToNativeType`](src/AggregateEventPublisher/RelationJoin.cs:162) — конвертация string в нативный .NET тип

### IRelationsLookup

[`IRelationsLookup`](src/AggregateEventPublisher/IRelationsLookup.cs) — интерфейс сервиса.
