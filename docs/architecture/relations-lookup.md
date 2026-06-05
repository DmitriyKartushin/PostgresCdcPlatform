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
│   SELECT o.contract_id  │
│   FROM prime.operations │
│   JOIN prime.payments   │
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

Каждый домен имеет свой `appsettings.yaml`:

```yaml
connection_string: "Host=localhost;Port=5433;Database=prime_db;Username=prime_user;Password=prime_pass"
schema: "prime"

relations:
  payments:
    contract_id_column: "contract_id"
    pk_column: "payment_id"
    joins:
      - table: "operations"
        alias: "o"
        on: "o.operation_id = payments.operation_id"
        where: "payments.payment_id = {id}"
```

### Поля конфигурации

| Поле | Описание |
|------|----------|
| `connection_string` | Строка подключения к доменной БД |
| `schema` | Схема PostgreSQL (prime, flex, legacy) |
| `contract_id_column` | Колонка, содержащая contract_id в результате |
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
  joins:
    - table: "contracts"
      on: "contracts.contract_id = {id}"
```

Генерируемый SQL:
```sql
SELECT contract_id FROM prime.contracts WHERE contracts.contract_id = @id
```

### Один JOIN (payments → operations)

```yaml
payments:
  contract_id_column: "contract_id"
  pk_column: "payment_id"
  joins:
    - table: "operations"
      alias: "o"
      on: "o.operation_id = payments.operation_id"
      where: "payments.payment_id = {id}"
```

Генерируемый SQL:
```sql
SELECT o.contract_id 
FROM prime.operations AS o
JOIN prime.payments ON o.operation_id = payments.operation_id
WHERE payments.payment_id = @id
```

### Два JOIN'а (payment_statuses → payments → operations)

```yaml
payment_statuses:
  contract_id_column: "contract_id"
  pk_column: "status_id"
  joins:
    - table: "payments"
      alias: "p"
      on: "p.payment_id = payment_statuses.payment_id"
    - table: "operations"
      alias: "o"
      on: "o.operation_id = p.operation_id"
      where: "payment_statuses.status_id = {id}"
```

Генерируемый SQL:
```sql
SELECT o.contract_id 
FROM prime.payments AS p
JOIN prime.operations AS o ON o.operation_id = p.operation_id
WHERE payment_statuses.status_id = @id
```

### Три JOIN'а (beneficiaries → participants → contracts)

```yaml
beneficiaries:
  contract_id_column: "contract_id"
  pk_column: "beneficiary_id"
  joins:
    - table: "participants"
      alias: "p"
      on: "p.participant_id = beneficiaries.participant_id"
    - table: "contracts"
      alias: "c"
      on: "c.participant_id = p.participant_id"
      where: "beneficiaries.beneficiary_id = {id}"
```

Генерируемый SQL:
```sql
SELECT c.contract_id 
FROM prime.participants AS p
JOIN prime.contracts AS c ON c.participant_id = p.participant_id
WHERE beneficiaries.beneficiary_id = @id
```

## Развёртывание

Каждый домен — отдельный экземпляр `AggregateEventPublisher`:

| Домен | Schema | Port | Connection String |
|-------|--------|------|-------------------|
| Prime | prime | 5433 | `Host=localhost;Port=5433;Database=prime_db` |
| Flex | flex | 5434 | `Host=localhost;Port=5434;Database=flex_db` |
| Legacy | legacy | 5435 | `Host=localhost;Port=5435;Database=legacy_db` |

Каждый экземпляр:
1. Слушает свой набор топиков (`prime.cdc`, `flex.cdc`, `legacy.cdc`)
2. Подключается к своей базе данных
3. Использует свою схему для SQL-запросов

## Поток данных

```
┌─────────────┐     ┌──────────────────┐     ┌─────────────────┐
│  Kafka      │────▶│  CdcConsumer     │────▶│  RelationsLookup│
│  prime.cdc  │     │  Service         │     │  (SQL + JOIN)   │
└─────────────┘     └──────────────────┘     └─────────────────┘
                                                     │
                                                     ▼
                                              ┌─────────────────┐
                                              │  PostgreSQL     │
                                              │  prime_db       │
                                              └─────────────────┘
                                                     │
                                                     ▼
                                              ┌─────────────────┐
                                              │  EventPublisher │
                                              │  → contract.events
                                              └─────────────────┘
```
В
## Параметризация SQL

SQL-запросы используют **параметризованные команды** Npgsql. Плейсхолдер `{id}` в YAML-конфигурации заменяется на именованный параметр `@id`:

```yaml
where: "payments.payment_id = {id}"  # → WHERE payments.payment_id = @id
```

Значение PK передаётся через `NpgsqlCommand.Parameters.AddWithValue("@id", pkValue)`, что предотвращает SQL-инъекции.

## Логика BuildSql

Метод `BuildSql` строит SQL-запрос по следующей логике:

1. **Без JOIN'ов** — простой SELECT с WHERE по PK:
   ```sql
   SELECT prime.contract_id FROM prime.contracts WHERE prime.contracts.contract_id = @id
   ```

2. **С одним JOIN** — первый JOIN используется как FROM-таблица:
   - Если у JOIN есть `Where` — он используется как условие WHERE
   - Если `Where` нет — WHERE формируется из `On` с заменой `{id}` → `@id`
   ```sql
   SELECT prime.contract_id FROM prime.operations AS o
   WHERE prime.payments.payment_id = @id
   ```

3. **С несколькими JOIN'ами** — первый JOIN как FROM, остальные как JOIN-секции:
   - WHERE берётся из последнего JOIN, у которого есть `Where`
   - Если ни у одного JOIN нет `Where` — WHERE из `On` первого JOIN
   ```sql
   SELECT prime.contract_id FROM prime.participants AS p
   JOIN prime.contracts AS c ON c.participant_id = p.participant_id
   WHERE prime.beneficiaries.beneficiary_id = @id
   ```

## Разрешение имён колонок

Метод `ResolveCondition` автоматически добавляет schema к именам таблиц в условиях:

- `payments.payment_id` → `prime.payments.payment_id` (таблица > 2 символов)
- `o.contract_id` → `o.contract_id` (alias ≤ 2 символов — не добавляем schema)
- `{id}` → `{id}` (плейсхолдер не трогаем)

## Код

### RelationsLookup.cs

[`RelationsLookup.cs`](src/AggregateEventPublisher/RelationsLookup.cs) — полный исходный код сервиса.

Ключевые методы:
- `FindContractIdAsync` — точка входа, `virtual` для тестирования
- `BuildSql` — построение SQL из конфигурации
- `ResolveColumnName` — разрешение имени колонки со schema
- `ResolveCondition` — разрешение условия ON/WHERE со schema
