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

## Код

### RelationsLookup.cs

```csharp
public class RelationsLookup
{
    public async Task<object?> FindContractIdAsync(
        string entity,
        Dictionary<string, object?> currentRow,
        CancellationToken cancellationToken = default)
    {
        // 1. Найти конфигурацию для таблицы
        // 2. Извлечь PK значение
        // 3. Построить SQL с JOIN'ами
        // 4. Выполнить запрос
        // 5. Вернуть contract_id
    }
}
```

### Построение SQL

```csharp
private string BuildSql(string entity, RelationEntry config, object pkValue)
{
    // SELECT {contract_id_column}
    // FROM {schema}.{first_join.table}
    // JOIN {schema}.{join.table} ON {join.on}
    // WHERE {join.where}
}
```
