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
│       contract_id_column│
│       pk_column:        │
└─────────────────────────┘
         │
         ▼
┌─────────────────────────┐
│   SQL Query Builder     │
│                         │
│   SELECT contract_id    │
│   FROM prime.payments   │
│   JOIN prime.accounts a │
│   WHERE payments.payment_id = @id │
└─────────────────────────┘
         │
         ▼
┌─────────────────────────┐
│   Npgsql Execution      │
│   → contract_id = 98765 │
└─────────────────────────┘
```

## Конфигурация

Конфигурация задаётся в [`appsettings.yaml`](../../src/AggregateEventPublisher/appsettings.yaml):

```yaml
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

| Поле | Свойство C# | Описание |
|------|-------------|----------|
| `contract_id_column` | `TargetColumn` (`[YamlMember(Alias = "contract_id_column")]`) | Целевая колонка, содержащая ID агрегата |
| `pk_column` | `PkColumn` | Первичный ключ исходной таблицы |
| `joins` | `Joins` | Список JOIN'ов для построения запроса |

Схема PostgreSQL задаётся в `appsettings.json` (`AggregateEventPublisher:Schema`, по умолчанию `prime`) и подставляется в SQL.

### Поля JOIN

| Поле | Свойство C# | Описание |
|------|-------------|----------|
| `table` | `Table` | Имя таблицы для JOIN (без схемы; схема добавляется автоматически) |
| `alias` | `Alias` | Алиас таблицы (опционально) |
| `on` | `On` | Условие JOIN (плейсхолдер `{id}` заменяется на `@id`) |
| `where` | `Where` | Дополнительное условие WHERE с плейсхолдером `{id}` (опционально) |

## Примеры конфигурации

### Прямой запрос (contracts)

```yaml
contracts:
  contract_id_column: "contract_id"
  pk_column: "contract_id"
```

Генерируемый SQL:

```sql
SELECT contract_id FROM prime.contracts WHERE contracts.contract_id = @id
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
SELECT contract_id FROM prime.payments JOIN prime.accounts AS a ON a.account_id = payments.account_id WHERE payments.payment_id = @id
```

## Параметризация SQL

SQL-запросы используют **параметризованные команды** Npgsql. Плейсхолдер `{id}` в YAML-конфигурации заменяется на именованный параметр `@id`:

```yaml
where: "payments.payment_id = {id}"  # → WHERE payments.payment_id = @id
```

Значение PK передаётся через `cmd.Parameters.AddWithValue("@id", dbType, nativeValue ?? DBNull.Value)` с явным указанием `NpgsqlDbType` на основе типа колонки из `CdcField.Type`, что предотвращает SQL-инъекции и обеспечивает корректную передачу типов.

## Логика LookupIdAsync

Метод [`IsConfigured`](../../src/AggregateEventPublisher/RelationJoin.cs):

- Возвращает `true`, если `entity` есть в секции `relations` (точное совпадение имени таблицы, регистрозависимо); для `null`/пустой строки — `false`.
- `CdcConsumerService` вызывает `IsConfigured` до `LookupIdAsync`: изменения таблиц, не указанных в конфиге, пропускаются (`outcome=skipped`) и не попадают ни в `contract.events`, ни в DLQ.

Метод [`LookupIdAsync`](../../src/AggregateEventPublisher/RelationJoin.cs):

1. Если для `entity` нет правила в `relations` — логируется warning и возвращается `null` (защитная проверка, в штатном потоке отсекается `IsConfigured`).
2. Имя целевой колонки извлекается из `targetColumn` (часть после последней точки, если передан префикс вида `contracts.contract_id`).
3. Если целевая колонка уже есть в `currentRow` и её значение не `null` — значение возвращается сразу, **без SQL-запроса**.
4. Если в `currentRow` нет колонки `PkColumn` или её значение `null` — возвращается `null`.
5. Строится SQL (`BuildSql`), открывается `NpgsqlConnection`, выполняется `ExecuteScalarAsync`.
6. Ошибки логируются, метод возвращает `null`.

## Логика LookupIdsAsync (батчевый режим)

Метод [`LookupIdsAsync`](../../src/AggregateEventPublisher/RelationJoin.cs) ищет ID агрегатов для всех сообщений батча за минимальное число обращений к БД:

1. Для каждого запроса локально (без SQL) обрабатываются случаи: нет правила в `relations` → `null` с warning; целевая колонка уже есть в строке → значение из строки; нет PK-колонки → `null` с warning.
2. Оставшиеся запросы собираются в один `NpgsqlBatch` (по одному `NpgsqlBatchCommand` на запрос с параметром `@id` и явным `NpgsqlDbType`).
3. Открывается одно `NpgsqlConnection`, начинается транзакция `RepeatableRead` (согласованный снимок БД для всего батча), батч выполняется одним round-trip; результаты читаются через `ExecuteReaderAsync` / `NextResultAsync` в порядке запросов.
4. При ошибке батчевого выполнения (кроме отмены) логируется ошибка и выполняется fallback на построчный `LookupIdAsync` для каждого отложенного запроса — ошибка одного запроса не обнуляет ID остальных сообщений.

## Логика BuildSql

Метод [`BuildSql`](../../src/AggregateEventPublisher/RelationJoin.cs) строит SQL-запрос по следующей логике:

1. **Без JOIN'ов** — простой SELECT с WHERE по PK:
   ```sql
   SELECT {contract_id_column} FROM {schema}.{entity} WHERE {entity}.{pk_column} = @id
   ```

2. **С JOIN'ами** — `FROM {schema}.{entity}`, затем все JOIN'ы последовательно:
   - таблица JOIN: `{schema}.{join.Table}`; если задан `alias` — добавляется ` AS {alias}`
   - `on` и `where` проходят через `ResolveCondition` (`{id}` → `@id`)
   - **WHERE собирается из `where` всех JOIN'ов через `AND`** (пустые `where` пропускаются)
   - если ни один JOIN не задаёт `where` — используется fallback `{entity}.{pk_column} = @id`

Пример с несколькими `where`:

```sql
SELECT contract_id FROM prime.payments
JOIN prime.accounts AS a ON a.account_id = payments.account_id
JOIN prime.contracts AS c ON c.contract_id = a.contract_id
WHERE payments.payment_id = @id AND c.status = 'active' AND a.contract_id = @id
```

## Конвертация типов

- [`ResolveNpgsqlDbType`](../../src/AggregateEventPublisher/RelationJoin.cs) — определяет `NpgsqlDbType` по имени типа PostgreSQL из `CdcField.Type` (`bigint`, `integer`, `smallint`, `numeric`, `real`, `double precision`, `boolean`, `text`, `character varying`, `date`, `timestamp without time zone`, `timestamp with time zone`, `jsonb`, `json`, `bytea`). Для пустого/неизвестного типа — `NpgsqlDbType.Text`.
- [`ConvertToNativeType`](../../src/AggregateEventPublisher/RelationJoin.cs) — конвертирует `string` в нативный .NET-тип, соответствующий `NpgsqlDbType` (`long`, `int`, `short`, `decimal`, `float`, `double`, `bool`, `DateTime` через [`PostgresTimestampParser`](../../src/Shared/PostgresTimestampParser.cs)). Нестроковые значения возвращаются как есть; пустая строка → `null`; при `FormatException` возвращается исходная строка.

## Код

### RelationsLookup

[`RelationsLookup`](../../src/AggregateEventPublisher/RelationJoin.cs) — исходный код сервиса (вместе с моделями `RelationEntry`, `RelationJoin`).

Ключевые методы:

- `IsConfigured` — проверка наличия сущности в `relations`, `virtual` для тестирования
- `LookupIdAsync` — точка входа, `virtual` для тестирования
- `LookupIdsAsync` — батчевый поиск (одно подключение, транзакция и `NpgsqlBatch`), `virtual` для тестирования
- `BuildSql` (internal) — построение SQL из конфигурации
- `ResolveNpgsqlDbType` (internal static) — определение `NpgsqlDbType` по типу PostgreSQL
- `ConvertToNativeType` (internal static) — конвертация string в нативный .NET тип

### IRelationsLookup

[`IRelationsLookup`](../../src/AggregateEventPublisher/IRelationsLookup.cs) — интерфейс сервиса; `RelationsLookupRequest` — запрос на поиск для одного сообщения батча.
