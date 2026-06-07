# AggregateEventPublisher

## Назначение

**AggregateEventPublisher** — сервис-потребитель CDC-событий, который преобразует низкоуровневые изменения строк из Kafka в **доменные события агрегатов** и публикует их в выходной топик `contract.events`.

CDC-пайплайн (`PrimeCdcRouter`) публикует изменения на уровне строк таблиц. Внешним системам неинтересно знать, что изменилась строка в `payments` — им нужно знать, что **по контракту №123 поступил платёж**. `AggregateEventPublisher` решает эту проблему, находя `contract_id` для каждого изменения через SQL JOIN'ы.

## Архитектура

```
┌──────────────┐     ┌──────────────────┐     ┌─────────────────┐     ┌──────────────────┐
│  Kafka       │────▶│  CdcConsumer     │────▶│  RelationsLookup│────▶│  EventPublisher  │
│  prime.cdc   │     │  Service         │     │  (SQL + JOIN)   │     │  → contract.events│
└──────────────┘     └──────────────────┘     └─────────────────┘     └──────────────────┘
                            │                         │
                            │                         ▼
                            │                  ┌─────────────────┐
                            │                  │  PostgreSQL     │
                            │                  │  (prime_db)     │
                            └──────────────────┘─────────────────┘
                    Deserializes CdcMessage
                    (из Shared.CdcMessage)
```

## Компоненты

### 1. CdcConsumerService

[`CdcConsumerService.cs`](src/AggregateEventPublisher/CdcConsumerService.cs) — `BackgroundService`, который:

- Подписывается на Kafka-топик (например, `prime.cdc`) в группе `aggregate-event-publisher`
- Получает каждое CDC-сообщение, десериализует в [`CdcMessage`](src/Shared/CdcMessage.cs)
- Извлекает текущую строку (`After` либо `Before`)
- Вызывает [`RelationsLookup.LookupIdAsync()`](src/AggregateEventPublisher/RelationJoin.cs:68) для поиска `contract_id`
- Если `contract_id` найден — формирует [`AggregateEvent`](src/AggregateEventPublisher/EventPublisher.cs:72) и публикует через `EventPublisher`

**Важно:** Если в сообщении нет ни `After`, ни `Before` (например, DELETE без данных), обработка пропускается с лог-сообщением.

### 2. RelationsLookup

[`RelationsLookup`](src/AggregateEventPublisher/RelationJoin.cs) — сервис для поиска `contract_id` через SQL-запросы с JOIN'ами. Реализован в классе [`RelationsLookup`](src/AggregateEventPublisher/RelationJoin.cs:27).

**Конфигурация** задаётся в YAML (секция `relations`):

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

**Как работает `BuildSql`:**

1. **Без JOIN'ов** — простой SELECT с WHERE по PK (для `contracts`):
   ```sql
   SELECT prime.contract_id FROM prime.contracts WHERE prime.contracts.contract_id = @id
   ```

2. **С JOIN'ами** — строится цепочка JOIN с WHERE из последнего JOIN, у которого есть `Where`:
   ```sql
   SELECT prime.contract_id FROM prime.payments
   JOIN prime.accounts AS a ON a.account_id = payments.account_id
   WHERE payments.payment_id = @id
   ```

**Параметризация:** SQL-запрос использует параметр `@id` (NpgsqlParameter) с явным указанием `NpgsqlDbType` на основе типа колонки из `CdcField.Type`, что предотвращает SQL-инъекции и обеспечивает корректную передачу типов.

### 3. EventPublisher

[`EventPublisher.cs`](src/AggregateEventPublisher/EventPublisher.cs) — Kafka-продюсер с идемпотентностью (`EnableIdempotence = true`, `Acks = All`).

Публикует [`AggregateEvent`](src/AggregateEventPublisher/EventPublisher.cs:72) в топик `contract.events`:

```csharp
public class AggregateEvent
{
    public string AggregateType { get; set; }  // "contract"
    public object AggregateId { get; set; }    // contract_id
    public string EventType { get; set; }      // "INSERT", "UPDATE", "DELETE"
    public string SourceEntity { get; set; }   // исходная таблица
    public string SourceOp { get; set; }       // операция CDC
    public Dictionary<string, object?>? Data { get; set; }
    public long TsMs { get; set; }
}
```

Ключ сообщения — `AggregateId.ToString()`, значение — JSON-сериализованный `AggregateEvent`.

### 4. Program.cs

[`Program.cs`](src/AggregateEventPublisher/Program.cs) — точка входа:

- Загружает YAML-конфигурацию из `appsettings.yaml`
- Валидирует наличие обязательных секций (`relations`, `aggregate`)
- Загружает инфраструктурные настройки из `appsettings.json` (connection string, Kafka)
- Регистрирует сервисы в DI-контейнере
- Запускает `CdcConsumerService` как `HostedService`

## Конфигурация

[`appsettings.yaml`](src/AggregateEventPublisher/appsettings.yaml):

```yaml
aggregate:
  type: "contract"
  id_column: "contract_id"

relations:
  contracts:
    contract_id_column: "contract_id"
    pk_column: "contract_id"

  accounts:
    contract_id_column: "contract_id"
    pk_column: "account_id"

  payments:
    contract_id_column: "contract_id"
    pk_column: "payment_id"
    joins:
      - table: "accounts"
        alias: "a"
        on: "a.account_id = payments.account_id"
        where: "payments.payment_id = {id}"
```

## Развёртывание

Сервис настраивается на конкретный домен через `appsettings.json`:

| Параметр | Значение |
|----------|----------|
| Schema | `prime` |
| PostgreSQL Port | 5433 |
| Kafka Consumer Topic | `prime.cdc` |
| Output Topic | `contract.events` |

## Тестирование

Проект содержит unit-тесты:

| Файл | Описание |
|------|----------|
| [`RelationsLookupTests.cs`](tests/AggregateEventPublisher.Tests/RelationsLookupTests.cs) | Построение SQL, разрешение колонок, обработка ошибок |
| [`EventPublisherTests.cs`](tests/AggregateEventPublisher.Tests/EventPublisherTests.cs) | Сериализация AggregateEvent, Dispose |
| [`CdcConsumerServiceTests.cs`](tests/AggregateEventPublisher.Tests/CdcConsumerServiceTests.cs) | Обработка сообщений, null-кейсы, неизвестные entity |

## Поток данных (sequence diagram)

```mermaid
sequenceDiagram
    participant PG as PostgreSQL (prime_db)
    participant WAL as WalReader
    participant KafkaCDC as Kafka (prime.cdc)
    participant AEP as AggregateEventPublisher
    participant KafkaEV as Kafka (contract.events)
    participant Consumer as Внешняя система

    PG->>WAL: Изменение в payments
    WAL->>KafkaCDC: Публикация CdcMessage
    KafkaCDC->>AEP: Consume CdcMessage
    AEP->>AEP: Десериализация
    AEP->>PG: SQL JOIN → поиск contract_id через accounts
    PG-->>AEP: contract_id = 987
    AEP->>AEP: Формирование AggregateEvent
    AEP->>KafkaEV: Публикация в contract.events
    KafkaEV->>Consumer: Доменное событие
```

## Схема данных

```
contracts (1) ──→ accounts (N) ──→ payments (N)
```

- `contracts` — contract_id есть напрямую в данных
- `accounts` — contract_id есть напрямую в данных (accounts.contract_id)
- `payments` — contract_id находится через SQL: `SELECT a.contract_id FROM prime.accounts a WHERE a.account_id = @account_id`