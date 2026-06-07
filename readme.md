# CDC Architecture for Prime Platform

## Оглавление
1. Введение
2. Архитектурный обзор
3. CDC‑сервисы
4. Поток данных
5. Kafka‑топики
6. Формат CDC‑сообщений
7. YAML‑маппинг таблиц
8. Domain Relation Map (DRM)
9. Структура .NET‑проектов
10. Пример конфигурации CDC‑роутера
11. KafkaDbSinkRouter
12. Integration Database
13. Запуск в VS Code
14. Тестирование

👉 Подробная структура репозитория: [docs/repository-structure.md](docs/repository-structure.md)
👉 Формат CDC-сообщений: [docs/architecture/cdc-message-format.md](docs/architecture/cdc-message-format.md)
👉 Relations Lookup (SQL JOIN): [docs/architecture/relations-lookup.md](docs/architecture/relations-lookup.md)
👉 KafkaDbSinkRouter: [docs/architecture/kafka-db-sink-router.md](docs/architecture/kafka-db-sink-router.md)
👉 Команды проверки БД: [docs/operations/prime-db-commands.md](docs/operations/prime-db-commands.md)

---

# 1. Введение

Платформа Prime использует CDC (Change Data Capture) для синхронизации данных между доменной PostgreSQL‑базой и интеграционным шлюзом.

CDC обеспечивает:

- отсутствие polling
- отсутствие changeDate
- минимальную задержку
- идемпотентность
- независимость доменов
- чистую DDD‑структуру

---

# 2. Архитектурный обзор

Архитектура состоит из:

- доменной PostgreSQL‑базы Prime
- CDC‑роутера (PrimeCdcRouter)
- Kafka как транспортного слоя
- KafkaDbSinkRouter как универсального Sink‑сервиса
- AggregateEventPublisher для публикации доменных событий
- интеграционного шлюза

```
PostgreSQL (Prime)  ──► PrimeCdcRouter  ──► prime.cdc ──┬──► KafkaDbSinkRouter ──► IntegrationDB
                                                         │
                                                         └──► AggregateEventPublisher ──► contract.events
```

---

# 3. Домены платформы

## Prime
Первый продуктовый домен.

Содержит:
- договоры Prime
- участников Prime
- счета Prime
- операции Prime
- платежи Prime
- заявки Prime
- статусы договоров, заявлений и участников Prime

Поддерживает продуктовые линии:
- Prime.Family
- Prime.Extended
- Prime.Partners

---

# 4. CDC‑сервисы

```
PrimeCdcRouter
AggregateEventPublisher
KafkaDbSinkRouter
```

**PrimeCdcRouter:**

- подключается к своей базе
- использует свой replication slot
- читает WAL через **pgoutput** (logical decoding output plugin)
- преобразует изменения в CDC‑сообщения
- маршрутизирует таблицы в **один топик продукта**
- публикует в Kafka

> **Примечание:** Используется плагин `pgoutput` (встроен в PostgreSQL), а не `wal2json` или `test_decoding`.
> Преимущества: нативная поддержка в Npgsql, бинарный формат, типизированные сообщения, streaming mode.

**AggregateEventPublisher:**

- читает `prime.cdc`
- использует Domain Relation Map (DRM) для нахождения `contract_id`
- публикует события в `contract.events` для внешней системы

**KafkaDbSinkRouter:**

- читает `prime.cdc`
- записывает данные в Integration Database (MSSQL)
- использует схему `[product].[entity]` для таблиц

---

# 5. Поток данных

```
┌──────────────┐     WAL     ┌────────────────┐     CDC     ┌──────────────┐
│ PostgreSQL    │ ──────────► │ CdcRouter (.NET)│ ──────────► │ Kafka         │
└──────────────┘              └────────────────┘              └──────────────┘
                                                                    │
                                                                    ▼
                                                            ┌──────────────┐
                                                            │ Sink (.NET)  │
                                                            └──────────────┘
                                                                    │
                                                                    ▼
                                                            ┌──────────────┐
                                                            │ IntegrationDB │
                                                            └──────────────┘
```

---

# 6. Kafka‑топики

Используется **один топик на продукт**:

```
prime.cdc
contract.events
```

---

# 7. Формат CDC‑сообщений

👉 Подробное описание формата: [docs/architecture/cdc-message-format.md](docs/architecture/cdc-message-format.md)

```json
{
  "product": "prime",
  "entity": "payments",
  "op": "INSERT",
  "key": { "payment_id": 123 },
  "before": null,
  "after": {
    "payment_id": 123,
    "amount": 1000.00,
    "status": "completed"
  },
  "column_types": {
    "payment_id": "integer",
    "amount": "numeric",
    "status": "text"
  },
  "ts_ms": 1715012345678
}
```

---

# 8. YAML‑маппинг таблиц

```yaml
mapping:
  prime:
    _topic: ["prime.cdc"]

    contracts:
      topic: []
      key: ["contract_id"]
      exclude: []

    contract_statuses:
      topic: []
      key: ["status_id"]
      exclude: []

    participants:
      topic: []
      key: ["participant_id"]
      exclude: []

    beneficiaries:
      topic: []
      key: ["beneficiary_id"]
      exclude: []

    accounts:
      topic: []
      key: ["account_id"]
      exclude: []

    account_balances:
      topic: []
      key: ["balance_id"]
      exclude: []

    operations:
      topic: []
      key: ["operation_id"]
      exclude: []

    operation_items:
      topic: []
      key: ["item_id"]
      exclude: []

    payments:
      topic: []
      key: ["payment_id"]
      exclude: []

    payment_statuses:
      topic: []
      key: ["status_id"]
      exclude: []

    requests:
      topic: []
      key: ["request_id"]
      exclude: []

    request_statuses:
      topic: []
      key: ["status_id"]
      exclude: []
```

---

# 9. Domain Relation Map (DRM)

DRM описывает связи между таблицами, позволяя **AggregateEventPublisher**:

- по любой таблице
- по любой записи
- **найти корневой агрегат (например, contract_id)**

DRM используется в AggregateEventPublisher, а не в CDC‑роутерах.

👉 Подробное описание механизма поиска contract_id: [docs/architecture/relations-lookup.md](docs/architecture/relations-lookup.md)

Пример:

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

---

# 10. Структура .NET‑проектов

```
/src
  /PrimeCdcRouter
  /AggregateEventPublisher
  /KafkaDbSinkRouter
  /Shared
```

---

# 11. Пример конфигурации CDC‑роутера

CDC‑роутер использует только mapping таблиц:

```csharp
builder.Configuration.AddYamlFile("appsettings.yaml");

var mapping = builder.Configuration
    .GetSection("mapping")
    .Get<CdcMapping>();
```

Relations загружаются в **AggregateEventPublisher**:

```csharp
var relations = builder.Configuration
    .GetSection("relations")
    .Get<RelationMap>();
```

---

# 12. KafkaDbSinkRouter

KafkaDbSinkRouter — универсальный Sink-сервис для синхронизации CDC-событий в Integration Database (MSSQL).

**Архитектура:**
- Один consumer подписан на топик `prime.cdc`
- Использует `IIntegrationRepository` с Dapper для записи в БД
- Таблицы создаются по схеме `[product].[entity]` (например: `prime.contracts`)
- Идемпотентность через INSERT/UPDATE/DELETE по ключу

**Репозиторий:**
- [`IIntegrationRepository`](src/KafkaDbSinkRouter/Repositories/IIntegrationRepository.cs) — интерфейс
- [`IntegrationRepository`](src/KafkaDbSinkRouter/Repositories/IntegrationRepository.cs) — реализация с Dapper

**Структура IntegrationDB (по схемам):**
- `prime.contracts`, `prime.participants`, `prime.accounts`, `prime.operations`, `prime.payments`, `prime.requests`

👉 Подробное описание KafkaDbSinkRouter: [docs/architecture/kafka-db-sink-router.md](docs/architecture/kafka-db-sink-router.md)

---

# 13. Integration Database

Integration Database — MSSQL база данных, которая хранит данные из домена Prime.

**Структура:**
- Таблицы разделены по схемам: `[product].[entity]`
- Foreign keys и индексы для производительности

---

# 14. Запуск в VS Code

```bash
cd src/PrimeCdcRouter
dotnet run
```

```bash
cd src/AggregateEventPublisher
dotnet run
```

```bash
cd src/KafkaDbSinkRouter
dotnet run
```

---

# 15. Тестирование

Платформа имеет полное покрытие тестами — **55 тестов** в 4 разных проектах.

## Unit тесты (49 тестов, все проходят)

| Проект | Тесты | Описание |
|--------|-------|----------|
| [`PrimeCdcRouter.Tests`](tests/PrimeCdcRouter.Tests/) | 26 | Сериализация CDC, парсинг WAL, Kafka publisher |
| [`AggregateEventPublisher.Tests`](tests/AggregateEventPublisher.Tests/) | 12 | Relations lookup, event publishing |
| [`KafkaDbSinkRouter.Tests`](tests/KafkaDbSinkRouter.Tests/) | 11 | Integration writer, repository |

## Integration тесты (6 тестов)

| Проект | Тесты | Описание |
|--------|-------|----------|
| [`IntegrationTests`](tests/IntegrationTests/) | 6 | Взаимодействие с Docker-контейнерами PostgreSQL и Kafka |

### Сценарии интеграционных тестов

1. **Создание базы данных и таблиц** — проверка создания схем и таблиц
2. **Replication slot и publication** — настройка logical replication для CDC
3. **Сериализация CDC сообщений** — проверка формата JSON сообщений
4. **Kafka Producer/Consumer** — отправка и получение сообщений из Kafka
5. **Полный поток CDC** — создание таблицы, вставка данных, проверка

👉 Подробное описание: [docs/testing/integration-tests.md](docs/testing/integration-tests.md)

### Запуск тестов

```bash
# Все unit тесты
dotnet test

# Интеграционные тесты (требует Docker)
dotnet test tests/IntegrationTests/IntegrationTests.csproj
