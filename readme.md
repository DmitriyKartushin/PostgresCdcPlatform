# CDC Architecture for Prime / Flex / Legacy Platform

## Оглавление
1. Введение
2. Архитектурный обзор
3. Домены платформы
4. CDC‑сервисы
5. Поток данных
6. Kafka‑топики
7. Формат CDC‑сообщений
8. YAML‑маппинг таблиц
9. Cross‑Aggregate Reactions
10. Domain Relation Map (DRM)
11. Структура .NET‑проектов
12. Пример конфигурации CDC‑роутера
13. KafkaDbSinkRouter
14. Integration Database
15. Интеграционный шлюз
16. Принципы группировки таблиц
17. Принципы выбора ключей
18. Принципы расширения доменов
19. Запуск в VS Code
20. Итог
21. Структура таблиц продуктовых доменов
22. Тестирование

👉 Подробная структура репозитория: [docs/repository-structure.md](docs/repository-structure.md)
👉 Формат CDC-сообщений: [docs/architecture/cdc-message-format.md](docs/architecture/cdc-message-format.md)
👉 Relations Lookup (SQL JOIN): [docs/architecture/relations-lookup.md](docs/architecture/relations-lookup.md)
👉 KafkaDbSinkRouter: [docs/architecture/kafka-db-sink-router.md](docs/architecture/kafka-db-sink-router.md)
👉 Команды проверки БД: [docs/operations/prime-db-commands.md](docs/operations/prime-db-commands.md)

---

# 1. Введение

Платформа Prime/Flex/Legacy использует CDC (Change Data Capture) для синхронизации данных между доменными PostgreSQL‑базами и интеграционным шлюзом.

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

- трёх доменных PostgreSQL‑баз  
- трёх CDC‑роутеров (по одному на домен)  
- Kafka как транспортного слоя  
- KafkaDbSinkRouter как универсального Sink‑сервиса  
- интеграционного шлюза  

```
PostgreSQL (Prime)  ──► PrimeCdcRouter  ──► prime.cdc ──┬──► KafkaDbSinkRouter ──► IntegrationDB
PostgreSQL (Flex)   ──► FlexCdcRouter   ──► flex.cdc    │
PostgreSQL (Legacy) ──► LegacyCdcRouter ──► legacy.cdc  └──► AggregateEventPublisher ──► contract.events
```

---

# 3. Домены платформы

Каждый домен платформы является **самостоятельным продуктом**, который содержит полный набор собственных данных:

- договоры  
- участники  
- счета  
- взносы  
- операции  
- заявки  
- статусы договоров  
- статусы заявлений  
- статусы счетов  
- собственные правила обработки данных  

Несмотря на схожесть структуры, **каждый домен полностью независим**.

---

## Prime  
Первый продуктовый домен.

Содержит:

- договоры Prime  
- участников Prime  
- наследников Prime  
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

## Flex  
Второй продуктовый домен — гибкие инвестиционные программы.

Содержит:

- договоры Flex  
- участников Flex  
- индивидуальные планы  
- корпоративные планы  
- взносы Flex  
- начисления Flex  
- статусы договоров, планов и участников Flex  

Подпродукты:

- Flex.Personal  
- Flex.Corporate  

---

## Legacy  
Третий независимый продуктовый домен.

Содержит:

- договоры Legacy  
- счета Legacy  
- взносы Legacy  
- участников Legacy  
- историю участников Legacy  
- статусы договоров, счетов и участников Legacy  

Legacy — полноценный продуктовый домен со своей моделью данных.

---

# 4. CDC‑сервисы

Каждый домен имеет свой .NET‑сервис:

```
PrimeCdcRouter
FlexCdcRouter
LegacyCdcRouter
AggregateEventPublisher
```

CDC‑роутеры (Prime/Flex/Legacy):

- подключаются к своей базе
- используют свой replication slot
- читают WAL через **pgoutput** (logical decoding output plugin)
- преобразуют изменения в CDC‑сообщения
- маршрутизируют таблицы в **один топик продукта**
- публикуют в Kafka

> **Примечание:** Используется плагин `pgoutput` (встроен в PostgreSQL), а не `wal2json` или `test_decoding`.
> Преимущества: нативная поддержка в Npgsql, бинарный формат, типизированные сообщения, streaming mode.

AggregateEventPublisher:

- читает `prime.cdc`, `flex.cdc`, `legacy.cdc`
- использует Domain Relation Map (DRM) для нахождения `contract_id`
- публикует события в `contract.events` для внешней системы

---

# 5. Поток данных

```
┌──────────────┐     WAL     ┌────────────────┐     CDC     ┌──────────────┐
│ PostgreSQL    │ ─────────► │ CdcRouter (.NET)│ ─────────► │ Kafka         │
└──────────────┘             └────────────────┘             └──────────────┘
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
flex.cdc
legacy.cdc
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
  "aggregate": {
    "type": "contract",
    "id": 98765
  },
  "before": { ... },
  "after": { ... },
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

# 9. Cross‑Aggregate Reactions

Изменения в некоторых таблицах, указанных в **Domain Relation Map (DRM)**, требуют отправки во внешнюю систему нового состояния договора.

Механика получения `contract_id`:
- По цепочке relations добираемся до `contract_id`
- Используем SQL или ORM для получения полного состояния договора
- Публикуем событие в `contract.events`

Пример:

1. Пришёл платёж (`payments`) → PrimeCdcRouter публикует в `prime.cdc`
2. AggregateEventPublisher читает `prime.cdc`
3. По relations: `payments.operation_id` → `operations.contract_id` → получаем `contract_id`
4. AggregateEventPublisher публикует событие в `contract.events`
5. Внешняя система читает `contract.events` и получает обновлённое состояние договора

## 9.1. PrimeCdcRouter

PrimeCdcRouter — только транспорт:
- Читает WAL через **pgoutput** (logical decoding)
- Публикует сырые CDC-события в `prime.cdc`
- Не знает про relations и aggregates
- Использует типизированные сообщения Npgsql: `InsertMessage`, `UpdateMessage`, `DeleteMessage`

## 9.2. AggregateEventPublisher

AggregateEventPublisher — сервис для Cross-Aggregate Reactions:
- Читает `prime.cdc`
- По relations находит `contract_id` для каждой записи
- Публикует события в `contract.events` для внешней системы

---

# 10. Domain Relation Map (DRM)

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
    - from: "operation_id"
      table: "operations"
      to: "contract_id"

  operations:
    - from: "contract_id"
      table: "contracts"
      to: "contract_id"
```

---

# 11. Структура .NET‑проектов

```
/src
  /PrimeCdcRouter
  /FlexCdcRouter
  /LegacyCdcRouter
  /AggregateEventPublisher
  /KafkaDbSinkRouter
  /Shared
```

---

# 12. Пример конфигурации CDC‑роутера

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

# 13. KafkaDbSinkRouter

KafkaDbSinkRouter — универсальный Sink-сервис для синхронизации CDC-событий в Integration Database (MSSQL).

**Архитектура:**
- Один consumer подписан на все три топика: `prime.cdc`, `flex.cdc`, `legacy.cdc`
- Использует `IIntegrationRepository` с Dapper для записи в БД
- Таблицы создаются по схеме `[product].[entity]` (например: `prime.contracts`, `flex.payments`)
- Идемпотентность через IF EXISTS (INSERT/UPDATE) и DELETE по ключу
- Логирование через Serilog вместо записи в `cdc_sync`

**Репозиторий:**
- [`IIntegrationRepository`](src/KafkaDbSinkRouter/Repositories/IIntegrationRepository.cs) — интерфейс
- [`IntegrationRepository`](src/KafkaDbSinkRouter/Repositories/IntegrationRepository.cs) — реализация с Dapper

**Структа IntegrationDB (по схемам):**
- `prime.contracts`, `prime.participants`, `prime.accounts`, `prime.operations`, `prime.payments`, `prime.requests`
- `flex.contracts`, `flex.participants`, `flex.accounts`, `flex.operations`, `flex.payments`, `flex.requests`
- `legacy.contracts`, `legacy.participants`, `legacy.accounts`, `legacy.operations`, `legacy.payments`, `legacy.requests`

👉 Схема IntegrationDB: [db/init/integration/init.sql](db/init/integration/init.sql)
👉 Подробное описание KafkaDbSinkRouter: [docs/architecture/kafka-db-sink-router.md](docs/architecture/kafka-db-sink-router.md)

---

# 13.1. AggregateEventPublisher

- слушает `prime.cdc`, `flex.cdc`, `legacy.cdc`
- использует Domain Relation Map (DRM) для нахождения `contract_id`
- публикует события в `contract.events`, `participant.events`, etc.
- внешняя система читает events и получает обновлённое состояние агрегата

---

# 14. Integration Database

Integration Database — MSSQL база данных, которая хранит объединённые данные из всех доменов (Prime, Flex, Legacy).

**Структура:**
- Таблицы разделены по схемам: `[product].[entity]`
- Foreign keys и индексы для производительности

**Схема:** [db/init/integration/init.sql](db/init/integration/init.sql)

---

# 15. Интеграционный шлюз

- читает только IntegrationDB
- не ходит в доменные базы
- отдаёт агрегированное состояние

---

# 16. Принципы группировки таблиц

- один топик = один продукт
- таблицы перечисляются явно
- ключи разные — это нормально

---

# 17. Принципы выбора ключей

- ключ = бизнес‑идентификатор агрегата
- ключ должен быть стабильным

---

# 18. Принципы расширения доменов

Prime:

- Prime.Family
- Prime.Extended
- Prime.Partners

Flex:

- Flex.Personal
- Flex.Corporate
- Flex.Group

Legacy:

- Legacy.Core
- Legacy.Extended

---

# 19. Запуск в VS Code

```
cd src/PrimeCdcRouter
dotnet run
```

---

# 20. Итог

README:
- включает Cross‑Aggregate Reactions
- включает Domain Relation Map
- включает KafkaDbSinkRouter и Integration Database
- подходит для реального репозитория

---

# 21. Структура таблиц продуктовых доменов

Подробная структура таблиц всех продуктовых доменов вынесена в отдельный документ:

👉 [docs/product-domain-tables.md](docs/product-domain-tables.md)

Этот файл содержит:

- описание всех таблиц каждого продукта  
- связи между таблицами  
- ключевые поля  
- назначение таблиц  
- особенности доменной модели  

README остаётся обзорным документом, а подробная модель данных поддерживается отдельно.

---

# 22. Тестирование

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
```
