# Интеграционные тесты CDC Platform

## Обзор

Интеграционные тесты проверяют взаимодействие ключевых компонентов платформы в реальной среде. Для этого используются Docker-контейнеры с PostgreSQL и Kafka (Testcontainers), что позволяет тестировать полный цикл CDC (Change Data Capture) без развёртывания на production.

**Расположение:** [`tests/IntegrationTests/`](../../tests/IntegrationTests/)

---

## Сценарий тестирования (описание для всех)

### Как работает платформа CDC

Платформа CDC (Change Data Capture) автоматически отслеживает изменения в базах данных и передаёт их в Kafka для дальнейшей обработки. Это позволяет разным системам получать актуальные данные без прямой нагрузки на основные базы.

### Пример: Оформление страхового полиса

1. **Менеджер создаёт договор** в системе Prime (PostgreSQL база данных)
2. **CDC-сервис мгновенно фиксирует изменение** и отправляет уведомление в Kafka
3. **Sink-сервис получает уведомление** и обновляет интеграционную базу (MSSQL)
4. **Внешние системы получают обновлённые данные** через `contract.events`

**Результат:** Все системы работают с актуальными данными с задержкой менее 1 секунды.

---

## Архитектура тестов

```
┌─────────────────────┐     WAL      ┌──────────────────┐
│ PostgreSQL Container│ ──────────►  │ Logical          │
│  (postgres:16,      │              │ Replication      │
│   wal_level=logical)│              │ (pgoutput)       │
└─────────────────────┘              └──────────────────┘

┌─────────────────────┐     Kafka      ┌──────────────────┐
│ Kafka Container     │ ──────────►    │ Producer/Consumer│
│ (cp-kafka:7.6.1)    │                │ Validation       │
└─────────────────────┘                └──────────────────┘
```

Контейнеры поднимаются в `InitializeAsync` (класс `CdcIntegrationTests : IAsyncLifetime`) и останавливаются в `DisposeAsync`:

- PostgreSQL: образ `postgres:16`, команда `postgres -c wal_level=logical`, база `test_prime`
- Kafka: образ `confluentinc/cp-kafka:7.6.1` с `KAFKA_CFG_OFFSETS_TOPIC_REPLICATION_FACTOR=1`, `KAFKA_CFG_TRANSACTION_STATE_LOG_REPLICATION_FACTOR=1`, `KAFKA_CFG_TRANSACTION_STATE_LOG_MIN_ISR=1`

---

## Описание тестов

### ТЕСТ 1: Создание базы данных и таблиц

**Метод:** [`CreateDatabaseAndTable_ShouldSucceed()`](../../tests/IntegrationTests/CdcIntegrationTests.cs)

**Назначение:** Проверяет, что PostgreSQL-контейнер корректно запускается и позволяет создавать схемы, таблицы и вставлять данные.

**Бизнес-сценарий:** При первом запуске системы администратор создаёт структуру базы данных для хранения договоров и платежей.

**Что проверяется:**
- ✅ Создание схемы `prime` для продуктового домена
- ✅ Создание таблиц `prime.contracts` и `prime.payments`
- ✅ Вставка данных (1 договор + 1 платёж, `rowsAffected = 2`)
- ✅ Чтение подтверждает, что данные сохранены (`COUNT(*) = 1`)

**Тестовые данные:**
```sql
-- Договор
product_code = 'Prime.Family'
status = 'active'

-- Платёж
contract_id = 1
amount = 100.50
```

---

### ТЕСТ 2: Создание publication для CDC

**Метод:** [`CdcPublication_ShouldBeCreated()`](../../tests/IntegrationTests/CdcIntegrationTests.cs)

**Назначение:** Проверяет, что PostgreSQL может создавать `PUBLICATION` для CDC.

**Бизнес-сценарий:** Для работы CDC система должна уметь «слушать» изменения в базе данных в реальном времени. Публикация определяет набор таблиц, изменения которых попадают в поток логической репликации.

**Что проверяется:**
- ✅ Создание схемы `prime`
- ✅ Создание таблиц `prime.contracts` и `prime.payments`
- ✅ Создание `PUBLICATION cdc_test_pub FOR TABLE prime.contracts, prime.payments` (идемпотентно через `IF NOT EXISTS`)
- ✅ Наличие публикации в `pg_publication`

**Важные объекты:**
| Объект | Назначение |
|--------|------------|
| `PUBLICATION cdc_test_pub` | Канал, через который передаются изменения таблиц |

**ПРИМЕЧАНИЕ:** Для полного тестирования требуется `wal_level=logical`. В `docker-compose.yml` сервис `prime-db` и контейнер в тестах уже настроены с этой конфигурацией.

---

### ТЕСТ 3: Сериализация CDC сообщений

**Метод:** [`CdcMessageSerialization_ShouldWork()`](../../tests/IntegrationTests/CdcIntegrationTests.cs)

**Назначение:** Проверяет, что CDC-сообщения корректно сериализуются в JSON и могут быть прочитаны обратно.

**Бизнес-сценарий:** Когда менеджер меняет статус договора с `pending` на `active`, эта информация преобразуется в формат JSON и отправляется в Kafka. Все подписчики (Sink, AggregateEventPublisher) получают этот JSON и обрабатывают.

**Формат CDC сообщения** (значения колонок — объекты `CdcField` вида `{"value": ..., "type": ...}`, поля `column_types` нет):

```json
{
  "product": "prime",
  "entity": "contracts",
  "op": "INSERT",
  "key": {
    "contract_id": { "value": 1, "type": "bigint" }
  },
  "after": {
    "contract_id": { "value": 1, "type": "bigint" },
    "product_code": { "value": "Prime.Family", "type": "character varying" },
    "status": { "value": "active", "type": "character varying" }
  },
  "ts_ms": 1715012345678
}
```

**Поля сообщения:**
| Поле | Описание |
|------|----------|
| `product` | Продуктовый домен (`prime`) |
| `entity` | Логическое имя сущности (имя таблицы-источника) |
| `op` | Операция: `INSERT` / `UPDATE` / `DELETE` |
| `key` | Ключ записи (`имя_колонки → CdcField`) |
| `after` | Данные после изменения (для `INSERT`/`UPDATE`), для `DELETE` — `null` |
| `before` | Данные до изменения (для `UPDATE` с `REPLICA IDENTITY FULL` / `DELETE` с `FULL`), иначе `null` |
| `ts_ms` | Временная метка события (Unix ms, UTC) |

---

### ТЕСТ 4: Kafka Producer/Consumer

**Метод:** [`KafkaProducerConsumer_ShouldWork()`](../../tests/IntegrationTests/CdcIntegrationTests.cs)

**Назначение:** Проверяет, что сообщения успешно отправляются в Kafka.

**Бизнес-сценарий:** CDC-сообщения попадают в Kafka-топик (`prime.cdc`). Все сервисы-потребители (Sink, AggregateEventPublisher) подписаны на этот топик и получают сообщения в реальном времени.

**Что проверяется:**
- ✅ Подключение к Kafka (`Acks = All`)
- ✅ Отправка сообщения в тестовый топик `test.cdc`
- ✅ Подтверждение доставки (`result.Topic == topic`)

**Kafka-топики платформы:**
| Топик | Назначение |
|-------|------------|
| `prime.cdc` | CDC-события продуктового домена Prime |
| `contract.events` | События агрегатов для внешних систем |
| `prime.cdc.dlq` | Dead Letter Queue для необработанных сообщений |

---

### ТЕСТ 5: Полный поток CDC (pgoutput)

**Метод:** [`FullCdcFlow_ShouldCaptureInsert()`](../../tests/IntegrationTests/CdcIntegrationTests.cs)

**Назначение:** Проверяет, что `INSERT`-события реально попадают в поток логической репликации PostgreSQL (`pgoutput`) и могут быть прочитаны так же, как их читает `PrimeCdcRouter`.

**Бизнес-сценарий:**
1. Создаётся схема `prime` и таблица `prime.test_data` (`id`, `name`, `value`)
2. Создаётся `PUBLICATION test_cdc_pub FOR TABLE prime.test_data`
3. Создаётся logical replication slot `test_cdc_slot` с плагином `pgoutput`
4. Вставляются 2 записи (`test1`/100 и `test2`/200)
5. Через `LogicalReplicationConnection` и `StartReplication(slot, new PgOutputReplicationOptions("test_cdc_pub", PgOutputProtocolVersion.V1), token)` читаются сообщения

**Что проверяется:**
- ✅ Получены оба `InsertMessage` для `test_data`
- ✅ Значения колонки `value` — `100` и `200`
- ✅ `SetReplicationStatus(msg.WalStart)` подтверждает позицию WAL
- ✅ Таймаут ожидания — 30 секунд (`CancellationTokenSource`)

---

## Запуск тестов

### Требования

1. **Docker Desktop** должен быть запущен
2. **.NET SDK 10.0** установлен
3. Локально доступны (или скачиваются) образы `postgres:16` и `confluentinc/cp-kafka:7.6.1`

### Команда запуска

```bash
dotnet test tests/IntegrationTests/IntegrationTests.csproj
```

### Ожидаемый результат

```
Пройден!   : не пройдено     0, пройдено     5, пропущено     0, всего     5
```

### Возможные проблемы

| Проблема | Решение |
|----------|---------|
| `DockerUnavailableException` | Запустите Docker Desktop |
| `wal_level >= logical required` | Убедитесь, что используется команда `postgres -c wal_level=logical` |
| `Timeout connecting to Kafka` | Подождите инициализации Kafka (~30 сек), проверьте образ `cp-kafka` |

---

## Структура тестового проекта

```
tests/IntegrationTests/
├── CdcIntegrationTests.cs    # Основные интеграционные тесты
└── IntegrationTests.csproj   # Проект с зависимостями
```

**Зависимости:**
- `Testcontainers` 4.17.0 — управление Docker-контейнерами
- `Testcontainers.PostgreSql` 4.17.0 — PostgreSQL контейнер
- `Testcontainers.Kafka` 4.17.0 — Kafka контейнер
- `Npgsql` 10.0.2 — драйвер PostgreSQL (+ `Npgsql.Replication` для pgoutput)
- `Confluent.Kafka` 2.14.0 — драйвер Kafka
- `Microsoft.NET.Test.Sdk` 17.14.1, `xunit` 2.9.3, `xunit.runner.visualstudio` 3.1.4
- `Microsoft.Extensions.Hosting` 10.0.7, `Microsoft.Extensions.Configuration.Abstractions` 10.0.7

---

## Взаимосвязь с другими тестами

| Тип тестов | Проект | Тесты | Что проверяет |
|------------|--------|-------|---------------|
| **Unit** | `PrimeCdcRouter.Tests` | 47 | Маппинг таблиц и строк pgoutput, сериализация, Kafka publisher |
| **Unit** | `AggregateEventPublisher.Tests` | 80 | Relations lookup (`IsConfigured`, `LookupIdsAsync`, `BuildSql`), consumer (DLQ/commit, пропуск неконфигурируемых таблиц, батчевый режим), event publishing |
| **Unit** | `KafkaDbSinkRouter.Tests` | 124 | Integration writer (логирование `before`/`after`), repository, конвертация типов |
| **Integration** | `IntegrationTests` | 5 | Взаимодействие с реальными Docker-контейнерами PostgreSQL и Kafka |

---

## Планы развития

- [ ] Добавить тест для полного CDC потока (WAL → Kafka → Sink)
- [ ] Добавить тест для AggregateEventPublisher с relations lookup
- [ ] Добавить тесты для edge cases (null values, large payloads)
- [ ] Настроить параллельный запуск тестов
- [ ] Добавить CI/CD интеграцию (GitHub Actions)
