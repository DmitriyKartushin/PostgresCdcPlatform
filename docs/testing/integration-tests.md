# Интеграционные тесты CDC Platform

## Обзор

Интеграционные тесты проверяют взаимодействие всех компонентов платформы в реальной среде. Для этого используются Docker-контейнеры с PostgreSQL и Kafka, что позволяет тестировать полный цикл CDC (Change Data Capture) без необходимости развёртывания на production.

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
│ PostgreSQL Container│ ──────────►  │ (Тестирование)    │
│  (postgres:16)      │              │                  │
└─────────────────────┘              └──────────────────┘
        │                                     │
        ▼                                     ▼
┌─────────────────────┐     Kafka      ┌──────────────────┐
│ Kafka Container     │ ──────────►    │ Sink Testing     │
│ (cp-kafka:7.6.1)    │                │ (JSON Validation)│
└─────────────────────┘                └──────────────────┘
```

---

## Описание тестов

### ТЕСТ 1: Создание базы данных и таблиц

**Метод:** [`CreateDatabaseAndTable_ShouldSucceed()`](../../tests/IntegrationTests/CdcIntegrationTests.cs)

**Назначение:** Проверяет что PostgreSQL контейнер корректно запускается и позволяет создавать схемы, таблицы и вставлять данные.

**Бизнес-сценарий:** При первом запуске системы администратор создаёт структуру базы данных для хранения договоров и платежей.

**Что проверяется:**
- ✅ Создание схемы `prime` для продуктового домена
- ✅ Создание таблиц `contracts` и `payments`
- ✅ Вставка данных (1 договор + 1 платёж)
- ✅ Чтение подтверждает что данные сохранены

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

### ТЕСТ 2: Создание replication slot и publication

**Метод:** [`ReplicationSlot_ShouldBeCreated()`](../../tests/IntegrationTests/CdcIntegrationTests.cs)

**Назначение:** Проверяет что PostgreSQL может включать режим logical replication, который необходим для CDC.

**Бизнес-сценарий:** Для работы CDC система должна уметь "слушать" изменения в базе данных в реальном времени. Это настраивается через replication slot.

**Что проверяется:**
- ✅ Создание схемы `prime`
- ✅ Создание таблиц `contracts` и `payments`
- ✅ Создание `PUBLICATION` — канала для CDC
- ✅ Создание `REPLICATION SLOT` — точки контроля для чтения изменений

**Важные объекты:**
| Объект | Назначение |
|--------|------------|
| `PUBLICATION cdc_test_pub` | Канал, через который передаются изменения таблиц |
| `REPLICATION SLOT cdc_test_slot` | Точка контроля, позволяющая читать WAL без потери данных |

**ПРИМЕЧАНИЕ:** Для полного тестирования требуется `wal_level=logical`. В `docker-compose.yml` сервис `prime-db` уже настроен с этой конфигурацией.

---

### ТЕСТ 3: Сериализация CDC сообщений

**Метод:** [`CdcMessageSerialization_ShouldWork()`](../../tests/IntegrationTests/CdcIntegrationTests.cs)

**Назначение:** Проверяет что CDC сообщения корректно сериализуются в JSON и могут быть десериализованы обратно.

**Бизнес-сценарий:** Когда менеджер меняет статус договора с "pending" на "active", эта информация преобразуется в стандартный формат JSON и отправляется в Kafka. Все подписчики (Sink, AggregateEventPublisher) получают этот JSON и обрабатывают.

**Формат CDC сообщения:**
```json
{
  "product": "prime",
  "entity": "contracts",
  "op": "INSERT",
  "key": { "contract_id": 1 },
  "after": {
    "contract_id": 1,
    "product_code": "Prime.Family",
    "status": "active"
  },
  "ts_ms": 1715012345678
}
```

**Поля сообщения:**
| Поле | Описание |
|------|----------|
| `product` | Продуктовый домен (prime/flex/legacy) |
| `entity` | Имя таблицы-источника |
| `op` | Операция: INSERT / UPDATE / DELETE |
| `key` | Ключ записи (первичный ключ) |
| `after` | Данные после изменения (для INSERT/UPDATE) |
| `before` | Данные до изменения (для UPDATE/DELETE) |
| `ts_ms` | Временная метка события |

---

### ТЕСТ 4: Kafka Producer/Consumer

**Метод:** [`KafkaProducerConsumer_ShouldWork()`](../../tests/IntegrationTests/CdcIntegrationTests.cs)

**Назначение:** Проверяет что сообщения успешно отправляются в Kafka и могут быть прочитаны потребителями.

**Бизнес-сценарий:** CDC-сообщения попадают в Kafka-топик (например, `prime.cdc`). Все сервисы-потребители (Sink, AggregateEventPublisher) подписаны на этот топик и получают сообщения в реальном времени.

**Что проверяется:**
- ✅ Подключение к Kafka
- ✅ Отправка сообщения в топик
- ✅ Подтверждение успешной доставки

**Kafka-топики платформы:**
| Топик | Назначение |
|-------|------------|
| `prime.cdc` | CDC-события продуктового домена Prime |
| `flex.cdc` | CDC-события продуктового домена Flex |
| `legacy.cdc` | CDC-события продуктового домена Legacy |
| `contract.events` | События агрегатов для внешних систем |

---

### ТЕСТ 5: Полный поток CDC

**Метод:** [`FullCdcFlow_ShouldCaptureInsert()`](../../tests/IntegrationTests/CdcIntegrationTests.cs)

**Назначение:** Эмулирует полный цикл CDC: создание таблицы → вставка данных → проверка.

**Бизнес-сценарий:**
1. Администратор создаёт новую таблицу для тестирования
2. Менеджер вносит данные (2 записи: test1 и test2)
3. Система CDC фиксирует изменения и обновляет все подписчики

**Результат:** Все системы (IntegrationDB, внешние API) получают актуальные данные.

**Что проверяется:**
- ✅ Создание схемы `prime`
- ✅ Создание таблицы `test_data`
- ✅ Создание `PUBLICATION` для CDC
- ✅ Вставка 2 записей
- ✅ Чтение подтверждает что данные сохранены

---

## Запуск тестов

### Требования

1. **Docker Desktop** должен быть запущен
2. **.NET SDK 10.0** установлен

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
| `wal_level >= logical required` | Используйте `docker-compose up -d prime-db` |
| `Timeout connecting to Kafka` | Подождите пока Kafka инициализируется (~30 сек) |

---

## Структура тестового проекта

```
tests/IntegrationTests/
├── CdcIntegrationTests.cs    # Основные интеграционные тесты
├── IntegrationTests.csproj   # Проект с зависимостями
└── UnitTest1.cs              # Базовый тест
```

**Зависимости:**
- `Testcontainers` 4.5.0 — управление Docker-контейнерами
- `Testcontainers.PostgreSql` 4.5.0 — PostgreSQL контейнер
- `Testcontainers.Kafka` 4.5.0 — Kafka контейнер
- `Npgsql` 10.0.2 — драйвер PostgreSQL
- `Confluent.Kafka` 2.14.0 — драйвер Kafka

---

## Взаимосвязь с другими тестами

| Тип тестов | Проект | Что проверяет |
|------------|--------|---------------|
| **Unit** | `PrimeCdcRouter.Tests` | Сериализация, парсинг WAL, Kafka publisher |
| **Unit** | `AggregateEventPublisher.Tests` | Relations lookup, event publishing |
| **Unit** | `KafkaDbSinkRouter.Tests` | Integration writer, repository |
| **Integration** | `IntegrationTests` | Взаимодействие с реальными Docker-контейнерами |

---

## Планы развития

- [ ] Добавить тест для полного CDC потока (WAL → Kafka → Sink)
- [ ] Добавить тест для AggregateEventPublisher с relations lookup
- [ ] Добавить тесты для edge cases (null values, large payloads)
- [ ] Настроить параллельный запуск тестов
- [ ] Добавить CI/CD интеграцию (GitHub Actions)
