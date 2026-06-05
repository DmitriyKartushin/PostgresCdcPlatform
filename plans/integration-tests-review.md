# Анализ IntegrationTests

## Общая структура

Проект `tests/IntegrationTests/` содержит 2 файла:

| Файл | Назначение | Статус |
|------|-----------|--------|
| `CdcIntegrationTests.cs` | 5 интеграционных тестов с Testcontainers (PostgreSQL + Kafka) | Активен |
| `CdcEndToEndTests.cs` | Placeholder — E2E тесты вынесены в `scripts/e2e-test.ps1` | Заглушка |
| `IntegrationTests.csproj` | Проект с зависимостями | Активен |

---

## Найденные проблемы

### 🔴 Критические

#### 1. Нет теста полного CDC-пайплайна (WAL → Kafka → Sink)

**Файл:** [`tests/IntegrationTests/CdcIntegrationTests.cs`](../tests/IntegrationTests/CdcIntegrationTests.cs)

**Описание:** Тесты проверяют PostgreSQL и Kafka по отдельности, но нет ни одного теста, который бы:
1. Запускал реальный `PrimeCdcRouter` как hosted service
2. Вставлял данные в PostgreSQL
3. Проверял что сообщение появилось в Kafka-топике
4. Запускал `KafkaDbSinkRouter` и проверял запись в MSSQL

**Почему это критично:** Без этого теста мы не можем гарантировать что весь пайплайн работает end-to-end. Документация в `integration-tests.md` (строка 240) сама отмечает это как план развития:
```
- [ ] Добавить тест для полного CDC потока (WAL → Kafka → Sink)
```

**Рекомендация:** Добавить тест, который поднимает 3 контейнера (PostgreSQL, Kafka, MSSQL) и проверяет полный цикл.

---

#### 2. Нет теста с `CdcMessage` из Shared-проекта

**Файл:** [`tests/IntegrationTests/CdcIntegrationTests.cs`](../tests/IntegrationTests/CdcIntegrationTests.cs), строка 204

**Описание:** Тест `CdcMessageSerialization_ShouldWork()` использует анонимный тип вместо реального класса `CdcMessage` из `src/Shared/CdcMessage.cs`:

```csharp
// Сейчас — анонимный тип, не связанный с реальной моделью
var message = new
{
    product = "prime",
    entity = "contracts",
    op = "INSERT",
    key = new { contract_id = 1 },
    after = new { contract_id = 1, product_code = "Prime.Family", status = "active" },
    ts_ms = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds()
};

// Должно быть — использование реальной модели
var message = new CdcMessage
{
    Product = "prime",
    Entity = "contracts",
    Op = "INSERT",
    Key = JsonSerializer.Serialize(new { contract_id = 1 }),
    After = JsonSerializer.Serialize(new { contract_id = 1, product_code = "Prime.Family", status = "active" }),
    TsMs = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds()
};
```

**Почему это проблема:** Тест не проверяет реальную сериализацию, которая используется в production. Если формат `CdcMessage` изменится, тест всё равно пройдёт.

---

#### 3. Нет ссылки на Shared-проект в `.csproj`

**Файл:** [`tests/IntegrationTests/IntegrationTests.csproj`](../tests/IntegrationTests/IntegrationTests.csproj)

**Описание:** В проекте нет зависимости от `src/Shared/Shared.csproj`. Это означает что тесты не могут использовать `CdcMessage`, `JsonDefaults` и другие общие модели.

**Рекомендация:** Добавить `ProjectReference` на `Shared.csproj`.

---

### 🟡 Средние

#### 4. Тест `KafkaProducerConsumer_ShouldWork` не читает сообщение обратно

**Файл:** [`tests/IntegrationTests/CdcIntegrationTests.cs`](../tests/IntegrationTests/CdcIntegrationTests.cs), строка 236

**Описание:** Тест только отправляет сообщение в Kafka, но не проверяет что его можно прочитать consumer'ом:

```csharp
var result = await producer.ProduceAsync(topic, message);
Assert.NotNull(result); // Проверяет только что результат не null
```

**Почему это проблема:** `ProduceAsync` может вернуть не-null результат даже если сообщение не попало в топик (например, при определённых настройках `acks`). Без consumer'а мы не знаем, что сообщение действительно доступно для чтения.

**Рекомендация:** Добавить consumer, который читает сообщение из топика и проверяет его содержимое.

---

#### 5. Тест `FullCdcFlow_ShouldCaptureInsert` не использует WAL/CDC

**Файл:** [`tests/IntegrationTests/CdcIntegrationTests.cs`](../tests/IntegrationTests/CdcIntegrationTests.cs), строка 275

**Описание:** Несмотря на название "FullCdcFlow", тест просто вставляет данные в PostgreSQL и проверяет что они там есть. Он не проверяет:
- Чтение из WAL (logical replication)
- Публикацию в Kafka
- Обработку CDC-сервисом

**Рекомендация:** Переименовать тест в `InsertData_ShouldSucceed` или расширить до реального CDC-потока.

---

#### 6. Нет теста с MSSQL (IntegrationDB)

**Файл:** [`tests/IntegrationTests/IntegrationTests.csproj`](../tests/IntegrationTests/IntegrationTests.csproj)

**Описание:** В `.csproj` есть зависимость `Testcontainers.MsSql`, но ни один тест не использует MSSQL контейнер. Это означает что sink-часть пайплайна (запись в IntegrationDB) не тестируется.

**Рекомендация:** Добавить тест, который поднимает MSSQL контейнер и проверяет запись через `IntegrationRepository`.

---

#### 7. Документация расходится с кодом

**Файл:** [`docs/testing/integration-tests.md`](../docs/testing/integration-tests.md), строка 76

**Описание:** В документации упоминается метод `ReplicationSlot_ShouldBeCreated()`, но в коде такого метода нет — есть `CdcPublication_ShouldBeCreated()`. Также документация говорит о replication slot, но тест проверяет только publication.

**Рекомендация:** Синхронизировать документацию с кодом.

---

#### 8. Нет теста на UPDATE/DELETE операции

**Файл:** [`tests/IntegrationTests/CdcIntegrationTests.cs`](../tests/IntegrationTests/CdcIntegrationTests.cs)

**Описание:** Все тесты проверяют только INSERT. UPDATE и DELETE не тестируются, хотя в e2e-скриптах (`scripts/e2e-test.ps1`) они есть.

**Рекомендация:** Добавить тесты для UPDATE и DELETE операций.

---

### 🟢 Низкие / Косметические

#### 9. `CdcEndToEndTests.cs` — пустой файл-заглушка

**Файл:** [`tests/IntegrationTests/CdcEndToEndTests.cs`](../tests/IntegrationTests/CdcEndToEndTests.cs)

**Описание:** Файл содержит только комментарий, что E2E тесты вынесены в скрипты. Это сбивает с толку — разработчик ожидает увидеть тесты, а видит заглушку.

**Рекомендация:** Либо удалить файл, либо преобразовать в реальный тест, который запускает docker-compose и проверяет результат.

---

#### 10. Нет параллельного запуска тестов

**Файл:** [`tests/IntegrationTests/CdcIntegrationTests.cs`](../tests/IntegrationTests/CdcIntegrationTests.cs)

**Описание:** Все тесты используют одни и те же контейнеры (`_postgresContainer`, `_kafkaContainer`), но не изолированы друг от друга. Например, тест `FullCdcFlow_ShouldCaptureInsert` создаёт publication `test_cdc_pub`, который может конфликтовать при параллельном запуске.

**Рекомендация:** Добавить `Collection` атрибуты для изоляции или использовать отдельные контейнеры на тест.

---

## План доработок

### Фаза 1: Критические исправления

1. **Добавить ссылку на Shared-проект** в `IntegrationTests.csproj`
2. **Переписать `CdcMessageSerialization_ShouldWork`** — использовать реальный `CdcMessage` из Shared
3. **Добавить тест полного CDC-пайплайна** (PostgreSQL → Kafka → MSSQL) с реальными сервисами

### Фаза 2: Средние улучшения

4. **Добавить consumer в Kafka тест** — проверять что сообщение можно прочитать
5. **Переименовать `FullCdcFlow_ShouldCaptureInsert`** — название вводит в заблуждение
6. **Добавить MSSQL тест** — проверить запись через `IntegrationRepository`
7. **Синхронизировать документацию** с реальными именами тестов
8. **Добавить UPDATE/DELETE тесты**

### Фаза 3: Косметика

9. **Удалить или переработать `CdcEndToEndTests.cs`**
10. **Добавить изоляцию тестов** (Collection атрибуты)

---

## Диаграмма текущего покрытия

```mermaid
flowchart LR
    subgraph "Сейчас тестируется"
        PG[PostgreSQL Container] -->|Test 1,2,5| SQL[SQL Operations]
        KAFKA[Kafka Container] -->|Test 4| PROD[Producer Only]
        JSON[JSON Serialization] -->|Test 3| ANON[Anonymous Types]
    end

    subgraph "НЕ тестируется"
        CDC[PrimeCdcRouter Service] -->|MISSING| KAFKA2[Kafka Topic]
        KAFKA2 -->|MISSING| SINK[KafkaDbSinkRouter]
        SINK -->|MISSING| MSSQL[MSSQL IntegrationDB]
        CDC -->|MISSING| WAL[WAL/Logical Replication]
    end

    style CDC fill:#f96,stroke:#333
    style SINK fill:#f96,stroke:#333
    style MSSQL fill:#f96,stroke:#333
    style WAL fill:#f96,stroke:#333
    style KAFKA2 fill:#f96,stroke:#333
```

---

## Вывод

IntegrationTests в текущем состоянии **не дают достаточной уверенности** в работе CDC-пайплайна. Основные проблемы:

1. **Нет сквозного теста** — компоненты тестируются изолированно, но не вместе
2. **Нет проверки реальных моделей** — используется анонимный тип вместо `CdcMessage`
3. **Нет MSSQL/Sink тестов** — половина пайплайна не покрыта
4. **Документация устарела** — не соответствует коду

Рекомендуется выполнить Фазу 1 (критические исправления) перед следующим релизом.