# Анализ тестов AggregateEventPublisher

## Общая структура

Проект `tests/AggregateEventPublisher.Tests/` содержит 4 файла:

| Файл | Тестов | Назначение |
|------|--------|-----------|
| `CdcConsumerServiceTests.cs` | 4 | Тесты `ProcessMessageAsync` (private метод) |
| `EventPublisherTests.cs` | 3 | Тесты сериализации `AggregateEvent` и `Dispose` |
| `RelationsLookupTests.cs` | 10 | Тесты `BuildSql` и `FindContractIdAsync` |
| `TestLogger.cs` | — | Helper для создания `NullLogger` |

**Всего тестов: 17**

---

## Найденные проблемы

### 🔴 Критические

#### 1. Тесты `CdcConsumerService` используют Reflection для вызова private метода

**Файл:** [`tests/AggregateEventPublisher.Tests/CdcConsumerServiceTests.cs`](../tests/AggregateEventPublisher.Tests/CdcConsumerServiceTests.cs), строки 38-43

**Описание:** Все 4 теста вызывают private метод `ProcessMessageAsync` через Reflection:

```csharp
var method = typeof(CdcConsumerService).GetMethod("ProcessMessageAsync",
    System.Reflection.BindingFlags.NonPublic | System.Reflection.BindingFlags.Instance);
var task = (Task)method!.Invoke(service, new object[] { message, CancellationToken.None })!;
```

**Почему это проблема:**
- Если метод переименуют — тесты упадут в рантайме, а не на компиляции
- Если изменят сигнатуру — тесты упадут с `NullReferenceException` или `TargetParameterCountException`
- Нет проверки что метод вообще существует (`method!` — опасный null-forgiving operator)
- Нарушает принцип: тестируем через public API, а не через внутренности

**Рекомендация:** Сделать `ProcessMessageAsync` `internal` или `public` (через `InternalsVisibleTo`), либо тестировать через `ExecuteAsync` с mocked consumer'ом.

---

#### 2. Тест `ProcessMessageAsync_WithValidData_ShouldProcessSuccessfully` не проверяет результат

**Файл:** [`tests/AggregateEventPublisher.Tests/CdcConsumerServiceTests.cs`](../tests/AggregateEventPublisher.Tests/CdcConsumerServiceTests.cs), строка 109

**Описание:** Тест вызывает `ProcessMessageAsync` с валидными данными, но не проверяет что:
- `EventPublisher.PublishAsync` был вызван
- `RelationsLookup.FindContractIdAsync` был вызван
- Никаких исключений не было (но это неявно проверяется через `await task`)

```csharp
// Act — не должно бросить исключение (SQL выполнится с ошибкой подключения, но это ожидаемо)
var task = (Task)method!.Invoke(service, new object[] { message, CancellationToken.None })!;
await task;
```

Комментарий сам говорит что SQL упадёт с ошибкой подключения — это **не нормальное поведение** для теста.

**Рекомендация:** Использовать Moq для `RelationsLookup` и `EventPublisher`, чтобы проверить что они были вызваны с правильными параметрами.

---

#### 3. Нет Moq-зависимостей в тестах, хотя Moq добавлен в `.csproj`

**Файл:** [`tests/AggregateEventPublisher.Tests/AggregateEventPublisher.Tests.csproj`](../tests/AggregateEventPublisher.Tests/AggregateEventPublisher.Tests.csproj), строка 13

**Описание:** В `.csproj` есть `Moq` версии 4.20.72, но ни один тест его не использует. Все зависимости создаются через реальные конструкторы:

```csharp
_relationsLookup = new RelationsLookup(relations, connectionString, "prime", logger);
_eventPublisher = new EventPublisher("localhost:9092", "contract.events", logger);
```

**Почему это проблема:**
- `EventPublisher` создаёт реальный Kafka producer при каждом тесте
- `RelationsLookup` создаётся с реальной строкой подключения
- Нет изоляции — тесты зависят от внешних ресурсов (Kafka, PostgreSQL)

**Рекомендация:** Использовать Moq для мокания `RelationsLookup` и `EventPublisher` в `CdcConsumerServiceTests`.

---

### 🟡 Средние

#### 4. `EventPublisher.Dispose_ShouldNotThrow` создаёт реальный Kafka producer

**Файл:** [`tests/AggregateEventPublisher.Tests/EventPublisherTests.cs`](../tests/AggregateEventPublisher.Tests/EventPublisherTests.cs), строка 8

**Описание:** Тест создаёт `EventPublisher` с реальным Kafka producer'ом, который пытается подключиться к `localhost:9092`:

```csharp
var publisher = new EventPublisher("localhost:9092", "contract.events",
    TestLogger.Create<EventPublisher>());
var exception = Record.Exception(() => publisher.Dispose());
Assert.Null(exception);
```

**Почему это проблема:**
- Тест зависит от того, что Kafka не запущен локально (иначе producer может реально подключиться)
- Если Kafka запущен — producer создаст соединение, что замедлит тест
- Тест не проверяет что `Dispose` действительно освобождает ресурсы

**Рекомендация:** Сделать `IProducer<string, string>` injectable через конструктор, чтобы в тестах можно было передать mock.

---

#### 5. `EventPublisher` не имеет интерфейса — нельзя замокать

**Файл:** [`src/AggregateEventPublisher/EventPublisher.cs`](../src/AggregateEventPublisher/EventPublisher.cs)

**Описание:** `EventPublisher` — конкретный класс без интерфейса. Метод `PublishAsync` не `virtual`. Это означает что:
- Нельзя замокать `EventPublisher` в тестах `CdcConsumerService`
- Нельзя подменить реализацию в production (нарушение DIP)

**Рекомендация:** Выделить интерфейс `IEventPublisher` и использовать его в `CdcConsumerService`.

---

#### 6. `RelationsLookup` не имеет интерфейса

**Файл:** [`src/AggregateEventPublisher/RelationJoin.cs`](../src/AggregateEventPublisher/RelationJoin.cs)

**Описание:** Аналогично `EventPublisher` — `RelationsLookup` не имеет интерфейса. Хотя метод `FindContractIdAsync` сделан `virtual`, это не решает проблему полностью.

**Рекомендация:** Выделить интерфейс `IRelationsLookup`.

---

#### 7. Тест `AggregateEvent_ShouldSerializeToJson` проверяет PascalCase, но в production используется SnakeCase

**Файл:** [`tests/AggregateEventPublisher.Tests/EventPublisherTests.cs`](../tests/AggregateEventPublisher.Tests/EventPublisherTests.cs), строка 20

**Описание:** Тест проверяет что JSON содержит PascalCase-ключи:

```csharp
Assert.Contains("\"AggregateType\":\"contract\"", json);
Assert.Contains("\"AggregateId\":456", json);
```

Но в production-коде [`EventPublisher.cs`](../src/AggregateEventPublisher/EventPublisher.cs) (строка 39) используется `JsonSerializer.Serialize` **без кастомных опций**, что означает PascalCase по умолчанию. Однако в других частях проекта (например, в `KafkaDbSinkRouter`) используется `SnakeCaseLower`. Если в будущем добавят `PropertyNamingPolicy = JsonNamingPolicy.SnakeCaseLower` — тест упадёт.

**Рекомендация:** Либо добавить явные `JsonSerializerOptions` в `EventPublisher`, либо сделать тест нечувствительным к naming policy (проверять через десериализацию).

---

#### 8. Нет теста на `ExecuteAsync` (основной цикл consumer)

**Файл:** [`tests/AggregateEventPublisher.Tests/CdcConsumerServiceTests.cs`](../tests/AggregateEventPublisher.Tests/CdcConsumerServiceTests.cs)

**Описание:** Тестируется только private метод `ProcessMessageAsync`. Основной цикл `ExecuteAsync` (строки 51-82 в production) не тестируется:
- Подписка на топики
- Обработка `ConsumeException`
- Обработка `OperationCanceledException`
- Вызов `_consumer.Close()` в `finally`

**Рекомендация:** Добавить тест для `ExecuteAsync` с mocked `IConsumer<string, string>`.

---

#### 9. `RelationsLookupTests` не тестирует `FindContractIdAsync` с реальной БД

**Файл:** [`tests/AggregateEventPublisher.Tests/RelationsLookupTests.cs`](../tests/AggregateEventPublisher.Tests/RelationsLookupTests.cs)

**Описание:** Тесты `FindContractIdAsync` проверяют только ранний возврат (когда нет relations или нет PK колонки). Нет теста, который бы проверил:
- Формирование SQL-запроса и выполнение с реальной БД
- Обработку результата от БД
- Обработку ошибки подключения к БД

**Рекомендация:** Добавить интеграционный тест с Testcontainers PostgreSQL, либо использовать in-memory мок.

---

### 🟢 Низкие / Косметические

#### 10. `CdcConsumerService` принимает `List<string>` для топиков, но не проверяет на null/empty

**Файл:** [`src/AggregateEventPublisher/CdcConsumerService.cs`](../src/AggregateEventPublisher/CdcConsumerService.cs), строка 19

**Описание:** Конструктор принимает `List<string> topics`, но не проверяет что список не пустой. Если передать пустой список — `_consumer.Subscribe(_topics)` не вызовет ошибку, но consumer никогда не получит сообщений.

**Рекомендация:** Добавить guard clause: `if (topics == null || topics.Count == 0) throw new ArgumentException(...)`.

---

#### 11. `AggregateEvent.Data` использует `Dictionary<string, object?>` — проблемы с сериализацией decimal

**Файл:** [`tests/AggregateEventPublisher.Tests/EventPublisherTests.cs`](../tests/AggregateEventPublisher.Tests/EventPublisherTests.cs), строка 63

**Описание:** Тест `AggregateEvent_WithComplexData_ShouldSerializeCorrectly` передаёт `amount = 1234.56m` (decimal). `System.Text.Json` сериализует decimal как число, но при десериализации `object?` не сможет определить тип и создаст `JsonElement`. Это может вызвать проблемы в consumer'ах.

**Рекомендация:** Добавить тест на round-trip сериализацию/десериализацию `AggregateEvent`.

---

#### 12. `TestLogger` использует `NullLogger` — нет возможности проверить логи

**Файл:** [`tests/AggregateEventPublisher.Tests/TestLogger.cs`](../tests/AggregateEventPublisher.Tests/TestLogger.cs)

**Описание:** `TestLogger.Create<T>()` возвращает `NullLogger`, который ничего не логирует. Нельзя проверить что:
- Было залогировано предупреждение при неизвестной entity
- Была залогирована ошибка при исключении

**Рекомендация:** Использовать `Mock<ILogger<T>>` с `Verify` для проверки логирования, или сделать `TestLogger` с коллекцией записей.

---

## План доработок

### Фаза 1: Критические (безопасность рефакторинга)

1. **Выделить интерфейсы** `IEventPublisher` и `IRelationsLookup`
2. **Переписать `CdcConsumerServiceTests`** — использовать Moq вместо Reflection
3. **Добавить проверки вызовов** в `ProcessMessageAsync_WithValidData_ShouldProcessSuccessfully`

### Фаза 2: Средние (улучшение покрытия)

4. **Добавить тест на `ExecuteAsync`** с mocked consumer
5. **Добавить интеграционный тест `RelationsLookup`** с Testcontainers PostgreSQL
6. **Добавить `JsonSerializerOptions`** в `EventPublisher` и синхронизировать тесты
7. **Сделать `IProducer<string, string>` injectable** в `EventPublisher`

### Фаза 3: Косметика

8. **Добавить guard clause** для `topics` в `CdcConsumerService`
9. **Добавить round-trip тест** для `AggregateEvent` с decimal
10. **Улучшить `TestLogger`** для проверки логов

---

## Диаграмма текущего покрытия

```mermaid
flowchart LR
    subgraph "CdcConsumerService (4 теста)"
        REF[Reflection call\nProcessMessageAsync] -->|4 tests| PRIV[Private method]
        PRIV -->|NO MOCK| RL[Real RelationsLookup\n→ SQL error expected]
        PRIV -->|NO MOCK| EP[Real EventPublisher\n→ Kafka connection]
    end

    subgraph "EventPublisher (3 теста)"
        SER[Serialize AggregateEvent] -->|3 tests| JSON[JSON format]
        DISP[Dispose] -->|1 test| PROD[Real Kafka Producer\n→ localhost:9092]
    end

    subgraph "RelationsLookup (10 тестов)"
        BUILD[BuildSql] -->|8 tests| SQL[SQL string generation]
        FIND[FindContractIdAsync] -->|2 tests| NULL[Early return cases only]
        FIND -.->|MISSING| DB[Real DB query]
    end

    style REF fill:#f96,stroke:#333
    style RL fill:#f96,stroke:#333
    style EP fill:#f96,stroke:#333
    style PROD fill:#f96,stroke:#333
    style DB fill:#f96,stroke:#333
```

---

## Вывод

Тесты `AggregateEventPublisher` имеют **3 критические проблемы**:

1. **Reflection для вызова private методов** — тесты хрупкие и небезопасные при рефакторинге
2. **Нет моков** — тесты создают реальные Kafka producer и SQL подключения, хотя Moq есть в зависимостях
3. **Нет интерфейсов** — `EventPublisher` и `RelationsLookup` нельзя замокать, нарушен DIP

**Рекомендуется:** выполнить Фазу 1 (интерфейсы + Moq вместо Reflection) перед следующим релизом. Это критически важно для возможности безопасного рефакторинга.

---

## 🔴 БАГ В РАНТАЙМЕ: `contract_id` исключён из `After` маппингом

### Симптом

В логах `AggregateEventPublisher` постоянно повторяется:

```
warn: AggregateEventPublisher.RelationsLookup[0]
      PK column contract_id not found in entity contracts
```

### Причина

В [`prime.mapping.yaml`](../src/PrimeCdcRouter/Mapping/prime.mapping.yaml) для таблицы `contracts` указано:

```yaml
contracts:
  key: [ "contract_id" ]
  exclude: [ "contract_id"]  # <-- contract_id исключён из After!
```

`WalReader` (строка 98) формирует `CdcMessage` с `Table = rel.RelationName` и `After` без `contract_id` (потому что он в `exclude`).

Когда `CdcConsumerService` получает сообщение, он вызывает:
```
FindContractIdAsync("contracts", currentRow)
```

Где `currentRow` — это `cdcMessage.After`, в котором **нет** `contract_id`. `RelationsLookup` ищет `PkColumn = "contract_id"` в `currentRow`, не находит и логирует `PK column contract_id not found`.

### Цепочка вызова

```
PrimeCdcRouter (WalReader)
  → CdcMessage { Table = "contracts", After = { status = "active", ... } }  // contract_id excluded!
    → Kafka (prime.cdc)
      → AggregateEventPublisher (CdcConsumerService)
        → RelationsLookup.FindContractIdAsync("contracts", { status = "active", ... })
          → currentRow.GetValueOrDefault("contract_id") → null  // NOT FOUND!
            → "PK column contract_id not found in entity contracts"
```

### Решение

**Вариант A (рекомендуемый):** Убрать `contract_id` из `exclude` в `prime.mapping.yaml`:

```yaml
contracts:
  key: [ "contract_id" ]
  exclude: [ ]  # не исключаем contract_id
```

**Вариант B:** Изменить `RelationsLookup.FindContractIdAsync` чтобы он брал PK из `Key` словаря, если в `After` его нет. Но это костыль.

**Вариант C:** Изменить `WalReader` чтобы не исключал PK колонки из `After`. Но это может сломать другие сервисы.

**Рекомендуется Вариант A** — он самый простой и правильный. `contract_id` не должен быть в `exclude`, потому что он нужен downstream сервисам (`AggregateEventPublisher`, `KafkaDbSinkRouter`).

### Дополнительно: проверить другие таблицы

В `prime.mapping.yaml` только у `contracts` есть `exclude: [ "contract_id"]`. У всех остальных таблиц `exclude: [ ]`. Это значит что проблема только с `contracts`.