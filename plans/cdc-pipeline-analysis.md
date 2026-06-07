# Анализ пайплайна CDC: типы, сериализация, архитектура

## 1. Полный поток данных

```
PostgreSQL WAL
    │
    ▼
WalReader (PrimeCdcRouter)
    │  Извлекает строки через pgoutput ReplicationTuple
    │  value.Get<string?>() — ВСЕГДА строка
    │  CdcField.Value = string, CdcField.Type = pg_type_name
    │
    ▼
CdcSerializer.Serialize(CdcMessage) → JSON (string)
    │  System.Text.Json сериализует object? как нативный JSON-тип
    │  Строка → "value" (JSON string)
    │  Число → 123 (JSON number) — НО у нас всегда string!
    │
    ▼
Kafka (prime.cdc topic)
    │  JSON-строка как Kafka value
    │
    ├──→ AggregateEventPublisher
    │       │
    │       ▼
    │    JsonSerializer.Deserialize<CdcMessage>()
    │       │  object? → JsonElement (System.Text.Json не знает тип)
    │       │  CdcField.Value = JsonElement
    │       │
    │       ▼
    │    RelationsLookup.LookupIdAsync()
    │       │  Использует CdcField.Value (JsonElement) для SQL-параметра
    │       │  NpgsqlParameter с JsonElement — работает? Да, через ToString()
    │       │
    │       ▼
    │    AggregateEvent.Data = currentRow.ToDictionary(kvp => kvp.Key, kvp => kvp.Value?.Value)
    │       │  В Data попадает JsonElement! (не string, не int)
    │       │
    │       ▼
    │    EventPublisher.PublishAsync() → JSON → Kafka (contract.events)
    │       │  JsonElement сериализуется обратно в JSON
    │
    ├──→ KafkaDbSinkRouter
            │
            ▼
         JsonSerializer.Deserialize<CdcMessage>()
            │  CdcField.Value = JsonElement
            │
            ▼
         IntegrationRepository.ConvertValue()
            │  Проверка: value is JsonElement → ExtractJsonValue()
            │  ExtractJsonValue() по ValueKind разбирает:
            │    String → ConvertJsonString() → datetime парсинг
            │    Number → long/double
            │    True/False → bool
            │    Null → null
            │
            ▼
         MSSQL INSERT/UPDATE/DELETE
```

## 2. Слабые места

### 2.1. Потеря типа при сериализации `object?`

**Проблема:** [`CdcField.Value`](src/Shared/CdcField.cs:13) объявлен как `object?`. 
- В [`WalReader.ExtractRowAsync`](src/PrimeCdcRouter/Services/WAL/WalReader.cs:274) туда кладётся `string` (результат `value.Get<string?>()`).
- При сериализации в JSON `System.Text.Json` видит `object?` и сериализует строку как JSON-строку `"\"value\""`.
- При десериализации `System.Text.Json` не знает, какой тип был исходно, и создаёт `JsonElement`.

**Последствия:**
- Весь [`IntegrationRepository`](src/KafkaDbSinkRouter/Repositories/IntegrationRepository.cs) забит логикой разбора `JsonElement` (`ConvertValue`, `ExtractJsonValue`, `ConvertJsonString`).
- В [`AggregateEventPublisher.CdcConsumerService`](src/AggregateEventPublisher/CdcConsumerService.cs:140) в `AggregateEvent.Data` попадает `JsonElement`, а не нормальные типы.
- `RelationsLookup` использует `JsonElement` как SQL-параметр — работает только потому что Npgsql вызывает `ToString()`.

### 2.2. `AggregateEvent.Data` содержит `JsonElement`

В [`AggregateEventPublisher.CdcConsumerService`](src/AggregateEventPublisher/CdcConsumerService.cs:140):
```csharp
Data = currentRow.ToDictionary(kvp => kvp.Key, kvp => kvp.Value?.Value)
```

`kvp.Value?.Value` — это `JsonElement` (после десериализации). 
- `AggregateEvent.Data` объявлен как `Dictionary<string, object?>?`.
- Потребитель `contract.events` получит JSON с `JsonElement` внутри, который при повторной десериализации снова станет `JsonElement`.

### 2.3. `RelationsLookup` использует `JsonElement` как SQL-параметр

В [`RelationJoin.LookupIdAsync`](src/AggregateEventPublisher/RelationJoin.cs:77):
```csharp
cmd.Parameters.AddWithValue("@id", pkValue);
```

`pkValue` — это `JsonElement` (строка или число). Npgsql конвертирует `JsonElement` через `ToString()`, что даёт:
- Для строк: `"value"` (с кавычками!) — **это баг!**
- Для чисел: `123` (нормально)

**Это критический баг:** если PK — строка, то SQL-запрос получит `@id = '"value"'` вместо `@id = 'value'`.

### 2.4. `KafkaPublisher` не idempotent

В [`KafkaPublisher`](src/PrimeCdcRouter/Services/Kafka/KafkaPublisher.cs:19-20):
```csharp
Acks = Acks.Leader,
EnableIdempotence = false,
```

Это нарушает требования из `.clinerules`:
> `EnableIdempotence = true` — идемпотентная отправка
> `Acks = All` — подтверждение от всех реплик

### 2.5. `BuildKey` сериализует `CdcField` целиком

В [`KafkaPublisher.BuildKey`](src/PrimeCdcRouter/Services/Kafka/KafkaPublisher.cs:69):
```csharp
var keyParts = message.Key.Select(kvp => $"{kvp.Key}={kvp.Value}");
```

`kvp.Value` — это `CdcField` (объект). `ToString()` даст имя типа, а не значение. Должно быть `kvp.Value.Value`.

### 2.6. Нет обработки `bytea` и бинарных типов

В [`PgTypeNames`](src/PrimeCdcRouter/Services/WAL/WalReader.cs:230) есть `bytea` (OID 17), но:
- `value.Get<string?>()` для `bytea` вернёт `null` или сломается.
- В `IntegrationRepository` нет обработки `bytea`.

### 2.7. `NormalizeTimestamp` избыточно сложен

В [`IntegrationRepository.NormalizeTimestamp`](src/KafkaDbSinkRouter/Repositories/IntegrationRepository.cs:276-315) ручной парсинг offset'ов. PostgreSQL pgoutput в Npgsql 10.x уже отдаёт timestamp в ISO-8601 формате. Нужно проверить, актуален ли этот код.

### 2.8. Разные `JsonSerializerOptions` в разных сервисах

- [`PrimeCdcRouter.CdcSerializer`](src/PrimeCdcRouter/Serialization/CdcSerializer.cs:8-12): `PropertyNamingPolicy = CamelCase`
- [`KafkaDbSinkRouter.CdcConsumerService`](src/KafkaDbSinkRouter/CdcConsumerService.cs:13-17): `PropertyNameCaseInsensitive = true, PropertyNamingPolicy = CamelCase`
- [`AggregateEventPublisher.CdcConsumerService`](src/AggregateEventPublisher/CdcConsumerService.cs:106): **дефолтные настройки** (без `PropertyNameCaseInsensitive`)

Это может привести к тому, что `AggregateEventPublisher` не сможет десериализовать сообщения с camelCase полями.

## 3. CBOR vs JSON

### 3.1. Что такое CBOR

CBOR (Concise Binary Object Representation, RFC 7049) — бинарный формат, аналогичный JSON по структуре, но:
- Компактнее JSON (~на 30-50% для типичных данных)
- Сохраняет типы (числа, строки, булевые, null, бинарные данные)
- Не требует схемы (self-describing)
- Поддерживается в .NET через `System.Text.Json` (с .NET 8+)

### 3.2. Плюсы CBOR для CDC

| Аспект | JSON | CBOR |
|--------|------|------|
| Размер сообщения | Большой (кавычки, запятые) | Компактнее |
| Типы данных | Теряются (object? → JsonElement) | Сохраняются нативно |
| Бинарные данные (bytea) | Base64 | Нативно |
| Производительность сериализации | Медленнее | Быстрее |
| Читаемость | Человекочитаемый | Нечитаемый |
| Kafka ecosystem | Встроенная поддержка | Нужен кастомный сериализатор |

### 3.3. Минусы CBOR

- Kafka Connect и другие инструменты не умеют читать CBOR "из коробки"
- Сложнее дебажить (нельзя посмотреть в Kafka UI)
- Нужен кастомный `ISerializer<T>` / `IDeserializer<T>` для Confluent.Kafka
- `AggregateEventPublisher` и `KafkaDbSinkRouter` нужно переписывать

### 3.4. Вердикт по CBOR

**CBOR не решает корневую проблему** — потерю типа из-за `object?`. Даже с CBOR, если `CdcField.Value` останется `object?`, десериализатор не узнает, что там была строка.

CBOR имеет смысл, если:
1. Мы переходим на strongly-typed схему (не `object?`, а конкретные типы)
2. Есть проблемы с размером сообщений в Kafka
3. Нужна поддержка бинарных данных

**Рекомендация:** CBOR — это оптимизация, а не решение проблемы с типами. Сначала нужно исправить архитектуру сериализации, потом можно рассмотреть CBOR как оптимизацию.

## 4. Рекомендации по исправлению

### 4.1. Критические (баги)

1. **`RelationsLookup` — `JsonElement` как SQL-параметр** ([`RelationJoin.cs:77`](src/AggregateEventPublisher/RelationJoin.cs:77))
   - Извлекать строковое значение из `JsonElement` перед передачей в SQL
   - `pkValue is JsonElement je ? je.GetString() ?? je.GetRawText() : pkValue`

2. **`KafkaPublisher.BuildKey` — неверное значение ключа** ([`KafkaPublisher.cs:69`](src/PrimeCdcRouter/Services/Kafka/KafkaPublisher.cs:69))
   - `kvp.Value` → `kvp.Value.Value` (извлекать значение из CdcField)

3. **`AggregateEventPublisher` — дефолтные `JsonSerializerOptions`** ([`CdcConsumerService.cs:106`](src/AggregateEventPublisher/CdcConsumerService.cs:106))
   - Добавить `PropertyNameCaseInsensitive = true`

### 4.2. Архитектурные

4. **Кастомный `JsonConverter<CdcField>`** — чтобы `Value` десериализовался как `string`, `long`, `double`, `bool` или `null`, а не `JsonElement`
   - Устраняет `JsonElement` во всём пайплайне
   - Упрощает `IntegrationRepository` (убрать `ConvertValue`, `ExtractJsonValue`, `ConvertJsonString`)
   - Упрощает `AggregateEventPublisher` (в `Data` попадают нормальные типы)

5. **`KafkaPublisher` — включить идемпотентность** ([`KafkaPublisher.cs:19-20`](src/PrimeCdcRouter/Services/Kafka/KafkaPublisher.cs:19-20))
   - `Acks = All`, `EnableIdempotence = true`

### 4.3. Оптимизационные

6. **Упростить `NormalizeTimestamp`** — проверить, нужен ли он вообще с Npgsql 10.x
7. **Рассмотреть CBOR** — после исправления архитектуры сериализации, как второй шаг

## 5. Диаграмма потока данных с типами

```mermaid
flowchart TD
    A["PostgreSQL WAL<br/>pgoutput"] -->|"value.Get<string?>()"| B["WalReader<br/>CdcField.Value = string"]
    B -->|"CdcSerializer.Serialize()<br/>System.Text.Json"| C["Kafka JSON<br/>CdcField.Value = JSON string"]
    C -->|"Deserialize<CdcMessage>"| D["AggregateEventPublisher<br/>CdcField.Value = JsonElement"]
    C -->|"Deserialize<CdcMessage>"| E["KafkaDbSinkRouter<br/>CdcField.Value = JsonElement"]
    
    D -->|"RelationsLookup<br/>JsonElement → SQL param"| F["БАГ: кавычки у строк"]
    D -->|"Data = JsonElement"| G["AggregateEvent → Kafka<br/>contract.events"]
    
    E -->|"ConvertValue<br/>JsonElement → object"| H["MSSQL<br/>IntegrationDB"]
    
    style F fill:#f99,stroke:#f00
    style D fill:#ff9,stroke:#f90
    style E fill:#ff9,stroke:#f90
```

## 6. Итог

**Корень проблемы:** `CdcField.Value` как `object?` + `System.Text.Json` не сохраняет тип.

**JsonElement** — это не баг, а симптом. Система работает, но:
- В `RelationsLookup` есть реальный баг с кавычками у строковых PK
- `KafkaPublisher.BuildKey` выдаёт неверный ключ
- `AggregateEventPublisher` использует дефолтные настройки JSON
- Код `IntegrationRepository` избыточно сложен из-за `JsonElement`

**CBOR** не решит проблему сам по себе. Сначала нужно исправить сериализацию `CdcField`.