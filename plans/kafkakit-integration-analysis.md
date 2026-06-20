# Анализ применения KafkaKitOnNet в PostgresCdcPlatform

## 1. Что такое KafkaKitOnNet?

**KafkaKitOnNet** — модульный фреймворк поверх Confluent.Kafka для .NET, предоставляющий:

- **Готовые типы продюсеров**: Basic, Idempotent, Transactional, Batched, TransactionalBatched
- **Готовые типы консьюмеров**: Basic, ManualCommit, Batched, Transactional
- **Middleware pipeline** — цепочка обработки (логирование, retry, метрики)
- **DI-интеграция** — единый entry-point `AddKafkaKitOnNet()`
- **Saga** — распределённые транзакции (orchestration + choreography)
- **Delayed** — отложенная обработка сообщений
- **Topic management** — автосоздание топиков при старте

## 2. Сравнение: текущая реализация vs KafkaKitOnNet

### 2.1 Producer (PrimeCdcRouter → Kafka)

| Аспект | Текущая реализация | KafkaKitOnNet |
|--------|-------------------|---------------|
| **Класс** | [`KafkaPublisher`](src/PrimeCdcRouter/Services/Kafka/KafkaPublisher.cs) | `IdempotentProducer` |
| **Идемпотентность** | ✅ `EnableIdempotence = true` | ✅ Автоматически |
| **Acks** | ✅ `Acks.All` | ✅ Автоматически |
| **Retry** | ⚠️ `MessageSendMaxRetries = 3` (встроенный Kafka) | ✅ + Retry middleware (экспоненциальная задержка) |
| **Middleware** | ❌ Нет | ✅ Logging, Metrics, Retry |
| **Сериализация** | ⚠️ `CdcSerializer.Serialize` (ручная) | ✅ Автоматическая (JSON/CBOR) |
| **DI-регистрация** | ⚠️ Ручная в `Program.cs` | ✅ `AddKafkaKitOnNet()` |

### 2.2 Consumer (AggregateEventPublisher)

| Аспект | Текущая реализация | KafkaKitOnNet |
|--------|-------------------|---------------|
| **Класс** | [`CdcConsumerService`](src/AggregateEventPublisher/CdcConsumerService.cs) | `ManualCommitConsumer<CdcMessage>` |
| **Manual Commit** | ❌ `EnableAutoCommit = true` | ✅ `EnableAutoCommit = false` |
| **Retry** | ❌ Нет | ✅ RetryConsumerMiddleware |
| **DLQ** | ❌ Нет | ✅ Можно через middleware |
| **Middleware** | ❌ Нет | ✅ Logging, Metrics, Retry |
| **Deserialization** | ⚠️ `JsonSerializer.Deserialize` (ручная) | ✅ Автоматическая |

### 2.3 Consumer (KafkaDbSinkRouter)

| Аспект | Текущая реализация | KafkaKitOnNet |
|--------|-------------------|---------------|
| **Класс** | [`CdcConsumerService`](src/KafkaDbSinkRouter/CdcConsumerService.cs) | `ManualCommitConsumer<CdcMessage>` |
| **Manual Commit** | ❌ `EnableAutoCommit = true` | ✅ |
| **Retry** | ❌ Нет | ✅ |
| **DLQ** | ❌ Нет | ✅ |

### 2.4 Producer (AggregateEventPublisher → contract.events)

| Аспект | Текущая реализация | KafkaKitOnNet |
|--------|-------------------|---------------|
| **Класс** | [`EventPublisher`](src/AggregateEventPublisher/EventPublisher.cs) | `IdempotentProducer` |
| **Идемпотентность** | ✅ | ✅ |
| **Middleware** | ❌ | ✅ |

## 3. Что KafkaKitOnNet ДАЁТ нашему проекту

### 3.1 Готовые решения для наших проблем (из предыдущего анализа)

| Наша проблема | Решение через KafkaKitOnNet | Сложность внедрения |
|--------------|---------------------------|---------------------|
| **P1: MERGE вместо INSERT** | Не относится к KafkaKitOnNet — это уровень MSSQL | Низкая (своя реализация) |
| **P2: Ручной коммит offset** | `ManualCommitConsumer` — уже готов | Низкая (замена класса) |
| **P3: Deduplication** | Не встроен — нужен свой middleware или `TransactionalConsumer` | Средняя |
| **P4: Dead Letter Queue** | Кастомный middleware — легко добавить | Средняя |
| **P5: Retry с экспоненциальной задержкой** | `RetryConsumerMiddleware` — готов | Низкая (включить в конфиге) |
| **P6: Метрики** | `MetricsConsumerMiddleware` — готов | Низкая |

### 3.2 Дополнительные возможности

| Возможность | Описание | Применимость к нам |
|-------------|----------|-------------------|
| **TransactionalConsumer** | Exactly-Once read-process-write в одной транзакции Kafka | 🟡 Избыточно для CDC, но полезно для AggregateEventPublisher |
| **BatchedConsumer** | Пакетная обработка сообщений | 🟡 Полезно для KafkaDbSinkRouter (batch insert) |
| **BatchedProducer** | Пакетная отправка | 🔴 Не нужно (CDC-события по одному) |
| **Saga** | Распределённые транзакции с компенсациями | 🔴 Избыточно для текущей архитектуры |
| **Delayed** | Отложенная обработка | 🔴 Не нужно |
| **TopicManagement** | Автосоздание топиков | 🟢 Полезно для dev-среды |
| **CBOR-сериализация** | Бинарный формат, быстрее JSON | 🟡 Можно, но JSON удобнее для отладки |

## 4. Предлагаемая архитектура с KafkaKitOnNet

```mermaid
flowchart TD
    subgraph "Текущая архитектура (ручная работа с Confluent.Kafka)"
        PR[PrimeCdcRouter\nKafkaPublisher\nручной Producer]
        AEP[AggregateEventPublisher\nCdcConsumerService\nручной Consumer + ручной Producer]
        KDR[KafkaDbSinkRouter\nCdcConsumerService\nручной Consumer]
    end

    subgraph "Архитектура с KafkaKitOnNet"
        PR2[PrimeCdcRouter\nIdempotentProducer\nиз KafkaKitOnNet]
        AEP2[AggregateEventPublisher\nManualCommitConsumer\n+ IdempotentProducer\nиз KafkaKitOnNet]
        KDR2[KafkaDbSinkRouter\nManualCommitConsumer\nиз KafkaKitOnNet]
        MW[Middleware Pipeline\nLogging + Retry + Metrics\nобщий для всех]
    end

    PR2 --> MW
    AEP2 --> MW
    KDR2 --> MW
```

### 4.1 Что остаётся своим

KafkaKitOnNet **не заменяет**:
- **WalReader** — чтение WAL PostgreSQL (Npgsql logical replication)
- **RelationsLookup** — SQL JOIN для поиска contract_id
- **IntegrationRepository** — запись в MSSQL (MERGE)
- **CdcMessage** — модель данных (останется в Shared)
- **Конфигурация** — YAML + appsettings.json

### 4.2 Что заменяется на KafkaKitOnNet

| Компонент | Было | Стало |
|-----------|------|-------|
| KafkaPublisher | Свой класс | `IdempotentProducer` из KafkaKitOnNet |
| EventPublisher | Свой класс | `IdempotentProducer` из KafkaKitOnNet |
| CdcConsumerService (AEP) | Свой BackgroundService | `ManualCommitConsumer<CdcMessage>` |
| CdcConsumerService (KDR) | Свой BackgroundService | `ManualCommitConsumer<CdcMessage>` |
| Обработка ошибок | Ручные try/catch | RetryConsumerMiddleware |
| Логирование Kafka | Ручное | LoggingConsumerMiddleware |
| Метрики | Нет | MetricsConsumerMiddleware |

## 5. Варианты внедрения

### Вариант A: Полная миграция на KafkaKitOnNet (рекомендуемый)

**Что делаем:**
1. Добавляем nuget-ссылку на KafkaKitOnNet во все три проекта
2. В `PrimeCdcRouter` — заменяем `KafkaPublisher` на `IdempotentProducer`
3. В `AggregateEventPublisher` — заменяем `CdcConsumerService` + `EventPublisher` на `ManualCommitConsumer<CdcMessage>` + `IdempotentProducer`
4. В `KafkaDbSinkRouter` — заменяем `CdcConsumerService` на `ManualCommitConsumer<CdcMessage>`
5. Настраиваем middleware (Retry, Logging, Metrics) через `AddKafkaKitOnNet()`

**Плюсы:**
- Единообразная работа с Kafka во всех сервисах
- Готовые решения для ручного коммита, retry, метрик
- Меньше boilerplate-кода
- Middleware pipeline — легко добавлять новое поведение

**Минусы:**
- Зависимость от внешней библиотеки
- Нужно переписать 3 consumer/producer класса
- Нужно адаптировать `CdcMessage` под сериализацию KafkaKitOnNet

### Вариант B: Точечное использование (только ManualCommitConsumer)

**Что делаем:**
- Берём только `ManualCommitConsumer` из KafkaKitOnNet
- Остальное оставляем как есть
- Retry и метрики реализуем своими middleware

**Плюсы:**
- Меньше изменений
- Меньше зависимостей

**Минусы:**
- Всё равно нужно адаптировать интерфейсы
- Нет единообразия
- Retry и метрики всё равно нужно писать

### Вариант C: Своя реализация по образу KafkaKitOnNet

**Что делаем:**
- Изучаем архитектуру KafkaKitOnNet (middleware pipeline, ManualCommitConsumer)
- Реализуем то же самое своими силами, но только нужные компоненты

**Плюсы:**
- Полный контроль
- Нет внешних зависимостей
- Можно учесть специфику CDC

**Минусы:**
- Больше работы
- Нужно поддерживать свой код
- Выше риск багов

## 6. Рекомендация

**Вариант A** — полная миграция на KafkaKitOnNet.

Обоснование:
1. KafkaKitOnNet уже лежит в `D:\Repos\KafkaKitOnNet` — это наша внутренняя библиотека
2. Она решает ровно те проблемы, которые мы выявили: ручной коммит, retry, метрики
3. Middleware pipeline — это именно то, что нужно для DLQ и кастомной обработки
4. Не нужно изобретать велосипед — всё уже написано и протестировано (есть integration tests с Testcontainers)
5. Saga-модуль может пригодиться в будущем для распределённых транзакций между PostgreSQL и MSSQL

## 7. План миграции

```mermaid
flowchart LR
    S1[Step 1\nДобавить nuget-ссылку\nво все проекты] --> S2
    S2[Step 2\nPrimeCdcRouter\nIdempotentProducer\nвместо KafkaPublisher] --> S3
    S3[Step 3\nAggregateEventPublisher\nManualCommitConsumer\n+ IdempotentProducer] --> S4
    S4[Step 4\nKafkaDbSinkRouter\nManualCommitConsumer] --> S5
    S5[Step 5\nMiddleware\nRetry + Logging + Metrics] --> S6
    S6[Step 6\nDLQ middleware\nкастомный] --> S7
    S7[Step 7\nMERGE в MSSQL\nнезависимо от KafkaKitOnNet]
```

### Step 1: Добавить зависимость
```xml
<!-- Во все .csproj, где есть Kafka -->
<ProjectReference Include="..\..\KafkaKitOnNet\src\KafkaKitOnNet.Extensions\KafkaKitOnNet.Extensions.csproj" />
```

### Step 2: PrimeCdcRouter — замена KafkaPublisher
```csharp
// Было:
services.AddSingleton<KafkaPublisher>(...);

// Стало:
builder.Services.AddKafkaKitOnNet(options =>
{
    options.BootstrapServers = cdcSettings.Kafka.BootstrapServers;
    options.Producer.Mode = ProducerMode.Idempotent;
});
// IKafkaProducer внедряется через DI
```

### Step 3: AggregateEventPublisher — замена consumer + producer
```csharp
// Было: ручной CdcConsumerService + EventPublisher
// Стало:
builder.Services.AddKafkaKitOnNet(options =>
{
    options.BootstrapServers = kafkaSettings.BootstrapServers;
    options.Producer.Mode = ProducerMode.Idempotent;
    options.Consumer.GroupId = kafkaSettings.GroupId;
    options.Consumer.Mode = ConsumerMode.ManualCommit;
    options.Consumer.EnableAutoCommit = false;
    options.Consumer.Retry = new RetryOptions { Enabled = true, MaxRetryCount = 3 };
});
```

### Step 4: KafkaDbSinkRouter — замена consumer
Аналогично Step 3, но без producer.

### Step 5: Middleware
```csharp
// Кастомный middleware для DLQ
public class DeadLetterMiddleware : IConsumerMiddleware
{
    public ConsumerDelegate<T> Use<T>(ConsumerDelegate<T> next)
    {
        return async context =>
        {
            try
            {
                await next(context);
            }
            catch (Exception ex)
            {
                // Отправка в DLQ
                context.IsHandled = false;
                throw;
            }
        };
    }
}
```

## 8. Что НЕ меняется

| Компонент | Причина |
|-----------|---------|
| [`WalReader`](src/PrimeCdcRouter/Services/WAL/WalReader.cs) | Работает с Npgsql logical replication, не с Kafka |
| [`RelationsLookup`](src/AggregateEventPublisher/RelationJoin.cs) | SQL JOIN для поиска contract_id |
| [`IntegrationRepository`](src/KafkaDbSinkRouter/Repositories/IntegrationRepository.cs) | MERGE-запись в MSSQL |
| [`CdcMessage`](src/Shared/CdcMessage.cs) | Модель данных, остаётся в Shared |
| [`CdcSerializer`](src/PrimeCdcRouter/Serialization/CdcSerializer.cs) | Можно заменить на ISerializer из KafkaKitOnNet, но не обязательно |
| YAML-конфигурация | Остаётся для relations и aggregate |

## 9. Итоговое сравнение подходов

| Критерий | Текущий план (свои доработки) | KafkaKitOnNet |
|----------|------------------------------|---------------|
| **Объём изменений** | ~12 файлов | ~8 файлов (замена, не доработка) |
| **Ручной коммит** | Писать самим | Готовый ManualCommitConsumer |
| **Retry** | Писать RetryConsumerMiddleware | Готовый RetryConsumerMiddleware |
| **DLQ** | Писать DeadLetterPublisher | Писать DeadLetterMiddleware |
| **Метрики** | Писать MetricsConsumerMiddleware | Готовый MetricsConsumerMiddleware |
| **Тесты** | Писать всё с нуля | Уже есть integration tests |
| **Зависимости** | Нет новых | Зависимость от KafkaKitOnNet |
| **Время внедрения** | ~3-4 дня | ~1-2 дня |
| **Риски** | Баги в новой реализации | Баги в KafkaKitOnNet (но они уже оттестированы) |