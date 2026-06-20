# Анализ гарантии доставки и идемпотентности в PostgresCdcPlatform

## 1. Текущая архитектура (поток данных)

```mermaid
flowchart LR
    PG[(PostgreSQL\nWAL)]
    PR[PrimeCdcRouter\nWalReader]
    K1[Kafka\nprime.cdc]
    AEP[AggregateEventPublisher\nCdcConsumerService]
    K2[Kafka\ncontract.events]
    KDR[KafkaDbSinkRouter\nCdcConsumerService]
    MSSQL[(MSSQL\nIntegrationDB)]

    PG -- pgoutput\nlogical replication --> PR
    PR -- ProduceAsync --> K1
    K1 -- Consume --> AEP
    AEP -- SQL JOIN\ncontract_id lookup --> PG
    AEP -- ProduceAsync --> K2
    K2 -- Consume --> KDR
    KDR -- INSERT/UPDATE/DELETE --> MSSQL
```

## 2. Текущие механизмы защиты (что уже есть)

### 2.1 PrimeCdcRouter (KafkaPublisher)

| Механизм | Статус | Описание |
|----------|--------|----------|
| `EnableIdempotence = true` | ✅ | Идемпотентный продюсер — Kafka сам устраняет дубликаты при повторных отправках |
| `Acks = All` | ✅ | Подтверждение от всех реплик |
| `MessageSendMaxRetries = 3` | ✅ | 3 ретрая при ошибке отправки |
| `RetryBackoffMs = 100` | ✅ | Задержка между ретраями |
| `MessageTimeoutMs = 10000` | ✅ | Общий таймаут отправки |

### 2.2 AggregateEventPublisher (EventPublisher)

| Механизм | Статус | Описание |
|----------|--------|----------|
| `EnableIdempotence = true` | ✅ | Идемпотентный продюсер |
| `Acks = All` | ✅ | Подтверждение от всех реплик |
| `MessageSendMaxRetries = 3` | ✅ | 3 ретрая |
| `RetryBackoffMs = 100` | ✅ | Задержка между ретраями |

### 2.3 KafkaDbSinkRouter (IntegrationRepository)

| Механизм | Статус | Описание |
|----------|--------|----------|
| `INSERT` — прямой INSERT | ⚠️ | Нет проверки на дубликат — при повторе будет ошибка PK violation |
| `UPDATE` — прямой UPDATE | ✅ | Идемпотентно по своей природе (SET одних и тех же значений) |
| `DELETE` — прямой DELETE | ✅ | Идемпотентно (DELETE несуществующей строки — успех) |

### 2.4 Kafka-консьюмеры (оба сервиса)

| Механизм | Статус | Описание |
|----------|--------|----------|
| `EnableAutoCommit = true` | ⚠️ | Автокоммит смещений — риск потери сообщений при краше |
| `AutoOffsetReset = Earliest` | ✅ | При новой группе читаем с начала |
| `ConsumeException` — логирование | ✅ | Ошибки потребления логируются |
| `catch (Exception)` — логирование | ✅ | Все исключения логируются |

## 3. Анализ рисков по точкам отказа

### 3.1 PrimeCdcRouter → Kafka (prime.cdc)

```mermaid
flowchart LR
    subgraph "Риски PrimeCdcRouter → Kafka"
        A1[Краш после ProduceAsync\nно до подтверждения]
        A2[Сетевой таймаут\nпри отправке]
        A3[Дубликат при ретрае\nиз-за краша]
        A4[Потеря WAL-позиции\nпри краше]
    end
```

| Риск | Вероятность | Последствия | Существующая защита |
|------|-------------|-------------|---------------------|
| **R1: Краш после ProduceAsync, но до SetReplicationStatus** | Средняя | Сообщение ушло в Kafka, но WAL-позиция не сохранена → при перезапуске повторная отправка того же сообщения | `EnableIdempotence = true` защищает от дубликатов в Kafka (но не на уровне приложения) |
| **R2: Дубликат из-за ретроя продюсера** | Низкая | Kafka с идемпотентным продюсером сама устраняет дубликаты (по `producer id` + `sequence number`) | ✅ Защищено на уровне Kafka |
| **R3: Потеря сообщения при крахе до ProduceAsync** | Средняя | WAL-позиция не обновлена → при перезапуске сообщение будет отправлено снова (не потеряно) | ✅ WAL гарантирует at-least-once |
| **R4: Ошибка маппинга (нет mapping для таблицы)** | Низкая | Сообщение молча пропускается | ⚠️ Только лог `LogDebug` — нет метрик/alerting |

**Вывод по PrimeCdcRouter:** Гарантия **at-least-once** за счёт WAL + идемпотентный продюсер. Дубликаты возможны, но Kafka их устраняет на уровне топика.

### 3.2 AggregateEventPublisher (потребление + публикация)

```mermaid
flowchart LR
    subgraph "Риски AggregateEventPublisher"
        B1[Дубликат CDC-сообщения\nиз Kafka prime.cdc]
        B2[Краш после SQL JOIN\nно до публикации в contract.events]
        B3[Ошибка SQL JOIN\nне найден contract_id]
        B4[Гонка: два экземпляра\nсервиса]
    end
```

| Риск | Вероятность | Последствия | Существующая защита |
|------|-------------|-------------|---------------------|
| **R5: Дубликат из Kafka prime.cdc** | Средняя | Одно и то же изменение строки обрабатывается дважды → два одинаковых события в contract.events | ⚠️ **Нет защиты** — `EnableAutoCommit = true` + нет deduplication |
| **R6: Краш после публикации в contract.events, но до коммита offset** | Средняя | Событие ушло в contract.events, но offset не закоммичен → повторная обработка → дубликат | ⚠️ **Нет защиты** — нужна идемпотентность на стороне потребителя |
| **R7: SQL JOIN не нашёл contract_id** | Средняя | Сообщение пропущено (лог `LogDebug`) — данные потеряны для внешней системы | ⚠️ Только лог — нет dead letter queue |
| **R8: Два экземпляра AEP в одной группе** | Низкая | Kafka разделит партиции между ними — корректная работа | ✅ Kafka consumer group rebalancing |

**Вывод по AggregateEventPublisher:** Самое слабое звено — **нет идемпотентности на стороне потребителя**. Дубликаты из Kafka prime.cdc или повторная обработка из-за краша приводят к дубликатам в contract.events.

### 3.3 KafkaDbSinkRouter (потребление + запись в MSSQL)

```mermaid
flowchart LR
    subgraph "Риски KafkaDbSinkRouter → MSSQL"
        C1[Дубликат из Kafka\ncontract.events]
        C2[Краш после INSERT\nно до коммита offset]
        C3[PK violation при\nповторном INSERT]
        C4[Сетевой таймаут\nпри записи в MSSQL]
    end
```

| Риск | Вероятность | Последствия | Существующая защита |
|------|-------------|-------------|---------------------|
| **R9: Дубликат из Kafka contract.events** | Средняя | Повторная попытка INSERT → **PK violation** (падение сервиса) | ❌ **Критично** — прямой INSERT без проверки |
| **R10: UPDATE после DELETE** | Низкая | UPDATE несуществующей строки — 0 rows affected, но ошибки нет | ⚠️ Не ошибка, но данные рассинхронизируются |
| **R11: DELETE после INSERT** | Низкая | OK — идемпотентно | ✅ |
| **R12: Краш в середине batch** | Средняя | Часть сообщений обработана, часть нет | ⚠️ `EnableAutoCommit = true` — риск пропуска сообщений |

**Вывод по KafkaDbSinkRouter:** **Критическая проблема** — INSERT без идемпотентности. При дубликате сообщения сервис упадёт с PK violation.

## 4. Рекомендуемые методы защиты

### 4.1 Уровень 1: Идемпотентность на стороне KafkaDbSinkRouter (MSSQL)

**Проблема:** `INSERT INTO [prime].[payments] ...` — при повторе будет ошибка.

**Решение: MERGE (Upsert) вместо INSERT**

```sql
MERGE [prime].[payments] AS target
USING (SELECT @payment_id AS payment_id, @product AS product, ...) AS source
ON target.payment_id = source.payment_id
WHEN MATCHED THEN
    UPDATE SET product = source.product, ...
WHEN NOT MATCHED THEN
    INSERT (payment_id, product, ...) VALUES (source.payment_id, source.product, ...);
```

**Преимущества:**
- INSERT и UPDATE становятся идемпотентными
- При повторе сообщения — обновление существующей строки
- Нет PK violation

**Недостатки:**
- MERGE может быть медленнее на высоких нагрузках
- Требует знания всех колонок таблицы

**Альтернатива: `IF NOT EXISTS` + INSERT / `IF EXISTS` + UPDATE**

```sql
IF NOT EXISTS (SELECT 1 FROM [prime].[payments] WHERE payment_id = @payment_id)
    INSERT INTO [prime].[payments] (...) VALUES (...)
ELSE
    UPDATE [prime].[payments] SET ... WHERE payment_id = @payment_id
```

### 4.2 Уровень 2: Deduplication на стороне потребителей

**Проблема:** Дубликаты из Kafka (из-за краша или ребалансировки) не детектятся.

**Решение: Таблица processed_messages для отслеживания обработанных сообщений**

```sql
CREATE TABLE [cdc].[processed_messages] (
    topic NVARCHAR(255) NOT NULL,
    partition INT NOT NULL,
    offset BIGINT NOT NULL,
    processed_at DATETIME2 NOT NULL DEFAULT GETUTCDATE(),
    PRIMARY KEY (topic, partition, offset)
);
```

**Логика работы:**
1. Перед обработкой сообщения — проверяем `processed_messages` по `topic + partition + offset`
2. Если запись есть — пропускаем (уже обработано)
3. Если нет — обрабатываем и вставляем запись в той же транзакции

**Для KafkaDbSinkRouter (MSSQL):** Таблица `processed_messages` в той же БД — атомарность через транзакцию.

**Для AggregateEventPublisher (PostgreSQL):** Таблица `cdc.processed_messages` в prime_db — атомарность через транзакцию.

### 4.3 Уровень 3: At-least-once + ручной коммит offset

**Проблема:** `EnableAutoCommit = true` — риск потери сообщений.

**Решение: Ручной коммит offset после успешной обработки**

```csharp
var config = new ConsumerConfig
{
    ...
    EnableAutoCommit = false  // ручной коммит
};

// После успешной обработки:
_consumer.Commit(result);
```

**Преимущества:**
- Сообщение не будет закоммичено, пока не обработано
- При краше — повторная обработка (at-least-once)
- В комбинации с идемпотентностью — безопасно

### 4.4 Уровень 4: Dead Letter Queue (DLQ)

**Проблема:** Сообщения, которые не удалось обработать (нет contract_id, ошибка десериализации), теряются.

**Решение: Отправка проблемных сообщений в DLQ-топик**

```csharp
catch (Exception ex)
{
    _logger.LogError(ex, "Failed to process message: {Key}", message.Key);
    await _deadLetterPublisher.PublishAsync(message, ex, cancellationToken);
}
```

**DLQ-топики:**
- `prime.cdc.dlq` — для AggregateEventPublisher
- `contract.events.dlq` — для KafkaDbSinkRouter

### 4.5 Уровень 5: Мониторинг и observability

| Метрика | Описание |
|---------|----------|
| `cdc.processed_total` | Количество обработанных сообщений |
| `cdc.skipped_total` | Количество пропущенных (нет contract_id) |
| `cdc.dlq_total` | Количество сообщений в DLQ |
| `cdc.duplicate_detected_total` | Количество обнаруженных дубликатов |
| `cdc.processing_duration_ms` | Время обработки одного сообщения |

## 5. Приоритет реализации

```mermaid
flowchart TD
    P1[P1: INSERT WHERE NOT EXISTS\nв IntegrationRepository.cs] --> P2
    P2[P2: Ручной коммит offset\nEnableAutoCommit = false] --> P3
    P3[P3: Таблица processed_messages\nдля deduplication] --> P4
    P4[P4: Dead Letter Queue\nдля проблемных сообщений] --> P5
    P5[P5: Метрики и мониторинг]

    style P1 fill:#ff4444,color:white
    style P2 fill:#ff8844,color:white
    style P3 fill:#ffaa44,color:white
    style P4 fill:#88cc44,color:white
    style P5 fill:#44aaff,color:white
```

| Приоритет | Изменение | Где | Сложность | Эффект |
|-----------|-----------|-----|-----------|--------|
| **P1** | `INSERT` → `INSERT ... WHERE NOT EXISTS` с динамическим ключом | `IntegrationRepository.cs:49` | Низкая | Устраняет PK violation при дубликатах |
| **P2** | Ручной коммит offset | Оба `CdcConsumerService` | Средняя | Гарантия at-least-once |
| **P3** | Таблица processed_messages | `KafkaDbSinkRouter` + `AggregateEventPublisher` | Средняя | Детекция и пропуск дубликатов |
| **P4** | Dead Letter Queue | Оба сервиса | Средняя | Ни одно сообщение не теряется |
| **P5** | Метрики (OpenTelemetry/Prometheus) | Все сервисы | Высокая | Visibility в работу пайплайна |

## 6. Итоговая схема защиты

```mermaid
flowchart TD
    PG[(PostgreSQL\nWAL)]
    PR[PrimeCdcRouter]
    K1[Kafka prime.cdc\n🔒 Идемпотентный продюсер\nAcks=All]
    AEP[AggregateEventPublisher\n🔒 Ручной коммит offset\n🔒 Dedup через processed_messages\n🔒 DLQ]
    K2[Kafka contract.events\n🔒 Идемпотентный продюсер\nAcks=All]
    KDR[KafkaDbSinkRouter\n🔒 Ручной коммит offset\n🔒 INSERT WHERE NOT EXISTS\n🔒 Dedup через processed_messages\n🔒 DLQ]
    MSSQL[(MSSQL IntegrationDB\n🔒 Идемпотентный INSERT\nчерез WHERE NOT EXISTS)]

    PG -->|WAL at-least-once| PR
    PR -->|at-least-once| K1
    K1 -->|at-least-once| AEP
    AEP -->|exactly-once processing| K2
    K2 -->|at-least-once| KDR
    KDR -->|exactly-once delivery| MSSQL
```

## 7. Что НЕ нужно делать (антипаттерны)

| Антипаттерн | Почему нет |
|-------------|------------|
| Транзакционный продюсер Kafka | Сложно, дорого, не нужно для CDC |
| Exactly-once semantics (EOS) Kafka | Требует транзакционного продюсера + consumer transactional API — избыточно |
| Двухфазный коммит (XA) | Kafka не поддерживает XA |
| Блокирующие очереди в памяти | Потеря данных при краше |
| `Thread.Sleep` для ретроев | Нарушает правила проекта — используйте `Task.Delay` |

## 8. Заключение

Текущая архитектура уже имеет базовый уровень защиты:
- Идемпотентные продюсеры в обоих Kafka-писателях
- WAL гарантирует at-least-once от PostgreSQL

**Критические пробелы:**
1. ❌ **INSERT без идемпотентности** в KafkaDbSinkRouter — PK violation при дубликате
2. ❌ **AutoCommit** — риск потери сообщений при краше
3. ❌ **Нет deduplication** — дубликаты проходят насквозь
4. ❌ **Нет DLQ** — проблемные сообщения теряются

**После внедрения P1-P4** система будет обеспечивать **end-to-end exactly-once processing** (с учётом идемпотентности на стороне MSSQL).