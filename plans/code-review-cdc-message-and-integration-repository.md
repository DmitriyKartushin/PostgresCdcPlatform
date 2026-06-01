# Code Review: CdcMessage.cs и IntegrationRepository.cs

## 1. Проблема: избыточность `ConvertStringValue`

### Текущая архитектура

```
Kafka (JSON) → CdcConsumerService (Deserialize) → CdcMessage (Dictionary<string, object?>)
    → IntegrationRepository.ConvertValues() → ConvertValue() → ConvertStringValue()
```

Проблема в том, что `ConvertStringValue` (строки 171–253) **пытается угадать тип значения по содержимому строки**:

1. Проверяет, похожа ли строка на дату (`value[4] == '-' && value[7] == '-'`)
2. Нормализует timestamp (пробел → T, offset +03 → +03:00)
3. Пробует 7 форматов `DateTimeOffset`, 7 форматов `DateTime`, 1 формат `Date`, 2 fallback-парсера
4. Если ничего не подошло — возвращает строку как есть

**Это работает, но ненадёжно:**
- Любая строка вида `"2026-01-01 ..."` будет интерпретирована как дата, даже если это не дата (например, `"2026-01-01-AB"` — код артикула)
- Если в PostgreSQL появится колонка `text` со значением `"2026-01-01 some text"`, она будет ошибочно преобразована в `DateTime`
- Логика нормализации timestamp хрупкая: ищет `LastIndexOf('+')` и `LastIndexOf('-')` — может сломаться на строках с дефисами
- Нет информации о схеме таблицы — мы не знаем, какие колонки действительно `DATETIME2` в MSSQL

### Корень проблемы

Данные приходят из Kafka как `Dictionary<string, object?>`, где значения — это `JsonElement` (после десериализации). Dapper не умеет работать с `JsonElement`, поэтому нужна конвертация. Но **конвертация строк в DateTime по эвристике** — это неправильный подход.

## 2. Анализ схемы MSSQL

Из `01-init.sql` видно, какие колонки имеют типы `DATETIME2` и `DATE`:

| Таблица | Колонка | Тип |
|---------|---------|-----|
| `prime.contracts` | `created_at` | `DATETIME2` |
| `prime.contracts` | `updated_at` | `DATETIME2` |
| `prime.contract_statuses` | `changed_at` | `DATETIME2` |
| `prime.participants` | `birth_date` | `DATE` |
| `prime.participants` | `created_at` | `DATETIME2` |
| `prime.beneficiaries` | `created_at` | `DATETIME2` |
| `prime.accounts` | `created_at` | `DATETIME2` |
| `prime.account_balances` | `updated_at` | `DATETIME2` |
| `prime.operations` | `created_at` | `DATETIME2` |
| `prime.payments` | `received_at` | `DATETIME2` |
| `prime.payment_statuses` | `changed_at` | `DATETIME2` |
| `prime.requests` | `created_at` | `DATETIME2` |
| `prime.request_statuses` | `changed_at` | `DATETIME2` |

Все datetime-колонки имеют суффикс `_at` или `_date` в названии.

## 3. Предлагаемое решение

### Вариант A (рекомендуемый): Type Mapping на основе metadata

**Идея:** Вместо эвристического парсинга всех строк, добавить metadata о типах колонок. Есть два под-варианта:

#### A1: Schema Registry на старте (предпочтительный)

При старте сервиса загружать информацию о схеме таблиц из MSSQL:

```sql
SELECT 
    c.TABLE_SCHEMA,
    c.TABLE_NAME, 
    c.COLUMN_NAME,
    c.DATA_TYPE
FROM INFORMATION_SCHEMA.COLUMNS c
WHERE c.TABLE_SCHEMA IN ('prime', 'flex', 'legacy')
  AND c.DATA_TYPE IN ('datetime2', 'datetime', 'date', 'smalldatetime')
```

Затем при конвертации значений проверять, является ли колонка datetime-типом, и только тогда парсить строку.

**Преимущества:**
- 100% точность — никаких ложных срабатываний
- Самодокументируемость — схема загружается автоматически
- Не требует изменений в конфигурации
- Легко тестируется

**Недостатки:**
- Дополнительный запрос к БД при старте
- Нужно обновлять metadata при изменении схемы (можно добавить reload по таймеру)

#### A2: Конфигурация колонок в appsettings

Добавить в конфигурацию список datetime-колонок для каждого продукта:

```json
{
  "DateTimeColumns": {
    "prime": ["created_at", "updated_at", "changed_at", "birth_date", "received_at"],
    "flex": ["created_at", "updated_at"],
    "legacy": ["created_at", "updated_at"]
  }
}
```

**Преимущества:**
- Простота реализации
- Не требует доступа к INFORMATION_SCHEMA

**Недостатки:**
- Ручное поддержание конфигурации
- Можно забыть обновить при добавлении новой таблицы

### Вариант B: Улучшить `ConvertStringValue` (минимальные изменения)

Если вариант A требует слишком много изменений, можно улучшить существующий подход:

1. **Добавить проверку на контекст колонки** — передавать имя колонки в `ConvertValue` и проверять, оканчивается ли оно на `_at` или `_date`
2. **Убрать избыточные форматы** — 14 explicit форматов + 2 fallback — это слишком много. PostgreSQL pgoutput всегда отдаёт в одном формате
3. **Убрать `NormalizeTimestamp`** — если pgoutput всегда отдаёт с пробелом, можно сразу парсить с кастомным форматом, а не нормализовать

### Вариант C: Использовать Dapper TypeHandler

Создать кастомный `SqlMapper.TypeHandler<DateTime>` или `SqlMapper.TypeHandler<string>`, который на стороне Dapper будет конвертировать строку в DateTime, если строка похожа на дату. Но это не решает проблему эвристики.

## 4. Дополнительные проблемы в IntegrationRepository.cs

### 4.1. Избыточное логирование на `Information` уровне

Строки 176, 180, 198, 218, 227, 236, 244, 248 — все используют `_logger.LogInformation`. Это означает, что **каждая вставка/обновление** будет генерировать 2-8 log entries уровня Information только на парсинг дат. В production это создаст шум.

**Решение:** Использовать `LogDebug` или `LogTrace` для отладочных сообщений о парсинге.

### 4.2. `ConvertStringValue` вызывается для ВСЕХ строк, а не только для datetime

Любая строковая колонка (NVARCHAR, VARCHAR) проходит через `ConvertStringValue`. Это лишние аллокации и проверки.

**Решение:** Проверять только если колонка — datetime (через schema metadata или по имени колонки).

### 4.3. Нет обработки `DateTime` vs `DateTime2` точности

MSSQL `DATETIME2` поддерживает точность до 100ns. PostgreSQL `timestamptz` может отдавать микросекунды (6 знаков). Текущий код возвращает `DateTime` (тик = 100ns), что должно работать, но стоит убедиться, что нет потери точности.

### 4.4. `NormalizeTimestamp` — хрупкая логика

```csharp
var plusPos = result.LastIndexOf('+');
```

Если в строке есть `+` в других местах (например, в JSON-значении), это сломается. Аналогично с `LastIndexOf('-')`.

**Решение:** Использовать регулярное выражение для поиска offset в конце строки: `[+-]\d{2}(:?\d{2})?$`.

### 4.5. Тесты не покрывают datetime-колонки

В `IntegrationWriterTests.cs` нет ни одного теста с datetime-значениями. Это серьёзный пробел.

## 5. План рефакторинга

### Шаг 1: Создать `ColumnTypeProvider` — загрузчик metadata о типах колонок

- Создать новый файл `src/KafkaDbSinkRouter/Services/ColumnTypeProvider.cs`
- При старте загружать из `INFORMATION_SCHEMA.COLUMNS` список datetime-колонок
- Кэшировать в `ConcurrentDictionary<(string Schema, string Table), HashSet<string>>`
- Добавить метод `IsDateTimeColumn(string schema, string table, string column)`

### Шаг 2: Рефакторинг `IntegrationRepository`

- Внедрить `ColumnTypeProvider` через DI
- В `ConvertValue` передавать имя колонки и проверять `ColumnTypeProvider.IsDateTimeColumn()`
- Убрать эвристический парсинг всех строк
- Понизить уровень логирования с `Information` до `Debug`

### Шаг 3: Упростить `ConvertStringValue`

- Убрать `NormalizeTimestamp` — заменить на прямое использование формата PostgreSQL
- Убрать избыточные форматы — оставить только те, что реально приходят из pgoutput
- Переписать на `DateTime.ParseExact` с одним форматом

### Шаг 4: Обновить тесты

- Добавить тесты для `ColumnTypeProvider`
- Добавить тесты для `IntegrationRepository` с datetime-колонками
- Добавить интеграционные тесты с реальной MSSQL

### Шаг 5: Обновить `CdcMessage.cs` (опционально)

- Рассмотреть возможность добавления типизированных полей вместо `Dictionary<string, object?>`
- Но это потребует изменений в `PrimeCdcRouter` — слишком масштабно для текущей задачи

## 6. Диаграмма: новая архитектура конвертации

```mermaid
flowchart TD
    A[Kafka JSON] --> B[CdcConsumerService]
    B --> C[IntegrationWriter]
    C --> D[IntegrationRepository]
    
    D --> E{ColumnTypeProvider}
    E --> F[INFORMATION_SCHEMA.COLUMNS<br>загружается при старте]
    
    D --> G[ConvertValues]
    G --> H{IsDateTimeColumn?}
    H -->|Да| I[ParseDateTime]
    H -->|Нет| J[Оставить как строку]
    
    I --> K[DateTime для Dapper]
    J --> L[string для Dapper]
    K --> M[MSSQL DATETIME2]
    L --> N[MSSQL NVARCHAR/VARCHAR]
```

## 7. Резюме

**Главная проблема:** `ConvertStringValue` пытается угадать тип данных по содержимому строки, что ненадёжно и избыточно.

**Решение:** Загружать metadata о типах колонок из MSSQL при старте сервиса и использовать её для точного определения, какие строки нужно парсить как даты.

**Дополнительно:** Понизить уровень логирования, упростить парсинг, добавить тесты.