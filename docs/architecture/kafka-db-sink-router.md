# KafkaDbSinkRouter — Sink-сервис для Integration Database

## Обзор

KafkaDbSinkRouter — универсальный Sink-сервис, который читает CDC-события из Kafka и записывает их в Integration Database (MSSQL).

## Архитектура

```
┌─────────────┐     ┌─────────────┐     ┌─────────────┐
│  prime.cdc  │────▶│             │     │             │
└─────────────┘     │             │     │             │
┌─────────────┐     │   Kafka     │────▶│  CdcConsumer│────▶┌─────────────────┐
│  flex.cdc   │────▶│  Consumer   │     │  Service    │     │  Integration    │
└─────────────┘     │  (single)   │     │             │     │  Writer         │
┌─────────────┐     │             │     │             │     │  (MSSQL)        │
│ legacy.cdc  │────▶│             │     │             │     └─────────────────┘
└─────────────┘     └─────────────┘     └─────────────┘
```

## Почему один consumer?

Один consumer подписан на все три топика (`prime.cdc`, `flex.cdc`, `legacy.cdc`):

1. **IntegrationDB** — единая таблица с колонкой `product`, нет смысла разделять consumer'ы
2. **Идемпотентность** — один consumer гарантирует отсутствие race conditions при записи
3. **Простота** — меньше кода, проще поддерживать

## Конфигурация

```yaml
connection_string: "Server=localhost;Database=integration_db;User Id=sa;Password=IntegrationPass123!;TrustServerCertificate=True;Encrypt=False"

kafka:
  bootstrap_servers: "localhost:9092"
  group_id: "kafka-db-sink-router"
  topics:
    - "prime.cdc"
    - "flex.cdc"
    - "legacy.cdc"
```

## Идемпотентность

### INSERT/UPDATE → MERGE

```sql
IF EXISTS (SELECT 1 FROM [payments] t WHERE [payment_id] = @payment_id)
BEGIN
    UPDATE [payments] SET [product] = @product, [amount] = @amount, ... WHERE [payment_id] = @payment_id
END
ELSE
BEGIN
    INSERT INTO [payments] ([product], [amount], ...) VALUES (@product, @amount, ...)
END
```

### DELETE

```sql
DELETE FROM [payments] WHERE [payment_id] = @payment_id
```

### Логирование

Каждое обработанное событие логируется через Serilog:

```
INFO | CDC synced: product=prime entity=payments key=payment_id=123 op=INSERT
```

## Структура IntegrationDB

### Таблицы

| Таблица | Описание | Ключевые колонки |
|---------|----------|------------------|
| `contracts` | Договоры всех доменов | `contract_id`, `product`, `product_code`, `participant_id`, `status` |
| `participants` | Участники всех доменов | `participant_id`, `product`, `full_name`, `birth_date`, `status` |
| `accounts` | Счета всех доменов | `account_id`, `product`, `contract_id`, `account_type`, `status` |
| `operations` | Операции всех доменов | `operation_id`, `product`, `contract_id`, `operation_type` |
| `payments` | Платежи всех доменов | `payment_id`, `product`, `external_ref`, `amount`, `operation_id` |
| `requests` | Заявки всех доменов | `request_id`, `product`, `contract_id`, `request_type` |
| `contracts` | Записи о договорах |
| `participants` | Записи об участниках |
| `accounts` | Записи о счетах |
| `operations` | Записи об операциях |
| `payments` | Записи о платежах |
| `requests` | Записи о заявках |

### Именование таблиц

Каждое CDC-событие содержит `product` (домен: prime, flex, legacy) и `entity` (имя сущности).
Таблицы в IntegrationDB создаются по схеме: `[product].[entity]`.

Например:
- `product=prime, entity=contracts` → `prime.contracts`
- `product=flex, entity=payments` → `flex.payments`

## Запуск

```bash
cd src/KafkaDbSinkRouter
dotnet run
```

## Структура проекта

```
src/KafkaDbSinkRouter/
├── KafkaDbSinkRouter.csproj
├── appsettings.yaml
├── Program.cs
├── CdcMessage.cs
├── Config/
│   └── AppSettings.cs
└── Writers/
    └── IntegrationWriter.cs
```
