# KafkaDbSinkRouter — Sink-сервис для Integration Database

## Обзор

KafkaDbSinkRouter — универсальный Sink-сервис, который читает CDC-события из Kafka и записывает их в Integration Database (MSSQL).

## Архитектура

```
┌─────────────┐     ┌─────────────┐     ┌─────────────┐
│  prime.cdc  │────▶│             │     │             │
└─────────────┘     │   Kafka     │────▶│  CdcConsumer│────▶┌─────────────────┐
                    │  Consumer   │     │  Service    │     │  Integration    │
                    │  (single)   │     │             │     │  Writer         │
                    └─────────────┘     └─────────────┘     │  (MSSQL)        │
                                                             └─────────────────┘
```

## Конфигурация

[`appsettings.json`](src/KafkaDbSinkRouter/appsettings.json):

```json
{
  "ConnectionString": "Server=localhost;Database=integration;User Id=sa;Password=IntegrationPass123!;TrustServerCertificate=True;Encrypt=False",
  "Kafka": {
    "bootstrapServers": "127.0.0.1:9094",
    "groupId": "kafka-db-sink-router",
    "topics": ["prime.cdc"]
  }
}
```

## Идемпотентность

### INSERT

```sql
INSERT INTO [prime].[payments] ([product], [amount], ...) VALUES (@product, @amount, ...)
```

### UPDATE

```sql
UPDATE [prime].[payments] SET [product] = @product, [amount] = @amount, ... WHERE [payment_id] = @payment_id
```

### DELETE

```sql
DELETE FROM [prime].[payments] WHERE [payment_id] = @payment_id
```

### Логирование

Каждое обработанное событие логируется:

```
INFO | CDC synced: product=prime entity=payments key=payment_id=123 op=INSERT
```

## Структура IntegrationDB

### Таблицы

| Таблица | Описание | Ключевые колонки |
|---------|----------|------------------|
| `contracts` | Договоры | `contract_id`, `product`, `product_code`, `participant_id`, `status` |
| `participants` | Участники | `participant_id`, `product`, `full_name`, `birth_date`, `status` |
| `accounts` | Счета | `account_id`, `product`, `contract_id`, `account_type`, `status` |
| `operations` | Операции | `operation_id`, `product`, `contract_id`, `operation_type` |
| `payments` | Платежи | `payment_id`, `product`, `external_ref`, `amount`, `operation_id` |
| `requests` | Заявки | `request_id`, `product`, `contract_id`, `request_type` |

### Именование таблиц

Каждое CDC-событие содержит `product` (домен) и `entity` (имя сущности).
Таблицы в IntegrationDB создаются по схеме: `[product].[entity]`.

Например:
- `product=prime, entity=contracts` → `prime.contracts`

## Запуск

```bash
cd src/KafkaDbSinkRouter
dotnet run
```

## Структура проекта

```
src/KafkaDbSinkRouter/
├── KafkaDbSinkRouter.csproj
├── appsettings.json
├── Program.cs
├── Config/
│   └── AppSettings.cs
├── Repositories/
│   ├── IIntegrationRepository.cs
│   └── IntegrationRepository.cs
└── Writers/
    └── IntegrationWriter.cs
