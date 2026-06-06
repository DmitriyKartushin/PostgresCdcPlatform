# Упрощение схемы базы данных: contracts → accounts → payments

## Текущая проблема

Сейчас в схеме 11 таблиц со сложными связями:
- contracts → contract_statuses
- participants → beneficiaries
- accounts → account_balances
- operations → operation_items
- payments → payment_statuses
- requests → request_statuses

RelationsLookup в AggregateEventPublisher использует сложные JOIN'ы через несколько таблиц (например, payment_statuses → payments → operations → contracts), что избыточно для демонстрации.

## Целевая схема

Всего 3 таблицы с простой линейной связью:

```
contracts (1) ──→ accounts (N) ──→ payments (N)
```

### contracts
| Поле | Тип | Описание |
|------|-----|----------|
| contract_id | BIGINT PK | ID контракта |
| product_code | VARCHAR(50) | Код продукта |
| participant_id | BIGINT | ID участника (владельца) |
| status | VARCHAR(50) | Статус |
| created_at | TIMESTAMPTZ | Дата создания |
| updated_at | TIMESTAMPTZ | Дата обновления |

### accounts
| Поле | Тип | Описание |
|------|-----|----------|
| account_id | BIGINT PK | ID счёта |
| contract_id | BIGINT FK → contracts | Контракт |
| account_type | VARCHAR(50) | Тип счёта |
| status | VARCHAR(50) | Статус |
| created_at | TIMESTAMPTZ | Дата создания |

### payments
| Поле | Тип | Описание |
|------|-----|----------|
| payment_id | BIGINT PK | ID платежа |
| account_id | BIGINT FK → accounts | Счёт |
| external_ref | VARCHAR(255) | Внешний ref |
| amount | NUMERIC(18,2) | Сумма |
| received_at | TIMESTAMPTZ | Дата получения |

## Логика поиска contract_id в AggregateEventPublisher

| Таблица | contract_id находится |
|---------|----------------------|
| contracts | Прямо в строке (contracts.contract_id) |
| accounts | Прямо в строке (accounts.contract_id) |
| payments | Через SQL: `SELECT a.contract_id FROM prime.accounts a WHERE a.account_id = @account_id` |

## План изменений

### 1. db/init/prime/01-init.sql
- Удалить таблицы: contract_statuses, participants, beneficiaries, account_balances, operations, operation_items, payment_statuses, requests, request_statuses
- Оставить: contracts, accounts, payments
- У payments изменить FK: было `operation_id → operations`, стало `account_id → accounts`
- Убрать из publication удалённые таблицы

### 2. db/init/integration/01-init.sql
- Аналогично удалить таблицы
- У payments изменить FK

### 3. src/PrimeCdcRouter/Mapping/prime.mapping.yaml
- Оставить только contracts, accounts, payments

### 4. src/AggregateEventPublisher/appsettings.yaml
- Упростить relations: оставить только contracts, accounts, payments
- Для payments: JOIN через accounts для поиска contract_id

### 5. docs/domains/product-domain-tables.md
- Переписать под новую упрощённую структуру

### 6. docs/architecture/aggregate-event-publisher.md
- Обновить описание и примеры конфигурации

### 7. Тесты
- RelationsLookupTests: обновить тесты под новую конфигурацию
- IntegrationWriterTests: обновить тесты под новую схему

## Детальные изменения каждого файла

### 1. db/init/prime/01-init.sql

```sql
-- Init script for Prime domain
-- Simplified schema: contracts → accounts → payments

CREATE SCHEMA IF NOT EXISTS prime;

-- ============================================
-- Contracts
-- ============================================

CREATE TABLE prime.contracts (
    contract_id BIGINT PRIMARY KEY GENERATED ALWAYS AS IDENTITY,
    product_code VARCHAR(50) NOT NULL,
    participant_id BIGINT NOT NULL,
    status VARCHAR(50) NOT NULL DEFAULT 'active',
    created_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT NOW()
);

-- ============================================
-- Accounts
-- ============================================

CREATE TABLE prime.accounts (
    account_id BIGINT PRIMARY KEY GENERATED ALWAYS AS IDENTITY,
    contract_id BIGINT NOT NULL REFERENCES prime.contracts(contract_id),
    account_type VARCHAR(50) NOT NULL,
    status VARCHAR(50) NOT NULL DEFAULT 'active',
    created_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT NOW()
);

CREATE INDEX idx_accounts_contract_id ON prime.accounts(contract_id);

-- ============================================
-- Payments
-- ============================================

CREATE TABLE prime.payments (
    payment_id BIGINT PRIMARY KEY GENERATED ALWAYS AS IDENTITY,
    account_id BIGINT NOT NULL REFERENCES prime.accounts(account_id),
    external_ref VARCHAR(255),
    amount NUMERIC(18, 2) NOT NULL,
    received_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT NOW()
);

CREATE INDEX idx_payments_account_id ON prime.payments(account_id);

-- ============================================
-- CDC Publication
-- ============================================

CREATE PUBLICATION prime_pub FOR TABLE
    prime.contracts,
    prime.accounts,
    prime.payments;

-- ============================================
-- CDC Replication Slot (pgoutput)
-- ============================================

DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_replication_slots WHERE slot_name = 'prime_slot') THEN
        PERFORM pg_create_logical_replication_slot('prime_slot', 'pgoutput');
    END IF;
END
$$;

-- ============================================
-- Permissions
-- ============================================

GRANT CONNECT ON DATABASE prime_db TO PUBLIC;
GRANT USAGE ON SCHEMA prime TO PUBLIC;
GRANT ALL ON ALL TABLES IN SCHEMA prime TO PUBLIC;
GRANT ALL ON ALL SEQUENCES IN SCHEMA prime TO PUBLIC;
ALTER DEFAULT PRIVILEGES IN SCHEMA prime GRANT ALL ON TABLES TO PUBLIC;
ALTER DEFAULT PRIVILEGES IN SCHEMA prime GRANT ALL ON SEQUENCES TO PUBLIC;
```

### 2. db/init/integration/01-init.sql

```sql
-- ... (начало без изменений: создание пользователя, схемы)

-- prime.contracts
IF OBJECT_ID('prime.contracts', 'U') IS NULL
CREATE TABLE prime.contracts (
    contract_id BIGINT NOT NULL PRIMARY KEY,
    product_code NVARCHAR(MAX) NOT NULL,
    participant_id BIGINT NOT NULL,
    status VARCHAR(50) NOT NULL DEFAULT 'active',
    created_at DATETIME2 NOT NULL DEFAULT SYSUTCDATETIME(),
    updated_at DATETIME2 NOT NULL DEFAULT SYSUTCDATETIME()
);
GO

-- prime.accounts
IF OBJECT_ID('prime.accounts', 'U') IS NULL
CREATE TABLE prime.accounts (
    account_id BIGINT NOT NULL PRIMARY KEY,
    contract_id BIGINT NOT NULL,
    account_type VARCHAR(50) NOT NULL,
    status VARCHAR(50) NOT NULL DEFAULT 'active',
    created_at DATETIME2 NOT NULL DEFAULT SYSUTCDATETIME(),
    CONSTRAINT FK_prime_accounts_contracts
        FOREIGN KEY (contract_id) REFERENCES prime.contracts(contract_id)
);
GO

IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = 'idx_accounts_contract_id' AND object_id = OBJECT_ID('prime.accounts'))
    CREATE INDEX idx_accounts_contract_id ON prime.accounts(contract_id);
GO

-- prime.payments
IF OBJECT_ID('prime.payments', 'U') IS NULL
CREATE TABLE prime.payments (
    payment_id BIGINT NOT NULL PRIMARY KEY,
    account_id BIGINT NOT NULL,
    external_ref NVARCHAR(255),
    amount DECIMAL(18,2) NOT NULL,
    received_at DATETIME2 NOT NULL DEFAULT SYSUTCDATETIME(),
    CONSTRAINT FK_prime_payments_accounts
        FOREIGN KEY (account_id) REFERENCES prime.accounts(account_id)
);
GO

IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = 'idx_payments_account_id' AND object_id = OBJECT_ID('prime.payments'))
    CREATE INDEX idx_payments_account_id ON prime.payments(account_id);
GO
```

### 3. src/PrimeCdcRouter/Mapping/prime.mapping.yaml

```yaml
mapping:
  prime:
    defaultTopic: ["prime.cdc"]

    tables:
      contracts:
        topic: [ ]
        key: [ "contract_id" ]
        exclude: [ ]

      accounts:
        topic: [ ]
        key: [ "account_id" ]
        exclude: [ ]

      payments:
        topic: [ ]
        key: [ "payment_id" ]
        exclude: [ ]
```

### 4. src/AggregateEventPublisher/appsettings.yaml

```yaml
aggregate:
  type: "contract"
  id_column: "contract_id"

relations:
  contracts:
    contract_id_column: "contract_id"
    pk_column: "contract_id"

  accounts:
    contract_id_column: "contract_id"
    pk_column: "account_id"
    joins:
      - table: "accounts"
        on: "accounts.account_id = {id}"

  payments:
    contract_id_column: "contract_id"
    pk_column: "payment_id"
    joins:
      - table: "accounts"
        alias: "a"
        on: "a.account_id = payments.account_id"
        where: "payments.payment_id = {id}"
```

### 5. docs/domains/product-domain-tables.md
Полностью переписать, оставив только 3 таблицы.

### 6. docs/architecture/aggregate-event-publisher.md
Обновить примеры конфигурации relations.

### 7. Тесты
Обновить тестовые данные и ожидаемые SQL-запросы под новую конфигурацию.

## Mermaid-диаграмма новой схемы

```mermaid
erDiagram
    contracts ||--o{ accounts : has
    accounts ||--o{ payments : has

    contracts {
        bigint contract_id PK
        varchar product_code
        bigint participant_id
        varchar status
        timestamptz created_at
        timestamptz updated_at
    }

    accounts {
        bigint account_id PK
        bigint contract_id FK
        varchar account_type
        varchar status
        timestamptz created_at
    }

    payments {
        bigint payment_id PK
        bigint account_id FK
        varchar external_ref
        numeric amount
        timestamptz received_at
    }
```

## Mermaid-диаграмма потока данных

```mermaid
sequenceDiagram
    participant PG as PostgreSQL prime_db
    participant WAL as PrimeCdcRouter
    participant KafkaCDC as Kafka prime.cdc
    participant AEP as AggregateEventPublisher
    participant KafkaEV as Kafka contract.events

    Note over PG,KafkaEV: Изменение в payments
    PG->>WAL: INSERT INTO payments account_id=5
    WAL->>KafkaCDC: CdcMessage entity=payments
    KafkaCDC->>AEP: Consume CdcMessage
    AEP->>AEP: Deserialize
    AEP->>PG: SELECT a.contract_id FROM prime.accounts a WHERE a.account_id=5
    PG-->>AEP: contract_id=123
    AEP->>AEP: Create AggregateEvent
    AEP->>KafkaEV: Publish contract_id=123

    Note over PG,KafkaEV: Изменение в accounts
    PG->>WAL: UPDATE accounts SET status=closed
    WAL->>KafkaCDC: CdcMessage entity=accounts
    KafkaCDC->>AEP: Consume CdcMessage
    AEP->>AEP: contract_id already in row data
    AEP->>KafkaEV: Publish contract_id=123