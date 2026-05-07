# CDC Architecture for Prime / Flex / Legacy Platform

## Оглавление
1. Введение  
2. Архитектурный обзор  
3. Домены платформы  
4. CDC‑сервисы  
5. Поток данных  
6. Kafka‑топики  
7. Формат CDC‑сообщений  
8. YAML‑маппинг таблиц  
9. Cross‑Aggregate Reactions  
10. Domain Relation Map (DRM)  
11. Структура .NET‑проектов  
12. Пример конфигурации CDC‑роутера  
13. KafkaDbSinkRouter  
14. Интеграционный шлюз  
15. Принципы группировки таблиц  
16. Принципы выбора ключей  
17. Принципы расширения доменов  
18. Запуск в VS Code  
19. Итог  
20. Структура таблиц продуктовых доменов  

👉 Подробная структура репозитория: docs/repository-structure.md

---

# 1. Введение

Платформа Prime/Flex/Legacy использует CDC (Change Data Capture) для синхронизации данных между доменными PostgreSQL‑базами и интеграционным шлюзом.

CDC обеспечивает:

- отсутствие polling  
- отсутствие changeDate  
- минимальную задержку  
- идемпотентность  
- независимость доменов  
- чистую DDD‑структуру  

---

# 2. Архитектурный обзор

Архитектура состоит из:

- трёх доменных PostgreSQL‑баз  
- трёх CDC‑роутеров (по одному на домен)  
- Kafka как транспортного слоя  
- KafkaDbSinkRouter как универсального Sink‑сервиса  
- интеграционного шлюза  

```
PostgreSQL (Prime)  ──► PrimeCdcRouter  ──► prime.cdc
PostgreSQL (Flex)   ──► FlexCdcRouter   ──► flex.cdc
PostgreSQL (Legacy) ──► LegacyCdcRouter ──► legacy.cdc

KafkaDbSinkRouter ──► Integration Database
```

---

# 3. Домены платформы

Каждый домен платформы является **самостоятельным продуктом**, который содержит полный набор собственных данных:

- договоры  
- участники  
- счета  
- взносы  
- операции  
- заявки  
- статусы договоров  
- статусы заявлений  
- статусы счетов  
- собственные правила обработки данных  

Несмотря на схожесть структуры, **каждый домен полностью независим**.

---

## Prime  
Первый продуктовый домен.

Содержит:

- договоры Prime  
- участников Prime  
- наследников Prime  
- счета Prime  
- операции Prime  
- платежи Prime  
- заявки Prime  
- статусы договоров, заявлений и участников Prime  

Поддерживает продуктовые линии:

- Prime.Family  
- Prime.Extended  
- Prime.Partners  

---

## Flex  
Второй продуктовый домен — гибкие инвестиционные программы.

Содержит:

- договоры Flex  
- участников Flex  
- индивидуальные планы  
- корпоративные планы  
- взносы Flex  
- начисления Flex  
- статусы договоров, планов и участников Flex  

Подпродукты:

- Flex.Personal  
- Flex.Corporate  

---

## Legacy  
Третий независимый продуктовый домен.

Содержит:

- договоры Legacy  
- счета Legacy  
- взносы Legacy  
- участников Legacy  
- историю участников Legacy  
- статусы договоров, счетов и участников Legacy  

Legacy — полноценный продуктовый домен со своей моделью данных.

---

# 4. CDC‑сервисы

Каждый домен имеет свой .NET‑сервис:

```
PrimeCdcRouter
FlexCdcRouter
LegacyCdcRouter
```

Каждый сервис:

- подключается к своей базе  
- использует свой replication slot  
- читает WAL через logical decoding  
- преобразует изменения в CDC‑сообщения  
- маршрутизирует таблицы в **один топик продукта**  
- публикует в Kafka  

---

# 5. Поток данных

```
┌──────────────┐     WAL     ┌────────────────┐     CDC     ┌──────────────┐
│ PostgreSQL    │ ─────────► │ CdcRouter (.NET)│ ─────────► │ Kafka         │
└──────────────┘             └────────────────┘             └──────────────┘
                                                                  │
                                                                  ▼
                                                          ┌──────────────┐
                                                          │ Sink (.NET)  │
                                                          └──────────────┘
                                                                  │
                                                                  ▼
                                                          ┌──────────────┐
                                                          │ IntegrationDB │
                                                          └──────────────┘
```

---

# 6. Kafka‑топики

Используется **один топик на продукт**:

```
prime.cdc
flex.cdc
legacy.cdc
```

---

# 7. Формат CDC‑сообщений

👉 Подробное описание формата: [docs/architecture/cdc-message-format.md](docs/architecture/cdc-message-format.md)

```json
{
  "product": "prime",
  "entity": "payments",
  "op": "INSERT",
  "key": { "payment_id": 123 },
  "aggregate": {
    "type": "contract",
    "id": 98765
  },
  "before": { ... },
  "after": { ... },
  "ts_ms": 1715012345678
}
```

---

# 8. YAML‑маппинг таблиц

```yaml
mapping:
  prime:

    contracts:
      entity: "contracts"
      key: ["contract_id"]

    participants:
      entity: "participants"
      key: ["participant_id"]

    beneficiaries:
      entity: "beneficiaries"
      key: ["beneficiary_id"]

    accounts:
      entity: "accounts"
      key: ["account_id"]

    operations:
      entity: "operations"
      key: ["operation_id"]

    payments:
      entity: "payments"
      key: ["payment_id"]

    requests:
      entity: "requests"
      key: ["request_id"]
```

---

# 9. Cross‑Aggregate Reactions

Некоторые таблицы требуют публикации не только собственного состояния, но и состояния связанных агрегатов.

Пример:

1. Пришёл платёж (`payments`)  
2. Он влияет на договор  
3. Внешняя система должна получить обновлённый договор  
4. CDC‑роутер публикует:  
   - событие платежа  
   - обновлённое состояние договора  

---

# 10. Domain Relation Map (DRM)

DRM описывает связи между таблицами, позволяя CDC‑роутеру:

- по любой таблице  
- по любой записи  
- **найти корневой агрегат (например, contract_id)**  

Пример:

```yaml
relations:
  payments:
    - from: "operation_id"
      table: "operations"
      to: "contract_id"

  operations:
    - from: "contract_id"
      table: "contracts"
      to: "contract_id"
```

---

# 11. Структура .NET‑проектов

```
/src
  /PrimeCdcRouter
  /FlexCdcRouter
  /LegacyCdcRouter
  /KafkaDbSinkRouter
  /Shared
```

---

# 12. Пример конфигурации CDC‑роутера

```csharp
builder.Configuration.AddYamlFile("appsettings.yaml");

var mapping = builder.Configuration
    .GetSection("mapping")
    .Get<CdcMapping>();

var relations = builder.Configuration
    .GetSection("relations")
    .Get<RelationMap>();
```

---

# 13. KafkaDbSinkRouter

- слушает `prime.cdc`, `flex.cdc`, `legacy.cdc`  
- применяет изменения к IntegrationDB  
- обеспечивает идемпотентность  
- поддерживает INSERT/UPDATE/DELETE  

---

# 14. Интеграционный шлюз

- читает только IntegrationDB  
- не ходит в доменные базы  
- отдаёт агрегированное состояние  

---

# 15. Принципы группировки таблиц

- один топик = один продукт  
- таблицы перечисляются явно  
- ключи разные — это нормально  

---

# 16. Принципы выбора ключей

- ключ = бизнес‑идентификатор агрегата  
- ключ должен быть стабильным  

---

# 17. Принципы расширения доменов

Prime:

- Prime.Family  
- Prime.Extended  
- Prime.Partners  

Flex:

- Flex.Personal  
- Flex.Corporate  
- Flex.Group  

Legacy:

- Legacy.Core  
- Legacy.Extended  

---

# 18. Запуск в VS Code

```
cd src/PrimeCdcRouter
dotnet run
```

---

# 19. Итог

README:
- включает Cross‑Aggregate Reactions  
- включает Domain Relation Map  
- подходит для реального репозитория  

---

# 20. Структура таблиц продуктовых доменов

Подробная структура таблиц всех продуктовых доменов вынесена в отдельный документ:

👉 [docs/product-domain-tables.md](docs/product-domain-tables.md)

Этот файл содержит:

- описание всех таблиц каждого продукта  
- связи между таблицами  
- ключевые поля  
- назначение таблиц  
- особенности доменной модели  

README остаётся обзорным документом, а подробная модель данных поддерживается отдельно.
