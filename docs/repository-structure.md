PostgresCdcPlatform/
│
├── README.md
├── PostgresCdcPlatform.slnx
│
├── src/
│   ├── PrimeCdcRouter/              # Захват CDC из PostgreSQL → Kafka
│   │   ├── PrimeCdcRouter.sln
│   │   ├── PrimeCdcRouter.csproj
│   │   ├── appsettings.json
│   │   ├── Config/
│   │   ├── Mapping/
│   │   ├── Serialization/
│   │   ├── Services/
│   │   │   ├── CdcRouterHostedService.cs
│   │   │   ├── WAL/
│   │   │   └── Kafka/
│   │   └── Program.cs
│   │
│   ├── AggregateEventPublisher/     # Агрегация CDC → доменные события
│   │   ├── AggregateEventPublisher.csproj
│   │   ├── appsettings.yaml
│   │   ├── Settings/appsettings.yaml (dev)
│   │   ├── Config/
│   │   ├── CdcConsumerService.cs    # Consumer Kafka + поиск contract_id
│   │   ├── RelationsLookup.cs       # SQL JOIN'ы для поиска contract_id
│   │   ├── EventPublisher.cs        # Публикация AggregateEvent
│   │   └── Program.cs
│   │
│   ├── KafkaDbSinkRouter/           # Kafka → MSSQL (sink)
│   │   ├── KafkaDbSinkRouter.csproj
│   │   ├── appsettings.json
│   │   ├── Config/
│   │   ├── CdcConsumerService.cs
│   │   ├── Writers/
│   │   ├── Repositories/
│   │   └── Program.cs
│   │
│   └── Shared/                      # Общие модели
│       ├── Shared.csproj
│       └── CdcMessage.cs
│
├── docs/
│   ├── architecture/
│   │   ├── cdc-message-format.md
│   │   ├── kafka-db-sink-router.md
│   │   ├── relations-lookup.md
│   │   └── aggregate-event-publisher.md
│   │
│   ├── domains/
│   │   └── product-domain-tables.md
│   │
│   ├── testing/
│   │   ├── e2e-tests.md
│   │   └── integration-tests.md
│   │
│   ├── operations/
│   │   └── prime-db-commands.md
│   │
│   └── repository-structure.md
│
├── tests/
│   ├── PrimeCdcRouter.Tests/          # 26 unit тестов
│   ├── AggregateEventPublisher.Tests/ # 19 unit тестов
│   ├── KafkaDbSinkRouter.Tests/       # 11 unit тестов
│   └── IntegrationTests/              # 6 integration тестов
│
├── db/                                # Docker-скрипты инициализации БД
├── scripts/                           # Вспомогательные скрипты
├── plans/                             # Планы разработки
└── docker-compose.yml
