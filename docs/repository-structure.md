PostgresCdcPlatform/
│
├── readme.md
├── PostgresCdcPlatform.slnx
├── docker-compose.yml
├── .dockerignore
├── .clinerules
├── .gitignore
│
├── src/
│   ├── Dockerfile                     # Универсальный runtime-образ .NET-сервисов (build-arg PROJECT)
│   ├── PostgresCdcKafkaRouter.slnx
│   │
│   ├── PrimeCdcRouter/              # Захват CDC из PostgreSQL → Kafka
│   │   ├── PrimeCdcRouter.sln
│   │   ├── PrimeCdcRouter.csproj
│   │   ├── appsettings.json
│   │   ├── Program.cs
│   │   ├── Config/
│   │   │   └── CdcSettings.cs
│   │   ├── Mapping/
│   │   │   ├── MappingLoader.cs
│   │   │   ├── MappingResolver.cs
│   │   │   ├── MappingRoot.cs
│   │   │   └── prime.mapping.yaml
│   │   ├── Serialization/
│   │   │   └── CdcSerializer.cs
│   │   ├── Services/
│   │   │   ├── CdcRouterHostedService.cs
│   │   │   ├── WAL/
│   │   │   │   ├── WalReader.cs
│   │   │   │   └── WalRowMapper.cs
│   │   │   └── Kafka/
│   │   │       └── KafkaPublisher.cs
│   │   └── Properties/
│   │
│   ├── AggregateEventPublisher/     # Агрегация CDC → доменные события
│   │   ├── AggregateEventPublisher.csproj
│   │   ├── appsettings.json
│   │   ├── appsettings.Development.json
│   │   ├── appsettings.yaml
│   │   ├── Program.cs
│   │   ├── CdcConsumerService.cs    # Consumer Kafka + dedup/DLQ + поиск contract_id
│   │   ├── RelationJoin.cs          # RelationsLookup + RelationEntry/RelationJoin (SQL JOIN'ы)
│   │   ├── EventPublisher.cs        # Публикация AggregateEvent
│   │   ├── IEventPublisher.cs
│   │   ├── IRelationsLookup.cs
│   │   ├── PostgresDeduplicationStore.cs
│   │   ├── Config/
│   │   │   └── AppSettings.cs
│   │   └── Properties/
│   │
│   ├── KafkaDbSinkRouter/           # Kafka → MSSQL/PostgreSQL (sink)
│   │   ├── KafkaDbSinkRouter.csproj
│   │   ├── appsettings.json
│   │   ├── Program.cs               # Выбор провайдера по Provider (Mssql/Postgres)
│   │   ├── CdcConsumerService.cs    # Consumer Kafka + dedup/DLQ
│   │   ├── Config/
│   │   │   └── AppSettings.cs
│   │   ├── Repositories/
│   │   │   ├── IIntegrationRepository.cs
│   │   │   ├── CdcFieldConverter.cs             # Общая валидация идентификаторов и конвертация значений
│   │   │   ├── IntegrationRepository.cs         # MSSQL (Dapper)
│   │   │   ├── DeduplicationStore.cs            # MSSQL cdc.processed_messages
│   │   │   ├── PostgresIntegrationRepository.cs # PostgreSQL (Npgsql, ON CONFLICT DO NOTHING)
│   │   │   └── PostgresDeduplicationStore.cs    # PostgreSQL cdc.processed_messages
│   │   ├── Writers/
│   │   │   └── IntegrationWriter.cs
│   │   └── Properties/
│   │
│   └── Shared/                      # Общие модели и инфраструктура
│       ├── Shared.csproj
│       ├── CdcMessage.cs
│       ├── CdcField.cs
│       ├── CdcFieldJsonConverter.cs
│       ├── PostgresTimestampParser.cs
│       ├── IDeadLetterPublisher.cs
│       ├── IDeduplicationStore.cs
│       └── KafkaDeadLetterPublisher.cs
│
├── docs/
│   ├── mssql.md
│   ├── repository-structure.md
│   ├── architecture/
│   │   ├── cdc-message-format.md
│   │   ├── kafka-db-sink-router.md
│   │   ├── logical-replication-npgsql.md
│   │   ├── relations-lookup.md
│   │   └── aggregate-event-publisher.md
│   ├── domains/
│   │   └── product-domain-tables.md
│   ├── testing/
│   │   ├── e2e-tests.md
│   │   └── integration-tests.md
│   └── operations/
│       └── prime-db-commands.md
│
├── tests/
│   ├── PrimeCdcRouter.Tests/          # 34 unit теста
│   │   ├── CdcSerializerTests.cs
│   │   ├── KafkaPublisherTests.cs
│   │   ├── MappingResolverTests.cs
│   │   ├── WalRowMapperTests.cs
│   │   └── TestLogger.cs
│   ├── AggregateEventPublisher.Tests/ # 62 unit теста
│   │   ├── CdcConsumerServiceTests.cs
│   │   ├── EventPublisherTests.cs
│   │   ├── RelationsLookupTests.cs
│   │   └── TestLogger.cs
│   ├── KafkaDbSinkRouter.Tests/       # 120 unit тестов
│   │   ├── IntegrationRepositoryTests.cs
│   │   ├── PostgresIntegrationRepositoryTests.cs
│   │   ├── IntegrationWriterTests.cs
│   │   ├── PgTypeMappingTests.cs
│   │   └── TestLogger.cs
│   └── IntegrationTests/              # 5 integration тестов
│       ├── CdcIntegrationTests.cs
│       └── IntegrationTests.csproj
│
├── db/                                # Docker-скрипты инициализации БД
│   ├── Dockerfile.postgres
│   ├── Dockerfile.mssql
│   └── init/
│       ├── prime/
│       │   ├── 00-user.sql
│       │   ├── 01-init.sql
│       │   ├── 02-cdc-user.sql
│       │   ├── 03-processed-messages.sql
│       │   └── 04-seed.sql            # Демо-данные (вставляются, только если prime.contracts пуста)
│       ├── integration/
│       │   ├── 01-init.sql
│       │   └── 02-processed-messages.sql
│       ├── integration-postgres/      # Альтернативный Postgres-sink (Provider=Postgres)
│       │   ├── 01-init.sql
│       │   └── 02-processed-messages.sql
│       └── test-cdc/
│           └── setup-logical-replication.sql
│
└── scripts/                           # Вспомогательные скрипты
    ├── add-prime-data.ps1             # Ручное добавление/изменение/просмотр данных в prime_db
    ├── build-services.ps1             # Публикация .NET-сервисов и сборка Docker-образов
    ├── check-prime-db.sh
    └── e2e-test.ps1

artifacts/                             # (генерируется) Результаты dotnet publish, в .gitignore
