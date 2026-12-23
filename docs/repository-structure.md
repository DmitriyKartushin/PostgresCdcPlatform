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
│   │   ├── CdcConsumerService.cs    # Consumer Kafka + DLQ + поиск contract_id
│   │   ├── RelationJoin.cs          # RelationsLookup + RelationEntry/RelationJoin (SQL JOIN'ы)
│   │   ├── EventPublisher.cs        # Публикация AggregateEvent
│   │   ├── IEventPublisher.cs
│   │   ├── IRelationsLookup.cs
│   │   ├── Config/
│   │   │   └── AppSettings.cs
│   │   └── Properties/
│   │
│   ├── KafkaDbSinkRouter/           # Kafka → MSSQL/PostgreSQL (sink)
│   │   ├── KafkaDbSinkRouter.csproj
│   │   ├── appsettings.json
│   │   ├── Program.cs               # Выбор провайдера по Provider (Mssql/Postgres)
│   │   ├── CdcConsumerService.cs    # Consumer Kafka + DLQ
│   │   ├── Config/
│   │   │   └── AppSettings.cs
│   │   ├── Repositories/
│   │   │   ├── IIntegrationRepository.cs
│   │   │   ├── CdcFieldConverter.cs             # Общая валидация идентификаторов и конвертация значений
│   │   │   ├── IntegrationRepository.cs         # MSSQL (Dapper)
│   │   │   └── PostgresIntegrationRepository.cs # PostgreSQL (Npgsql, ON CONFLICT DO NOTHING)
│   │   ├── Writers/
│   │   │   └── IntegrationWriter.cs
│   │   └── Properties/
│   │
│   ├── LoadGenerator/               # Генератор нагрузки CDC: INSERT → UPDATE → DELETE в prime_db
│   │   ├── LoadGenerator.csproj
│   │   ├── appsettings.json
│   │   ├── Program.cs
│   │   ├── LoadGeneratorService.cs  # Циклы INSERT/UPDATE/DELETE, маркер цикла, очистка при сбое/отмене
│   │   ├── LoadGeneratorMetrics.cs  # Метрики load_generator_* (label service)
│   │   ├── ILoadDataSource.cs
│   │   ├── PostgresLoadDataSource.cs # NpgsqlBatch: три запроса в одной транзакции
│   │   ├── Config/
│   │   │   ├── LoadSettings.cs
│   │   │   └── LoadSettingsValidator.cs
│   │   └── Properties/
│   │
│   └── Shared/                      # Общие модели и инфраструктура
│       ├── Shared.csproj
│       ├── CdcMessage.cs
│       ├── CdcField.cs
│       ├── CdcFieldJsonConverter.cs
│       ├── PostgresTimestampParser.cs
│       ├── IDeadLetterPublisher.cs
│       ├── KafkaDeadLetterPublisher.cs
│       └── Observability/           # Общая инструментация (prometheus-net)
│           ├── CdcMetrics.cs        # Метрики CDC-пайплайна (label service)
│           └── MetricsServerHost.cs # HTTP-эндпоинт /metrics (Metrics:Port, по умолчанию 9464)
│
├── observability/                     # Локальный стек наблюдаемости (Prometheus, Grafana, Loki, Alloy)
│   ├── prometheus/
│   │   └── prometheus.yml             # Scrape-конфигурация (4 сервиса, kafka-exporter, prometheus)
│   ├── loki/
│   │   └── loki-config.yml            # Loki single-binary: filesystem, tsdb v13, retention 168h
│   ├── alloy/
│   │   └── config.alloy               # discovery.docker → relabel → loki.source.docker → loki.process → loki.write
│   └── grafana/
│       ├── provisioning/
│       │   ├── datasources/datasources.yml   # Prometheus (default) и Loki
│       │   └── dashboards/dashboards.yml     # Провайдер дашбордов (папка CDC)
│       └── dashboards/
│           └── cdc-pipeline.json      # Дашборд «CDC Pipeline» (uid cdc-pipeline, 22 панели)
│
├── docs/
│   ├── mssql.md
│   ├── repository-structure.md
│   ├── architecture/
│   │   ├── cdc-message-format.md
│   │   ├── kafka-db-sink-router.md
│   │   ├── logical-replication-npgsql.md
│   │   ├── relations-lookup.md
│   │   ├── aggregate-event-publisher.md
│   │   └── observability.md            # Метрики, логи, дашборд, план алертов
│   ├── domains/
│   │   └── product-domain-tables.md
│   ├── testing/
│   │   ├── e2e-tests.md
│   │   └── integration-tests.md
│   └── operations/
│       └── prime-db-commands.md
│
├── tests/
│   ├── PrimeCdcRouter.Tests/          # 47 unit тестов
│   │   ├── CdcSerializerTests.cs
│   │   ├── KafkaPublisherTests.cs
│   │   ├── MappingResolverTests.cs
│   │   ├── ObservabilityTests.cs      # CdcMetrics и MetricsServerHost
│   │   ├── WalRowMapperTests.cs
│   │   └── TestLogger.cs
│   ├── AggregateEventPublisher.Tests/ # 80 unit тестов
│   │   ├── CdcConsumerServiceTests.cs
│   │   ├── EventPublisherTests.cs
│   │   ├── RelationsLookupTests.cs
│   │   └── TestLogger.cs
│   ├── KafkaDbSinkRouter.Tests/       # 124 unit теста
│   │   ├── IntegrationRepositoryTests.cs
│   │   ├── PostgresIntegrationRepositoryTests.cs
│   │   ├── IntegrationWriterTests.cs
│   │   ├── PgTypeMappingTests.cs
│   │   └── TestLogger.cs
│   ├── LoadGenerator.Tests/           # 32 unit теста
│   │   ├── LoadSettingsValidatorTests.cs
│   │   ├── LoadGeneratorMetricsTests.cs
│   │   ├── LoadGeneratorServiceTests.cs
│   │   └── PostgresLoadDataSourceTests.cs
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
│       │   └── 04-seed.sql            # Демо-данные (вставляются, только если prime.contracts пуста)
│       ├── integration/
│       │   └── 01-init.sql
│       ├── integration-postgres/      # Альтернативный Postgres-sink (Provider=Postgres)
│       │   └── 01-init.sql
│       └── test-cdc/
│           └── setup-logical-replication.sql
│
└── scripts/                           # Вспомогательные скрипты
    ├── add-prime-data.ps1             # Ручное добавление/изменение/просмотр данных в prime_db
    ├── build-services.ps1             # Публикация .NET-сервисов и сборка Docker-образов
    ├── check-prime-db.sh
    └── e2e-test.ps1

artifacts/                             # (генерируется) Результаты dotnet publish, в .gitignore
