PostgresCdcPlatform/
│
├── README.md
├── PostgresCdcPlatform.sln
│
├── src/
│   ├── PrimeCdcRouter/
│   │   ├── PrimeCdcRouter.sln
│   │   ├── PrimeCdcRouter.csproj
│   │   ├── appsettings.yaml
│   │   ├── Config/
│   │   ├── Mapping/
│   │   ├── Relations/
│   │   ├── WAL/
│   │   ├── Kafka/
│   │   ├── Serialization/
│   │   └── Program.cs
│   │
│   ├── FlexCdcRouter/
│   │   ├── FlexCdcRouter.sln
│   │   ├── FlexCdcRouter.csproj
│   │   ├── appsettings.yaml
│   │   ├── Config/
│   │   ├── Mapping/
│   │   ├── Relations/
│   │   ├── WAL/
│   │   ├── Kafka/
│   │   ├── Serialization/
│   │   └── Program.cs
│   │
│   ├── LegacyCdcRouter/
│   │   ├── LegacyCdcRouter.sln
│   │   ├── LegacyCdcRouter.csproj
│   │   ├── appsettings.yaml
│   │   ├── Config/
│   │   ├── Mapping/
│   │   ├── Relations/
│   │   ├── WAL/
│   │   ├── Kafka/
│   │   ├── Serialization/
│   │   └── Program.cs
│   │
│   ├── KafkaDbSinkRouter/
│   │   ├── KafkaDbSinkRouter.sln
│   │   ├── KafkaDbSinkRouter.csproj
│   │   ├── appsettings.yaml
│   │   ├── Consumers/
│   │   ├── Writers/
│   │   ├── Mapping/
│   │   └── Program.cs
│   │
│   └── Shared/
│       ├── Shared.csproj
│       ├── WAL/
│       ├── Kafka/
│       ├── Serialization/
│       ├── Mapping/
│       ├── Relations/
│       └── Infrastructure/
│
├── docs/
│   ├── architecture/
│   │   ├── cdc-overview.md
│   │   ├── cross-aggregate-reactions.md
│   │   ├── drm.md
│   │   └── cdc-message-format.md
│   │
│   ├── domains/
│   │   ├── prime.md
│   │   ├── flex.md
│   │   └── legacy.md
│   │
│   ├── product-domain-tables.md
│   └── repository-structure.md
│
└── tests/
    ├── PrimeCdcRouter.Tests/          # 26 unit тестов
    ├── AggregateEventPublisher.Tests/ # 12 unit тестов
    ├── KafkaDbSinkRouter.Tests/       # 11 unit тестов
    └── IntegrationTests/              # 6 integration тестов
│
├── docs/
│   ├── testing/
│   │   └── integration-tests.md     # Документация по тестам
