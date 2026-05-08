# План работ — CDC Architecture for Prime / Flex / Legacy Platform

## ✅ Выполнено

### 1. Базы данных PostgreSQL
- [x] Создана структура таблиц для Prime (12 таблиц) — `db/init/prime/init.sql`
- [x] Создана структура таблиц для Flex (12 таблиц) — `db/init/flex/init.sql`
- [x] Создана структура таблиц для Legacy (8 таблиц) — `db/init/legacy/init.sql`
- [x] Созданы миграционные файлы — `db/migrations/*.sql`
- [x] Настроен Docker Compose с тремя PostgreSQL 16 контейнерами
- [x] Включена логическая репликация (wal_level=logical)
- [x] Настроены replication slots и wal senders (max=5)
- [x] Replica identity = default (использует PRIMARY KEY)

## 🔄 В процессе / Предстоит

### 2. Kafka инфраструктура
- [x] Добавить Kafka в docker-compose.yml (KRaft mode)
- [x] Создать топики: prime.cdc, flex.cdc, legacy.cdc
- [x] Настроить конфигурацию Kafka для CDC

### 3. PrimeCdcRouter (.NET сервис) — ПЕРВЫЙ ДОМЕН
- [x] Создать проект `/src/PrimeCdcRouter`
- [x] Настроить подключение к prime_db
- [x] Реализовать WAL reader (logical decoding)
- [x] Реализовать replication slot management
- [x] Создать YAML маппинг таблиц — `appsettings.yaml`
- [x] Реализовать CDC message serialization
- [x] Реализовать Kafka publisher → prime.cdc
- [x] Упростить: убрать relations (перенесены в AggregateEventPublisher)
- [ ] Протестировать полный поток: Prime DB → WAL → CDC Router → Kafka

### 3.1. AggregateEventPublisher (.NET сервис) — CROSS-AGGREGATE REACTIONS
- [x] Создать проект `/src/AggregateEventPublisher`
- [x] Настроить consumer для prime.cdc, flex.cdc, legacy.cdc
- [x] Реализовать Domain Relation Map (DRM) lookup
- [x] Реализовать поиск contract_id через relations
- [x] Реализовать publisher в contract.events

### 4. FlexCdcRouter (.NET сервис) — по аналогии с Prime
- [ ] Создать проект `/src/FlexCdcRouter`
- [ ] Настроить подключение к flex_db
- [ ] Адаптировать WAL reader и маппинг под Flex
- [ ] Реализовать Kafka publisher → flex.cdc

### 5. LegacyCdcRouter (.NET сервис) — по аналогии с Prime
- [ ] Создать проект `/src/LegacyCdcRouter`
- [ ] Настроить подключение к legacy_db
- [ ] Адаптировать WAL reader и маппинг под Legacy
- [ ] Реализовать Kafka publisher → legacy.cdc

### 6. KafkaDbSinkRouter (.NET сервис)
- [x] Создать проект `/src/KafkaDbSinkRouter`
- [x] Настроить consumer для prime.cdc, flex.cdc, legacy.cdc
- [x] Реализовать `IIntegrationRepository` с Dapper
- [x] Реализовать идемпотентность (INSERT/UPDATE/DELETE)
- [x] Настроить подключение к Integration Database (MSSQL)
- [x] Использовать схему `[product].[entity]` для таблиц
- [x] Заменить `cdc_sync` на Serilog логирование

### 7. Integration Database
- [x] Добавить MSSQL в docker-compose.yml
- [x] Создать схему IntegrationDB
- [x] Настроить маппинг из доменных таблиц

### 8. Интеграционный шлюз
- [ ] Создать проект API Gateway
- [ ] Реализовать чтение из IntegrationDB
- [ ] Реализовать агрегированные ответы

### 9. Общая инфраструктура
- [ ] Создать общую библиотеку моделей CDC сообщений
- [ ] Создать общую библиотеку конфигурации
- [ ] Настроить Docker Compose для всех сервисов
- [ ] Создать health checks
- [ ] Настроить логирование

### 10. Тестирование
- [ ] Интеграционные тесты для CDC роутеров
- [ ] Тесты Cross‑Aggregate Reactions
- [ ] Тесты идемпотентности Sink
- [ ] E2E тесты потока данных
