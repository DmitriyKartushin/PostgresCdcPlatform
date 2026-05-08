# E2E Тесты CDC Платформы

## Обзор

E2E (End-to-End) тесты проверяют полный путь данных через всю CDC платформу:

```
PostgreSQL (prime_db) 
    → WAL (Change Data Capture)
        → PrimeCdcRouter
            → Kafka (prime.cdc topic)
                → KafkaDbSinkRouter
                    → IntegrationDB (MSSQL)
                        
    → AggregateEventPublisher
        → contract.events
```

## Архитектура

```
┌─────────────┐     ┌──────────────────┐     ┌────────────┐
│  prime-db   │────▶│ prime-cdc-router │────▶│   Kafka    │
│ (PostgreSQL) │     │                  │     │            │
└─────────────┘     └──────────────────┘     └────────────┘
                            │                       │
                            │                       ▼
                            │              ┌────────────┐     ┌─────────────────┐
                            └─────────────▶│           │────▶│ integration-db  │
                                             │sink-router│     │   (MSSQL)       │
                                             │           │     └─────────────────┘
                                             └───────────┘
                                                    │
                                                    ▼
                                      ┌─────────────────────────┐
                                      │ aggregate-event-publisher │
                                      │     (contract.events)     │
                                      └─────────────────────────┘
```

## Запуск

### 1. Запуск сервисов

```bash
# Запустить все сервисы
docker-compose up -d

# Проверить статус
docker-compose ps

# Проверить логи
docker-compose logs -f prime-cdc-router
```

### 2. Запуск E2E тестов

#### Windows (PowerShell)

```powershell
# Запустить все тесты
.\scripts\e2e-test.ps1

# Запустить только INSERT тест
.\scripts\e2e-test.ps1 -Tests Insert

# Запустить без очистки после тестов
.\scripts\e2e-test.ps1 -SkipCleanup
```

#### Linux / macOS (Bash)

```bash
# Запустить все тесты
./scripts/e2e-test.sh

# Запустить только UPDATE тест
./scripts/e2e-test.sh Update

# Запустить без очистки после тестов
./scripts/e2e-test.sh --skip-cleanup
```

## Тесты

### INSERT Test

1. Создаёт схему `e2e_test` и таблицу `contracts` в PostgreSQL
2. Создаёт `publication` для CDC
3. Вставляет запись в `e2e_test.contracts`
4. Ждёт 30 секунд для propagation
5. Проверяет что данные появились в IntegrationDB (MSSQL)
6. Проверяет логи PrimeCdcRouter и KafkaDbSinkRouter

### UPDATE Test

1. Вставляет запись со статусом `pending`
2. Обновляет статус на `active`
3. Ждёт propagation
4. Проверяет что обновление применилось в IntegrationDB

### DELETE Test

1. Вставляет запись
2. Удаляет запись
3. Ждёт propagation
4. Проверяет логи на наличие DELETE событий

## Требования

- **Docker Desktop** — запущен
- **PostgreSQL client (psql)** — для выполнения SQL запросов к PostgreSQL
- **SQL Server client (sqlcmd)** — для выполнения SQL запросов к MSSQL
- **.NET SDK** — для сборки сервисов (опционально, если сервисы не собраны)

## Connection Strings

| Сервис | Host | Port | Database | User |
|--------|------|------|----------|------|
| prime-db | localhost | 5433 | prime_db | prime_user |
| kafka | localhost | 9092 | - | - |
| integration-db | localhost | 1433 | integration_db | sa |

## Очистка

Тестовые данные автоматически очищаются после выполнения. Чтобы отключить очистку:

```powershell
.\scripts\e2e-test.ps1 -SkipCleanup
```

Или:

```bash
./scripts/e2e-test.sh --skip-cleanup
```

## Устранение проблем

### Сервисы не запускаются

```bash
# Остановить и удалить все контейнеры
docker-compose down

# Удалить volumes (внимание: данные будут удалены!)
docker-compose down -v

# Запустить заново
docker-compose up -d
```

### Тесты не находят данные в IntegrationDB

- Убедитесь что все CDC сервисы запущены: `docker-compose ps`
- Проверьте логи: `docker-compose logs prime-cdc-router kafka-db-sink-router`
- Увеличьте время ожидания: измените `PROPAGATION_WAIT` в скрипте

### Ошибки подключения к PostgreSQL

```bash
# Проверить что PostgreSQL готов
psql -h localhost -p 5433 -U prime_user -d prime_db -c "SELECT 1"
```

### Ошибки подключения к MSSQL

```bash
# Проверить что MSSQL готов
sqlcmd -S localhost -U sa -P 'IntegrationPass123!' -Q 'SELECT 1' -C
```
