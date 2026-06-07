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

## Запуск

### 1. Запуск сервисов

```bash
# Запустить все сервисы
docker-compose up -d

# Проверить статус
docker-compose ps
```

### 2. Запуск E2E тестов (PowerShell)

```powershell
# Запустить все тесты
.\scripts\e2e-test.ps1

# Запустить только INSERT тест
.\scripts\e2e-test.ps1 -Tests Insert

# Запустить без очистки после тестов
.\scripts\e2e-test.ps1 -SkipCleanup
```

## Тесты

### INSERT Test

1. Вставляет запись в `prime.contracts` (PostgreSQL)
2. Ожидает CDC propagation (с retry до 30 секунд)
3. Проверяет что данные появились в IntegrationDB (MSSQL)

### UPDATE Test

1. Вставляет запись со статусом `pending`
2. Обновляет статус на `active`
3. Ожидает CDC propagation (с retry до 30 секунд)
4. Проверяет что обновление применилось в IntegrationDB

### DELETE Test

1. Вставляет запись
2. Удаляет запись
3. Ожидает CDC propagation (с retry до 30 секунд)
4. Проверяет что DELETE обработан (через логи)

## Требования

- **Docker Desktop** — запущен
- **.NET SDK** — для сборки сервисов (опционально)

## Connection Strings

| Сервис | Host | Port | Database | User |
|--------|------|------|----------|------|
| prime-db | localhost | 5433 | prime_db | prime_user |
| kafka | localhost | 9092 | - | - |
| integration-db | localhost | 1433 | integration | sa |

## Очистка

Тестовые данные автоматически очищаются после выполнения. Чтобы отключить очистку:

```powershell
.\scripts\e2e-test.ps1 -SkipCleanup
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

- Убедитесь что все сервисы запущены: `docker-compose ps`
- Проверьте логи: `docker-compose logs`
- Проверьте что CDC-сервисы (PrimeCdcRouter, KafkaDbSinkRouter) запущены

### Ошибки подключения к PostgreSQL

```bash
# Проверить что PostgreSQL готов
docker exec prime-db pg_isready -U prime_user -d prime_db
```

### Ошибки подключения к MSSQL

```bash
# Проверить что MSSQL готов
docker exec integration-db /opt/mssql-tools18/bin/sqlcmd -S localhost -U sa -P 'IntegrationPass123!' -Q 'SELECT 1' -C
```
