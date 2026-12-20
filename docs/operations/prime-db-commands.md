# Команды для проверки базы prime-db

> **Примечание:** Проект использует плагин `pgoutput` для logical replication (не `wal2json` или `test_decoding`).

## Почему pgoutput?

| Критерий | `pgoutput` | `wal2json` | `test_decoding` |
|----------|:----------:|:----------:|:---------------:|
| Встроен в PostgreSQL | ✅ | ❌ | ✅ |
| Нативная поддержка Npgsql | ✅ | ❌ | ✅ |
| Бинарный формат | ✅ | ❌ | ❌ |
| Типизированные сообщения | ✅ | ❌ | ❌ |
| Streaming mode | ✅ | ⚠️ | ❌ |
| Production-ready | ✅ | ✅ | ❌ |

**Преимущества pgoutput:**
- Встроен в PostgreSQL (не требует установки дополнительных пакетов)
- Нативная поддержка в Npgsql через `PgOutputReplicationSlot` и `PgOutputReplicationOptions`
- Бинарный формат данных (выше производительность)
- Типизированные сообщения: `InsertMessage`, `UpdateMessage`, `DeleteMessage`, `RelationMessage`
- Поддержка streaming mode для больших транзакций
- Поддержка two-phase commit (2PC)

## 1. Проверка доступности базы данных
```bash
docker exec prime-db pg_isready -U postgres -d prime_db
```

## 2. Проверка WAL уровня (должен быть logical)
```bash
docker exec prime-db psql -U postgres -d prime_db -c "SHOW wal_level;"
```

## 3. Проверка параметров репликации
```bash
docker exec prime-db psql -U postgres -d prime_db -c "SHOW max_replication_slots;"
docker exec prime-db psql -U postgres -d prime_db -c "SHOW max_wal_senders;"
```

## 4. Проверка replication слота prime_slot
```bash
docker exec prime-db psql -U postgres -d prime_db -c "
SELECT slot_name, plugin, slot_type, active, restart_lsn, confirmed_flush_lsn 
FROM pg_replication_slots 
WHERE slot_name = 'prime_slot';
"
```

## 5. Проверка публикации prime_pub
```bash
docker exec prime-db psql -U postgres -d prime_db -c "
SELECT pubname, puballtables, pubinsert, pubupdate, pubdelete, pubtruncate 
FROM pg_publication 
WHERE pubname = 'prime_pub';
"
```

## 6. Таблицы в публикации
```bash
docker exec prime-db psql -U postgres -d prime_db -c "
SELECT schemaname || '.' || tablename 
FROM pg_publication_tables 
WHERE pubname = 'prime_pub'
ORDER BY schemaname, tablename;
"
```

## 7. Проверка REPLICA IDENTITY таблиц
```bash
docker exec prime-db psql -U postgres -d prime_db -c "
SELECT 
    pt.schemaname || '.' || pt.tablename AS table_name,
    CASE 
        WHEN c.relreplident = 'd' THEN 'default (PK)'
        WHEN c.relreplident = 'n' THEN 'nothing'
        WHEN c.relreplident = 'f' THEN 'full'
        WHEN c.relreplident = 'i' THEN 'index'
    END AS replica_identity
FROM pg_publication_tables pt
JOIN pg_class c ON c.relname = pt.tablename
JOIN pg_namespace n ON n.oid = c.relnamespace AND n.nspname = pt.schemaname
ORDER BY table_name;
"
```

## 8. Активные подключения репликации
```bash
docker exec prime-db psql -U postgres -d prime_db -c "
SELECT pid, application_name, client_addr, state, sent_lsn, replay_lsn 
FROM pg_stat_replication;
"
```

## 9. Размер WAL файлов
```bash
docker exec prime-db psql -U postgres -d prime_db -t -A -c "
SELECT pg_size_pretty(sum(size)) FROM pg_ls_waldir();
"
```

## 10. Проверка прав пользователей
```bash
docker exec prime-db psql -U postgres -d prime_db -c "
SELECT rolname, rolsuper, rolreplication, rolcanlogin, rolcreatedb 
FROM pg_roles 
WHERE rolname IN ('postgres', 'prime_user', 'cdc_reader')
ORDER BY rolname;
"
```

## 11. Проверка владельцев слота и публикации
```bash
docker exec prime-db psql -U postgres -d prime_db -c "
SELECT 
    'replication_slot' AS object_type,
    slot_name AS name,
    r.rolname AS owner
FROM pg_replication_slots s
LEFT JOIN pg_roles r ON s.slot_owner = r.oid
UNION ALL
SELECT 
    'publication' AS object_type,
    pubname AS name,
    r.rolname AS owner
FROM pg_publication p
JOIN pg_roles r ON p.pubowner = r.oid;
"
```

## 12. Комплексная сводка
```bash
docker exec prime-db psql -U postgres -d prime_db -c "
SELECT 
    'wal_level' AS parameter, current_setting('wal_level') AS value
UNION ALL SELECT 'max_replication_slots', current_setting('max_replication_slots')
UNION ALL SELECT 'max_wal_senders', current_setting('max_wal_senders')
UNION ALL SELECT 'slot_exists', COALESCE((SELECT 'true' FROM pg_replication_slots WHERE slot_name = 'prime_slot' LIMIT 1), 'false')
UNION ALL SELECT 'slot_active', COALESCE((SELECT active::text FROM pg_replication_slots WHERE slot_name = 'prime_slot'), 'false')
UNION ALL SELECT 'publication_exists', COALESCE((SELECT 'true' FROM pg_publication WHERE pubname = 'prime_pub' LIMIT 1), 'false')
UNION ALL SELECT 'tables_count', (SELECT count(*)::text FROM pg_publication_tables WHERE pubname = 'prime_pub');
"
```

## Создание пользователя cdc_reader (с правом REPLICATION)
```bash
docker exec prime-db psql -U postgres -d prime_db -f /docker-entrypoint-initdb.d/02-cdc-user.sql
```

Или вручную:
```bash
docker exec prime-db psql -U postgres -d prime_db -c "
CREATE ROLE cdc_reader LOGIN PASSWORD 'cdc_reader_pass' REPLICATION;
GRANT CONNECT ON DATABASE prime_db TO cdc_reader;
GRANT USAGE ON SCHEMA prime TO cdc_reader;
GRANT SELECT ON ALL TABLES IN SCHEMA prime TO cdc_reader;
ALTER DEFAULT PRIVILEGES IN SCHEMA prime GRANT SELECT ON TABLES TO cdc_reader;
"
```

## Проверка подключения cdc_reader
```bash
docker exec prime-db psql -U cdc_reader -d prime_db -c "SELECT current_user, session_user;"
```

## Пересоздание слота с pgoutput (если был создан с wal2json)
```bash
# Удалить старый слот
docker exec prime-db psql -U postgres -d prime_db -c "SELECT pg_drop_replication_slot('prime_slot');"

# Создать слот с pgoutput
docker exec prime-db psql -U postgres -d prime_db -c "SELECT pg_create_logical_replication_slot('prime_slot', 'pgoutput');"
```

## Проверка плагина слота
```bash
docker exec prime-db psql -U postgres -d prime_db -c "
SELECT slot_name, plugin, slot_type, active
FROM pg_replication_slots
WHERE slot_name = 'prime_slot';
"
```

## Проверка таблицы дедупликации AggregateEventPublisher (cdc.processed_messages)
```bash
# Структура и права
docker exec prime-db psql -U postgres -d prime_db -c "\d cdc.processed_messages"

# Последние обработанные сообщения
docker exec prime-db psql -U prime_user -d prime_db -c "
SELECT topic, partition_id, kafka_offset, processed_at
FROM cdc.processed_messages
ORDER BY processed_at DESC
LIMIT 20;
"
```

## Запуск полного скрипта проверки
```bash
bash scripts/check-prime-db.sh
```

## Инициализация и демо-данные

Инициализация `prime_db` выполняется автоматически one-shot сервисом `prime-init` на каждом `docker compose up` (скрипты `db/init/prime/*.sql` применяются по порядку и идемпотентны). Демо-данные (`04-seed.sql`) вставляются только если таблица `prime.contracts` пуста.

Повторно применить только инициализацию:
```bash
docker compose up -d prime-init
docker logs prime-init
```

## Добавление данных вручную

```powershell
# Договор + счёт + платёж (параметры по умолчанию)
.\scripts\add-prime-data.ps1

# Свои значения
.\scripts\add-prime-data.ps1 -ProductCode Prime.Family -ParticipantId 2001 -Amount 750.00
```

Отдельные операции (`Contract`, `Account`, `Payment`, `SetStatus`, `Delete`, `List`) — см. шапку [`scripts/add-prime-data.ps1`](../../scripts/add-prime-data.ps1), например:
```powershell
.\scripts\add-prime-data.ps1 -Action List
```

