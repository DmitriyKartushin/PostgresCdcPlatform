#!/bin/bash
# Скрипт для проверки работоспособности базы prime-db
# Использование: bash scripts/check-prime-db.sh

DB_CONTAINER="prime-db"
DB_USER="postgres"
DB_NAME="prime_db"
SLOT_NAME="prime_slot"
PUB_NAME="prime_pub"

echo "============================================"
echo "Проверка работоспособности базы ${DB_NAME}"
echo "============================================"

# 1. Проверка доступности базы
echo ""
echo "[1/12] Проверка доступности базы данных..."
if docker exec ${DB_CONTAINER} pg_isready -U ${DB_USER} -d ${DB_NAME} 2>/dev/null; then
    echo "  ✅ База данных доступна"
else
    echo "  ❌ База данных недоступна"
    exit 1
fi

# 2. Проверка WAL уровня
echo ""
echo "[2/12] Проверка WAL уровня..."
WAL_LEVEL=$(docker exec ${DB_CONTAINER} psql -U ${DB_USER} -d ${DB_NAME} -t -A -c "SHOW wal_level;")
if [ "$WAL_LEVEL" = "logical" ]; then
    echo "  ✅ wal_level = ${WAL_LEVEL}"
else
    echo "  ❌ wal_level = ${WAL_LEVEL} (ожидается 'logical')"
fi

# 3. Проверка параметров репликации
echo ""
echo "[3/12] Проверка параметров репликации..."
MAX_SLOTS=$(docker exec ${DB_CONTAINER} psql -U ${DB_USER} -d ${DB_NAME} -t -A -c "SHOW max_replication_slots;")
MAX_SENDERS=$(docker exec ${DB_CONTAINER} psql -U ${DB_USER} -d ${DB_NAME} -t -A -c "SHOW max_wal_senders;")
echo "  max_replication_slots = ${MAX_SLOTS}"
echo "  max_wal_senders = ${MAX_SENDERS}"

# 4. Проверка replication слота
echo ""
echo "[4/12] Проверка replication слота '${SLOT_NAME}'..."
SLOT_INFO=$(docker exec ${DB_CONTAINER} psql -U ${DB_USER} -d ${DB_NAME} -c "
    SELECT slot_name, plugin, slot_type, active, restart_lsn, confirmed_flush_lsn 
    FROM pg_replication_slots 
    WHERE slot_name = '${SLOT_NAME}';
")
if echo "$SLOT_INFO" | grep -q "${SLOT_NAME}"; then
    echo "  ✅ Слот существует:"
    echo "$SLOT_INFO"
else
    echo "  ❌ Слот '${SLOT_NAME}' не найден"
fi

# 5. Проверка публикации
echo ""
echo "[5/12] Проверка публикации '${PUB_NAME}'..."
PUB_INFO=$(docker exec ${DB_CONTAINER} psql -U ${DB_USER} -d ${DB_NAME} -c "
    SELECT pubname, puballtables, pubinsert, pubupdate, pubdelete, pubtruncate 
    FROM pg_publication 
    WHERE pubname = '${PUB_NAME}';
")
if echo "$PUB_INFO" | grep -q "${PUB_NAME}"; then
    echo "  ✅ Публикация существует:"
    echo "$PUB_INFO"
else
    echo "  ❌ Публикация '${PUB_NAME}' не найдена"
fi

# 6. Проверка таблиц в публикации
echo ""
echo "[6/12] Таблицы в публикации..."
docker exec ${DB_CONTAINER} psql -U ${DB_USER} -d ${DB_NAME} -c "
    SELECT schemaname || '.' || tablename 
    FROM pg_publication_tables 
    WHERE pubname = '${PUB_NAME}' 
    ORDER BY schemaname, tablename;
"

# 7. Проверка REPLICA IDENTITY
echo ""
echo "[7/12] Проверка REPLICA IDENTITY таблиц..."
docker exec ${DB_CONTAINER} psql -U ${DB_USER} -d ${DB_NAME} -c "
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

# 8. Проверка активных подключений репликации
echo ""
echo "[8/12] Активные подключения репликации..."
REPL_CONN=$(docker exec ${DB_CONTAINER} psql -U ${DB_USER} -d ${DB_NAME} -c "
    SELECT pid, application_name, client_addr, state, sent_lsn, replay_lsn 
    FROM pg_stat_replication;
")
if [ -n "$REPL_CONN" ] && echo "$REPL_CONN" | grep -q "row"; then
    echo "$REPL_CONN"
else
    echo "  Нет активных подключений репликации"
fi

# 9. Проверка размера WAL
echo ""
echo "[9/12] Размер WAL файлов..."
WAL_SIZE=$(docker exec ${DB_CONTAINER} psql -U ${DB_USER} -d ${DB_NAME} -t -A -c "
    SELECT pg_size_pretty(sum(size)) FROM pg_ls_waldir();
")
echo "  Общий размер WAL: ${WAL_SIZE}"

# 10. Проверка прав пользователей
echo ""
echo "[10/12] Проверка прав пользователей..."
docker exec ${DB_CONTAINER} psql -U ${DB_USER} -d ${DB_NAME} -c "
SELECT rolname, rolsuper, rolreplication, rolcanlogin, rolcreatedb 
FROM pg_roles 
WHERE rolname IN ('postgres', 'prime_user', 'cdc_reader')
ORDER BY rolname;
"

# 11. Проверка владельцев слота и публикации
echo ""
echo "[11/12] Проверка владельцев слота и публикации..."
docker exec ${DB_CONTAINER} psql -U ${DB_USER} -d ${DB_NAME} -c "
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

# 12. Комплексная сводка
echo ""
echo "[12/12] Комплексная сводка..."
docker exec ${DB_CONTAINER} psql -U ${DB_USER} -d ${DB_NAME} -c "
SELECT 
    'wal_level' AS parameter, 
    current_setting('wal_level') AS value
UNION ALL
SELECT 'max_replication_slots', current_setting('max_replication_slots')
UNION ALL
SELECT 'max_wal_senders', current_setting('max_wal_senders')
UNION ALL
SELECT 'slot_exists', COALESCE((SELECT 'true' FROM pg_replication_slots WHERE slot_name = '${SLOT_NAME}' LIMIT 1), 'false')
UNION ALL
SELECT 'slot_active', COALESCE((SELECT active::text FROM pg_replication_slots WHERE slot_name = '${SLOT_NAME}'), 'false')
UNION ALL
SELECT 'publication_exists', COALESCE((SELECT 'true' FROM pg_publication WHERE pubname = '${PUB_NAME}' LIMIT 1), 'false')
UNION ALL
SELECT 'tables_count', (SELECT count(*)::text FROM pg_publication_tables WHERE pubname = '${PUB_NAME}');
"

echo ""
echo "============================================"
echo "Проверка завершена"
echo "============================================"
