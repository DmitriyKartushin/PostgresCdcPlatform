-- Настройка логической репликации для CDC тестов
-- Примечание: wal_level должен быть установлен при запуске PostgreSQL
-- Этот скрипт создаёт publication и replication slot для тестов

CREATE SCHEMA IF NOT EXISTS prime;

-- Создаём publication для CDC (если ещё нет)
DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_publication WHERE pubname = 'cdc_test_pub') THEN
        CREATE PUBLICATION cdc_test_pub FOR TABLE prime.contracts, prime.payments;
    END IF;
END $$;

-- Создаём replication slot (если ещё нет)
DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_replication_slots WHERE slot_name = 'cdc_test_slot') THEN
        SELECT pg_create_logical_replication_slot('cdc_test_slot', 'test_decoding');
    END IF;
END $$;
