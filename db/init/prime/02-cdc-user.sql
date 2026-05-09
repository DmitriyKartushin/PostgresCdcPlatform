-- Create CDC reader user with replication privileges
-- This user can read WAL changes via logical replication but cannot modify data

DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM pg_roles WHERE rolname = 'cdc_reader'
    ) THEN
        CREATE ROLE cdc_reader LOGIN PASSWORD 'cdc_reader_pass' REPLICATION;
    ELSE
        ALTER ROLE cdc_reader WITH LOGIN PASSWORD 'cdc_reader_pass' REPLICATION;
    END IF;
END
$$;

-- Set search path for convenience
ALTER ROLE cdc_reader SET search_path TO prime, public;

-- Grant CONNECT on database
GRANT CONNECT ON DATABASE prime_db TO cdc_reader;

-- Grant USAGE on schema prime
GRANT USAGE ON SCHEMA prime TO cdc_reader;

-- Grant SELECT on all existing tables in schema prime
GRANT SELECT ON ALL TABLES IN SCHEMA prime TO cdc_reader;

-- Grant SELECT on all sequences (if needed for metadata)
GRANT SELECT ON ALL SEQUENCES IN SCHEMA prime TO cdc_reader;

-- Set default privileges for future tables
ALTER DEFAULT PRIVILEGES IN SCHEMA prime GRANT SELECT ON TABLES TO cdc_reader;
