-- Create user if not exists (needed for proper permissions)
DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM pg_roles WHERE rolname = 'legacy_user'
    ) THEN
        CREATE ROLE legacy_user LOGIN PASSWORD 'legacy_pass';
    ELSE
        ALTER ROLE legacy_user WITH PASSWORD 'legacy_pass';
    END IF;
END
$$;

-- Grant necessary privileges
ALTER ROLE legacy_user SET search_path TO legacy,public;
GRANT ALL PRIVILEGES ON DATABASE legacy_db TO legacy_user;
