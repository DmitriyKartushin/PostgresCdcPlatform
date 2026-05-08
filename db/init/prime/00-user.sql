-- Create user if not exists (needed for proper permissions)
DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM pg_roles WHERE rolname = 'prime_user'
    ) THEN
        CREATE ROLE prime_user LOGIN PASSWORD 'prime_pass';
    ELSE
        ALTER ROLE prime_user WITH PASSWORD 'prime_pass';
    END IF;
END
$$;

-- Grant necessary privileges
ALTER ROLE prime_user SET search_path TO prime, public;
GRANT ALL PRIVILEGES ON DATABASE prime_db TO prime_user;
