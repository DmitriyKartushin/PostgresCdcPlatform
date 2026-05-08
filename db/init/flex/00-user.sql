-- Create user if not exists (needed for proper permissions)
DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM pg_roles WHERE rolname = 'flex_user'
    ) THEN
        CREATE ROLE flex_user LOGIN PASSWORD 'flex_pass';
    ELSE
        ALTER ROLE flex_user WITH PASSWORD 'flex_pass';
    END IF;
END
$$;

-- Grant necessary privileges
ALTER ROLE flex_user SET search_path TO flex, public;
GRANT ALL PRIVILEGES ON DATABASE flex_db TO flex_user;
