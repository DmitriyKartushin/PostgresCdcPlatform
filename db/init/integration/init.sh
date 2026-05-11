#!/bin/bash
set -e

echo "Waiting for SQL Server to start..."
sleep 5

echo "Waiting for SQL Server to accept connections..."
for i in {1..120}; do
    /opt/mssql-tools/bin/sqlcmd -S localhost -U sa -P IntegrationPass123! -Q "SELECT 1" &>/dev/null && break
    echo "SQL Server not ready yet ($i)..."
    sleep 2
done

echo "Creating database integration..."
/opt/mssql-tools/bin/sqlcmd -S localhost -U sa -P IntegrationPass123! -Q "
IF NOT EXISTS (SELECT name FROM sys.databases WHERE name='integration')
    CREATE DATABASE integration;
"

echo "Running init scripts..."
for f in /docker-entrypoint-initdb.d/*.sql; do
    echo "Executing: $f"
    /opt/mssql-tools/bin/sqlcmd -S localhost -U sa -P IntegrationPass123! -d integration -i "$f"
done

echo "Init complete."
