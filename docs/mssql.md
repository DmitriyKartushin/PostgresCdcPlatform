# Инициализация MSSQL в Docker и создание схемы/таблиц вручную

## 1. Подключение к контейнеру (опционально)

Если нужно войти внутрь контейнера MSSQL:

```bash
docker exec -it integration-db bash
```
Проверка подключения через sqlcmd:
```
bash
/opt/mssql-tools18/bin/sqlcmd -S localhost -U sa -P IntegrationPass123! -C
```
2. Подключение к MSSQL через DBeaver
Открыть Database → New Connection → SQL Server

Заполнить параметры:

Host: localhost

Port: 1433

User: sa

Password: IntegrationPass123!

В настройках драйвера:

SSL → Trust server certificate = true

Нажать Test Connection, затем Connect

3. Создание базы, схемы и таблиц (единый SQL‑блок)
Важно: команды ниже можно выполнять целиком одним запуском в DBeaver.
Команд GO нет — DBeaver их не поддерживает.

```sql
------------------------------------------------------------
-- Создание базы, если её нет
------------------------------------------------------------
IF NOT EXISTS (SELECT * FROM sys.databases WHERE name = 'integration')
BEGIN
    CREATE DATABASE integration;
END;

------------------------------------------------------------
-- Переключение в базу
------------------------------------------------------------
USE integration;

------------------------------------------------------------
-- Создание схемы prime, если её нет
------------------------------------------------------------
IF NOT EXISTS (SELECT * FROM sys.schemas WHERE name = 'prime')
BEGIN
    EXEC('CREATE SCHEMA prime');
END;

------------------------------------------------------------
-- Пример таблиц домена
------------------------------------------------------------

CREATE TABLE prime.events (
    id INT IDENTITY PRIMARY KEY,
    payload NVARCHAR(MAX) NOT NULL,
    created_at DATETIME2 DEFAULT SYSDATETIME()
);

CREATE TABLE prime.users (
    id INT IDENTITY PRIMARY KEY,
    name NVARCHAR(200) NOT NULL,
    email NVARCHAR(200) NOT NULL
);

CREATE TABLE prime.orders (
    id INT IDENTITY PRIMARY KEY,
    user_id INT NOT NULL,
    amount DECIMAL(18,2) NOT NULL,
    created_at DATETIME2 DEFAULT SYSDATETIME()
);

------------------------------------------------------------
-- Внешние ключи
------------------------------------------------------------
ALTER TABLE prime.orders
ADD CONSTRAINT FK_orders_users
FOREIGN KEY (user_id) REFERENCES prime.users(id);

------------------------------------------------------------
-- Создание логина и пользователя
------------------------------------------------------------
IF NOT EXISTS (SELECT * FROM sys.sql_logins WHERE name = 'integration_user')
BEGIN
    CREATE LOGIN integration_user WITH PASSWORD = 'IntegrationPass123!';
END;

USE integration;

IF NOT EXISTS (SELECT * FROM sys.database_principals WHERE name = 'integration_user')
BEGIN
    CREATE USER integration_user FOR LOGIN integration_user;
END;

ALTER ROLE db_owner ADD MEMBER integration_user;

------------------------------------------------------------
-- Проверка
------------------------------------------------------------
SELECT name FROM sys.databases;
SELECT * FROM sys.schemas;
SELECT * FROM sys.tables;
```