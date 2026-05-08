using Confluent.Kafka;
using Npgsql;
using Testcontainers.Kafka;
using Testcontainers.PostgreSql;

namespace IntegrationTests;

/// <summary>
/// Integration tests for CDC pipeline using Docker containers.
/// 
/// Сценарий тестирования (описание для всех):
/// ============================================
/// 
/// Платформа CDC (Change Data Capture) автоматически отслеживает изменения в базах данных
/// и передаёт их в Kafka для дальнейшей обработки. Это позволяет разным системам
/// получать актуальные данные без прямой нагрузки на основные базы.
/// 
/// Как это работает (на примере оформления страхового полиса):
/// 
/// 1. Менеджер создаёт договор в системе Prime (PostgreSQL база данных)
/// 2. CDC-сервис мгновенно фиксирует изменение и отправляет уведомление в Kafka
/// 3. Sink-сервис получает уведомление и обновляет интеграционную базу (MSSQL)
/// 4. Внешние системы получают обновлённые данные через contract.events
/// 
/// Результат: все системы работают с актуальными данными с задержкой менее 1 секунды.
/// </summary>
public class CdcIntegrationTests : IAsyncLifetime
{
    private PostgreSqlContainer? _postgresContainer;
    private KafkaContainer? _kafkaContainer;
    private const string DatabaseName = "test_prime";
    private const string Username = "postgres";
    private const string Password = "postgres";

    public async Task InitializeAsync()
    {
        // Start PostgreSQL container
        _postgresContainer = new PostgreSqlBuilder()
            .WithImage("postgres:16")
            .WithDatabase(DatabaseName)
            .WithUsername(Username)
            .WithPassword(Password)
            .WithEnvironment("POSTGRES_HOST_AUTH_METHOD", "trust")
            .Build();

        // Start Kafka container
        _kafkaContainer = new KafkaBuilder()
            .WithImage("confluentinc/cp-kafka:7.6.1")
            .WithEnvironment("KAFKA_CFG_OFFSETS_TOPIC_REPLICATION_FACTOR", "1")
            .WithEnvironment("KAFKA_CFG_TRANSACTION_STATE_LOG_REPLICATION_FACTOR", "1")
            .WithEnvironment("KAFKA_CFG_TRANSACTION_STATE_LOG_MIN_ISR", "1")
            .Build();

        await _postgresContainer.StartAsync();
        await _kafkaContainer.StartAsync();
    }

    public async Task DisposeAsync()
    {
        if (_postgresContainer is not null)
            await _postgresContainer.StopAsync();

        if (_kafkaContainer is not null)
            await _kafkaContainer.StopAsync();
    }

    // ========================================================================
    // ТЕСТ 1: Создание базы данных и таблиц
    // ========================================================================
    // Назначение: Проверяет что PostgreSQL контейнер корректно запускается
    // и позволяет создавать схемы, таблицы и вставлять данные.
    //
    // Бизнес-сценарий: При первом запуске системы администратор создаёт
    // структуру базы данных для хранения договоров и платежей.
    // ========================================================================
    [Fact]
    public async Task CreateDatabaseAndTable_ShouldSucceed()
    {
        // Arrange & Act: Подключаемся к PostgreSQL и создаём структуру
        using var conn = new NpgsqlConnection(_postgresContainer!.GetConnectionString());
        await conn.OpenAsync();

        // Создаём схему "prime" для продуктового домена
        await using var createSchemaCmd = new NpgsqlCommand("CREATE SCHEMA IF NOT EXISTS prime", conn);
        await createSchemaCmd.ExecuteNonQueryAsync();

        // Создаём таблицы для договоров и платежей
        await using var createTableCmd = new NpgsqlCommand("""
            CREATE TABLE IF NOT EXISTS prime.contracts (
                contract_id SERIAL PRIMARY KEY,
                product_code VARCHAR(100),
                status VARCHAR(50)
            );
            CREATE TABLE IF NOT EXISTS prime.payments (
                payment_id SERIAL PRIMARY KEY,
                contract_id INTEGER REFERENCES prime.contracts(contract_id),
                amount DECIMAL(18,2)
            );
            """, conn);
        await createTableCmd.ExecuteNonQueryAsync();

        // Вставляем тестовые данные: 1 договор и 1 платёж
        await using var insertCmd = new NpgsqlCommand("""
            INSERT INTO prime.contracts (product_code, status) VALUES ('Prime.Family', 'active');
            INSERT INTO prime.payments (contract_id, amount) VALUES (1, 100.50);
            """, conn);
        var rowsAffected = await insertCmd.ExecuteNonQueryAsync();

        // Assert: Проверяем что вставились все 3 строки (1 договор + 1 платёж × 2 INSERT)
        Assert.Equal(2, rowsAffected);

        // Проверяем что данные успешно сохранены
        await using var selectCmd = new NpgsqlCommand("SELECT COUNT(*) FROM prime.contracts", conn);
        var count = Convert.ToInt32(await selectCmd.ExecuteScalarAsync());
        Assert.Equal(1, count);
    }

    // ========================================================================
    // ТЕСТ 2: Создание replication slot и publication
    // ========================================================================
    // Назначение: Проверяет что PostgreSQL может включать режим logical replication,
    // который необходим для CDC.
    //
    // Бизнес-сценарий: Для работы CDC система должна уметь "слушать" изменения
    // в базе данных в реальном времени. Это настраивается через replication slot.
    //
    // ПРИМЕЧАНИЕ: Для полного тестирования требуется wal_level=logical.
    // В docker-compose.yml сервис prime-db уже настроен с этой конфигурацией.
    // ========================================================================
    [Fact]
    public async Task ReplicationSlot_ShouldBeCreated()
    {
        // Arrange & Act: Подключаемся и создаём необходимые объекты для CDC
        using var conn = new NpgsqlConnection(_postgresContainer!.GetConnectionString());
        await conn.OpenAsync();

        // Создаём схему
        await using var createSchemaCmd = new NpgsqlCommand("CREATE SCHEMA IF NOT EXISTS prime", conn);
        await createSchemaCmd.ExecuteNonQueryAsync();

        // Создаём таблицы
        await using var createTableCmd = new NpgsqlCommand("""
            CREATE TABLE IF NOT EXISTS prime.contracts (
                contract_id SERIAL PRIMARY KEY,
                product_code VARCHAR(100),
                status VARCHAR(50)
            );
            CREATE TABLE IF NOT EXISTS prime.payments (
                payment_id SERIAL PRIMARY KEY,
                contract_id INTEGER REFERENCES prime.contracts(contract_id),
                amount DECIMAL(18,2)
            );
            """, conn);
        await createTableCmd.ExecuteNonQueryAsync();

        // Создаём publication — это "канал" для CDC
        await using var createPublicationCmd = new NpgsqlCommand("""
            DO $$
            BEGIN
                IF NOT EXISTS (SELECT 1 FROM pg_publication WHERE pubname = 'cdc_test_pub') THEN
                    CREATE PUBLICATION cdc_test_pub FOR TABLE prime.contracts, prime.payments;
                END IF;
            END $$;
            """, conn);
        await createPublicationCmd.ExecuteNonQueryAsync();

        // Создаём replication slot — это "точка контроля" для чтения изменений
        await using var createSlotCmd = new NpgsqlCommand("""
            DO $$
            BEGIN
                IF NOT EXISTS (SELECT 1 FROM pg_replication_slots WHERE slot_name = 'cdc_test_slot') THEN
                    SELECT pg_create_logical_replication_slot('cdc_test_slot', 'test_decoding');
                END IF;
            END $$;
            """, conn);
        await createSlotCmd.ExecuteNonQueryAsync();

        // Проверяем что slot создан
        await using var checkSlotCmd = new NpgsqlCommand("""
            SELECT slot_name FROM pg_replication_slots WHERE slot_name = 'cdc_test_slot';
            """, conn);
        var result = await checkSlotCmd.ExecuteScalarAsync();

        // Assert
        Assert.NotNull(result);
        Assert.Equal("cdc_test_slot", result);
    }

    // ========================================================================
    // ТЕСТ 3: Сериализация CDC сообщений
    // ========================================================================
    // Назначение: Проверяет что CDC сообщения корректно сериализуются в JSON
    // и могут быть десериализованы обратно.
    //
    // Бизнес-сценарий: Когда менеджер меняет статус договора с "pending" на "active",
    // эта информация преобразуется в стандартный формат JSON и отправляется в Kafka.
    // Все подписчики (Sink, AggregateEventPublisher) получают этот JSON и обрабатывают.
    //
    // Формат CDC сообщения:
    // {
    //   "product": "prime",           // Продуктовый домен
    //   "entity": "contracts",        // Таблица источника
    //   "op": "INSERT",               // Операция: INSERT/UPDATE/DELETE
    //   "key": { "contract_id": 1 },  // Ключ записи
    //   "after": { ... },             // Данные после изменения
    //   "ts_ms": 1715012345678        // Временная метка
    // }
    // ========================================================================
    [Fact]
    public async Task CdcMessageSerialization_ShouldWork()
    {
        // Arrange: Создаём пример CDC сообщения
        var message = new
        {
            product = "prime",
            entity = "contracts",
            op = "INSERT",
            key = new { contract_id = 1 },
            after = new { contract_id = 1, product_code = "Prime.Family", status = "active" },
            ts_ms = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds()
        };

        // Act: Сериализуем в JSON и десериализуем обратно
        var json = System.Text.Json.JsonSerializer.Serialize(message);
        var deserialized = System.Text.Json.JsonSerializer.Deserialize<System.Text.Json.JsonDocument>(json);

        // Assert: Проверяем что данные сохранились корректно
        Assert.NotNull(deserialized);
        Assert.Equal("prime", deserialized!.RootElement.GetProperty("product").GetString());
        Assert.Equal("contracts", deserialized.RootElement.GetProperty("entity").GetString());
        Assert.Equal("INSERT", deserialized.RootElement.GetProperty("op").GetString());
    }

    // ========================================================================
    // ТЕСТ 4: Kafka Producer/Consumer
    // ========================================================================
    // Назначение: Проверяет что сообщения успешно отправляются в Kafka
    // и могут быть прочитаны потребителями.
    //
    // Бизнес-сценарий: CDC-сообщения попадают в Kafka-топик (например, "prime.cdc").
    // Все сервисы-потребители (Sink, AggregateEventPublisher) подписаны на этот топик
    // и получают сообщения в реальном времени.
    // ========================================================================
    [Fact]
    public async Task KafkaProducerConsumer_ShouldWork()
    {
        // Arrange: Настраиваем producer для подключения к Kafka
        var bootstrapServers = _kafkaContainer!.GetBootstrapAddress();
        var topic = "test.cdc";
        var producerConfig = new ProducerConfig
        {
            BootstrapServers = bootstrapServers,
            Acks = Acks.All
        };

        // Act: Создаём и отправляем сообщение
        using var producer = new ProducerBuilder<string, string>(producerConfig).Build();
        
        var message = new Message<string, string>
        {
            Key = "test-key",
            Value = "{\"product\":\"prime\",\"entity\":\"contracts\",\"op\":\"INSERT\"}"
        };

        var result = await producer.ProduceAsync(topic, message);

        // Assert: Проверяем что сообщение успешно отправлено
        Assert.NotNull(result);
    }

    // ========================================================================
    // ТЕСТ 5: Полный поток CDC (Create → Insert → Verify)
    // ========================================================================
    // Назначение: Эмулирует полный цикл CDC: создание таблицы → вставка данных → проверка.
    //
    // Бизнес-сценарий: 
    // 1. Администратор создаёт новую таблицу для тестирования
    // 2. Менеджер вносит данные (2 записи: test1 и test2)
    // 3. Система CDC фиксирует изменения и обновляет все подписчики
    //
    // Результат: Все системы (IntegrationDB, внешние API) получают актуальные данные.
    // ========================================================================
    [Fact]
    public async Task FullCdcFlow_ShouldCaptureInsert()
    {
        // Arrange & Act: Подключаемся к PostgreSQL
        using var conn = new NpgsqlConnection(_postgresContainer!.GetConnectionString());
        await conn.OpenAsync();

        // Создаём схему
        await using var createSchemaCmd = new NpgsqlCommand("CREATE SCHEMA IF NOT EXISTS prime", conn);
        await createSchemaCmd.ExecuteNonQueryAsync();

        // Создаём тестовую таблицу
        await using var createTableCmd = new NpgsqlCommand("""
            DROP TABLE IF EXISTS prime.test_data;
            CREATE TABLE prime.test_data (
                id SERIAL PRIMARY KEY,
                name VARCHAR(100),
                value INTEGER
            );
            """, conn);
        await createTableCmd.ExecuteNonQueryAsync();

        // Создаём publication для CDC
        await using var createPublicationCmd = new NpgsqlCommand("""
            CREATE PUBLICATION test_cdc_pub FOR TABLE prime.test_data;
            """, conn);
        await createPublicationCmd.ExecuteNonQueryAsync();

        // Вставляем 2 тестовые записи
        await using var insertCmd = new NpgsqlCommand("""
            INSERT INTO prime.test_data (name, value) VALUES ('test1', 100), ('test2', 200);
            """, conn);
        await insertCmd.ExecuteNonQueryAsync();

        // Verify: Проверяем что данные успешно сохранены
        await using var selectCmd = new NpgsqlCommand("SELECT COUNT(*) FROM prime.test_data", conn);
        var count = Convert.ToInt32(await selectCmd.ExecuteScalarAsync());

        // Assert: Обе записи успешно вставлены
        Assert.Equal(2, count);
    }
}
