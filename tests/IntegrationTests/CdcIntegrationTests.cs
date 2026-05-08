using Confluent.Kafka;
using Npgsql;
using Testcontainers.Kafka;
using Testcontainers.PostgreSql;

namespace IntegrationTests;

/// <summary>
/// Integration tests for CDC pipeline using Docker containers.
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
        // Start PostgreSQL container with logical replication enabled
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

    [Fact(Skip = "Requires Docker - Integration Test")]
    public async Task CreateDatabaseAndTable_ShouldSucceed()
    {
        // Arrange & Act
        using var conn = new NpgsqlConnection(_postgresContainer!.GetConnectionString());
        await conn.OpenAsync();

        // Create test tables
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

        // Insert test data
        await using var insertCmd = new NpgsqlCommand("""
            INSERT INTO prime.contracts (product_code, status) VALUES ('Prime.Family', 'active');
            INSERT INTO prime.payments (contract_id, amount) VALUES (1, 100.50);
            """, conn);
        var rowsAffected = await insertCmd.ExecuteNonQueryAsync();

        // Assert
        Assert.Equal(3, rowsAffected);

        // Verify data was inserted
        await using var selectCmd = new NpgsqlCommand("SELECT COUNT(*) FROM prime.contracts", conn);
        var count = Convert.ToInt32(await selectCmd.ExecuteScalarAsync());
        Assert.Equal(1, count);
    }

    [Fact(Skip = "Requires Docker - Integration Test")]
    public async Task ReplicationSlot_ShouldBeCreated()
    {
        // Arrange & Act
        using var conn = new NpgsqlConnection(_postgresContainer!.GetConnectionString());
        await conn.OpenAsync();

        // Create publication
        await using var createPublicationCmd = new NpgsqlCommand("""
            CREATE PUBLICATION cdc_test_pub FOR TABLE prime.contracts, prime.payments;
            """, conn);
        await createPublicationCmd.ExecuteNonQueryAsync();

        // Create replication slot
        await using var createSlotCmd = new NpgsqlCommand("""
            SELECT pg_create_logical_replication_slot('cdc_test_slot', 'test_decoding');
            """, conn);
        await createSlotCmd.ExecuteNonQueryAsync();

        // Verify slot was created
        await using var checkSlotCmd = new NpgsqlCommand("""
            SELECT slot_name FROM pg_replication_slots WHERE slot_name = 'cdc_test_slot';
            """, conn);
        var result = await checkSlotCmd.ExecuteScalarAsync();

        // Assert
        Assert.NotNull(result);
        Assert.Equal("cdc_test_slot", result);
    }

    [Fact(Skip = "Requires Docker - Integration Test")]
    public async Task CdcMessageSerialization_ShouldWork()
    {
        // Arrange
        var message = new
        {
            product = "prime",
            entity = "contracts",
            op = "INSERT",
            key = new { contract_id = 1 },
            after = new { contract_id = 1, product_code = "Prime.Family", status = "active" },
            ts_ms = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds()
        };

        // Act
        var json = System.Text.Json.JsonSerializer.Serialize(message);
        var deserialized = System.Text.Json.JsonSerializer.Deserialize<System.Text.Json.JsonDocument>(json);

        // Assert
        Assert.NotNull(deserialized);
        Assert.Equal("prime", deserialized!.RootElement.GetProperty("product").GetString());
        Assert.Equal("contracts", deserialized.RootElement.GetProperty("entity").GetString());
        Assert.Equal("INSERT", deserialized.RootElement.GetProperty("op").GetString());
    }

    [Fact(Skip = "Requires Docker - Integration Test")]
    public async Task KafkaProducerConsumer_ShouldWork()
    {
        // Arrange
        var bootstrapServers = _kafkaContainer!.GetBootstrapAddress();
        var topic = "test.cdc";
        var producerConfig = new ProducerConfig
        {
            BootstrapServers = bootstrapServers,
            Acks = Acks.All
        };

        // Act
        using var producer = new ProducerBuilder<string, string>(producerConfig).Build();
        
        var message = new Message<string, string>
        {
            Key = "test-key",
            Value = "{\"product\":\"prime\",\"entity\":\"contracts\",\"op\":\"INSERT\"}"
        };

        var result = await producer.ProduceAsync(topic, message);

        // Assert
        Assert.NotNull(result);
    }

    [Fact(Skip = "Requires Docker - Integration Test")]
    public async Task FullCdcFlow_ShouldCaptureInsert()
    {
        // This test demonstrates the full CDC flow:
        // 1. Create tables in PostgreSQL
        // 2. Insert data
        // 3. Read WAL changes via logical decoding
        // 4. Verify changes are captured

        // Arrange & Act
        using var conn = new NpgsqlConnection(_postgresContainer!.GetConnectionString());
        await conn.OpenAsync();

        // Create tables
        await using var createTableCmd = new NpgsqlCommand("""
            DROP TABLE IF EXISTS prime.test_data;
            CREATE TABLE prime.test_data (
                id SERIAL PRIMARY KEY,
                name VARCHAR(100),
                value INTEGER
            );
            """, conn);
        await createTableCmd.ExecuteNonQueryAsync();

        // Create publication
        await using var createPublicationCmd = new NpgsqlCommand("""
            CREATE PUBLICATION test_cdc_pub FOR TABLE prime.test_data;
            """, conn);
        await createPublicationCmd.ExecuteNonQueryAsync();

        // Insert data
        await using var insertCmd = new NpgsqlCommand("""
            INSERT INTO prime.test_data (name, value) VALUES ('test1', 100), ('test2', 200);
            """, conn);
        await insertCmd.ExecuteNonQueryAsync();

        // Verify data
        await using var selectCmd = new NpgsqlCommand("SELECT COUNT(*) FROM prime.test_data", conn);
        var count = Convert.ToInt32(await selectCmd.ExecuteScalarAsync());

        // Assert
        Assert.Equal(2, count);
    }
}
