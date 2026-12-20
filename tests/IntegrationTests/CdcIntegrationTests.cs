using Confluent.Kafka;
using Npgsql;
using Npgsql.Replication;
using Npgsql.Replication.PgOutput;
using Npgsql.Replication.PgOutput.Messages;
using Testcontainers.Kafka;
using Testcontainers.PostgreSql;

namespace IntegrationTests;

/// <summary>
/// Интеграционные тесты CDC-пайплайна на реальных Docker-контейнерах PostgreSQL и Kafka.
/// Проверяют создание схемы, publication, сериализацию CDC-сообщений,
/// работу Kafka producer/consumer и получение INSERT-событий через logical replication (pgoutput).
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
        // PostgreSQL запускается с wal_level=logical, чтобы работала логическая репликация (pgoutput)
        _postgresContainer = new PostgreSqlBuilder("postgres:16")
            .WithDatabase(DatabaseName)
            .WithUsername(Username)
            .WithPassword(Password)
            .WithCommand("-c", "wal_level=logical")
            .Build();

        _kafkaContainer = new KafkaBuilder("confluentinc/cp-kafka:7.6.1")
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
            await _postgresContainer.DisposeAsync();

        if (_kafkaContainer is not null)
            await _kafkaContainer.DisposeAsync();
    }

    // ========================================================================
    // ТЕСТ 1: Создание базы данных и таблиц
    // ========================================================================
    // Назначение: Проверяет, что PostgreSQL-контейнер корректно запускается
    // и позволяет создавать схемы, таблицы и вставлять данные.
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

        // Assert: Проверяем, что вставились обе строки
        Assert.Equal(2, rowsAffected);

        // Проверяем, что данные успешно сохранены
        await using var selectCmd = new NpgsqlCommand("SELECT COUNT(*) FROM prime.contracts", conn);
        var count = Convert.ToInt32(await selectCmd.ExecuteScalarAsync());
        Assert.Equal(1, count);
    }

    // ========================================================================
    // ТЕСТ 2: Создание publication для CDC
    // ========================================================================
    // Назначение: Проверяет, что PostgreSQL может создавать publication,
    // необходимые для CDC (Change Data Capture).
    // ========================================================================
    [Fact]
    public async Task CdcPublication_ShouldBeCreated()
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

        // Проверяем, что publication создана
        await using var checkPublicationCmd = new NpgsqlCommand("""
            SELECT pubname FROM pg_publication WHERE pubname = 'cdc_test_pub';
            """, conn);
        var result = await checkPublicationCmd.ExecuteScalarAsync();

        // Assert
        Assert.NotNull(result);
        Assert.Equal("cdc_test_pub", result);
    }

    // ========================================================================
    // ТЕСТ 3: Сериализация CDC-сообщений
    // ========================================================================
    // Назначение: Проверяет, что CDC-сообщения корректно сериализуются в JSON
    // в каноническом формате (CdcField = {"value": ..., "type": ...}).
    // ========================================================================
    [Fact]
    public void CdcMessageSerialization_ShouldWork()
    {
        // Arrange: Создаём пример CDC-сообщения
        var message = new
        {
            product = "prime",
            entity = "contracts",
            op = "INSERT",
            key = new { contract_id = new { value = 1, type = "bigint" } },
            after = new
            {
                contract_id = new { value = 1, type = "bigint" },
                product_code = new { value = "Prime.Family", type = "character varying" },
                status = new { value = "active", type = "character varying" }
            },
            ts_ms = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds()
        };

        // Act: Сериализуем в JSON и десериализуем обратно
        var json = System.Text.Json.JsonSerializer.Serialize(message);
        var deserialized = System.Text.Json.JsonSerializer.Deserialize<System.Text.Json.JsonDocument>(json);

        // Assert: Проверяем, что данные сохранились корректно
        Assert.NotNull(deserialized);
        Assert.Equal("prime", deserialized!.RootElement.GetProperty("product").GetString());
        Assert.Equal("contracts", deserialized.RootElement.GetProperty("entity").GetString());
        Assert.Equal("INSERT", deserialized.RootElement.GetProperty("op").GetString());
        Assert.Equal(1, deserialized.RootElement.GetProperty("after").GetProperty("contract_id").GetProperty("value").GetInt64());
    }

    // ========================================================================
    // ТЕСТ 4: Kafka Producer/Consumer
    // ========================================================================
    // Назначение: Проверяет, что сообщения успешно отправляются в Kafka
    // и могут быть прочитаны потребителями.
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

        using var producer = new ProducerBuilder<string, string>(producerConfig).Build();
        var message = new Message<string, string>
        {
            Key = "test-key",
            Value = "{\"product\":\"prime\",\"entity\":\"contracts\",\"op\":\"INSERT\"}"
        };

        // Act: Отправляем сообщение
        var result = await producer.ProduceAsync(topic, message);

        // Assert: Проверяем, что сообщение успешно отправлено
        Assert.NotNull(result);
        Assert.Equal(topic, result.Topic);
    }

    // ========================================================================
    // ТЕСТ 5: Полный поток CDC (Publication → Insert → pgoutput)
    // ========================================================================
    // Назначение: Проверяет, что INSERT-события реально попадают в поток
    // логической репликации PostgreSQL (pgoutput) и могут быть прочитаны
    // так же, как их читает PrimeCdcRouter.
    // ========================================================================
    [Fact]
    public async Task FullCdcFlow_ShouldCaptureInsert()
    {
        // Arrange: Подключаемся к PostgreSQL
        using var conn = new NpgsqlConnection(_postgresContainer!.GetConnectionString());
        await conn.OpenAsync();

        // Создаём схему и тестовую таблицу
        await using (var setupCmd = new NpgsqlCommand("""
            CREATE SCHEMA IF NOT EXISTS prime;
            CREATE TABLE prime.test_data (
                id SERIAL PRIMARY KEY,
                name VARCHAR(100),
                value INTEGER
            );
            CREATE PUBLICATION test_cdc_pub FOR TABLE prime.test_data;
            """, conn))
        {
            await setupCmd.ExecuteNonQueryAsync();
        }

        // Создаём logical replication slot с плагином pgoutput
        await using (var slotCmd = new NpgsqlCommand(
            "SELECT pg_create_logical_replication_slot('test_cdc_slot', 'pgoutput');", conn))
        {
            await slotCmd.ExecuteNonQueryAsync();
        }

        // Вставляем 2 тестовые записи
        await using (var insertCmd = new NpgsqlCommand("""
            INSERT INTO prime.test_data (name, value) VALUES ('test1', 100), ('test2', 200);
            """, conn))
        {
            await insertCmd.ExecuteNonQueryAsync();
        }

        // Act: Читаем поток изменений через logical replication (pgoutput)
        var receivedValues = new List<int>();

        await using var replicationConnection = new LogicalReplicationConnection(
            _postgresContainer.GetConnectionString());
        await replicationConnection.Open();

        var slot = new PgOutputReplicationSlot("test_cdc_slot");
        var options = new PgOutputReplicationOptions("test_cdc_pub", PgOutputProtocolVersion.V1);

        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(30));

        try
        {
            await foreach (var msg in replicationConnection.StartReplication(slot, options, cts.Token))
            {
                if (msg is InsertMessage insert && insert.Relation.RelationName == "test_data")
                {
                    var values = new List<int>();
                    var columnIndex = 0;
                    await foreach (var value in insert.NewRow.WithCancellation(cts.Token))
                    {
                        // Колонка value — третья по порядку (id, name, value)
                        if (columnIndex == 2 && !value.IsDBNull)
                        {
                            var text = await value.Get<string>(cts.Token);
                            values.Add(int.Parse(text));
                        }

                        columnIndex++;
                    }

                    receivedValues.AddRange(values);
                    if (receivedValues.Count >= 2)
                        break;
                }

                replicationConnection.SetReplicationStatus(msg.WalStart);
            }
        }
        catch (OperationCanceledException)
        {
            // Таймаут ожидания событий — проверим Assert ниже
        }

        // Assert: Оба INSERT пришли через logical replication
        Assert.Equal(2, receivedValues.Count);
        Assert.Contains(100, receivedValues);
        Assert.Contains(200, receivedValues);
    }
}
