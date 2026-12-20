using Npgsql;
using Shared;

namespace KafkaDbSinkRouter.Repositories;

/// <summary>
/// Хранилище обработанных Kafka-сообщений в PostgreSQL (таблица cdc.processed_messages).
/// </summary>
public class PostgresDeduplicationStore : IDeduplicationStore
{
    private readonly string _connectionString;
    private readonly ILogger<PostgresDeduplicationStore> _logger;

    /// <summary>
    /// Создаёт хранилище дедупликации.
    /// </summary>
    /// <param name="connectionString">Строка подключения к PostgreSQL.</param>
    /// <param name="logger">Логгер.</param>
    public PostgresDeduplicationStore(string connectionString, ILogger<PostgresDeduplicationStore> logger)
    {
        _connectionString = connectionString;
        _logger = logger;
    }

    /// <inheritdoc />
    public async Task<bool> IsProcessedAsync(
        string topic,
        int partition,
        long offset,
        CancellationToken cancellationToken = default)
    {
        await using var conn = new NpgsqlConnection(_connectionString);
        await conn.OpenAsync(cancellationToken);

        await using var cmd = new NpgsqlCommand(
            """
            SELECT EXISTS (
                SELECT 1 FROM cdc.processed_messages
                WHERE topic = @topic AND partition_id = @partition AND kafka_offset = @offset
            )
            """, conn);

        cmd.Parameters.AddWithValue("topic", topic);
        cmd.Parameters.AddWithValue("partition", partition);
        cmd.Parameters.AddWithValue("offset", offset);

        var result = await cmd.ExecuteScalarAsync(cancellationToken);
        return result is true;
    }

    /// <inheritdoc />
    public async Task MarkProcessedAsync(
        string topic,
        int partition,
        long offset,
        CancellationToken cancellationToken = default)
    {
        await using var conn = new NpgsqlConnection(_connectionString);
        await conn.OpenAsync(cancellationToken);

        await using var cmd = new NpgsqlCommand(
            """
            INSERT INTO cdc.processed_messages (topic, partition_id, kafka_offset)
            VALUES (@topic, @partition, @offset)
            ON CONFLICT (topic, partition_id, kafka_offset) DO NOTHING
            """, conn);

        cmd.Parameters.AddWithValue("topic", topic);
        cmd.Parameters.AddWithValue("partition", partition);
        cmd.Parameters.AddWithValue("offset", offset);

        await cmd.ExecuteNonQueryAsync(cancellationToken);

        _logger.LogTrace(
            "Marked message as processed: topic={Topic}, partition={Partition}, offset={Offset}",
            topic, partition, offset);
    }
}
