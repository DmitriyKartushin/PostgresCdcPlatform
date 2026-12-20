using Dapper;
using Microsoft.Data.SqlClient;
using Shared;

namespace KafkaDbSinkRouter.Repositories;

/// <summary>
/// Хранилище обработанных Kafka-сообщений в MSSQL (таблица cdc.processed_messages).
/// </summary>
public class DeduplicationStore : IDeduplicationStore
{
    private const string IsProcessedSql = """
        SELECT CASE WHEN EXISTS (
            SELECT 1 FROM [cdc].[processed_messages]
            WHERE [topic] = @topic AND [partition_id] = @partition AND [kafka_offset] = @offset
        ) THEN 1 ELSE 0 END
        """;

    private const string MarkProcessedSql = """
        INSERT INTO [cdc].[processed_messages] ([topic], [partition_id], [kafka_offset])
        SELECT @topic, @partition, @offset
        WHERE NOT EXISTS (
            SELECT 1 FROM [cdc].[processed_messages]
            WHERE [topic] = @topic AND [partition_id] = @partition AND [kafka_offset] = @offset
        )
        """;

    private readonly string _connectionString;
    private readonly ILogger<DeduplicationStore> _logger;

    /// <summary>
    /// Создаёт хранилище дедупликации.
    /// </summary>
    /// <param name="connectionString">Строка подключения к MSSQL.</param>
    /// <param name="logger">Логгер.</param>
    public DeduplicationStore(string connectionString, ILogger<DeduplicationStore> logger)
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
        await using var conn = new SqlConnection(_connectionString);
        await conn.OpenAsync(cancellationToken);

        var result = await conn.ExecuteScalarAsync<int>(
            new CommandDefinition(
                IsProcessedSql,
                new { topic, partition, offset },
                cancellationToken: cancellationToken));

        return result == 1;
    }

    /// <inheritdoc />
    public async Task MarkProcessedAsync(
        string topic,
        int partition,
        long offset,
        CancellationToken cancellationToken = default)
    {
        await using var conn = new SqlConnection(_connectionString);
        await conn.OpenAsync(cancellationToken);

        await conn.ExecuteAsync(
            new CommandDefinition(
                MarkProcessedSql,
                new { topic, partition, offset },
                cancellationToken: cancellationToken));

        _logger.LogTrace(
            "Marked message as processed: topic={Topic}, partition={Partition}, offset={Offset}",
            topic, partition, offset);
    }
}
