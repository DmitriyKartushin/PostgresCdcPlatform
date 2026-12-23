using System.Globalization;
using KafkaDbSinkRouter.Config;
using KafkaDbSinkRouter.Outbox;
using Npgsql;
using Shared;

namespace KafkaDbSinkRouter.Repositories;

/// <summary>
/// Репозиторий записи CDC-событий в Integration Database (PostgreSQL).
/// Идентификаторы из Kafka валидируются, значения передаются только через параметры.
/// </summary>
public class PostgresIntegrationRepository : IIntegrationRepository, IOutboxStore
{
    private readonly string _connectionString;
    private readonly ILogger<PostgresIntegrationRepository> _logger;
    private readonly OutboxSettings? _outboxSettings;

    /// <summary>
    /// Создаёт репозиторий.
    /// </summary>
    /// <param name="connectionString">Строка подключения к PostgreSQL.</param>
    /// <param name="logger">Логгер.</param>
    /// <param name="outboxSettings">Настройки outbox (null или Enabled=false — outbox не используется).</param>
    public PostgresIntegrationRepository(
        string connectionString,
        ILogger<PostgresIntegrationRepository> logger,
        OutboxSettings? outboxSettings = null)
    {
        _connectionString = connectionString;
        _logger = logger;
        _outboxSettings = outboxSettings;
    }

    /// <summary>
    /// Применяет CDC-сообщение к Integration DB в транзакции: резолвит ID агрегата до изменения строки,
    /// выполняет INSERT/UPDATE/DELETE и в той же транзакции пишет запись outbox.
    /// </summary>
    /// <param name="message">CDC-сообщение.</param>
    /// <param name="sourcePosition">Позиция сообщения в Kafka-источнике (null — outbox не пишется).</param>
    /// <param name="ct">Токен отмены.</param>
    public async Task<ApplyResult> ApplyAsync(
        CdcMessage message,
        CdcSourcePosition? sourcePosition,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(message);
        CdcFieldConverter.ValidateTable(message.Product, message.Entity);
        CdcFieldConverter.ValidateKey(message.Key);

        var op = message.Op?.ToUpperInvariant();
        Dictionary<string, object?>? convertedData = null;
        if (op is "INSERT" or "UPDATE")
        {
            var row = message.After ?? message.Before;
            if (row == null || row.Count == 0)
                return new ApplyResult { Applied = false };

            convertedData = CdcFieldConverter.ConvertValues(message.Product, message.Entity, row, _logger);
        }
        else if (op != "DELETE")
        {
            return new ApplyResult { Applied = false };
        }

        if (op == "INSERT" && convertedData == null)
            return new ApplyResult { Applied = false };

        var convertedKey = CdcFieldConverter.ConvertKeyValues(message.Key);

        await using var conn = new NpgsqlConnection(_connectionString);
        await conn.OpenAsync(ct);
        await using var tx = await conn.BeginTransactionAsync(ct);

        try
        {
            var aggregateId = await ResolveAggregateIdAsync(conn, tx, message, ct);

            switch (op)
            {
                case "INSERT":
                    await InsertCoreAsync(conn, tx, message.Product, message.Entity, convertedData!, convertedKey, ct);
                    break;
                case "UPDATE":
                    await UpdateCoreAsync(conn, tx, message.Product, message.Entity, convertedData!, convertedKey, ct);
                    break;
                case "DELETE":
                    await DeleteCoreAsync(conn, tx, message.Product, message.Entity, convertedKey, ct);
                    break;
            }

            // Для INSERT строка появляется в Integration DB только сейчас: если ID агрегата
            // не найден до изменения (например, payments → accounts → contract_id), ищем после
            // вставки в той же транзакции. Для DELETE повторный поиск невозможен — строки уже нет.
            if (aggregateId == null && op != "DELETE")
                aggregateId = await ResolveAggregateIdAsync(conn, tx, message, ct);

            var outboxEnqueued = false;
            if (OutboxEnabled(message) && sourcePosition != null)
            {
                if (aggregateId != null)
                {
                    var payload = OutboxResolver.SerializeEnvelope(message, aggregateId, _outboxSettings!, sourcePosition);
                    var aggregateIdText = Convert.ToString(aggregateId, CultureInfo.InvariantCulture)
                                          ?? aggregateId.ToString()
                                          ?? string.Empty;
                    var inserted = await InsertOutboxCoreAsync(
                        conn, tx, message, aggregateIdText, payload, sourcePosition, _outboxSettings!.AggregateType, ct);
                    outboxEnqueued = inserted > 0;
                }
                else
                {
                    _logger.LogWarning(
                        "No {Column} resolved for {Schema}.{Entity}, outbox record skipped",
                        _outboxSettings!.AggregateIdColumn, message.Product, message.Entity);
                }
            }

            await tx.CommitAsync(ct);
            return new ApplyResult
            {
                Applied = true,
                OutboxEnqueued = outboxEnqueued,
                AggregateId = aggregateId
            };
        }
        catch
        {
            await tx.RollbackAsync(ct);
            throw;
        }
    }

    private bool OutboxEnabled(CdcMessage message)
        => _outboxSettings != null && OutboxResolver.IsOutboxEnabled(message, _outboxSettings);

    private async Task<object?> ResolveAggregateIdAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction tx,
        CdcMessage message,
        CancellationToken ct)
    {
        if (!OutboxEnabled(message))
            return null;

        var settings = _outboxSettings!;
        var fromRow = OutboxResolver.ExtractAggregateIdFromRow(message, settings.AggregateIdColumn);
        if (fromRow != null)
            return fromRow;

        if (!settings.Relations.TryGetValue(message.Entity, out var relation))
            return null;

        var row = OutboxResolver.GetLookupRow(message);
        if (row == null || !row.TryGetValue(relation.PkColumn, out var pkField) || pkField?.Value == null)
        {
            _logger.LogWarning(
                "PK column {PkColumn} not found for {Schema}.{Entity}",
                relation.PkColumn, message.Product, message.Entity);
            return null;
        }

        var pkValue = CdcFieldConverter.ConvertFieldValue(pkField.Value, pkField.Type);
        var sql = OutboxResolver.BuildLookupSql(
            message.Product, message.Entity, relation, settings.AggregateIdColumn, postgres: true);

        await using var command = new NpgsqlCommand(sql, conn, tx);
        command.Parameters.AddWithValue("id", pkValue ?? DBNull.Value);

        var result = await command.ExecuteScalarAsync(ct);
        return OutboxResolver.NormalizeAggregateId(result is DBNull ? null : result);
    }

    private static async Task<int> InsertOutboxCoreAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction tx,
        CdcMessage message,
        string aggregateId,
        string payload,
        CdcSourcePosition position,
        string aggregateType,
        CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(BuildOutboxInsertSql(), conn, tx);
        command.Parameters.AddWithValue("sourceTopic", position.Topic);
        command.Parameters.AddWithValue("sourcePartition", position.Partition);
        command.Parameters.AddWithValue("sourceOffset", position.Offset);
        command.Parameters.AddWithValue("aggregateType", aggregateType);
        command.Parameters.AddWithValue("aggregateId", aggregateId);
        command.Parameters.AddWithValue("eventType", message.Op);
        command.Parameters.AddWithValue("sourceEntity", message.Entity);
        command.Parameters.AddWithValue("payload", payload);

        return await command.ExecuteNonQueryAsync(ct);
    }

    /// <summary>
    /// Строит SQL идемпотентной вставки записи outbox (PostgreSQL: ON CONFLICT DO NOTHING).
    /// </summary>
    internal static string BuildOutboxInsertSql()
        => """
            INSERT INTO "prime"."outbox" (source_topic, source_partition, source_offset, aggregate_type, aggregate_id, event_type, source_entity, payload)
            VALUES (@sourceTopic, @sourcePartition, @sourceOffset, @aggregateType, @aggregateId, @eventType, @sourceEntity, @payload)
            ON CONFLICT (source_topic, source_partition, source_offset) DO NOTHING
            """;

    /// <summary>
    /// Строит SQL claim'а батча записей outbox (PostgreSQL: FOR UPDATE SKIP LOCKED + UPDATE ... RETURNING).
    /// </summary>
    internal static string BuildOutboxClaimSql()
        => """
            WITH pending AS (
                SELECT outbox_id
                FROM "prime"."outbox"
                WHERE processed_at IS NULL
                  AND dead_at IS NULL
                  AND attempts < @maxAttempts
                  AND (next_attempt_at IS NULL OR next_attempt_at <= NOW())
                ORDER BY outbox_id
                FOR UPDATE SKIP LOCKED
                LIMIT @batchSize
            )
            UPDATE "prime"."outbox" o
            SET attempts = o.attempts + 1,
                next_attempt_at = NOW() + INTERVAL '30 seconds'
            FROM pending p
            WHERE o.outbox_id = p.outbox_id
            RETURNING o.outbox_id, o.aggregate_type, o.aggregate_id, o.event_type, o.source_entity, o.payload, o.attempts
            """;

    /// <inheritdoc />
    public async Task<IReadOnlyList<OutboxMessage>> ClaimAsync(
        int batchSize,
        int maxAttempts,
        CancellationToken ct = default)
    {
        await using var conn = new NpgsqlConnection(_connectionString);
        await conn.OpenAsync(ct);
        await using var command = new NpgsqlCommand(BuildOutboxClaimSql(), conn);
        command.Parameters.AddWithValue("batchSize", batchSize);
        command.Parameters.AddWithValue("maxAttempts", maxAttempts);

        var result = new List<OutboxMessage>();
        await using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            result.Add(new OutboxMessage
            {
                OutboxId = reader.GetInt64(0),
                AggregateType = reader.GetString(1),
                AggregateId = reader.GetString(2),
                EventType = reader.GetString(3),
                SourceEntity = reader.GetString(4),
                Payload = reader.GetString(5),
                Attempts = reader.GetInt32(6)
            });
        }

        return result;
    }

    /// <inheritdoc />
    public async Task MarkProcessedAsync(long outboxId, CancellationToken ct = default)
    {
        await using var conn = new NpgsqlConnection(_connectionString);
        await conn.OpenAsync(ct);
        await using var command = new NpgsqlCommand(
            "UPDATE \"prime\".\"outbox\" SET processed_at = NOW() WHERE outbox_id = @outboxId", conn);
        command.Parameters.AddWithValue("outboxId", outboxId);
        await command.ExecuteNonQueryAsync(ct);
    }

    /// <inheritdoc />
    public async Task MarkFailedAsync(
        long outboxId,
        int attempts,
        int maxAttempts,
        string error,
        CancellationToken ct = default)
    {
        var nextAttemptAt = DateTime.UtcNow.Add(OutboxBackoff.ForAttempts(attempts));
        await using var conn = new NpgsqlConnection(_connectionString);
        await conn.OpenAsync(ct);
        await using var command = new NpgsqlCommand(
            """
            UPDATE "prime"."outbox"
            SET last_error = @error,
                next_attempt_at = @nextAttemptAt,
                dead_at = CASE WHEN @attempts >= @maxAttempts THEN NOW() ELSE dead_at END
            WHERE outbox_id = @outboxId AND processed_at IS NULL
            """, conn);
        command.Parameters.AddWithValue("outboxId", outboxId);
        command.Parameters.AddWithValue("attempts", attempts);
        command.Parameters.AddWithValue("maxAttempts", maxAttempts);
        command.Parameters.AddWithValue("error", error);
        command.Parameters.AddWithValue("nextAttemptAt", nextAttemptAt);
        await command.ExecuteNonQueryAsync(ct);
    }

    /// <inheritdoc />
    public async Task ReleaseClaimAsync(long outboxId, CancellationToken ct = default)
    {
        await using var conn = new NpgsqlConnection(_connectionString);
        await conn.OpenAsync(ct);
        await using var command = new NpgsqlCommand(
            """
            UPDATE "prime"."outbox"
            SET attempts = CASE WHEN attempts > 0 THEN attempts - 1 ELSE 0 END
            WHERE outbox_id = @outboxId AND processed_at IS NULL AND dead_at IS NULL
            """, conn);
        command.Parameters.AddWithValue("outboxId", outboxId);
        await command.ExecuteNonQueryAsync(ct);
    }

    /// <inheritdoc />
    public async Task<OutboxCounts> GetCountsAsync(CancellationToken ct = default)
    {
        await using var conn = new NpgsqlConnection(_connectionString);
        await conn.OpenAsync(ct);
        await using var command = new NpgsqlCommand(
            """
            SELECT
                COUNT(*) FILTER (WHERE processed_at IS NULL AND dead_at IS NULL) AS pending,
                COUNT(*) FILTER (WHERE processed_at IS NULL AND dead_at IS NOT NULL) AS dead
            FROM "prime"."outbox"
            """, conn);
        await using var reader = await command.ExecuteReaderAsync(ct);
        if (await reader.ReadAsync(ct))
            return new OutboxCounts(reader.GetInt64(0), reader.GetInt64(1));

        return new OutboxCounts(0, 0);
    }

    /// <summary>
    /// Вставляет строку, если записи с таким ключом ещё нет (идемпотентный INSERT ... ON CONFLICT DO NOTHING).
    /// </summary>
    /// <param name="schema">Схема PostgreSQL (например, "prime").</param>
    /// <param name="tableName">Имя таблицы.</param>
    /// <param name="data">Значения колонок.</param>
    /// <param name="key">Ключевые колонки (должны совпадать с первичным ключом/уникальным ограничением целевой таблицы).</param>
    /// <param name="ct">Токен отмены.</param>
    /// <exception cref="ArgumentException">Некорректный идентификатор или пустой ключ.</exception>
    public async Task InsertAsync(
        string schema,
        string tableName,
        Dictionary<string, CdcField> data,
        Dictionary<string, CdcField> key,
        CancellationToken ct = default)
    {
        CdcFieldConverter.ValidateTable(schema, tableName);
        ArgumentNullException.ThrowIfNull(data);
        CdcFieldConverter.ValidateKey(key);

        if (data.Count == 0)
            return;

        var convertedData = CdcFieldConverter.ConvertValues(schema, tableName, data, _logger);
        var convertedKey = CdcFieldConverter.ConvertKeyValues(key);

        await using var conn = new NpgsqlConnection(_connectionString);
        await conn.OpenAsync(ct);

        await InsertCoreAsync(conn, null, schema, tableName, convertedData, convertedKey, ct);
    }

    /// <summary>
    /// Обновляет строку по ключу. Если строка не найдена (0 затронутых строк),
    /// выполняет вставку (fallback), чтобы не потерять данные UPDATE.
    /// </summary>
    /// <param name="schema">Схема PostgreSQL.</param>
    /// <param name="tableName">Имя таблицы.</param>
    /// <param name="data">Значения колонок.</param>
    /// <param name="key">Ключевые колонки.</param>
    /// <param name="ct">Токен отмены.</param>
    /// <exception cref="ArgumentException">Некорректный идентификатор или пустой ключ.</exception>
    public async Task UpdateAsync(
        string schema,
        string tableName,
        Dictionary<string, CdcField> data,
        Dictionary<string, CdcField> key,
        CancellationToken ct = default)
    {
        CdcFieldConverter.ValidateTable(schema, tableName);
        ArgumentNullException.ThrowIfNull(data);
        CdcFieldConverter.ValidateKey(key);

        if (data.Count == 0)
            return;

        var convertedData = CdcFieldConverter.ConvertValues(schema, tableName, data, _logger);
        var convertedKey = CdcFieldConverter.ConvertKeyValues(key);

        await using var conn = new NpgsqlConnection(_connectionString);
        await conn.OpenAsync(ct);

        await UpdateCoreAsync(conn, null, schema, tableName, convertedData, convertedKey, ct);
    }

    /// <summary>
    /// Удаляет строку по ключу (идемпотентно: отсутствие строки не является ошибкой).
    /// </summary>
    /// <param name="schema">Схема PostgreSQL.</param>
    /// <param name="tableName">Имя таблицы.</param>
    /// <param name="key">Ключевые колонки.</param>
    /// <param name="ct">Токен отмены.</param>
    /// <exception cref="ArgumentException">Некорректный идентификатор или пустой ключ.</exception>
    public async Task DeleteAsync(
        string schema,
        string tableName,
        Dictionary<string, CdcField> key,
        CancellationToken ct = default)
    {
        CdcFieldConverter.ValidateTable(schema, tableName);
        CdcFieldConverter.ValidateKey(key);

        var convertedKey = CdcFieldConverter.ConvertKeyValues(key);

        await using var conn = new NpgsqlConnection(_connectionString);
        await conn.OpenAsync(ct);

        await DeleteCoreAsync(conn, null, schema, tableName, convertedKey, ct);
    }

    private async Task<int> InsertCoreAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction? tx,
        string schema,
        string tableName,
        Dictionary<string, object?> convertedData,
        Dictionary<string, object?> convertedKey,
        CancellationToken ct)
    {
        var sql = BuildInsertSql(schema, tableName, convertedData.Keys.ToList(), convertedKey.Keys.ToList());

        await using var command = new NpgsqlCommand(sql, conn, tx);
        AddParameters(command, convertedData, convertedKey);

        var affected = await command.ExecuteNonQueryAsync(ct);
        if (affected > 0)
        {
            _logger.LogDebug("Inserted {Schema}.{Table} with key={Key}",
                schema, tableName, string.Join(",", convertedKey.Keys));
        }
        else
        {
            _logger.LogDebug("INSERT skipped (row already exists) for {Schema}.{Table} with key={Key}",
                schema, tableName, string.Join(",", convertedKey.Keys));
        }

        return affected;
    }

    private async Task<int> UpdateCoreAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction? tx,
        string schema,
        string tableName,
        Dictionary<string, object?> convertedData,
        Dictionary<string, object?> convertedKey,
        CancellationToken ct)
    {
        var sql = BuildUpdateSql(schema, tableName, convertedData.Keys.ToList(), convertedKey.Keys.ToList());

        await using var command = new NpgsqlCommand(sql, conn, tx);
        AddParameters(command, convertedData, convertedKey);

        var affected = await command.ExecuteNonQueryAsync(ct);
        if (affected == 0)
        {
            _logger.LogWarning(
                "UPDATE affected 0 rows for {Schema}.{Table} with key={Key}; inserting row instead",
                schema, tableName, string.Join(",", convertedKey.Keys));

            var insertData = new Dictionary<string, object?>(convertedData);
            foreach (var kvp in convertedKey)
            {
                insertData.TryAdd(kvp.Key, kvp.Value);
            }

            await InsertCoreAsync(conn, tx, schema, tableName, insertData, convertedKey, ct);
            return 0;
        }

        if (affected > 1)
        {
            _logger.LogWarning(
                "UPDATE affected {Count} rows for {Schema}.{Table} with key={Key}",
                affected, schema, tableName, string.Join(",", convertedKey.Keys));
        }

        _logger.LogDebug("Updated {Schema}.{Table} with key={Key}, rows={Count}",
            schema, tableName, string.Join(",", convertedKey.Keys), affected);

        return affected;
    }

    private async Task<int> DeleteCoreAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction? tx,
        string schema,
        string tableName,
        Dictionary<string, object?> convertedKey,
        CancellationToken ct)
    {
        var sql = BuildDeleteSql(schema, tableName, convertedKey.Keys.ToList());

        await using var command = new NpgsqlCommand(sql, conn, tx);
        AddParameters(command, new Dictionary<string, object?>(), convertedKey);

        var affected = await command.ExecuteNonQueryAsync(ct);

        _logger.LogDebug("Deleted {Schema}.{Table} with key={Key}, rows={Count}",
            schema, tableName, string.Join(",", convertedKey.Keys), affected);

        return affected;
    }

    private static void AddParameters(
        NpgsqlCommand command,
        Dictionary<string, object?> convertedData,
        Dictionary<string, object?> convertedKey)
    {
        var added = new HashSet<string>(StringComparer.OrdinalIgnoreCase);

        foreach (var kvp in convertedData)
        {
            command.Parameters.AddWithValue(kvp.Key, kvp.Value ?? DBNull.Value);
            added.Add(kvp.Key);
        }

        foreach (var kvp in convertedKey)
        {
            if (added.Add(kvp.Key))
                command.Parameters.AddWithValue(kvp.Key, kvp.Value ?? DBNull.Value);
        }
    }

    internal static string BuildInsertSql(
        string schema,
        string tableName,
        IReadOnlyList<string> columns,
        IReadOnlyList<string> keyColumns)
    {
        CdcFieldConverter.ValidateTable(schema, tableName);
        CdcFieldConverter.ValidateColumns(columns, nameof(columns));
        CdcFieldConverter.ValidateColumns(keyColumns, nameof(keyColumns));

        var fullTableName = $"{Quote(schema)}.{Quote(tableName)}";
        var columnList = string.Join(", ", columns.Select(Quote));
        var paramList = string.Join(", ", columns.Select(c => $"@{c}"));
        var conflictTarget = string.Join(", ", keyColumns.Select(Quote));

        return $"""
            INSERT INTO {fullTableName} ({columnList})
            VALUES ({paramList})
            ON CONFLICT ({conflictTarget}) DO NOTHING
            """;
    }

    internal static string BuildUpdateSql(
        string schema,
        string tableName,
        IReadOnlyList<string> columns,
        IReadOnlyList<string> keyColumns)
    {
        CdcFieldConverter.ValidateTable(schema, tableName);
        CdcFieldConverter.ValidateColumns(columns, nameof(columns));
        CdcFieldConverter.ValidateColumns(keyColumns, nameof(keyColumns));

        var fullTableName = $"{Quote(schema)}.{Quote(tableName)}";
        var setClause = string.Join(", ", columns.Select(c => $"{Quote(c)} = @{c}"));
        var keyCondition = string.Join(" AND ", keyColumns.Select(k => $"{Quote(k)} = @{k}"));

        return $"UPDATE {fullTableName} SET {setClause} WHERE {keyCondition}";
    }

    internal static string BuildDeleteSql(
        string schema,
        string tableName,
        IReadOnlyList<string> keyColumns)
    {
        CdcFieldConverter.ValidateTable(schema, tableName);
        CdcFieldConverter.ValidateColumns(keyColumns, nameof(keyColumns));

        var fullTableName = $"{Quote(schema)}.{Quote(tableName)}";
        var keyCondition = string.Join(" AND ", keyColumns.Select(k => $"{Quote(k)} = @{k}"));

        return $"DELETE FROM {fullTableName} WHERE {keyCondition}";
    }

    private static string Quote(string identifier) => $"\"{identifier}\"";
}
