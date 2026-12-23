using System.Globalization;
using Dapper;
using KafkaDbSinkRouter.Config;
using KafkaDbSinkRouter.Outbox;
using Microsoft.Data.SqlClient;
using Shared;

namespace KafkaDbSinkRouter.Repositories;

/// <summary>
/// Репозиторий записи CDC-событий в Integration Database (MSSQL).
/// Идентификаторы из Kafka валидируются, значения передаются только через параметры.
/// </summary>
public class IntegrationRepository : IIntegrationRepository, IOutboxStore
{
    private readonly string _connectionString;
    private readonly ILogger<IntegrationRepository> _logger;
    private readonly OutboxSettings? _outboxSettings;

    /// <summary>
    /// Создаёт репозиторий.
    /// </summary>
    /// <param name="connectionString">Строка подключения к MSSQL.</param>
    /// <param name="logger">Логгер.</param>
    /// <param name="outboxSettings">Настройки outbox (null или Enabled=false — outbox не используется).</param>
    public IntegrationRepository(
        string connectionString,
        ILogger<IntegrationRepository> logger,
        OutboxSettings? outboxSettings = null)
    {
        _connectionString = connectionString;
        _logger = logger;
        _outboxSettings = outboxSettings;
    }

    /// <summary>
    /// Применяет CDC-сообщение к Integration DB и в той же транзакции резолвит ID агрегата
    /// (до изменения строки, чтобы DELETE успел прочитать связанные данные) и пишет запись outbox.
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

        await using var conn = new SqlConnection(_connectionString);
        await conn.OpenAsync(ct);
        await using var tx = (SqlTransaction)await conn.BeginTransactionAsync(ct);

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
        SqlConnection conn,
        SqlTransaction tx,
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
            message.Product, message.Entity, relation, settings.AggregateIdColumn, postgres: false);

        var result = await conn.ExecuteScalarAsync<object?>(
            new CommandDefinition(sql, new { id = pkValue }, transaction: tx, cancellationToken: ct));
        return OutboxResolver.NormalizeAggregateId(result);
    }

    private static async Task<int> InsertOutboxCoreAsync(
        SqlConnection conn,
        SqlTransaction tx,
        CdcMessage message,
        string aggregateId,
        string payload,
        CdcSourcePosition position,
        string aggregateType,
        CancellationToken ct)
    {
        var parameters = new
        {
            sourceTopic = position.Topic,
            sourcePartition = position.Partition,
            sourceOffset = position.Offset,
            aggregateType,
            aggregateId,
            eventType = message.Op,
            sourceEntity = message.Entity,
            payload
        };

        return await conn.ExecuteAsync(new CommandDefinition(
            BuildOutboxInsertSql(), parameters, transaction: tx, cancellationToken: ct));
    }

    /// <summary>
    /// Строит SQL идемпотентной вставки записи outbox (MSSQL: INSERT ... WHERE NOT EXISTS).
    /// </summary>
    internal static string BuildOutboxInsertSql()
        => """
            INSERT INTO [prime].[outbox] (source_topic, source_partition, source_offset, aggregate_type, aggregate_id, event_type, source_entity, payload)
            SELECT @sourceTopic, @sourcePartition, @sourceOffset, @aggregateType, @aggregateId, @eventType, @sourceEntity, @payload
            WHERE NOT EXISTS (
                SELECT 1 FROM [prime].[outbox]
                WHERE source_topic = @sourceTopic AND source_partition = @sourcePartition AND source_offset = @sourceOffset
            )
            """;

    /// <summary>
    /// Строит SQL claim'а батча записей outbox (MSSQL: UPDATE TOP ... OUTPUT).
    /// </summary>
    internal static string BuildOutboxClaimSql()
        => """
            ;WITH pending AS (
                SELECT TOP (@batchSize) *
                FROM [prime].[outbox] WITH (ROWLOCK, READPAST, UPDLOCK)
                WHERE processed_at IS NULL
                  AND dead_at IS NULL
                  AND attempts < @maxAttempts
                  AND (next_attempt_at IS NULL OR next_attempt_at <= SYSUTCDATETIME())
                ORDER BY outbox_id
            )
            UPDATE pending
            SET attempts = attempts + 1,
                next_attempt_at = DATEADD(SECOND, 30, SYSUTCDATETIME())
            OUTPUT inserted.outbox_id AS OutboxId,
                   inserted.aggregate_type AS AggregateType,
                   inserted.aggregate_id AS AggregateId,
                   inserted.event_type AS EventType,
                   inserted.source_entity AS SourceEntity,
                   inserted.payload AS Payload,
                   inserted.attempts AS Attempts;
            """;

    /// <inheritdoc />
    public async Task<IReadOnlyList<OutboxMessage>> ClaimAsync(
        int batchSize,
        int maxAttempts,
        CancellationToken ct = default)
    {
        await using var conn = new SqlConnection(_connectionString);
        await conn.OpenAsync(ct);
        var rows = await conn.QueryAsync<OutboxMessage>(new CommandDefinition(
            BuildOutboxClaimSql(),
            new { batchSize, maxAttempts },
            cancellationToken: ct));
        return rows.AsList();
    }

    /// <inheritdoc />
    public async Task MarkProcessedAsync(long outboxId, CancellationToken ct = default)
    {
        await using var conn = new SqlConnection(_connectionString);
        await conn.OpenAsync(ct);
        await conn.ExecuteAsync(new CommandDefinition(
            "UPDATE [prime].[outbox] SET processed_at = SYSUTCDATETIME() WHERE outbox_id = @outboxId",
            new { outboxId }, cancellationToken: ct));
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
        await using var conn = new SqlConnection(_connectionString);
        await conn.OpenAsync(ct);
        await conn.ExecuteAsync(new CommandDefinition(
            """
            UPDATE [prime].[outbox]
            SET last_error = @error,
                next_attempt_at = @nextAttemptAt,
                dead_at = CASE WHEN @attempts >= @maxAttempts THEN SYSUTCDATETIME() ELSE dead_at END
            WHERE outbox_id = @outboxId AND processed_at IS NULL
            """,
            new { outboxId, attempts, maxAttempts, error, nextAttemptAt },
            cancellationToken: ct));
    }

    /// <inheritdoc />
    public async Task ReleaseClaimAsync(long outboxId, CancellationToken ct = default)
    {
        await using var conn = new SqlConnection(_connectionString);
        await conn.OpenAsync(ct);
        await conn.ExecuteAsync(new CommandDefinition(
            """
            UPDATE [prime].[outbox]
            SET attempts = CASE WHEN attempts > 0 THEN attempts - 1 ELSE 0 END
            WHERE outbox_id = @outboxId AND processed_at IS NULL AND dead_at IS NULL
            """,
            new { outboxId }, cancellationToken: ct));
    }

    /// <inheritdoc />
    public async Task<OutboxCounts> GetCountsAsync(CancellationToken ct = default)
    {
        await using var conn = new SqlConnection(_connectionString);
        await conn.OpenAsync(ct);
        return await conn.QuerySingleAsync<OutboxCounts>(new CommandDefinition(
            """
            SELECT
                CAST(COALESCE(SUM(CASE WHEN processed_at IS NULL AND dead_at IS NULL THEN 1 ELSE 0 END), 0) AS BIGINT) AS Pending,
                CAST(COALESCE(SUM(CASE WHEN processed_at IS NULL AND dead_at IS NOT NULL THEN 1 ELSE 0 END), 0) AS BIGINT) AS Dead
            FROM [prime].[outbox]
            """,
            cancellationToken: ct));
    }

    /// <summary>
    /// Вставляет строку, если записи с таким ключом ещё нет (идемпотентный INSERT ... WHERE NOT EXISTS).
    /// </summary>
    /// <param name="schema">Схема MSSQL (например, "prime").</param>
    /// <param name="tableName">Имя таблицы.</param>
    /// <param name="data">Значения колонок.</param>
    /// <param name="key">Ключевые колонки.</param>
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

        await using var conn = new SqlConnection(_connectionString);
        await conn.OpenAsync(ct);

        await InsertCoreAsync(conn, null, schema, tableName, convertedData, convertedKey, ct);
    }

    /// <summary>
    /// Обновляет строку по ключу. Если строка не найдена (0 затронутых строк),
    /// выполняет вставку (fallback), чтобы не потерять данные UPDATE.
    /// </summary>
    /// <param name="schema">Схема MSSQL.</param>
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

        await using var conn = new SqlConnection(_connectionString);
        await conn.OpenAsync(ct);

        await UpdateCoreAsync(conn, null, schema, tableName, convertedData, convertedKey, ct);
    }

    /// <summary>
    /// Удаляет строку по ключу (идемпотентно: отсутствие строки не является ошибкой).
    /// </summary>
    /// <param name="schema">Схема MSSQL.</param>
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

        await using var conn = new SqlConnection(_connectionString);
        await conn.OpenAsync(ct);

        await DeleteCoreAsync(conn, null, schema, tableName, convertedKey, ct);
    }

    private async Task<int> InsertCoreAsync(
        SqlConnection conn,
        SqlTransaction? tx,
        string schema,
        string tableName,
        Dictionary<string, object?> convertedData,
        Dictionary<string, object?> convertedKey,
        CancellationToken ct)
    {
        var sql = BuildInsertSql(schema, tableName, convertedData.Keys.ToList(), convertedKey.Keys.ToList());
        var parameters = CdcFieldConverter.BuildParameters(convertedData, convertedKey);

        var affected = await conn.ExecuteAsync(new CommandDefinition(
            sql, parameters, transaction: tx, cancellationToken: ct));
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
        SqlConnection conn,
        SqlTransaction? tx,
        string schema,
        string tableName,
        Dictionary<string, object?> convertedData,
        Dictionary<string, object?> convertedKey,
        CancellationToken ct)
    {
        var sql = BuildUpdateSql(schema, tableName, convertedData.Keys.ToList(), convertedKey.Keys.ToList());
        var parameters = CdcFieldConverter.BuildParameters(convertedData, convertedKey);

        var affected = await conn.ExecuteAsync(new CommandDefinition(
            sql, parameters, transaction: tx, cancellationToken: ct));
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
        SqlConnection conn,
        SqlTransaction? tx,
        string schema,
        string tableName,
        Dictionary<string, object?> convertedKey,
        CancellationToken ct)
    {
        var sql = BuildDeleteSql(schema, tableName, convertedKey.Keys.ToList());
        var parameters = CdcFieldConverter.BuildParameters(new Dictionary<string, object?>(), convertedKey);

        var affected = await conn.ExecuteAsync(new CommandDefinition(
            sql, parameters, transaction: tx, cancellationToken: ct));

        _logger.LogDebug("Deleted {Schema}.{Table} with key={Key}, rows={Count}",
            schema, tableName, string.Join(",", convertedKey.Keys), affected);

        return affected;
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

        var fullTableName = $"[{schema}].[{tableName}]";
        var columnList = string.Join(", ", columns.Select(c => $"[{c}]"));
        var paramList = string.Join(", ", columns.Select(c => $"@{c}"));
        var keyCondition = string.Join(" AND ", keyColumns.Select(k => $"[{k}] = @{k}"));

        return $"""
            INSERT INTO {fullTableName} ({columnList})
            SELECT {paramList}
            WHERE NOT EXISTS (
                SELECT 1 FROM {fullTableName}
                WHERE {keyCondition}
            )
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

        var fullTableName = $"[{schema}].[{tableName}]";
        var setClause = string.Join(", ", columns.Select(c => $"[{c}] = @{c}"));
        var keyCondition = string.Join(" AND ", keyColumns.Select(k => $"[{k}] = @{k}"));

        return $"UPDATE {fullTableName} SET {setClause} WHERE {keyCondition}";
    }

    internal static string BuildDeleteSql(
        string schema,
        string tableName,
        IReadOnlyList<string> keyColumns)
    {
        CdcFieldConverter.ValidateTable(schema, tableName);
        CdcFieldConverter.ValidateColumns(keyColumns, nameof(keyColumns));

        var fullTableName = $"[{schema}].[{tableName}]";
        var keyCondition = string.Join(" AND ", keyColumns.Select(k => $"[{k}] = @{k}"));

        return $"DELETE FROM {fullTableName} WHERE {keyCondition}";
    }

    /// <summary>
    /// Конвертирует значение колонки из текстового представления pgoutput в нативный .NET-тип.
    /// Делегирует в <see cref="CdcFieldConverter.ConvertFieldValue"/>.
    /// </summary>
    internal static object? ConvertFieldValue(object? value, string? pgType)
        => CdcFieldConverter.ConvertFieldValue(value, pgType);

    /// <summary>
    /// Проверяет, что идентификатор SQL (схема, таблица, колонка) имеет допустимый формат.
    /// Делегирует в <see cref="CdcFieldConverter.ValidateIdentifier"/>.
    /// </summary>
    /// <param name="identifier">Проверяемый идентификатор.</param>
    /// <param name="paramName">Имя параметра для сообщения об ошибке.</param>
    /// <exception cref="ArgumentException">Идентификатор пустой или содержит недопустимые символы.</exception>
    internal static void ValidateIdentifier(string identifier, string paramName)
        => CdcFieldConverter.ValidateIdentifier(identifier, paramName);
}
