using Npgsql;
using Shared;

namespace KafkaDbSinkRouter.Repositories;

/// <summary>
/// Репозиторий записи CDC-событий в Integration Database (PostgreSQL).
/// Идентификаторы из Kafka валидируются, значения передаются только через параметры.
/// </summary>
public class PostgresIntegrationRepository : IIntegrationRepository
{
    private readonly string _connectionString;
    private readonly ILogger<PostgresIntegrationRepository> _logger;

    /// <summary>
    /// Создаёт репозиторий.
    /// </summary>
    /// <param name="connectionString">Строка подключения к PostgreSQL.</param>
    /// <param name="logger">Логгер.</param>
    public PostgresIntegrationRepository(
        string connectionString,
        ILogger<PostgresIntegrationRepository> logger)
    {
        _connectionString = connectionString;
        _logger = logger;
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

        await InsertCoreAsync(conn, schema, tableName, convertedData, convertedKey, ct);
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

        var sql = BuildUpdateSql(schema, tableName, convertedData.Keys.ToList(), convertedKey.Keys.ToList());

        await using var conn = new NpgsqlConnection(_connectionString);
        await conn.OpenAsync(ct);

        await using var command = new NpgsqlCommand(sql, conn);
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

            await InsertCoreAsync(conn, schema, tableName, insertData, convertedKey, ct);
            return;
        }

        if (affected > 1)
        {
            _logger.LogWarning(
                "UPDATE affected {Count} rows for {Schema}.{Table} with key={Key}",
                affected, schema, tableName, string.Join(",", convertedKey.Keys));
        }

        _logger.LogDebug("Updated {Schema}.{Table} with key={Key}, rows={Count}",
            schema, tableName, string.Join(",", convertedKey.Keys), affected);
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
        var sql = BuildDeleteSql(schema, tableName, convertedKey.Keys.ToList());

        await using var conn = new NpgsqlConnection(_connectionString);
        await conn.OpenAsync(ct);

        await using var command = new NpgsqlCommand(sql, conn);
        AddParameters(command, new Dictionary<string, object?>(), convertedKey);

        var affected = await command.ExecuteNonQueryAsync(ct);

        _logger.LogDebug("Deleted {Schema}.{Table} with key={Key}, rows={Count}",
            schema, tableName, string.Join(",", convertedKey.Keys), affected);
    }

    private async Task<int> InsertCoreAsync(
        NpgsqlConnection conn,
        string schema,
        string tableName,
        Dictionary<string, object?> convertedData,
        Dictionary<string, object?> convertedKey,
        CancellationToken ct)
    {
        var sql = BuildInsertSql(schema, tableName, convertedData.Keys.ToList(), convertedKey.Keys.ToList());

        await using var command = new NpgsqlCommand(sql, conn);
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
