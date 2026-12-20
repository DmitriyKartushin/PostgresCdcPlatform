using Dapper;
using Microsoft.Data.SqlClient;
using Shared;

namespace KafkaDbSinkRouter.Repositories;

/// <summary>
/// Репозиторий записи CDC-событий в Integration Database (MSSQL).
/// Идентификаторы из Kafka валидируются, значения передаются только через параметры.
/// </summary>
public class IntegrationRepository : IIntegrationRepository
{
    private readonly string _connectionString;
    private readonly ILogger<IntegrationRepository> _logger;

    /// <summary>
    /// Создаёт репозиторий.
    /// </summary>
    /// <param name="connectionString">Строка подключения к MSSQL.</param>
    /// <param name="logger">Логгер.</param>
    public IntegrationRepository(
        string connectionString,
        ILogger<IntegrationRepository> logger)
    {
        _connectionString = connectionString;
        _logger = logger;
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

        await InsertCoreAsync(conn, schema, tableName, convertedData, convertedKey, ct);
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

        var sql = BuildUpdateSql(schema, tableName, convertedData.Keys.ToList(), convertedKey.Keys.ToList());
        var parameters = CdcFieldConverter.BuildParameters(convertedData, convertedKey);

        await using var conn = new SqlConnection(_connectionString);
        await conn.OpenAsync(ct);

        var affected = await conn.ExecuteAsync(new CommandDefinition(sql, parameters, cancellationToken: ct));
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
        var sql = BuildDeleteSql(schema, tableName, convertedKey.Keys.ToList());
        var parameters = CdcFieldConverter.BuildParameters(new Dictionary<string, object?>(), convertedKey);

        await using var conn = new SqlConnection(_connectionString);
        await conn.OpenAsync(ct);

        var affected = await conn.ExecuteAsync(new CommandDefinition(sql, parameters, cancellationToken: ct));

        _logger.LogDebug("Deleted {Schema}.{Table} with key={Key}, rows={Count}",
            schema, tableName, string.Join(",", convertedKey.Keys), affected);
    }

    private async Task<int> InsertCoreAsync(
        SqlConnection conn,
        string schema,
        string tableName,
        Dictionary<string, object?> convertedData,
        Dictionary<string, object?> convertedKey,
        CancellationToken ct)
    {
        var sql = BuildInsertSql(schema, tableName, convertedData.Keys.ToList(), convertedKey.Keys.ToList());
        var parameters = CdcFieldConverter.BuildParameters(convertedData, convertedKey);

        var affected = await conn.ExecuteAsync(new CommandDefinition(sql, parameters, cancellationToken: ct));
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
