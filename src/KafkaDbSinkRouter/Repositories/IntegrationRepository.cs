using System.Globalization;
using System.Text.Json;
using System.Text.RegularExpressions;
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
    private static readonly Regex IdentifierRegex = new(
        "^[A-Za-z_][A-Za-z0-9_]*$",
        RegexOptions.Compiled | RegexOptions.CultureInvariant);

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
        ValidateTable(schema, tableName);
        ArgumentNullException.ThrowIfNull(data);
        ValidateKey(key);

        if (data.Count == 0)
            return;

        var convertedData = ConvertValues(schema, tableName, data);
        var convertedKey = ConvertKeyValues(schema, tableName, key);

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
        ValidateTable(schema, tableName);
        ArgumentNullException.ThrowIfNull(data);
        ValidateKey(key);

        if (data.Count == 0)
            return;

        var convertedData = ConvertValues(schema, tableName, data);
        var convertedKey = ConvertKeyValues(schema, tableName, key);

        var sql = BuildUpdateSql(schema, tableName, convertedData.Keys.ToList(), convertedKey.Keys.ToList());
        var parameters = BuildParameters(convertedData, convertedKey);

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
        ValidateTable(schema, tableName);
        ValidateKey(key);

        var convertedKey = ConvertKeyValues(schema, tableName, key);
        var sql = BuildDeleteSql(schema, tableName, convertedKey.Keys.ToList());
        var parameters = BuildParameters(new Dictionary<string, object?>(), convertedKey);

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
        var parameters = BuildParameters(convertedData, convertedKey);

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
        ValidateTable(schema, tableName);
        ValidateColumns(columns, nameof(columns));
        ValidateColumns(keyColumns, nameof(keyColumns));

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
        ValidateTable(schema, tableName);
        ValidateColumns(columns, nameof(columns));
        ValidateColumns(keyColumns, nameof(keyColumns));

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
        ValidateTable(schema, tableName);
        ValidateColumns(keyColumns, nameof(keyColumns));

        var fullTableName = $"[{schema}].[{tableName}]";
        var keyCondition = string.Join(" AND ", keyColumns.Select(k => $"[{k}] = @{k}"));

        return $"DELETE FROM {fullTableName} WHERE {keyCondition}";
    }

    private static DynamicParameters BuildParameters(
        Dictionary<string, object?> convertedData,
        Dictionary<string, object?> convertedKey)
    {
        var parameters = new DynamicParameters();
        var added = new HashSet<string>(StringComparer.OrdinalIgnoreCase);

        foreach (var kvp in convertedData)
        {
            parameters.Add(kvp.Key, kvp.Value ?? DBNull.Value);
            added.Add(kvp.Key);
        }

        foreach (var kvp in convertedKey)
        {
            if (added.Add(kvp.Key))
                parameters.Add(kvp.Key, kvp.Value ?? DBNull.Value);
        }

        return parameters;
    }

    private Dictionary<string, object?> ConvertValues(
        string schema,
        string table,
        Dictionary<string, CdcField> source)
    {
        var result = new Dictionary<string, object?>(source.Count);
        foreach (var kvp in source)
        {
            ValidateIdentifier(kvp.Key, nameof(source));

            try
            {
                var field = kvp.Value;
                if (field == null)
                {
                    result[kvp.Key] = null;
                    continue;
                }

                var converted = ConvertFieldValue(field.Value, field.Type);

                if (field.Value is string
                    && converted is string
                    && field.Type != null
                    && PostgresTimestampParser.IsDateTimeType(field.Type))
                {
                    _logger.LogWarning(
                        "Column {Schema}.{Table}.{Column} is datetime type (pg_type={PgType}) but value could not be parsed. Passing as string.",
                        schema, table, kvp.Key, field.Type);
                }

                result[kvp.Key] = converted;
            }
            catch (Exception ex) when (ex is FormatException or OverflowException)
            {
                _logger.LogWarning(ex, "Failed to convert value for key={Key}, setting to null", kvp.Key);
                result[kvp.Key] = null;
            }
        }
        return result;
    }

    private static Dictionary<string, object?> ConvertKeyValues(
        string schema,
        string table,
        Dictionary<string, CdcField> source)
    {
        var result = new Dictionary<string, object?>(source.Count);
        foreach (var kvp in source)
        {
            ValidateIdentifier(kvp.Key, nameof(source));

            var rawValue = kvp.Value?.Value
                ?? throw new InvalidOperationException($"Key value cannot be null for key: {kvp.Key}");

            result[kvp.Key] = ConvertFieldValue(rawValue, kvp.Value?.Type);
        }
        return result;
    }

    /// <summary>
    /// Конвертирует значение колонки из текстового представления pgoutput в нативный .NET-тип,
    /// подходящий для параметра SqlClient (boolean, bytea, числа, timestamp).
    /// Если тип неизвестен или значение не удалось распарсить — возвращает исходное значение.
    /// </summary>
    internal static object? ConvertFieldValue(object? value, string? pgType)
    {
        if (value is null or DBNull)
            return null;

        if (value is JsonElement jsonElement)
            value = ExtractJsonValue(jsonElement);

        if (value is not string strValue)
            return value;

        if (string.IsNullOrEmpty(pgType))
            return strValue;

        if (PostgresTimestampParser.IsDateTimeType(pgType))
        {
            return PostgresTimestampParser.TryParse(strValue, out var parsed)
                ? parsed
                : strValue;
        }

        switch (pgType.ToLowerInvariant())
        {
            case "boolean":
                return TryParseBoolean(strValue, out var boolValue) ? boolValue : strValue;

            case "bytea":
                return TryParseBytea(strValue, out var bytes) ? bytes : strValue;

            case "bigint":
                return long.TryParse(strValue, NumberStyles.Integer, CultureInfo.InvariantCulture, out var longValue)
                    ? longValue
                    : strValue;

            case "integer":
                return int.TryParse(strValue, NumberStyles.Integer, CultureInfo.InvariantCulture, out var intValue)
                    ? intValue
                    : strValue;

            case "smallint":
                return short.TryParse(strValue, NumberStyles.Integer, CultureInfo.InvariantCulture, out var shortValue)
                    ? shortValue
                    : strValue;

            case "numeric":
                return decimal.TryParse(strValue, NumberStyles.Number, CultureInfo.InvariantCulture, out var decimalValue)
                    ? decimalValue
                    : strValue;

            case "real":
                return float.TryParse(strValue, NumberStyles.Float, CultureInfo.InvariantCulture, out var floatValue)
                    ? floatValue
                    : strValue;

            case "double precision":
                return double.TryParse(strValue, NumberStyles.Float, CultureInfo.InvariantCulture, out var doubleValue)
                    ? doubleValue
                    : strValue;

            default:
                return strValue;
        }
    }

    private static bool TryParseBoolean(string value, out bool result)
    {
        switch (value.Trim().ToLowerInvariant())
        {
            case "t":
            case "true":
            case "1":
            case "y":
            case "yes":
                result = true;
                return true;
            case "f":
            case "false":
            case "0":
            case "n":
            case "no":
                result = false;
                return true;
            default:
                result = false;
                return false;
        }
    }

    private static bool TryParseBytea(string value, out byte[] result)
    {
        result = Array.Empty<byte>();
        if (!value.StartsWith("\\x", StringComparison.Ordinal) || value.Length % 2 != 0)
            return false;

        try
        {
            result = Convert.FromHexString(value.AsSpan(2));
            return true;
        }
        catch (FormatException)
        {
            return false;
        }
    }

    private static object? ExtractJsonValue(JsonElement element)
    {
        return element.ValueKind switch
        {
            JsonValueKind.String => element.GetString(),
            JsonValueKind.Number => element.TryGetInt64(out var l) ? l : (object)element.GetDouble(),
            JsonValueKind.True => true,
            JsonValueKind.False => false,
            JsonValueKind.Null => null,
            _ => element.GetRawText()
        };
    }

    private static void ValidateTable(string schema, string tableName)
    {
        ValidateIdentifier(schema, nameof(schema));
        ValidateIdentifier(tableName, nameof(tableName));
    }

    private static void ValidateKeys(Dictionary<string, CdcField> key, string paramName)
    {
        if (key == null || key.Count == 0)
            throw new ArgumentException("Key must contain at least one column", paramName);

        foreach (var column in key.Keys)
        {
            ValidateIdentifier(column, paramName);
        }
    }

    private static void ValidateKey(Dictionary<string, CdcField> key)
    {
        ValidateKeys(key, nameof(key));
    }

    private static void ValidateColumns(IReadOnlyList<string> columns, string paramName)
    {
        if (columns.Count == 0)
            throw new ArgumentException("At least one column is required", paramName);

        foreach (var column in columns)
        {
            ValidateIdentifier(column, paramName);
        }
    }

    /// <summary>
    /// Проверяет, что идентификатор SQL (схема, таблица, колонка) имеет допустимый формат.
    /// </summary>
    /// <param name="identifier">Проверяемый идентификатор.</param>
    /// <param name="paramName">Имя параметра для сообщения об ошибке.</param>
    /// <exception cref="ArgumentException">Идентификатор пустой или содержит недопустимые символы.</exception>
    internal static void ValidateIdentifier(string identifier, string paramName)
    {
        if (string.IsNullOrWhiteSpace(identifier)
            || identifier.Length > 128
            || !IdentifierRegex.IsMatch(identifier))
        {
            throw new ArgumentException(
                $"Invalid SQL identifier: '{identifier}'",
                paramName);
        }
    }
}
