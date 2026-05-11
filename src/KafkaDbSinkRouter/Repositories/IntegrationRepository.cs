using System.Text.Json;
using Dapper;
using Microsoft.Data.SqlClient;
using Serilog;

namespace KafkaDbSinkRouter.Repositories;

public class IntegrationRepository : IIntegrationRepository
{
    private readonly string _connectionString;
    private readonly ILogger<IntegrationRepository> _logger;

    public IntegrationRepository(string connectionString, ILogger<IntegrationRepository> logger)
    {
        _connectionString = connectionString;
        _logger = logger;
    }

    public async Task InsertAsync(string schema, string tableName, Dictionary<string, object?> data, Dictionary<string, object> key, CancellationToken ct = default)
    {
        var fullTableName = $"[{schema}].[{tableName}]";
        
        if (data == null || data.Count == 0) return;

        _logger.LogDebug("Inserting into {Schema}.{Table} with columns={Columns}", schema, tableName, string.Join(",", data.Keys));
        
        var convertedData = ConvertValues(data);
        var convertedKey = ConvertKeyValues(key);

        _logger.LogDebug("Converted data: {ConvertedData}", string.Join(",", convertedData.Select(kvp => $"{kvp.Key}={kvp.Value}")));

        var columns = convertedData.Keys.ToList();
        var columnList = string.Join(", ", columns.Select(c => $"[{c}]"));
        var paramList = string.Join(", ", columns.Select(c => $"@{c}"));

        using var conn = new SqlConnection(_connectionString);
        await conn.OpenAsync(ct);

        var parameters = new DynamicParameters();
        foreach (var kvp in convertedData)
        {
            _logger.LogDebug("Adding parameter {ParamName} with value {ParamValue} (type={ParamType})",
                kvp.Key, kvp.Value?.GetType().Name ?? "DBNull", kvp.Value?.GetType().Name ?? "DBNull");
            parameters.Add(kvp.Key, kvp.Value ?? DBNull.Value);
        }

        var sql = $"INSERT INTO {fullTableName} ({columnList}) VALUES ({paramList})";
        _logger.LogDebug("Executing SQL: {Sql}", sql);
        await conn.ExecuteAsync(sql, parameters);
        
        _logger.LogDebug("Inserted {Schema}.{Table} with key={Key}", schema, tableName, string.Join(",", convertedKey));
    }

    public async Task UpdateAsync(string schema, string tableName, Dictionary<string, object?> data, Dictionary<string, object> key, CancellationToken ct = default)
    {
        var fullTableName = $"[{schema}].[{tableName}]";
        
        if (data == null || data.Count == 0) return;

        var convertedData = ConvertValues(data);
        var convertedKey = ConvertKeyValues(key);

        var columns = convertedData.Keys.ToList();
        var keyColumns = convertedKey.Keys.ToList();

        var setClauses = columns.Select(c => $"[{c}] = @{c}");
        var setClause = string.Join(", ", setClauses);

        var keyCondition = keyColumns.Select(k => $"[{k}] = @{k}");
        var keyConditionStr = string.Join(" AND ", keyCondition);

        using var conn = new SqlConnection(_connectionString);
        await conn.OpenAsync(ct);

        var parameters = new DynamicParameters();
        foreach (var kvp in convertedData)
        {
            parameters.Add(kvp.Key, kvp.Value ?? DBNull.Value);
        }

        var sql = $"UPDATE {fullTableName} SET {setClause} WHERE {keyConditionStr}";
        await conn.ExecuteAsync(sql, parameters).WaitAsync(ct);
        
        _logger.LogDebug("Updated {Schema}.{Table} with key={Key}", schema, tableName, string.Join(",", convertedKey));
    }

    /// <summary>
    /// Конвертирует Dictionary<string, object?>, заменяя JsonElement на их фактические значения.
    /// Dapper не может работать с JsonElement как с параметром SQL.
    /// </summary>
    private Dictionary<string, object?> ConvertValues(Dictionary<string, object?> source)
    {
        var result = new Dictionary<string, object?>(source.Count);
        foreach (var kvp in source)
        {
            try
            {
                result[kvp.Key] = ConvertValue(kvp.Value);
            }
            catch (Exception ex)
            {
                _logger.LogWarning(ex, "Failed to convert value for key={Key}, setting to null", kvp.Key);
                result[kvp.Key] = null;
            }
        }
        return result;
    }

    /// <summary>
    /// Конвертирует значения ключевых полей, убирая JsonElement.
    /// </summary>
    private Dictionary<string, object> ConvertKeyValues(Dictionary<string, object> source)
    {
        var result = new Dictionary<string, object>(source.Count);
        foreach (var kvp in source)
        {
            result[kvp.Key] = ConvertValue(kvp.Value) ?? throw new InvalidOperationException(
                $"Key value cannot be null for key: {kvp.Key}");
        }
        return result;
    }

    /// <summary>
    /// Рекурсивно конвертирует JsonElement в фактическое значение.
    /// Также обрабатывает строковые значения, содержащие даты.
    /// </summary>
    private object? ConvertValue(object? value)
    {
        if (value is JsonElement jsonElement)
        {
            return ExtractJsonValue(jsonElement);
        }
        
        // Обрабатываем строковые значения, которые могут содержать даты
        if (value is string stringValue)
        {
            return ConvertStringValue(stringValue);
        }
        
        return value;
    }

    /// <summary>
    /// Извлекает фактическое значение из JsonElement в зависимости от его типа.
    /// </summary>
    private object ExtractJsonValue(JsonElement element)
    {
        return element.ValueKind switch
        {
            JsonValueKind.String => ConvertStringValue(element.GetString() ?? ""),
            JsonValueKind.Number => element.TryGetInt64(out var longVal) ? (object)longVal : element.GetDouble(),
            JsonValueKind.True => true,
            JsonValueKind.False => false,
            JsonValueKind.Null => null,
            JsonValueKind.Undefined => null,
            JsonValueKind.Object => element.ToString(), // сериализуем как JSON-строку
            JsonValueKind.Array => element.ToString(), // сериализуем как JSON-строку
            _ => element.ToString()
        };
    }

    /// <summary>
    /// Конвертирует строковое значение, распознавая даты и время.
    /// SQL Server требует формат YYYY-MM-DDTHH:MM:SS или YYYYMMDD для дат.
    /// </summary>
    private object ConvertStringValue(string value)
    {
        // Пробуем распознать дату/время в различных форматах
        if (TryParseDateTime(value, out var dateTime))
        {
            // Возвращаем в формате ISO 8601, который SQL Server понимает
            return dateTime.ToString("yyyy-MM-ddTHH:mm:ss.fff");
        }

        // Проверяем, является ли значение просто датой (YYYY-MM-DD)
        if (DateTime.TryParseExact(value, "yyyy-MM-dd", null, System.Globalization.DateTimeStyles.None, out var dateOnly))
        {
            return dateOnly.ToString("yyyy-MM-dd");
        }

        return value;
    }

    /// <summary>
    /// Пытается распознать строку как дату/время.
    /// </summary>
    private bool TryParseDateTime(string value, out DateTime result)
    {
        var formats = new[]
        {
            "yyyy-MM-ddTHH:mm:ss.FFFFFFF",     // PostgreSQL timestamp with precision
            "yyyy-MM-ddTHH:mm:ss.fffffffZ",    // ISO 8601 with fractional seconds
            "yyyy-MM-ddTHH:mm:ssZ",            // ISO 8601
            "yyyy-MM-dd HH:mm:ss",             // Standard datetime
            "yyyy-MM-dd",                       // Date only
            "MM/dd/yyyy HH:mm:ss",             // US format
            "dd.MM.yyyy HH:mm:ss",             // Russian format
            "yyyy-MM-ddTHH:mm:ss",             // ISO without Z
            "yyyy-MM-ddTHH:mm:ss.fff",         // ISO with milliseconds
        };

        return DateTime.TryParseExact(
            value,
            formats,
            System.Globalization.CultureInfo.InvariantCulture,
            System.Globalization.DateTimeStyles.None,
            out result);
    }

    public async Task DeleteAsync(string schema, string tableName, Dictionary<string, object> key, CancellationToken ct = default)
    {
        var fullTableName = $"[{schema}].[{tableName}]";
        
        // Конвертируем ключи, убирая JsonElement
        var convertedKey = ConvertKeyValues(key);

        var keyConditions = convertedKey.Keys.Select(k => $"[{k}] = @{k}");
        var keyCondition = string.Join(" AND ", keyConditions);

        var sql = $"DELETE FROM {fullTableName} WHERE {keyCondition}";

        using var conn = new SqlConnection(_connectionString);
        await conn.OpenAsync(ct);

        var parameters = new DynamicParameters();
        foreach (var kvp in convertedKey)
        {
            parameters.Add(kvp.Key, kvp.Value ?? DBNull.Value);
        }

        await conn.ExecuteAsync(sql, parameters).WaitAsync(ct);
        
        _logger.LogDebug("Deleted {Schema}.{Table} with key={Key}", schema, tableName, string.Join(",", convertedKey));
    }
}
