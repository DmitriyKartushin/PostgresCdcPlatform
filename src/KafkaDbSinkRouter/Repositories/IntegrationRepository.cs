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
            var paramValue = kvp.Value ?? DBNull.Value;
            _logger.LogDebug("Adding parameter {ParamName} with value {ParamValue} (type={ParamType})",
                kvp.Key, paramValue, paramValue?.GetType().Name ?? "DBNull");
            parameters.Add(kvp.Key, paramValue);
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
    /// Возвращает DateTime для передачи корректного типа в MSSQL через Dapper.
    /// MSSQL не может неявно конвертировать nvarchar в DATETIME2.
    ///
    /// PostgreSQL pgoutput возвращает timestamptz в формате "2026-06-01 16:05:00.123456+03"
    /// (с пробелом вместо T и offset без двоеточия). Нормализуем его для парсинга.
    /// </summary>
    private object ConvertStringValue(string value)
    {
        // Быстрая проверка: дата всегда начинается с YYYY-MM-DD (10 символов, дефисы на позициях 4 и 7)
        if (value.Length >= 10 && value[4] == '-' && value[7] == '-')
        {
            _logger.LogInformation("Attempting to parse date-like string: '{Value}' (length={Length})", value, value.Length);
            
            // Нормализуем формат: заменяем пробел на T, добавляем :00 к offset (+03 → +03:00)
            var normalized = NormalizeTimestamp(value);
            _logger.LogInformation("Normalized timestamp: '{Original}' → '{Normalized}'", value, normalized);

            // Пробуем явные форматы PostgreSQL timestamptz (с offset)
            var timestamptzFormats = new[]
            {
                "yyyy-MM-ddTHH:mm:ss.ffffffzzz",   // 2026-06-01T16:05:00.123456+03:00
                "yyyy-MM-ddTHH:mm:ss.fffffzzz",
                "yyyy-MM-ddTHH:mm:ss.ffffzzz",
                "yyyy-MM-ddTHH:mm:ss.fffzzz",
                "yyyy-MM-ddTHH:mm:ss.ffzzz",
                "yyyy-MM-ddTHH:mm:ss.fzzz",
                "yyyy-MM-ddTHH:mm:sszzz",          // 2026-06-01T16:05:00+03:00
            };

            if (DateTimeOffset.TryParseExact(normalized, timestamptzFormats,
                    System.Globalization.CultureInfo.InvariantCulture,
                    System.Globalization.DateTimeStyles.None, out var dto))
            {
                _logger.LogInformation("Parsed DateTimeOffset (exact): '{Value}' → UTC {Utc}", value, dto.UtcDateTime);
                return dto.UtcDateTime;
            }

            // Пробуем явные форматы PostgreSQL timestamp (без offset)
            var timestampFormats = new[]
            {
                "yyyy-MM-ddTHH:mm:ss.ffffff",      // 2026-06-01T16:05:00.123456
                "yyyy-MM-ddTHH:mm:ss.fffff",
                "yyyy-MM-ddTHH:mm:ss.ffff",
                "yyyy-MM-ddTHH:mm:ss.fff",
                "yyyy-MM-ddTHH:mm:ss.ff",
                "yyyy-MM-ddTHH:mm:ss.f",
                "yyyy-MM-ddTHH:mm:ss",             // 2026-06-01T16:05:00
            };

            if (DateTime.TryParseExact(normalized, timestampFormats,
                    System.Globalization.CultureInfo.InvariantCulture,
                    System.Globalization.DateTimeStyles.None, out var dt))
            {
                _logger.LogInformation("Parsed DateTime (exact): '{Value}' → {DateTime}", value, dt);
                return dt;
            }

            // Чистая дата YYYY-MM-DD (birth_date)
            if (DateTime.TryParseExact(value, "yyyy-MM-dd",
                    System.Globalization.CultureInfo.InvariantCulture,
                    System.Globalization.DateTimeStyles.None, out var dateOnly))
            {
                _logger.LogInformation("Parsed date-only: '{Value}'", value);
                return dateOnly;
            }

            // Fallback: гибкий парсинг
            if (DateTimeOffset.TryParse(normalized,
                    System.Globalization.CultureInfo.InvariantCulture,
                    System.Globalization.DateTimeStyles.None, out var dtoFallback))
            {
                _logger.LogInformation("Parsed DateTimeOffset (flexible): '{Value}' → UTC {Utc}", value, dtoFallback.UtcDateTime);
                return dtoFallback.UtcDateTime;
            }

            if (DateTime.TryParse(normalized,
                    System.Globalization.CultureInfo.InvariantCulture,
                    System.Globalization.DateTimeStyles.None, out var dtFallback))
            {
                _logger.LogInformation("Parsed DateTime (flexible): '{Value}' → {DateTime}", value, dtFallback);
                return dtFallback;
            }

            _logger.LogWarning("Date-like string '{Value}' (normalized: '{Normalized}') could not be parsed, passing as string",
                value, normalized);
        }

        return value;
    }

    /// <summary>
    /// Нормализует строку из PostgreSQL pgoutput в ISO 8601:
    ///   "2026-06-01 16:05:00.123456+03"   → "2026-06-01T16:05:00.123456+03:00"
    ///   "2026-06-01 16:05:00.123456+0300" → "2026-06-01T16:05:00.123456+03:00"
    ///   "2026-06-01 16:05:00"             → "2026-06-01T16:05:00"
    ///   "2026-06-01"                      → "2026-06-01" (не меняется)
    /// </summary>
    private static string NormalizeTimestamp(string value)
    {
        // Заменяем первый пробел на 'T' (между датой и временем)
        var spaceIdx = value.IndexOf(' ');
        string result;
        if (spaceIdx > 0)
        {
            result = string.Concat(value.AsSpan(0, spaceIdx), "T", value.AsSpan(spaceIdx + 1));
        }
        else
        {
            // Нет пробела — либо ISO-8601 с 'T', либо чистая дата YYYY-MM-DD
            return value;
        }

        // Нормализуем timezone offset в формат +HH:MM
        var len = result.Length;
        if (len >= 3)
        {
            // Ищем последний '+' (timezone offset, в датах '+' не встречается)
            var plusPos = result.LastIndexOf('+');
            if (plusPos > 10)
            {
                var offsetLen = len - plusPos;
                if (offsetLen == 3) // +03 → +03:00
                {
                    return result + ":00";
                }
                if (offsetLen == 5) // +0300 → +03:00
                {
                    return result.Insert(plusPos + 3, ":");
                }
                // offsetLen == 6 (+03:00) — уже корректный формат
            }

            // Ищем последний '-' ПОСЛЕ даты (позиция > 10), это timezone offset
            var minusPos = result.LastIndexOf('-');
            if (minusPos > 10)
            {
                var offsetLen = len - minusPos;
                if (offsetLen == 3) // -05 → -05:00
                {
                    return result + ":00";
                }
                if (offsetLen == 5) // -0500 → -05:00
                {
                    return result.Insert(minusPos + 3, ":");
                }
                // offsetLen == 6 (-05:00) — уже корректный формат
            }
        }

        return result;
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
