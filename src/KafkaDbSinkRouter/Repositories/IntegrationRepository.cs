using System.Text.Json;
using Dapper;
using Microsoft.Data.SqlClient;

namespace KafkaDbSinkRouter.Repositories;

public class IntegrationRepository : IIntegrationRepository
{
    private readonly string _connectionString;
    private readonly ILogger<IntegrationRepository> _logger;

    /// <summary>
    /// Типы PostgreSQL, которые должны быть сконвертированы в DateTime для MSSQL.
    /// </summary>
    private static readonly HashSet<string> DateTimeTypes = new(StringComparer.OrdinalIgnoreCase)
    {
        "timestamp with time zone",
        "timestamp without time zone",
        "date",
    };

    public IntegrationRepository(
        string connectionString,
        ILogger<IntegrationRepository> logger)
    {
        _connectionString = connectionString;
        _logger = logger;
    }

    public async Task InsertAsync(string schema, string tableName, Dictionary<string, object?> data, Dictionary<string, object> key, Dictionary<string, string>? columnTypes, CancellationToken ct = default)
    {
        var fullTableName = $"[{schema}].[{tableName}]";
        
        if (data == null || data.Count == 0) return;

        _logger.LogDebug("Inserting into {Schema}.{Table} with columns={Columns}", schema, tableName, string.Join(",", data.Keys));
        
        var convertedData = ConvertValues(schema, tableName, data, columnTypes);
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
            _logger.LogTrace("Adding parameter {ParamName} with value {ParamValue} (type={ParamType})",
                kvp.Key, paramValue, paramValue?.GetType().Name ?? "DBNull");
            parameters.Add(kvp.Key, paramValue);
        }

        var sql = $"INSERT INTO {fullTableName} ({columnList}) VALUES ({paramList})";
        _logger.LogDebug("Executing SQL: {Sql}", sql);
        await conn.ExecuteAsync(sql, parameters);
        
        _logger.LogDebug("Inserted {Schema}.{Table} with key={Key}", schema, tableName, string.Join(",", convertedKey));
    }

    public async Task UpdateAsync(string schema, string tableName, Dictionary<string, object?> data, Dictionary<string, object> key, Dictionary<string, string>? columnTypes, CancellationToken ct = default)
    {
        var fullTableName = $"[{schema}].[{tableName}]";
        
        if (data == null || data.Count == 0) return;

        var convertedData = ConvertValues(schema, tableName, data, columnTypes);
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
        // Добавляем параметры из key для WHERE условия
        // Например, для contracts: WHERE [contract_id]=@contract_id
        foreach (var kvp in convertedKey)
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
    /// Для datetime-колонок использует columnTypes из CdcMessage для точного определения типа.
    /// </summary>
    private Dictionary<string, object?> ConvertValues(string schema, string table, Dictionary<string, object?> source, Dictionary<string, string>? columnTypes)
    {
        var result = new Dictionary<string, object?>(source.Count);
        foreach (var kvp in source)
        {
            try
            {
                result[kvp.Key] = ConvertValue(kvp.Value, schema, table, kvp.Key, columnTypes);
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
    /// Ключи не имеют columnTypes — они всегда строки или числа.
    /// </summary>
    private Dictionary<string, object> ConvertKeyValues(Dictionary<string, object> source)
    {
        var result = new Dictionary<string, object>(source.Count);
        foreach (var kvp in source)
        {
            result[kvp.Key] = ConvertValue(kvp.Value, null, null, kvp.Key, null) ?? throw new InvalidOperationException(
                $"Key value cannot be null for key: {kvp.Key}");
        }
        return result;
    }

    /// <summary>
    /// Рекурсивно конвертирует JsonElement в фактическое значение.
    /// Для строк проверяет через columnTypes, нужно ли парсить как datetime.
    /// </summary>
    private object? ConvertValue(object? value, string? schema, string? table, string? column, Dictionary<string, string>? columnTypes)
    {
        if (value is JsonElement jsonElement)
        {
            return ExtractJsonValue(jsonElement, schema, table, column, columnTypes);
        }
        
        return value;
    }

    /// <summary>
    /// Извлекает фактическое значение из JsonElement в зависимости от его типа.
    /// Для строковых значений проверяет через columnTypes, является ли колонка datetime.
    /// </summary>
    private object ExtractJsonValue(JsonElement element, string? schema, string? table, string? column, Dictionary<string, string>? columnTypes)
    {
        return element.ValueKind switch
        {
            JsonValueKind.String => ConvertJsonString(element.GetString() ?? "", schema, table, column, columnTypes),
            JsonValueKind.Number => element.TryGetInt64(out var longVal) ? (object)longVal : element.GetDouble(),
            JsonValueKind.True => true,
            JsonValueKind.False => false,
            JsonValueKind.Null => null!,
            JsonValueKind.Undefined => null!,
            JsonValueKind.Object => element.ToString(), // сериализуем как JSON-строку
            JsonValueKind.Array => element.ToString(), // сериализуем как JSON-строку
            _ => element.ToString()
        };
    }

    /// <summary>
    /// Конвертирует строковое значение из JSON.
    /// Если колонка определена как datetime через columnTypes — парсит дату.
    /// Иначе возвращает строку как есть.
    /// </summary>
    private object ConvertJsonString(string value, string? schema, string? table, string? column, Dictionary<string, string>? columnTypes)
    {
        // Если нет информации о колонке или columnTypes — возвращаем строку
        if (column == null || columnTypes == null)
        {
            return value;
        }

        // Проверяем тип колонки из PostgreSQL pgoutput
        if (!columnTypes.TryGetValue(column, out var pgType) || !IsDateTimeType(pgType))
        {
            return value;
        }

        // Парсим datetime по формату PostgreSQL pgoutput
        if (TryParsePostgresTimestamp(value, out var parsed))
        {
            _logger.LogTrace("Parsed datetime column {Schema}.{Table}.{Column}: '{Value}' → {Parsed} (pg_type={PgType})",
                schema, table, column, value, parsed, pgType);
            return parsed;
        }

        // Если не удалось распарсить — логируем warning и возвращаем строку
        _logger.LogWarning(
            "Column {Schema}.{Table}.{Column} is datetime type (pg_type={PgType}) but value '{Value}' could not be parsed. Passing as string.",
            schema, table, column, pgType, value);
        return value;
    }

    /// <summary>
    /// Определяет, является ли тип PostgreSQL datetime-типом.
    /// </summary>
    internal static bool IsDateTimeType(string pgType) => DateTimeTypes.Contains(pgType);

    /// <summary>
    /// Парсит timestamp в формате PostgreSQL pgoutput.
    /// pgoutput возвращает timestamptz в формате "2026-06-01 16:05:00.123456+03"
    /// (с пробелом вместо T и offset без двоеточия).
    /// </summary>
    internal static bool TryParsePostgresTimestamp(string value, out DateTime result)
    {
        result = default;

        if (string.IsNullOrEmpty(value) || value.Length < 10)
            return false;

        // Быстрая проверка: дата всегда начинается с YYYY-MM-DD
        if (value[4] != '-' || value[7] != '-')
            return false;

        // Нормализуем: заменяем первый пробел на T, добавляем :00 к offset
        var normalized = NormalizeTimestamp(value);

        // Пробуем распарсить с explicit форматами
        var culture = System.Globalization.CultureInfo.InvariantCulture;
        var styles = System.Globalization.DateTimeStyles.AdjustToUniversal;

        // Формат PostgreSQL timestamptz: yyyy-MM-ddTHH:mm:ss.ffffffzzz
        if (DateTime.TryParseExact(normalized,
                [
                    "yyyy-MM-ddTHH:mm:ss.ffffffzzz",
                    "yyyy-MM-ddTHH:mm:ss.fffffzzz",
                    "yyyy-MM-ddTHH:mm:ss.ffffzzz",
                    "yyyy-MM-ddTHH:mm:ss.fffzzz",
                    "yyyy-MM-ddTHH:mm:ss.ffzzz",
                    "yyyy-MM-ddTHH:mm:ss.fzzz",
                    "yyyy-MM-ddTHH:mm:sszzz",
                    "yyyy-MM-ddTHH:mm:ss.ffffff",
                    "yyyy-MM-ddTHH:mm:ss.fffff",
                    "yyyy-MM-ddTHH:mm:ss.ffff",
                    "yyyy-MM-ddTHH:mm:ss.fff",
                    "yyyy-MM-ddTHH:mm:ss.ff",
                    "yyyy-MM-ddTHH:mm:ss.f",
                    "yyyy-MM-ddTHH:mm:ss",
                    "yyyy-MM-dd",
                ],
                culture, styles, out var dt))
        {
            result = dt;
            return true;
        }

        // Fallback: гибкий парсинг
        if (DateTime.TryParse(normalized, culture, styles, out var dtFallback))
        {
            result = dtFallback;
            return true;
        }

        return false;
    }

    /// <summary>
    /// Нормализует строку из PostgreSQL pgoutput в ISO 8601:
    ///   "2026-06-01 16:05:00.123456+03"   → "2026-06-01T16:05:00.123456+03:00"
    ///   "2026-06-01 16:05:00.123456+0300" → "2026-06-01T16:05:00.123456+03:00"
    ///   "2026-06-01 16:05:00"             → "2026-06-01T16:05:00"
    ///   "2026-06-01"                      → "2026-06-01" (не меняется)
    /// </summary>
    internal static string NormalizeTimestamp(string value)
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
            // Ищем последний '+' (timezone offset, после даты)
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
