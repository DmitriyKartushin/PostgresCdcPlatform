using System.Globalization;
using System.Text.Json;
using System.Text.RegularExpressions;
using Dapper;
using Shared;

namespace KafkaDbSinkRouter.Repositories;

/// <summary>
/// Общая для репозиториев логика: валидация SQL-идентификаторов и конвертация
/// значений pgoutput в нативные .NET-типы.
/// </summary>
internal static class CdcFieldConverter
{
    private static readonly Regex IdentifierRegex = new(
        "^[A-Za-z_][A-Za-z0-9_]*$",
        RegexOptions.Compiled | RegexOptions.CultureInvariant);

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

    /// <summary>
    /// Проверяет идентификаторы схемы и таблицы.
    /// </summary>
    /// <param name="schema">Схема.</param>
    /// <param name="tableName">Имя таблицы.</param>
    internal static void ValidateTable(string schema, string tableName)
    {
        ValidateIdentifier(schema, nameof(schema));
        ValidateIdentifier(tableName, nameof(tableName));
    }

    /// <summary>
    /// Проверяет, что список колонок непустой и все имена корректны.
    /// </summary>
    /// <param name="columns">Колонки.</param>
    /// <param name="paramName">Имя параметра для сообщения об ошибке.</param>
    internal static void ValidateColumns(IReadOnlyList<string> columns, string paramName)
    {
        if (columns.Count == 0)
            throw new ArgumentException("At least one column is required", paramName);

        foreach (var column in columns)
        {
            ValidateIdentifier(column, paramName);
        }
    }

    /// <summary>
    /// Проверяет, что ключ содержит хотя бы одну колонку с корректными именами.
    /// </summary>
    /// <param name="key">Ключевые колонки.</param>
    internal static void ValidateKey(Dictionary<string, CdcField> key)
    {
        if (key == null || key.Count == 0)
            throw new ArgumentException("Key must contain at least one column", nameof(key));

        foreach (var column in key.Keys)
        {
            ValidateIdentifier(column, nameof(key));
        }
    }

    /// <summary>
    /// Конвертирует значения всех колонок строки в нативные .NET-типы.
    /// </summary>
    /// <param name="schema">Схема (для логов).</param>
    /// <param name="table">Таблица (для логов).</param>
    /// <param name="source">Исходные значения из CDC-сообщения.</param>
    /// <param name="logger">Логгер.</param>
    internal static Dictionary<string, object?> ConvertValues(
        string schema,
        string table,
        Dictionary<string, CdcField> source,
        ILogger logger)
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
                    logger.LogWarning(
                        "Column {Schema}.{Table}.{Column} is datetime type (pg_type={PgType}) but value could not be parsed. Passing as string.",
                        schema, table, kvp.Key, field.Type);
                }

                result[kvp.Key] = converted;
            }
            catch (Exception ex) when (ex is FormatException or OverflowException)
            {
                logger.LogWarning(ex, "Failed to convert value for key={Key}, setting to null", kvp.Key);
                result[kvp.Key] = null;
            }
        }
        return result;
    }

    /// <summary>
    /// Конвертирует значения ключевых колонок. NULL-значения ключа недопустимы.
    /// </summary>
    /// <param name="source">Исходные значения ключа из CDC-сообщения.</param>
    internal static Dictionary<string, object?> ConvertKeyValues(Dictionary<string, CdcField> source)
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
    /// подходящий для параметра провайдера БД (boolean, bytea, числа, timestamp).
    /// Если тип неизвестен или значение не удалось распарсить — возвращает исходное значение.
    /// </summary>
    /// <param name="value">Значение из CDC-сообщения.</param>
    /// <param name="pgType">Тип колонки в PostgreSQL.</param>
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

    /// <summary>
    /// Создаёт параметры команды Dapper из сконвертированных значений строки и ключа.
    /// </summary>
    /// <param name="convertedData">Значения колонок строки.</param>
    /// <param name="convertedKey">Значения ключевых колонок.</param>
    internal static DynamicParameters BuildParameters(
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
}
