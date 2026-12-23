using System.Globalization;
using System.Text.Json;
using KafkaDbSinkRouter.Config;
using KafkaDbSinkRouter.Outbox;
using Shared;

namespace KafkaDbSinkRouter.Repositories;

/// <summary>
/// Общие для MSSQL/PostgreSQL репозиториев операции outbox:
/// поиск ID агрегата по строке или SQL-конфигурации и сериализация конверта.
/// </summary>
internal static class OutboxResolver
{
    private static readonly JsonSerializerOptions EnvelopeJsonOptions = new()
    {
        PropertyNamingPolicy = JsonNamingPolicy.CamelCase,
        WriteIndented = false
    };

    /// <summary>
    /// Проверяет, нужно ли писать запись outbox для сообщения:
    /// outbox включён, продукт совпадает и для сущности задано правило в relations.
    /// </summary>
    internal static bool IsOutboxEnabled(CdcMessage message, OutboxSettings? settings)
    {
        if (settings == null || !settings.Enabled || string.IsNullOrWhiteSpace(message.Entity))
            return false;

        if (!string.Equals(message.Product, settings.Product, StringComparison.OrdinalIgnoreCase))
            return false;

        return settings.Relations != null && settings.Relations.ContainsKey(message.Entity);
    }

    /// <summary>
    /// Возвращает имя колонки из имени с возможным префиксом таблицы (часть после последней точки).
    /// </summary>
    internal static string? ExtractColumnName(string? columnName)
    {
        if (string.IsNullOrEmpty(columnName))
            return null;

        var dotIndex = columnName.LastIndexOf('.');
        return dotIndex >= 0 ? columnName[(dotIndex + 1)..] : columnName;
    }

    /// <summary>
    /// Ищет ID агрегата в строке CDC-сообщения (after → before → key).
    /// </summary>
    internal static object? ExtractAggregateIdFromRow(CdcMessage message, string targetColumn)
    {
        var columnName = ExtractColumnName(targetColumn);
        if (string.IsNullOrEmpty(columnName))
            return null;

        foreach (var row in new[] { message.After, message.Before, message.Key })
        {
            if (row == null || !row.TryGetValue(columnName, out var field) || field?.Value == null)
                continue;

            return NormalizeAggregateId(CdcFieldConverter.ConvertFieldValue(field.Value, field.Type));
        }

        return null;
    }

    /// <summary>
    /// Возвращает строку, из которой берётся PK для SQL-lookup ID агрегата.
    /// </summary>
    internal static Dictionary<string, CdcField>? GetLookupRow(CdcMessage message)
        => message.After ?? message.Before ?? message.Key;

    /// <summary>
    /// Приводит ID агрегата к стабильному типу: целочисленные значения становятся long.
    /// </summary>
    internal static object? NormalizeAggregateId(object? aggregateId)
    {
        if (aggregateId is null or DBNull)
            return null;

        if (aggregateId is JsonElement jsonElement)
        {
            aggregateId = jsonElement.ValueKind switch
            {
                JsonValueKind.String => jsonElement.GetString(),
                JsonValueKind.Number => jsonElement.TryGetInt64(out var l) ? l : (object)jsonElement.GetDouble(),
                JsonValueKind.True => true,
                JsonValueKind.False => false,
                JsonValueKind.Null => null,
                _ => jsonElement.GetRawText()
            };
        }

        return aggregateId switch
        {
            null => null,
            string str => long.TryParse(str, NumberStyles.Integer, CultureInfo.InvariantCulture, out var parsed)
                ? parsed
                : str,
            int intValue => (long)intValue,
            short shortValue => (long)shortValue,
            byte byteValue => (long)byteValue,
            long longValue => longValue,
            decimal decimalValue when decimalValue == decimal.Truncate(decimalValue)
                                      && decimalValue >= long.MinValue
                                      && decimalValue <= long.MaxValue
                => (long)decimalValue,
            double doubleValue when !double.IsNaN(doubleValue)
                                   && !double.IsInfinity(doubleValue)
                                   && doubleValue == Math.Truncate(doubleValue)
                                   && doubleValue >= long.MinValue
                                   && doubleValue <= long.MaxValue
                => (long)doubleValue,
            _ => aggregateId
        };
    }

    /// <summary>
    /// Строит SQL для поиска ID агрегата по конфигурации relations (аналогично RelationsLookup AEP).
    /// </summary>
    internal static string BuildLookupSql(
        string schema,
        string entity,
        OutboxRelation relation,
        string targetColumn,
        bool postgres)
    {
        CdcFieldConverter.ValidateTable(schema, entity);
        CdcFieldConverter.ValidateIdentifier(relation.PkColumn, nameof(relation.PkColumn));
        CdcFieldConverter.ValidateIdentifier(targetColumn, nameof(targetColumn));

        var fullTable = QuoteTable(schema, entity, postgres);
        var selectColumn = postgres ? QuoteColumn(targetColumn, true) : targetColumn;

        if (relation.Joins == null || relation.Joins.Count == 0)
        {
            return $"SELECT {selectColumn} FROM {fullTable} WHERE {entity}.{relation.PkColumn} = @id";
        }

        var joinClauses = new List<string>(relation.Joins.Count);
        var whereConditions = new List<string>();

        foreach (var join in relation.Joins)
        {
            CdcFieldConverter.ValidateIdentifier(join.Table, nameof(join.Table));
            if (!string.IsNullOrWhiteSpace(join.Alias))
                CdcFieldConverter.ValidateIdentifier(join.Alias!, nameof(join.Alias));

            var joinTable = QuoteTable(schema, join.Table, postgres);
            if (!string.IsNullOrWhiteSpace(join.Alias))
                joinTable += postgres ? $" AS \"{join.Alias}\"" : $" AS {join.Alias}";

            var onCondition = ResolveCondition(join.On);
            joinClauses.Add($"JOIN {joinTable} ON {onCondition}");

            if (!string.IsNullOrWhiteSpace(join.Where))
                whereConditions.Add(ResolveCondition(join.Where!));
        }

        if (whereConditions.Count == 0)
            whereConditions.Add($"{entity}.{relation.PkColumn} = @id");

        return $"SELECT {selectColumn} FROM {fullTable} " +
               $"{string.Join(" ", joinClauses)} " +
               $"WHERE {string.Join(" AND ", whereConditions)}";
    }

    /// <summary>
    /// Сериализует конверт синхронизированного события для outbox.
    /// </summary>
    internal static string SerializeEnvelope(
        CdcMessage message,
        object aggregateId,
        OutboxSettings settings,
        CdcSourcePosition position)
    {
        var envelope = new SyncedCdcEnvelope
        {
            AggregateType = settings.AggregateType,
            AggregateId = aggregateId,
            Cdc = message,
            SourceTopic = position.Topic,
            SourcePartition = position.Partition,
            SourceOffset = position.Offset
        };

        return JsonSerializer.Serialize(envelope, EnvelopeJsonOptions);
    }

    private static string ResolveCondition(string condition)
        => condition.Replace("{id}", "@id", StringComparison.Ordinal);

    private static string QuoteTable(string schema, string table, bool postgres)
        => postgres
            ? $"\"{schema}\".\"{table}\""
            : $"[{schema}].[{table}]";

    private static string QuoteColumn(string column, bool postgres)
        => postgres ? $"\"{column}\"" : $"[{column}]";
}
