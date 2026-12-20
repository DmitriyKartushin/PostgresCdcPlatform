using PrimeCdcRouter.Config;

namespace PrimeCdcRouter.Mapping;

/// <summary>
/// Разрешает маппинг таблицы PostgreSQL (ключ, исключаемые колонки, топики Kafka).
/// Топики вычисляются один раз при создании и не мутируют исходную конфигурацию.
/// </summary>
public class MappingResolver
{
    private readonly Dictionary<string, Dictionary<string, TableMapping>> _resolved;
    private readonly ILogger<MappingResolver> _logger;

    /// <summary>
    /// Создаёт резолвер и заранее вычисляет топики для всех таблиц.
    /// </summary>
    /// <param name="schemas">Маппинг схем из YAML.</param>
    /// <param name="logger">Логгер.</param>
    public MappingResolver(Dictionary<string, SchemaMapping> schemas, ILogger<MappingResolver> logger)
    {
        ArgumentNullException.ThrowIfNull(schemas);
        _logger = logger ?? throw new ArgumentNullException(nameof(logger));

        _resolved = new Dictionary<string, Dictionary<string, TableMapping>>(schemas.Count, StringComparer.Ordinal);
        foreach (var (schemaName, schemaMapping) in schemas)
        {
            var tables = new Dictionary<string, TableMapping>(schemaMapping.Tables.Count, StringComparer.Ordinal);
            foreach (var (tableName, tableMapping) in schemaMapping.Tables)
            {
                var topics = ResolveTopics(schemaName, tableName, schemaMapping, tableMapping);
                tables[tableName] = new TableMapping
                {
                    Topic = topics,
                    Key = tableMapping.Key,
                    Exclude = tableMapping.Exclude
                };

                _logger.LogDebug("Resolved topics for {Schema}.{Table}: {Topics}",
                    schemaName, tableName, string.Join(",", topics));
            }

            _resolved[schemaName] = tables;
        }
    }

    /// <summary>
    /// Возвращает маппинг таблицы или null, если схема/таблица не сконфигурированы.
    /// </summary>
    /// <param name="schema">Имя схемы PostgreSQL.</param>
    /// <param name="table">Имя таблицы.</param>
    public TableMapping? Resolve(string schema, string table)
    {
        if (!_resolved.TryGetValue(schema, out var tables))
        {
            _logger.LogWarning("Schema not found in mapping: {Schema}", schema);
            return null;
        }

        if (!tables.TryGetValue(table, out var tableMapping))
        {
            _logger.LogWarning("Table not found in mapping: {Schema}.{Table}", schema, table);
            return null;
        }

        return tableMapping;
    }

    private static List<string> ResolveTopics(
        string schema,
        string table,
        SchemaMapping schemaMapping,
        TableMapping tableMapping)
    {
        if (tableMapping.Topic.Count > 0)
            return tableMapping.Topic.ToList();

        if (schemaMapping.DefaultTopic.Count > 0)
            return schemaMapping.DefaultTopic.ToList();

        return new List<string> { $"{schema}.{table}" };
    }
}
