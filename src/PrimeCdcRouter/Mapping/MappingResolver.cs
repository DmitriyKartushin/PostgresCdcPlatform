using PrimeCdcRouter.Config;

public class MappingResolver
{
    private readonly Dictionary<string, SchemaMapping> _schemas;
    private readonly ILogger<MappingResolver> _logger;

    public MappingResolver(Dictionary<string, SchemaMapping> schemas, ILogger<MappingResolver> logger)
    {
        _schemas = schemas;
        _logger = logger;
    }

    public TableMapping? Resolve(string schema, string table)
    {
        _logger.LogInformation("Resolving mapping for {Schema}.{Table}", schema, table);

        if (!_schemas.TryGetValue(schema, out var schemaMapping))
        {
            _logger.LogWarning("Schema not found in mapping: {Schema}", schema);
            return null;
        }

        if (!schemaMapping.Tables.TryGetValue(table, out var tableMapping))
        {
            _logger.LogWarning("Table not found in mapping: {Schema}.{Table}", schema, table);
            return null;
        }

        // Fallback: если topic пустой → берём defaultTopic
        if (tableMapping.Topic.Count == 0)
        {
            if (schemaMapping.DefaultTopic.Count > 0)
            {
                _logger.LogInformation(
                    "Table {Schema}.{Table} has no topic, using defaultTopic: {Topics}",
                    schema, table, string.Join(",", schemaMapping.DefaultTopic));

                tableMapping.Topic = schemaMapping.DefaultTopic.ToList();
            }
            else
            {
                var fallback = $"{schema}.{table}";
                _logger.LogInformation(
                    "No topic and no defaultTopic for {Schema}.{Table}, using fallback: {Fallback}",
                    schema, table, fallback);

                tableMapping.Topic = new List<string> { fallback };
            }
        }

        _logger.LogInformation(
            "Resolved topics for {Schema}.{Table}: {Topics}",
            schema, table, string.Join(",", tableMapping.Topic));

        return tableMapping;
    }
}