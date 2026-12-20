namespace PrimeCdcRouter.Mapping;

/// <summary>
/// Корневой элемент YAML-маппинга таблиц.
/// </summary>
public class MappingRoot
{
    /// <summary>
    /// Маппинг таблиц по схемам.
    /// </summary>
    public Dictionary<string, SchemaMapping> Mapping { get; set; } = new();
}

/// <summary>
/// Маппинг схемы PostgreSQL.
/// </summary>
public class SchemaMapping
{
    /// <summary>
    /// Топик(и) Kafka по умолчанию для таблиц схемы.
    /// </summary>
    public List<string> DefaultTopic { get; set; } = new();

    /// <summary>
    /// Маппинг таблиц схемы.
    /// </summary>
    public Dictionary<string, TableMapping> Tables { get; set; } = new();
}

/// <summary>
/// Маппинг одной таблицы.
/// </summary>
public class TableMapping
{
    /// <summary>
    /// Явный список топиков Kafka для таблицы. Пустой список означает использование defaultTopic схемы.
    /// </summary>
    public List<string> Topic { get; set; } = new();

    /// <summary>
    /// Колонки, образующие бизнес-ключ записи (Kafka key).
    /// </summary>
    public List<string> Key { get; set; } = new();

    /// <summary>
    /// Колонки, которые исключаются из payload.
    /// </summary>
    public List<string> Exclude { get; set; } = new();
}
