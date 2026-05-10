namespace PrimeCdcRouter.Config;

public class MappingRoot
{
    public Dictionary<string, SchemaMapping> Mapping { get; set; } = new();
}


public class SchemaMapping
{
    public List<string> DefaultTopic { get; set; } = new();
    public Dictionary<string, TableMapping> Tables { get; set; } = new();
}
public class TableMapping
{
    /// <summary>
    /// Список топиков, куда публикуется событие.
    /// Может быть пустым — тогда используется _topic схемы.
    /// </summary>
    public List<string> Topic { get; set; } = new();

    /// <summary>
    /// Список колонок, формирующих Kafka key.
    /// </summary>
    public List<string> Key { get; set; } = new();

    /// <summary>
    /// Список колонок, которые нужно исключить из payload.
    /// </summary>
    public List<string> Exclude { get; set; } = new();
}

