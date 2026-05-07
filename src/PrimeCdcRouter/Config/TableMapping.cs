namespace PrimeCdcRouter.Config;

public class TableMapping
{
    public string TableName { get; set; } = string.Empty;
    public string Entity { get; set; } = string.Empty;
    public List<string> Key { get; set; } = new();
    public string? AggregateType { get; set; }
    public string? AggregateIdColumn { get; set; }
}
