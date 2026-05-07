using System.Text.Json.Serialization;

namespace AggregateEventPublisher;

public class CdcMessage
{
    [JsonPropertyName("product")]
    public string Product { get; set; } = string.Empty;

    [JsonPropertyName("entity")]
    public string Entity { get; set; } = string.Empty;

    [JsonPropertyName("op")]
    public string Op { get; set; } = string.Empty;

    [JsonPropertyName("key")]
    public Dictionary<string, object> Key { get; set; } = new();

    [JsonPropertyName("aggregate")]
    public AggregateInfo? Aggregate { get; set; }

    [JsonPropertyName("before")]
    public Dictionary<string, object?>? Before { get; set; }

    [JsonPropertyName("after")]
    public Dictionary<string, object?>? After { get; set; }

    [JsonPropertyName("ts_ms")]
    public long TsMs { get; set; }
}

public class AggregateInfo
{
    [JsonPropertyName("type")]
    public string Type { get; set; } = string.Empty;

    [JsonPropertyName("id")]
    public object Id { get; set; } = string.Empty;
}
