using System.Text.Json.Serialization;

namespace Shared;

public class CdcMessage
{
    [JsonPropertyName("product")]
    public string Product { get; set; } = "prime";

    [JsonPropertyName("table")]
    public string Table { get; set; } = string.Empty;

    /// <summary>
    /// Alias for Table. Use this property for backward compatibility with AggregateEventPublisher and KafkaDbSinkRouter.
    /// </summary>
    [JsonPropertyName("entity")]
    public string Entity
    {
        get => Table;
        set => Table = value;
    }

    [JsonPropertyName("op")]
    public string Op { get; set; } = string.Empty; // INSERT, UPDATE, DELETE

    [JsonPropertyName("key")]
    public Dictionary<string, CdcField> Key { get; set; } = new();

    [JsonPropertyName("before")]
    public Dictionary<string, CdcField>? Before { get; set; }

    [JsonPropertyName("after")]
    public Dictionary<string, CdcField>? After { get; set; }

    [JsonPropertyName("ts_ms")]
    public long TsMs { get; set; }
}
