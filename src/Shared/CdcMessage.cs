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
    public Dictionary<string, object?> Key { get; set; } = new();

    [JsonPropertyName("before")]
    public Dictionary<string, object?>? Before { get; set; }

    [JsonPropertyName("after")]
    public Dictionary<string, object?>? After { get; set; }

    /// <summary>
    /// Типы колонок из PostgreSQL pgoutput (column_name → pg_type_name).
    /// Заполняется WalReader из RelationMessage.Columns[i].ColumnType.
    /// Используется KafkaDbSinkRouter для правильного маппинга типов PostgreSQL → MSSQL.
    /// Поле nullable для обратной совместимости со старыми сообщениями.
    /// </summary>
    [JsonPropertyName("column_types")]
    public Dictionary<string, string>? ColumnTypes { get; set; }

    [JsonPropertyName("ts_ms")]
    public long TsMs { get; set; }
}
