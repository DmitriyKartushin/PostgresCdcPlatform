using System.Text.Json.Serialization;

namespace Shared;

/// <summary>
/// Значение колонки из CDC-события с информацией о типе PostgreSQL.
/// </summary>
[JsonConverter(typeof(CdcFieldJsonConverter))]
public class CdcField
{
    /// <summary>
    /// Значение колонки (может быть null).
    /// После десериализации содержит конкретный тип: string, long, double, bool, null или JsonElement (для jsonb/массивов).
    /// </summary>
    [JsonPropertyName("value")]
    public object? Value { get; set; }

    /// <summary>
    /// Тип колонки в PostgreSQL (например, "numeric", "text", "timestamp with time zone").
    /// </summary>
    [JsonPropertyName("type")]
    public string? Type { get; set; }
}