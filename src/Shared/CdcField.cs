using System.Text.Json.Serialization;

namespace Shared;

/// <summary>
/// Значение колонки из CDC-события с информацией о типе PostgreSQL.
/// </summary>
public class CdcField
{
    /// <summary>
    /// Значение колонки (может быть null).
    /// </summary>
    [JsonPropertyName("value")]
    public object? Value { get; set; }

    /// <summary>
    /// Тип колонки в PostgreSQL (например, "numeric", "text", "timestamp with time zone").
    /// </summary>
    [JsonPropertyName("type")]
    public string? Type { get; set; }
}