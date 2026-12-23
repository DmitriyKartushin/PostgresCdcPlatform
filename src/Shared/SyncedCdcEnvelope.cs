using System.Text.Json.Serialization;

namespace Shared;

/// <summary>
/// Конверт синхронизированного CDC-события, публикуемый в топик <c>prime.synced</c>
/// после успешной записи изменения в Integration DB (outbox).
/// Содержит исходное CDC-сообщение и заранее найденный ID агрегата, поэтому потребителю
/// (AggregateEventPublisher) не нужно обращаться к мутабельному состоянию БД.
/// </summary>
public class SyncedCdcEnvelope
{
    /// <summary>
    /// Тип агрегата (например, "contract").
    /// </summary>
    [JsonPropertyName("aggregateType")]
    public string AggregateType { get; set; } = string.Empty;

    /// <summary>
    /// Идентификатор агрегата (например, contract_id), найденный на момент применения изменения.
    /// </summary>
    [JsonPropertyName("aggregateId")]
    public object? AggregateId { get; set; }

    /// <summary>
    /// Исходное CDC-сообщение из <c>prime.cdc</c>.
    /// </summary>
    [JsonPropertyName("cdc")]
    public CdcMessage Cdc { get; set; } = new();

    /// <summary>
    /// Топик-источник сообщения (для трассировки и дедупликации).
    /// </summary>
    [JsonPropertyName("sourceTopic")]
    public string SourceTopic { get; set; } = string.Empty;

    /// <summary>
    /// Партиция источника.
    /// </summary>
    [JsonPropertyName("sourcePartition")]
    public int SourcePartition { get; set; }

    /// <summary>
    /// Offset источника.
    /// </summary>
    [JsonPropertyName("sourceOffset")]
    public long SourceOffset { get; set; }
}
