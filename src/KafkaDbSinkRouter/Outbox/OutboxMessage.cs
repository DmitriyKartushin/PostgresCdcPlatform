namespace KafkaDbSinkRouter.Outbox;

/// <summary>
/// Запись outbox, забранная публикатором для отправки в Kafka.
/// </summary>
public sealed class OutboxMessage
{
    /// <summary>Суррогатный первичный ключ записи.</summary>
    public long OutboxId { get; set; }

    /// <summary>Тип агрегата.</summary>
    public string AggregateType { get; set; } = string.Empty;

    /// <summary>ID агрегата (используется как ключ Kafka-сообщения).</summary>
    public string AggregateId { get; set; } = string.Empty;

    /// <summary>Тип события (операция CDC).</summary>
    public string EventType { get; set; } = string.Empty;

    /// <summary>Сущность-источник.</summary>
    public string SourceEntity { get; set; } = string.Empty;

    /// <summary>JSON конверта <see cref="Shared.SyncedCdcEnvelope"/>.</summary>
    public string Payload { get; set; } = string.Empty;

    /// <summary>Номер текущей попытки (уже увеличен при claim).</summary>
    public int Attempts { get; set; }
}

/// <summary>
/// Счётчики записей outbox для метрик.
/// </summary>
/// <param name="Pending">Ожидают публикации.</param>
/// <param name="Dead">Исчерпали попытки.</param>
public readonly record struct OutboxCounts(long Pending, long Dead);
