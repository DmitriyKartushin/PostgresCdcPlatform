namespace KafkaDbSinkRouter.Outbox;

/// <summary>
/// Позиция сообщения в топике-источнике (используется для идемпотентности outbox).
/// </summary>
/// <param name="Topic">Топик-источник.</param>
/// <param name="Partition">Партиция.</param>
/// <param name="Offset">Offset.</param>
public sealed record CdcSourcePosition(string Topic, int Partition, long Offset);
