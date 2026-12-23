namespace KafkaDbSinkRouter.Outbox;

/// <summary>
/// Операции с таблицей <c>prime.outbox</c> в Integration DB (MSSQL или PostgreSQL).
/// </summary>
public interface IOutboxStore
{
    /// <summary>
    /// Забирает батч записей для публикации и увеличивает их <c>attempts</c>.
    /// Записи с исчерпанными попытками, обработанные или отложенные (next_attempt_at) не выбираются.
    /// </summary>
    /// <param name="batchSize">Максимальное число записей.</param>
    /// <param name="maxAttempts">Максимальное число попыток.</param>
    /// <param name="ct">Токен отмены.</param>
    Task<IReadOnlyList<OutboxMessage>> ClaimAsync(int batchSize, int maxAttempts, CancellationToken ct = default);

    /// <summary>
    /// Помечает запись опубликованной.
    /// </summary>
    /// <param name="outboxId">Идентификатор записи.</param>
    /// <param name="ct">Токен отмены.</param>
    Task MarkProcessedAsync(long outboxId, CancellationToken ct = default);

    /// <summary>
    /// Фиксирует ошибку публикации: сохраняет текст ошибки, откладывает следующую попытку
    /// (экспоненциальный backoff) и помечает запись dead при исчерпании попыток.
    /// </summary>
    /// <param name="outboxId">Идентификатор записи.</param>
    /// <param name="attempts">Номер попытки (из claim).</param>
    /// <param name="maxAttempts">Максимальное число попыток.</param>
    /// <param name="error">Текст ошибки.</param>
    /// <param name="ct">Токен отмены.</param>
    Task MarkFailedAsync(long outboxId, int attempts, int maxAttempts, string error, CancellationToken ct = default);

    /// <summary>
    /// Возвращает claim по ошибке до фактической попытки публикации (уменьшает attempts на 1),
    /// чтобы остальные записи батча не расходовали попытки при недоступности Kafka.
    /// </summary>
    /// <param name="outboxId">Идентификатор записи.</param>
    /// <param name="ct">Токен отмены.</param>
    Task ReleaseClaimAsync(long outboxId, CancellationToken ct = default);

    /// <summary>
    /// Возвращает количество ожидающих и dead-записей outbox.
    /// </summary>
    /// <param name="ct">Токен отмены.</param>
    Task<OutboxCounts> GetCountsAsync(CancellationToken ct = default);
}
