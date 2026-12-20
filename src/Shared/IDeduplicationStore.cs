namespace Shared;

/// <summary>
/// Хранилище учёта обработанных Kafka-сообщений для дедупликации (at-least-once → exactly-once processing).
/// </summary>
public interface IDeduplicationStore
{
    /// <summary>
    /// Проверяет, было ли сообщение с указанной позицией уже обработано.
    /// </summary>
    /// <param name="topic">Топик сообщения.</param>
    /// <param name="partition">Партиция сообщения.</param>
    /// <param name="offset">Offset сообщения.</param>
    /// <param name="cancellationToken">Токен отмены.</param>
    /// <returns>true, если сообщение уже обработано ранее.</returns>
    Task<bool> IsProcessedAsync(
        string topic,
        int partition,
        long offset,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Помечает сообщение как обработанное. Повторная отметка того же сообщения не является ошибкой.
    /// </summary>
    /// <param name="topic">Топик сообщения.</param>
    /// <param name="partition">Партиция сообщения.</param>
    /// <param name="offset">Offset сообщения.</param>
    /// <param name="cancellationToken">Токен отмены.</param>
    Task MarkProcessedAsync(
        string topic,
        int partition,
        long offset,
        CancellationToken cancellationToken = default);
}
