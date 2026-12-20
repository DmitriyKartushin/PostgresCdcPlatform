namespace Shared;

/// <summary>
/// Публикация исходного Kafka-сообщения, которое не удалось обработать, в Dead Letter Queue.
/// </summary>
public interface IDeadLetterPublisher
{
    /// <summary>
    /// Отправляет сообщение в DLQ-топик.
    /// </summary>
    /// <param name="originalTopic">Топик, из которого пришло исходное сообщение.</param>
    /// <param name="key">Ключ исходного сообщения.</param>
    /// <param name="payload">Исходное значение сообщения.</param>
    /// <param name="error">Описание ошибки обработки.</param>
    /// <param name="cancellationToken">Токен отмены.</param>
    Task PublishAsync(
        string originalTopic,
        string key,
        string payload,
        string error,
        CancellationToken cancellationToken = default);
}
