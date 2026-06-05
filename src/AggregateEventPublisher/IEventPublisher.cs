using System.Threading.Tasks;

namespace AggregateEventPublisher;

/// <summary>
/// Публикует события агрегатов в Kafka.
/// </summary>
public interface IEventPublisher
{
    /// <summary>
    /// Публикует событие агрегата в выходной топик.
    /// </summary>
    /// <param name="aggregateEvent">Событие агрегата</param>
    /// <param name="cancellationToken">Токен отмены</param>
    Task PublishAsync(AggregateEvent aggregateEvent, CancellationToken cancellationToken = default);
}