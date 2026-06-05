using System.Collections.Generic;
using System.Text.Json;
using System.Threading.Tasks;
using Confluent.Kafka;

namespace AggregateEventPublisher;

/// <summary>
/// Публикует события агрегатов в contract.events.
/// </summary>
public class EventPublisher : IEventPublisher, IDisposable
{
    private readonly IProducer<string, string> _producer;
    private readonly string _topic;
    private readonly ILogger<EventPublisher> _logger;

    public EventPublisher(string bootstrapServers, string topic, ILogger<EventPublisher> logger)
    {
        _topic = topic;
        _logger = logger;

        var config = new ProducerConfig
        {
            BootstrapServers = bootstrapServers,
            Acks = Acks.All,
            EnableIdempotence = true,
            MessageSendMaxRetries = 3,
            RetryBackoffMs = 100
        };

        _producer = new ProducerBuilder<string, string>(config)
            .SetErrorHandler((_, e) => _logger.LogError("Kafka producer error: {Reason}", e.Reason))
            .Build();

        _logger.LogInformation("EventPublisher initialized. Topic: {Topic}", _topic);
    }

    public async Task PublishAsync(AggregateEvent aggregateEvent, CancellationToken cancellationToken = default)
    {
        var key = aggregateEvent.AggregateId?.ToString() ?? string.Empty;
        var value = JsonSerializer.Serialize(aggregateEvent);

        var message = new Message<string, string>
        {
            Key = key,
            Value = value
        };

        try
        {
            var result = await _producer.ProduceAsync(_topic, message, cancellationToken);
            _logger.LogInformation(
                "Published aggregate event: aggregateType={Type}, aggregateId={Id}, eventType={EventType}, partition={Partition}, offset={Offset}",
                aggregateEvent.AggregateType, aggregateEvent.AggregateId, aggregateEvent.EventType, result.Partition, result.Offset);
        }
        catch (ProduceException<string, string> ex)
        {
            _logger.LogError(ex, "Failed to publish aggregate event: {EventType}", aggregateEvent.EventType);
            throw;
        }
    }

    public void Dispose()
    {
        _producer?.Dispose();
    }
}

/// <summary>
/// Событие агрегата для внешней системы.
/// </summary>
public class AggregateEvent
{
    public string AggregateType { get; set; } = string.Empty;
    public object AggregateId { get; set; } = string.Empty;
    public string EventType { get; set; } = string.Empty;
    public string SourceEntity { get; set; } = string.Empty;
    public string SourceOp { get; set; } = string.Empty;
    public Dictionary<string, object?>? Data { get; set; }
    public long TsMs { get; set; }
}
