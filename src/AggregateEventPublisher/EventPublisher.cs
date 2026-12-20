using System.Diagnostics;
using System.Text.Json;
using System.Text.Json.Serialization;
using Confluent.Kafka;
using Shared.Observability;

namespace AggregateEventPublisher;

/// <summary>
/// Публикует события агрегатов в выходной топик (например, contract.events).
/// </summary>
public class EventPublisher : IEventPublisher, IDisposable
{
    /// <summary>
    /// Опции сериализации события агрегата (camelCase).
    /// </summary>
    private static readonly JsonSerializerOptions JsonOptions = new()
    {
        PropertyNamingPolicy = JsonNamingPolicy.CamelCase,
        WriteIndented = false
    };

    private readonly IProducer<string, string> _producer;
    private readonly string _topic;
    private readonly ILogger<EventPublisher> _logger;
    private readonly CdcMetrics _metrics;

    /// <summary>
    /// Создаёт публикатор событий агрегатов с идемпотентным Kafka-продюсером.
    /// </summary>
    /// <param name="bootstrapServers">Адреса брокеров Kafka.</param>
    /// <param name="topic">Выходной топик.</param>
    /// <param name="logger">Логгер.</param>
    /// <param name="metrics">Метрики сервиса.</param>
    public EventPublisher(
        string bootstrapServers,
        string topic,
        ILogger<EventPublisher> logger,
        CdcMetrics metrics)
    {
        _topic = topic;
        _logger = logger;
        _metrics = metrics ?? throw new ArgumentNullException(nameof(metrics));

        var config = new ProducerConfig
        {
            BootstrapServers = bootstrapServers,
            Acks = Acks.All,
            EnableIdempotence = true,
            MessageSendMaxRetries = 3,
            RetryBackoffMs = 100,
            MessageTimeoutMs = 5000
        };

        _producer = new ProducerBuilder<string, string>(config)
            .SetErrorHandler((_, e) => _logger.LogError("Kafka producer error: {Reason}", e.Reason))
            .Build();

        _logger.LogInformation("EventPublisher initialized. Topic: {Topic}", _topic);
    }

    /// <summary>
    /// Сериализует событие агрегата в JSON (camelCase).
    /// </summary>
    /// <param name="aggregateEvent">Событие агрегата.</param>
    public static string Serialize(AggregateEvent aggregateEvent)
        => JsonSerializer.Serialize(aggregateEvent, JsonOptions);

    /// <summary>
    /// Публикует событие агрегата в выходной топик.
    /// </summary>
    /// <param name="aggregateEvent">Событие агрегата.</param>
    /// <param name="cancellationToken">Токен отмены.</param>
    public async Task PublishAsync(AggregateEvent aggregateEvent, CancellationToken cancellationToken = default)
    {
        var key = aggregateEvent.AggregateId?.ToString() ?? string.Empty;
        var value = Serialize(aggregateEvent);

        var message = new Message<string, string>
        {
            Key = key,
            Value = value
        };

        var startedAt = Stopwatch.GetTimestamp();

        try
        {
            var result = await _producer.ProduceAsync(_topic, message, cancellationToken);
            _metrics.RecordEventPublished(
                _topic,
                aggregateEvent.AggregateType,
                aggregateEvent.EventType,
                Stopwatch.GetElapsedTime(startedAt).TotalSeconds);
            _logger.LogDebug(
                "Published aggregate event: aggregateType={Type}, aggregateId={Id}, eventType={EventType}, partition={Partition}, offset={Offset}",
                aggregateEvent.AggregateType, aggregateEvent.AggregateId, aggregateEvent.EventType, result.Partition, result.Offset);
        }
        catch (ProduceException<string, string> ex)
        {
            _metrics.RecordPublishFailed(_topic);
            _logger.LogError(ex, "Failed to publish aggregate event: {EventType}", aggregateEvent.EventType);
            throw;
        }
    }

    /// <summary>
    /// Освобождает Kafka-продюсера.
    /// </summary>
    public void Dispose()
    {
        _producer.Dispose();
    }
}

/// <summary>
/// Событие агрегата для внешней системы (сериализуется в JSON в camelCase).
/// </summary>
public class AggregateEvent
{
    /// <summary>
    /// Тип агрегата (например, "contract").
    /// </summary>
    [JsonPropertyName("aggregateType")]
    public string AggregateType { get; set; } = string.Empty;

    /// <summary>
    /// Идентификатор агрегата (нормализуется к long для целочисленных ID).
    /// </summary>
    [JsonPropertyName("aggregateId")]
    public object AggregateId { get; set; } = string.Empty;

    /// <summary>
    /// Тип события (совпадает с операцией CDC: INSERT/UPDATE/DELETE).
    /// </summary>
    [JsonPropertyName("eventType")]
    public string EventType { get; set; } = string.Empty;

    /// <summary>
    /// Сущность-источник события.
    /// </summary>
    [JsonPropertyName("sourceEntity")]
    public string SourceEntity { get; set; } = string.Empty;

    /// <summary>
    /// Операция CDC, породившая событие.
    /// </summary>
    [JsonPropertyName("sourceOp")]
    public string SourceOp { get; set; } = string.Empty;

    /// <summary>
    /// Данные строки-источника.
    /// </summary>
    [JsonPropertyName("data")]
    public Dictionary<string, object?>? Data { get; set; }

    /// <summary>
    /// Временная метка события в Unix-миллисекундах.
    /// </summary>
    [JsonPropertyName("tsMs")]
    public long TsMs { get; set; }
}
