using System.Diagnostics;
using Confluent.Kafka;
using PrimeCdcRouter.Serialization;
using Shared;
using Shared.Observability;

namespace PrimeCdcRouter.Kafka;

/// <summary>
/// Публикует CDC-сообщения в один или несколько Kafka-топиков.
/// </summary>
public class KafkaPublisher : IDisposable
{
    private readonly IProducer<string, string> _producer;
    private readonly ILogger<KafkaPublisher> _logger;
    private readonly CdcMetrics _metrics;

    /// <summary>
    /// Создаёт публикатор с идемпотентным Kafka-продюсером.
    /// </summary>
    /// <param name="bootstrapServers">Адреса брокеров Kafka.</param>
    /// <param name="logger">Логгер.</param>
    /// <param name="metrics">Метрики сервиса.</param>
    public KafkaPublisher(string bootstrapServers, ILogger<KafkaPublisher> logger, CdcMetrics metrics)
        : this(CreateProducer(bootstrapServers, logger), logger, metrics)
    {
    }

    internal KafkaPublisher(
        IProducer<string, string> producer,
        ILogger<KafkaPublisher> logger,
        CdcMetrics metrics)
    {
        _producer = producer ?? throw new ArgumentNullException(nameof(producer));
        _logger = logger ?? throw new ArgumentNullException(nameof(logger));
        _metrics = metrics ?? throw new ArgumentNullException(nameof(metrics));
        _logger.LogInformation("Kafka publisher initialized");
    }

    /// <summary>
    /// Публикует CDC-сообщение во все указанные топики.
    /// </summary>
    /// <param name="message">CDC-сообщение.</param>
    /// <param name="topics">Список топиков назначения.</param>
    /// <param name="cancellationToken">Токен отмены.</param>
    /// <exception cref="ProduceException{TKey,TValue}">Ошибка публикации в Kafka.</exception>
    public async Task PublishAsync(CdcMessage message, List<string> topics, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(message);
        ArgumentNullException.ThrowIfNull(topics);

        var key = BuildKey(message);
        var value = CdcSerializer.Serialize(message);

        var kafkaMessage = new Message<string, string>
        {
            Key = key,
            Value = value
        };

        foreach (var topic in topics)
        {
            var startedAt = Stopwatch.GetTimestamp();

            try
            {
                var result = await _producer.ProduceAsync(topic, kafkaMessage, cancellationToken);
                _metrics.RecordWalEvent(
                    message.Op,
                    result.Topic,
                    Stopwatch.GetElapsedTime(startedAt).TotalSeconds);

                _logger.LogDebug(
                    "Published CDC message to {Topic}: table={Table}, op={Op}, partition={Partition}, offset={Offset}",
                    result.Topic, message.Table, message.Op, result.Partition, result.Offset);
            }
            catch (ProduceException<string, string> ex)
            {
                _metrics.RecordPublishFailed(topic);
                _logger.LogError(ex, "Failed to publish CDC message to {Topic}: table={Table}, op={Op}",
                    topic, message.Table, message.Op);
                throw;
            }
        }
    }

    private static string BuildKey(CdcMessage message)
    {
        if (message.Key == null || message.Key.Count == 0)
            return string.Empty;

        var keyParts = message.Key.Select(kvp => $"{kvp.Key}={kvp.Value?.Value}");
        return string.Join(",", keyParts);
    }

    /// <summary>
    /// Освобождает Kafka-продюсера.
    /// </summary>
    public void Dispose()
    {
        _producer.Dispose();
    }

    private static IProducer<string, string> CreateProducer(string bootstrapServers, ILogger<KafkaPublisher> logger)
    {
        var config = new ProducerConfig
        {
            BootstrapServers = bootstrapServers,
            Acks = Acks.All,
            EnableIdempotence = true,
            MessageSendMaxRetries = 3,
            RetryBackoffMs = 100,
            SocketTimeoutMs = 5000,
            MessageTimeoutMs = 10000
        };

        return new ProducerBuilder<string, string>(config)
            .SetErrorHandler((_, e) => logger.LogError("Kafka producer error: {Reason}", e.Reason))
            .Build();
    }
}
