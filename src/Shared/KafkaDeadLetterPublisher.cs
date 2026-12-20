using System.Text.Json;
using Confluent.Kafka;
using Microsoft.Extensions.Logging;
using Shared.Observability;

namespace Shared;

/// <summary>
/// Kafka-реализация <see cref="IDeadLetterPublisher"/>: публикует проблемные сообщения
/// в отдельный DLQ-топик с метаданными об ошибке.
/// </summary>
public sealed class KafkaDeadLetterPublisher : IDeadLetterPublisher, IDisposable
{
    private readonly IProducer<string, string> _producer;
    private readonly string _dlqTopic;
    private readonly ILogger<KafkaDeadLetterPublisher> _logger;
    private readonly CdcMetrics _metrics;

    /// <summary>
    /// Создаёт DLQ-публикатор, создавая собственного идемпотентного Kafka-продюсера.
    /// </summary>
    /// <param name="bootstrapServers">Адреса брокеров Kafka.</param>
    /// <param name="dlqTopic">Имя DLQ-топика.</param>
    /// <param name="logger">Логгер.</param>
    /// <param name="metrics">Метрики сервиса.</param>
    public KafkaDeadLetterPublisher(
        string bootstrapServers,
        string dlqTopic,
        ILogger<KafkaDeadLetterPublisher> logger,
        CdcMetrics metrics)
        : this(CreateProducer(bootstrapServers, logger), dlqTopic, logger, metrics)
    {
    }

    internal KafkaDeadLetterPublisher(
        IProducer<string, string> producer,
        string dlqTopic,
        ILogger<KafkaDeadLetterPublisher> logger,
        CdcMetrics metrics)
    {
        _producer = producer ?? throw new ArgumentNullException(nameof(producer));
        _dlqTopic = string.IsNullOrWhiteSpace(dlqTopic)
            ? throw new ArgumentException("DLQ topic must not be empty", nameof(dlqTopic))
            : dlqTopic;
        _logger = logger ?? throw new ArgumentNullException(nameof(logger));
        _metrics = metrics ?? throw new ArgumentNullException(nameof(metrics));
    }

    /// <inheritdoc />
    public async Task PublishAsync(
        string originalTopic,
        string key,
        string payload,
        string error,
        CancellationToken cancellationToken = default)
    {
        var value = JsonSerializer.Serialize(new
        {
            original_topic = originalTopic,
            original_key = key,
            original_value = payload,
            error,
            timestamp_ms = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds()
        });

        var message = new Message<string, string>
        {
            Key = key,
            Value = value
        };

        try
        {
            var result = await _producer.ProduceAsync(_dlqTopic, message, cancellationToken);
            _logger.LogWarning(
                "Message sent to DLQ: dlqTopic={DlqTopic}, originalTopic={OriginalTopic}, partition={Partition}, offset={Offset}",
                _dlqTopic, originalTopic, result.Partition, result.Offset);
        }
        catch (ProduceException<string, string> ex)
        {
            _metrics.RecordDlqPublishFailed(_dlqTopic);
            _logger.LogError(ex,
                "Failed to publish message to DLQ: dlqTopic={DlqTopic}, originalTopic={OriginalTopic}",
                _dlqTopic, originalTopic);
            throw;
        }
    }

    /// <inheritdoc />
    public void Dispose()
    {
        _producer.Dispose();
    }

    private static IProducer<string, string> CreateProducer(
        string bootstrapServers,
        ILogger logger)
    {
        var config = new ProducerConfig
        {
            BootstrapServers = bootstrapServers,
            Acks = Acks.All,
            EnableIdempotence = true,
            MessageSendMaxRetries = 3,
            RetryBackoffMs = 100,
            MessageTimeoutMs = 5000
        };

        return new ProducerBuilder<string, string>(config)
            .SetErrorHandler((_, e) => logger.LogError("Kafka DLQ producer error: {Reason}", e.Reason))
            .Build();
    }
}
