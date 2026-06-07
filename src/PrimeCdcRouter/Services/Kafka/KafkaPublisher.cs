using Confluent.Kafka;
using PrimeCdcRouter.Serialization;
using Shared;

namespace PrimeCdcRouter.Kafka;

public class KafkaPublisher : IDisposable
{
    private readonly IProducer<string, string> _producer;
    private readonly ILogger<KafkaPublisher> _logger;

    public KafkaPublisher(string bootstrapServers, ILogger<KafkaPublisher> logger)
    {
        _logger = logger;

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

        _producer = new ProducerBuilder<string, string>(config)
            .SetErrorHandler((_, e) => _logger.LogError("Kafka producer error: {Reason}", e.Reason))
            .Build();

        _logger.LogInformation("Kafka publisher initialized");
    }

    public async Task PublishAsync(CdcMessage message, List<string> topics, CancellationToken cancellationToken = default)
    {
        var key = BuildKey(message);
        var value = CdcSerializer.Serialize(message);

        var kafkaMessage = new Message<string, string>
        {
            Key = key,
            Value = value
        };

        foreach (var topic in topics)
        {
            try
            {
                var result = await _producer.ProduceAsync(topic, kafkaMessage, cancellationToken);

                _logger.LogDebug(
                    "Published CDC message to {Topic}: table={Table}, op={Op}, partition={Partition}, offset={Offset}",
                    result.Topic, message.Table, message.Op, result.Partition, result.Offset);
            }
            catch (ProduceException<string, string> ex)
            {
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

    public void Dispose()
    {
        _producer?.Dispose();
    }
}
