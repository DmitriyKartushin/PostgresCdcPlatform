using Confluent.Kafka;
using PrimeCdcRouter.Serialization;

namespace PrimeCdcRouter.Kafka;

public class KafkaPublisher : IDisposable
{
    private readonly IProducer<string, string> _producer;
    private readonly Serilog.ILogger _logger;

    public KafkaPublisher(string bootstrapServers, Serilog.ILogger logger)
    {
        _logger = logger;

        var config = new ProducerConfig
        {
            BootstrapServers = bootstrapServers,
            Acks = Acks.Leader,
            EnableIdempotence = false,
            MessageSendMaxRetries = 3,
            RetryBackoffMs = 100,
            SocketTimeoutMs = 5000,
            MessageTimeoutMs = 10000
        };

        _producer = new ProducerBuilder<string, string>(config)
            .SetErrorHandler((_, e) => _logger.Error("Kafka producer error: {Reason}", e.Reason))
            .Build();

        _logger.Information("Kafka publisher initialized");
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

                _logger.Debug(
                    "Published CDC message to {Topic}: table={Table}, op={Op}, partition={Partition}, offset={Offset}",
                    result.Topic, message.Table, message.Op, result.Partition, result.Offset);
            }
            catch (ProduceException<string, string> ex)
            {
                _logger.Error(ex, "Failed to publish CDC message to {Topic}: table={Table}, op={Op}",
                    topic, message.Table, message.Op);
                throw;
            }
        }
    }

    private static string BuildKey(CdcMessage message)
    {
        if (message.Key == null || message.Key.Count == 0)
            return string.Empty;

        var keyParts = message.Key.Select(kvp => $"{kvp.Key}={kvp.Value}");
        return string.Join(",", keyParts);
    }

    public void Dispose()
    {
        _producer?.Dispose();
    }
}
