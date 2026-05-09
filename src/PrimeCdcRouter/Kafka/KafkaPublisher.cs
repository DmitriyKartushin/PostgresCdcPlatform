using Confluent.Kafka;
using PrimeCdcRouter.Serialization;

namespace PrimeCdcRouter.Kafka;

public class KafkaPublisher : IDisposable
{
    private readonly IProducer<string, string> _producer;
    private readonly string _topic;
    private readonly Serilog.ILogger _logger;

    public KafkaPublisher(string bootstrapServers, string topic, Serilog.ILogger logger)
    {
        _topic = topic;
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

        _logger.Information("Kafka publisher initialized. Topic: {Topic}", _topic);
    }

    public async Task PublishAsync(CdcMessage message, CancellationToken cancellationToken = default)
    {
        var key = BuildKey(message);
        var value = CdcSerializer.Serialize(message);

        var kafkaMessage = new Message<string, string>
        {
            Key = key,
            Value = value
        };

        try
        {
            var result = await _producer.ProduceAsync(_topic, kafkaMessage, cancellationToken);
            _logger.Debug(
                "Published CDC message to {Topic}: entity={Entity}, op={Op}, partition={Partition}, offset={Offset}",
                result.Topic, message.Entity, message.Op, result.Partition, result.Offset);
        }
        catch (ProduceException<string, string> ex)
        {
            _logger.Error(ex, "Failed to publish CDC message: {Entity}, op={Op}", message.Entity, message.Op);
            throw;
        }
    }

    private static string BuildKey(CdcMessage message)
    {
        var keyParts = message.Key.Select(kvp => $"{kvp.Key}={kvp.Value}");
        return string.Join(",", keyParts);
    }

    public void Dispose()
    {
        _producer?.Dispose();
    }
}
