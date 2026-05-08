using System.Text.Json;
using Confluent.Kafka;
using KafkaDbSinkRouter.Writers;
using Serilog;

namespace KafkaDbSinkRouter;

/// <summary>
/// Читает CDC-события из Kafka и записывает в Integration Database.
/// </summary>
public class CdcConsumerService : BackgroundService
{
    private readonly IConsumer<string, string> _consumer;
    private readonly IntegrationWriter _integrationWriter;
    private readonly Serilog.ILogger _logger;
    private readonly List<string> _topics;

    public CdcConsumerService(
        string bootstrapServers,
        string groupId,
        List<string> topics,
        IntegrationWriter integrationWriter,
        Serilog.ILogger logger)
    {
        _integrationWriter = integrationWriter;
        _logger = logger;
        _topics = topics;

        var config = new ConsumerConfig
        {
            BootstrapServers = bootstrapServers,
            GroupId = groupId,
            AutoOffsetReset = AutoOffsetReset.Earliest,
            EnableAutoCommit = true
        };

        _consumer = new ConsumerBuilder<string, string>(config)
            .SetErrorHandler((_, e) => _logger.Error("Kafka consumer error: {Reason}", e.Reason))
            .SetPartitionsAssignedHandler((_, partitions) =>
            {
                _logger.Information("Partitions assigned: {Partitions}", string.Join(", ", partitions));
            })
            .Build();

        _logger.Information("CdcConsumerService initialized. Topics: {Topics}", string.Join(", ", topics));
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        _logger.Information("CdcConsumerService starting...");

        _consumer.Subscribe(_topics);

        try
        {
            while (!stoppingToken.IsCancellationRequested)
            {
                try
                {
                    var result = _consumer.Consume(stoppingToken);
                    if (result?.Message == null) continue;

                    await ProcessMessageAsync(result.Message, stoppingToken);
                }
                catch (ConsumeException ex)
                {
                    _logger.Error(ex, "Consume error occurred");
                }
            }
        }
        catch (OperationCanceledException)
        {
            _logger.Information("CdcConsumerService cancelled");
        }
        finally
        {
            _consumer.Close();
        }
    }

    private async Task ProcessMessageAsync(Message<string, string> message, CancellationToken cancellationToken)
    {
        try
        {
            var cdcMessage = JsonSerializer.Deserialize<CdcMessage>(message.Value);
            if (cdcMessage == null)
            {
                _logger.Warning("Failed to deserialize CDC message: {Value}", message.Value);
                return;
            }

            await _integrationWriter.WriteAsync(cdcMessage, cancellationToken);
        }
        catch (Exception ex)
        {
            _logger.Error(ex, "Failed to process message: {Key}", message.Key);
        }
    }
}
