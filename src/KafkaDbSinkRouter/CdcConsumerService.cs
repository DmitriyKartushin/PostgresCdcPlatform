using System.Text.Json;
using Confluent.Kafka;
using KafkaDbSinkRouter.Writers;
using Serilog;
using Shared;
using ILogger = Serilog.ILogger;

namespace KafkaDbSinkRouter;

/// <summary>
/// Читает CDC-события из Kafka и записывает в Integration Database.
/// </summary>
public class CdcConsumerService : BackgroundService
{
    private static readonly JsonSerializerOptions JsonOptions = new()
    {
        PropertyNameCaseInsensitive = true,
        PropertyNamingPolicy = JsonNamingPolicy.CamelCase
    };

    private readonly IConsumer<string, string> _consumer;
    private readonly IntegrationWriter _integrationWriter;
    private readonly ILogger<CdcConsumerService> _logger;
    private readonly List<string> _topics;

    public CdcConsumerService(
        string bootstrapServers,
        string groupId,
        List<string> topics,
        IntegrationWriter integrationWriter,
        ILogger<CdcConsumerService> logger)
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
            .SetErrorHandler((_, e) => _logger.LogError("Kafka consumer error: {Reason}", e.Reason))
            .SetPartitionsAssignedHandler((_, partitions) =>
            {
                _logger.LogInformation("Partitions assigned: {Partitions}", string.Join(", ", partitions));
            })
            .Build();

        _logger.LogInformation("CdcConsumerService initialized. Topics: {Topics}", string.Join(", ", topics));
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        _logger.LogInformation("CdcConsumerService starting...");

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
                    _logger.LogError(ex, "Consume error occurred");
                }
            }
        }
        catch (OperationCanceledException)
        {
            _logger.LogInformation("CdcConsumerService cancelled");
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
            _logger.LogDebug("Raw Kafka message value: {Value}", message.Value);
            
            var cdcMessage = JsonSerializer.Deserialize<CdcMessage>(message.Value, JsonOptions);
            if (cdcMessage == null)
            {
                _logger.LogWarning("Failed to deserialize CDC message: {Value}", message.Value);
                return;
            }

            _logger.LogDebug("Deserialized CDC message: product={Product} table={Table} op={Op} afterCount={AfterCount}",
                cdcMessage.Product, cdcMessage.Table, cdcMessage.Op,
                cdcMessage.After?.Count ?? 0);

            if (cdcMessage.After != null)
            {
                foreach (var kvp in cdcMessage.After)
                {
                    _logger.LogDebug("After field: {Key} = {Value} (type={Type})",
                        kvp.Key, kvp.Value, kvp.Value?.GetType().Name ?? "null");
                }
            }

            await _integrationWriter.WriteAsync(cdcMessage, cancellationToken);
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "Failed to process message: {Key}", message.Key);
        }
    }
}
