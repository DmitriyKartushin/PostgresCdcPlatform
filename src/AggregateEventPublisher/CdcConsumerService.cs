using System.Text.Json;
using Confluent.Kafka;
using Shared;

namespace AggregateEventPublisher;

/// <summary>
/// Читает CDC-события из Kafka, находит contract_id через relations,
/// публикует события агрегатов в contract.events.
/// </summary>
public class CdcConsumerService : BackgroundService
{
    private readonly IConsumer<string, string> _consumer;
    private readonly RelationsLookup _relationsLookup;
    private readonly EventPublisher _eventPublisher;
    private readonly ILogger<CdcConsumerService> _logger;
    private readonly List<string> _topics;

    public CdcConsumerService(
        string bootstrapServers,
        string groupId,
        List<string> topics,
        RelationsLookup relationsLookup,
        EventPublisher eventPublisher,
        ILogger<CdcConsumerService> logger)
    {
        _relationsLookup = relationsLookup;
        _eventPublisher = eventPublisher;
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
            var cdcMessage = JsonSerializer.Deserialize<CdcMessage>(message.Value);
            if (cdcMessage == null)
            {
                _logger.LogWarning("Failed to deserialize CDC message: {Value}", message.Value);
                return;
            }

            // Находим contract_id через relations
            var currentRow = cdcMessage.After ?? cdcMessage.Before;
            if (currentRow == null)
            {
                _logger.LogDebug("No row data in CDC message for entity={Entity}, op={Op}", cdcMessage.Entity, cdcMessage.Op);
                return;
            }

            var contractId = await _relationsLookup.FindContractIdAsync(
                cdcMessage.Entity,
                currentRow,
                cancellationToken);
            if (contractId == null)
            {
                _logger.LogDebug("No contract_id found for entity={Entity}, skipping", cdcMessage.Entity);
                return;
            }

            // Публикуем событие агрегата
            var aggregateEvent = new AggregateEvent
            {
                AggregateType = "contract",
                AggregateId = contractId,
                EventType = cdcMessage.Op,
                SourceEntity = cdcMessage.Entity,
                SourceOp = cdcMessage.Op,
                Data = currentRow,
                TsMs = cdcMessage.TsMs
            };

            await _eventPublisher.PublishAsync(aggregateEvent, cancellationToken);
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "Failed to process message: {Key}", message.Key);
        }
    }
}
