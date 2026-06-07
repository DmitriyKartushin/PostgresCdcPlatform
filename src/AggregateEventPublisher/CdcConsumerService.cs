using System.Text.Json;
using Confluent.Kafka;
using Shared;

namespace AggregateEventPublisher;

/// <summary>
/// Читает CDC-события из Kafka, находит целевой ID (например, contract_id) через relations,
/// публикует события агрегатов в выходной топик.
/// </summary>
public class CdcConsumerService : BackgroundService
{
    private static readonly JsonSerializerOptions JsonOptions = new()
    {
        PropertyNameCaseInsensitive = true,
        PropertyNamingPolicy = JsonNamingPolicy.CamelCase
    };

    private readonly IConsumer<string, string> _consumer;
    private readonly IRelationsLookup _relationsLookup;
    private readonly IEventPublisher _eventPublisher;
    private readonly ILogger<CdcConsumerService> _logger;
    private readonly List<string> _topics;
    private readonly string _aggregateType;
    private readonly string _aggregateIdColumn;

    public CdcConsumerService(
        string bootstrapServers,
        string groupId,
        List<string> topics,
        IRelationsLookup relationsLookup,
        IEventPublisher eventPublisher,
        string aggregateType,
        string aggregateIdColumn,
        ILogger<CdcConsumerService> logger)
    {
        ArgumentNullException.ThrowIfNull(relationsLookup);
        ArgumentNullException.ThrowIfNull(eventPublisher);
        ArgumentNullException.ThrowIfNull(logger);
        ArgumentNullException.ThrowIfNull(topics);
        if (topics.Count == 0)
            throw new ArgumentException("Topics collection must not be empty", nameof(topics));
        if (string.IsNullOrWhiteSpace(aggregateType))
            throw new ArgumentException("Aggregate type must not be empty", nameof(aggregateType));
        if (string.IsNullOrWhiteSpace(aggregateIdColumn))
            throw new ArgumentException("Aggregate ID column must not be empty", nameof(aggregateIdColumn));

        _relationsLookup = relationsLookup;
        _eventPublisher = eventPublisher;
        _logger = logger;
        _topics = topics;
        _aggregateType = aggregateType;
        _aggregateIdColumn = aggregateIdColumn;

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

        _logger.LogInformation("CdcConsumerService initialized. Topics: {Topics}, AggregateType: {AggregateType}, IdColumn: {IdColumn}",
            string.Join(", ", topics), _aggregateType, _aggregateIdColumn);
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
            var cdcMessage = JsonSerializer.Deserialize<CdcMessage>(message.Value, JsonOptions);
            if (cdcMessage == null)
            {
                _logger.LogWarning("Failed to deserialize CDC message: {Value}", message.Value);
                return;
            }

            // Находим целевой ID через relations
            var currentRow = cdcMessage.After ?? cdcMessage.Before;
            if (currentRow == null)
            {
                _logger.LogDebug("No row data in CDC message for entity={Entity}, op={Op}", cdcMessage.Entity, cdcMessage.Op);
                return;
            }

            var aggregateId = await _relationsLookup.LookupIdAsync(
                cdcMessage.Entity,
                currentRow,
                _aggregateIdColumn,
                cancellationToken);
            if (aggregateId == null)
            {
                _logger.LogDebug("No {IdColumn} found for entity={Entity}, skipping", _aggregateIdColumn, cdcMessage.Entity);
                return;
            }

            // Публикуем событие агрегата
            var aggregateEvent = new AggregateEvent
            {
                AggregateType = _aggregateType,
                AggregateId = aggregateId,
                EventType = cdcMessage.Op,
                SourceEntity = cdcMessage.Entity,
                SourceOp = cdcMessage.Op,
                Data = currentRow.ToDictionary(kvp => kvp.Key, kvp => kvp.Value?.Value),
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
