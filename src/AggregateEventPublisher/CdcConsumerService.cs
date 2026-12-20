using System.Diagnostics;
using System.Globalization;
using System.Text.Json;
using Confluent.Kafka;
using Shared;
using Shared.Observability;

namespace AggregateEventPublisher;

/// <summary>
/// Читает CDC-события из Kafka, находит целевой ID (например, contract_id) через relations,
/// публикует события агрегатов в выходной топик.
/// Использует ручной коммит offset, дедупликацию по offset и DLQ для проблемных сообщений.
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
    private readonly IDeduplicationStore _deduplicationStore;
    private readonly IDeadLetterPublisher _deadLetterPublisher;
    private readonly ILogger<CdcConsumerService> _logger;
    private readonly CdcMetrics _metrics;
    private readonly List<string> _topics;
    private readonly string _aggregateType;
    private readonly string _aggregateIdColumn;

    /// <summary>
    /// Создаёт консьюмер CDC-событий.
    /// </summary>
    /// <param name="bootstrapServers">Адреса брокеров Kafka.</param>
    /// <param name="groupId">Consumer group.</param>
    /// <param name="topics">Список входных топиков.</param>
    /// <param name="relationsLookup">Сервис поиска ID агрегата.</param>
    /// <param name="eventPublisher">Публикатор событий агрегатов.</param>
    /// <param name="deduplicationStore">Хранилище обработанных сообщений.</param>
    /// <param name="deadLetterPublisher">Публикатор в DLQ.</param>
    /// <param name="aggregateType">Тип агрегата.</param>
    /// <param name="aggregateIdColumn">Колонка ID агрегата.</param>
    /// <param name="logger">Логгер.</param>
    /// <param name="metrics">Метрики сервиса.</param>
    public CdcConsumerService(
        string bootstrapServers,
        string groupId,
        List<string> topics,
        IRelationsLookup relationsLookup,
        IEventPublisher eventPublisher,
        IDeduplicationStore deduplicationStore,
        IDeadLetterPublisher deadLetterPublisher,
        string aggregateType,
        string aggregateIdColumn,
        ILogger<CdcConsumerService> logger,
        CdcMetrics metrics)
        : this(
            CreateConsumer(bootstrapServers, groupId, logger),
            topics,
            relationsLookup,
            eventPublisher,
            deduplicationStore,
            deadLetterPublisher,
            aggregateType,
            aggregateIdColumn,
            logger,
            metrics)
    {
    }

    internal CdcConsumerService(
        IConsumer<string, string> consumer,
        List<string> topics,
        IRelationsLookup relationsLookup,
        IEventPublisher eventPublisher,
        IDeduplicationStore deduplicationStore,
        IDeadLetterPublisher deadLetterPublisher,
        string aggregateType,
        string aggregateIdColumn,
        ILogger<CdcConsumerService> logger,
        CdcMetrics metrics)
    {
        _consumer = consumer ?? throw new ArgumentNullException(nameof(consumer));
        ArgumentNullException.ThrowIfNull(relationsLookup);
        ArgumentNullException.ThrowIfNull(eventPublisher);
        ArgumentNullException.ThrowIfNull(deduplicationStore);
        ArgumentNullException.ThrowIfNull(deadLetterPublisher);
        ArgumentNullException.ThrowIfNull(logger);
        ArgumentNullException.ThrowIfNull(metrics);
        ArgumentNullException.ThrowIfNull(topics);
        if (topics.Count == 0)
            throw new ArgumentException("Topics collection must not be empty", nameof(topics));
        if (string.IsNullOrWhiteSpace(aggregateType))
            throw new ArgumentException("Aggregate type must not be empty", nameof(aggregateType));
        if (string.IsNullOrWhiteSpace(aggregateIdColumn))
            throw new ArgumentException("Aggregate ID column must not be empty", nameof(aggregateIdColumn));

        _relationsLookup = relationsLookup;
        _eventPublisher = eventPublisher;
        _deduplicationStore = deduplicationStore;
        _deadLetterPublisher = deadLetterPublisher;
        _logger = logger;
        _metrics = metrics;
        _topics = topics;
        _aggregateType = aggregateType;
        _aggregateIdColumn = aggregateIdColumn;

        _logger.LogInformation(
            "CdcConsumerService initialized. Topics: {Topics}, AggregateType: {AggregateType}, IdColumn: {IdColumn}",
            string.Join(", ", topics), _aggregateType, _aggregateIdColumn);
    }

    /// <inheritdoc />
    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        _logger.LogInformation("CdcConsumerService starting...");

        _consumer.Subscribe(_topics);

        try
        {
            while (!stoppingToken.IsCancellationRequested)
            {
                ConsumeResult<string, string>? result;
                try
                {
                    result = _consumer.Consume(stoppingToken);
                }
                catch (ConsumeException ex)
                {
                    _metrics.RecordConsumeError(CdcMetrics.ConsumeErrorTypeConsume);
                    _logger.LogError(ex, "Consume error occurred");
                    continue;
                }
                catch (KafkaException ex)
                {
                    _metrics.RecordConsumeError(CdcMetrics.ConsumeErrorTypeKafka);
                    _logger.LogError(ex, "Kafka error occurred while consuming");
                    continue;
                }

                if (result?.Message == null)
                    continue;

                var startedAt = Stopwatch.GetTimestamp();
                var outcome = CdcMetrics.OutcomeError;
                try
                {
                    var alreadyProcessed = await _deduplicationStore.IsProcessedAsync(
                        result.Topic, result.Partition.Value, result.Offset.Value, stoppingToken);
                    if (alreadyProcessed)
                    {
                        _logger.LogDebug(
                            "Skipping already processed message: topic={Topic}, partition={Partition}, offset={Offset}",
                            result.Topic, result.Partition.Value, result.Offset.Value);
                        outcome = CdcMetrics.OutcomeDuplicate;
                        _metrics.RecordDedupSkipped(result.Topic);
                        CommitSafely(result);
                    }
                    else
                    {
                        outcome = await ProcessMessageAsync(result, stoppingToken);
                        await _deduplicationStore.MarkProcessedAsync(
                            result.Topic, result.Partition.Value, result.Offset.Value, stoppingToken);
                        CommitSafely(result);
                    }
                }
                catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
                {
                    throw;
                }
                catch (Exception ex)
                {
                    _logger.LogError(ex,
                        "Failed to handle message: topic={Topic}, partition={Partition}, offset={Offset}, key={Key}",
                        result.Topic, result.Partition.Value, result.Offset.Value, result.Message.Key);
                    // Offset не коммитим — сообщение будет обработано повторно.
                }

                _metrics.RecordMessageProcessed(
                    result.Topic,
                    outcome,
                    Stopwatch.GetElapsedTime(startedAt).TotalSeconds);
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

    private async Task<string> ProcessMessageAsync(ConsumeResult<string, string> result, CancellationToken cancellationToken)
    {
        var message = result.Message;

        try
        {
            var cdcMessage = JsonSerializer.Deserialize<CdcMessage>(message.Value, JsonOptions);
            if (cdcMessage == null)
            {
                _logger.LogWarning(
                    "Failed to deserialize CDC message: topic={Topic}, partition={Partition}, offset={Offset}",
                    result.Topic, result.Partition.Value, result.Offset.Value);
                await PublishToDlqAsync(result, "Failed to deserialize CDC message", CdcMetrics.DlqReasonDeserialization, cancellationToken);
                return CdcMetrics.OutcomeDlq;
            }

            // Находим целевую строку: After для INSERT/UPDATE, Before/Key для DELETE
            var currentRow = cdcMessage.After ?? cdcMessage.Before ?? cdcMessage.Key;
            if (currentRow == null || currentRow.Count == 0)
            {
                _logger.LogWarning("No row data in CDC message for entity={Entity}, op={Op}",
                    cdcMessage.Entity, cdcMessage.Op);
                return CdcMetrics.OutcomeSkipped;
            }

            var aggregateId = await _relationsLookup.LookupIdAsync(
                cdcMessage.Entity,
                currentRow,
                _aggregateIdColumn,
                cancellationToken);
            var normalizedId = NormalizeAggregateId(aggregateId);
            if (normalizedId == null)
            {
                _logger.LogWarning(
                    "No {IdColumn} found for entity={Entity}, sending to DLQ",
                    _aggregateIdColumn, cdcMessage.Entity);
                await PublishToDlqAsync(
                    result,
                    $"No {_aggregateIdColumn} found for entity={cdcMessage.Entity}",
                    CdcMetrics.DlqReasonMissingAggregateId,
                    cancellationToken);
                return CdcMetrics.OutcomeDlq;
            }

            // Публикуем событие агрегата
            var aggregateEvent = new AggregateEvent
            {
                AggregateType = _aggregateType,
                AggregateId = normalizedId,
                EventType = cdcMessage.Op,
                SourceEntity = cdcMessage.Entity,
                SourceOp = cdcMessage.Op,
                Data = currentRow.ToDictionary(kvp => kvp.Key, kvp => kvp.Value?.Value),
                TsMs = cdcMessage.TsMs
            };

            await _eventPublisher.PublishAsync(aggregateEvent, cancellationToken);
            return CdcMetrics.OutcomeProcessed;
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            throw;
        }
        catch (JsonException ex)
        {
            _logger.LogError(ex,
                "Failed to deserialize CDC message: topic={Topic}, partition={Partition}, offset={Offset}",
                result.Topic, result.Partition.Value, result.Offset.Value);
            await PublishToDlqAsync(result, $"Deserialization failed: {ex.Message}", CdcMetrics.DlqReasonDeserialization, cancellationToken);
            return CdcMetrics.OutcomeDlq;
        }
        catch (Exception ex)
        {
            _logger.LogError(ex,
                "Failed to process message: topic={Topic}, partition={Partition}, offset={Offset}, key={Key}",
                result.Topic, result.Partition.Value, result.Offset.Value, message.Key);
            await PublishToDlqAsync(result, ex.Message, CdcMetrics.DlqReasonProcessing, cancellationToken);
            return CdcMetrics.OutcomeDlq;
        }
    }

    private async Task PublishToDlqAsync(
        ConsumeResult<string, string> result,
        string error,
        string reason,
        CancellationToken cancellationToken)
    {
        await _deadLetterPublisher.PublishAsync(
            result.Topic,
            result.Message.Key ?? string.Empty,
            result.Message.Value,
            error,
            cancellationToken);
        _metrics.RecordDlqPublished(reason);
    }

    private void CommitSafely(ConsumeResult<string, string> result)
    {
        try
        {
            _consumer.Commit(result);
        }
        catch (KafkaException ex)
        {
            _metrics.RecordConsumeError(CdcMetrics.ConsumeErrorTypeCommit);
            _logger.LogError(ex,
                "Failed to commit offset: topic={Topic}, partition={Partition}, offset={Offset}",
                result.Topic, result.Partition.Value, result.Offset.Value);
        }
    }

    /// <summary>
    /// Приводит ID агрегата к стабильному типу: целочисленные значения (включая строковые "123"
    /// из pgoutput) становятся long; прочие значения возвращаются как есть.
    /// </summary>
    internal static object? NormalizeAggregateId(object? aggregateId)
    {
        if (aggregateId is null or DBNull)
            return null;

        if (aggregateId is JsonElement jsonElement)
            aggregateId = ExtractJsonValue(jsonElement);

        switch (aggregateId)
        {
            case null:
                return null;
            case string str:
                if (long.TryParse(str, NumberStyles.Integer, CultureInfo.InvariantCulture, out var parsedLong))
                    return parsedLong;
                return str;
            case int intValue:
                return (long)intValue;
            case short shortValue:
                return (long)shortValue;
            case byte byteValue:
                return (long)byteValue;
            case long longValue:
                return longValue;
            case decimal decimalValue when decimalValue == decimal.Truncate(decimalValue)
                                           && decimalValue >= long.MinValue
                                           && decimalValue <= long.MaxValue:
                return (long)decimalValue;
            default:
                return aggregateId;
        }
    }

    private static object? ExtractJsonValue(JsonElement element)
    {
        return element.ValueKind switch
        {
            JsonValueKind.String => element.GetString(),
            JsonValueKind.Number => element.TryGetInt64(out var l) ? l : (object)element.GetDouble(),
            JsonValueKind.True => true,
            JsonValueKind.False => false,
            JsonValueKind.Null => null,
            _ => element.GetRawText()
        };
    }

    private static IConsumer<string, string> CreateConsumer(
        string bootstrapServers,
        string groupId,
        ILogger<CdcConsumerService> logger)
    {
        var config = new ConsumerConfig
        {
            BootstrapServers = bootstrapServers,
            GroupId = groupId,
            AutoOffsetReset = AutoOffsetReset.Earliest,
            EnableAutoCommit = false
        };

        return new ConsumerBuilder<string, string>(config)
            .SetErrorHandler((_, e) => logger.LogError("Kafka consumer error: {Reason}", e.Reason))
            .SetPartitionsAssignedHandler((_, partitions) =>
            {
                logger.LogInformation("Partitions assigned: {Partitions}", string.Join(", ", partitions));
            })
            .Build();
    }
}
