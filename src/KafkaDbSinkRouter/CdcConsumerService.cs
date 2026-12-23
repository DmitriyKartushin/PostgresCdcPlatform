using System.Diagnostics;
using System.Text.Json;
using Confluent.Kafka;
using KafkaDbSinkRouter.Outbox;
using KafkaDbSinkRouter.Writers;
using Shared;
using Shared.Observability;

namespace KafkaDbSinkRouter;

/// <summary>
/// Читает CDC-события из Kafka и записывает в Integration Database.
/// Использует ручной коммит offset и DLQ для проблемных сообщений;
/// повторная обработка безопасна за счёт идемпотентности записи.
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
    private readonly IDeadLetterPublisher _deadLetterPublisher;
    private readonly ILogger<CdcConsumerService> _logger;
    private readonly CdcMetrics _metrics;
    private readonly List<string> _topics;

    /// <summary>
    /// Создаёт консьюмер CDC-событий.
    /// </summary>
    /// <param name="bootstrapServers">Адреса брокеров Kafka.</param>
    /// <param name="groupId">Consumer group.</param>
    /// <param name="topics">Список входных топиков.</param>
    /// <param name="integrationWriter">Писатель в IntegrationDB.</param>
    /// <param name="deadLetterPublisher">Публикатор в DLQ.</param>
    /// <param name="logger">Логгер.</param>
    /// <param name="metrics">Метрики сервиса.</param>
    public CdcConsumerService(
        string bootstrapServers,
        string groupId,
        List<string> topics,
        IntegrationWriter integrationWriter,
        IDeadLetterPublisher deadLetterPublisher,
        ILogger<CdcConsumerService> logger,
        CdcMetrics metrics)
        : this(
            CreateConsumer(bootstrapServers, groupId, logger),
            topics,
            integrationWriter,
            deadLetterPublisher,
            logger,
            metrics)
    {
    }

    internal CdcConsumerService(
        IConsumer<string, string> consumer,
        List<string> topics,
        IntegrationWriter integrationWriter,
        IDeadLetterPublisher deadLetterPublisher,
        ILogger<CdcConsumerService> logger,
        CdcMetrics metrics)
    {
        _consumer = consumer ?? throw new ArgumentNullException(nameof(consumer));
        _integrationWriter = integrationWriter ?? throw new ArgumentNullException(nameof(integrationWriter));
        _deadLetterPublisher = deadLetterPublisher ?? throw new ArgumentNullException(nameof(deadLetterPublisher));
        _logger = logger ?? throw new ArgumentNullException(nameof(logger));
        _metrics = metrics ?? throw new ArgumentNullException(nameof(metrics));
        _topics = topics ?? throw new ArgumentNullException(nameof(topics));
        if (topics.Count == 0)
            throw new ArgumentException("Topics collection must not be empty", nameof(topics));

        _logger.LogInformation("CdcConsumerService initialized. Topics: {Topics}", string.Join(", ", topics));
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
                    outcome = await ProcessMessageAsync(result, stoppingToken);
                    CommitSafely(result);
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
                    // Возвращаем позицию consumer'а назад, чтобы следующее успешное сообщение
                    // не закоммитило offset поверх необработанного.
                    RewindToResult(result);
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

            _logger.LogDebug(
                "Consumed CDC message: product={Product}, entity={Entity}, op={Op}, beforeCount={BeforeCount}, afterCount={AfterCount}, keyCount={KeyCount}",
                cdcMessage.Product, cdcMessage.Entity, cdcMessage.Op,
                cdcMessage.Before?.Count ?? 0, cdcMessage.After?.Count ?? 0, cdcMessage.Key.Count);

            var sourcePosition = new CdcSourcePosition(
                result.Topic,
                result.Partition.Value,
                result.Offset.Value);

            var written = await _integrationWriter.WriteAsync(cdcMessage, sourcePosition, cancellationToken);
            return written ? CdcMetrics.OutcomeProcessed : CdcMetrics.OutcomeSkipped;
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
            await PublishToDlqAsync(result, ex.Message, CdcMetrics.DlqReasonDbWrite, cancellationToken);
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

    private void RewindToResult(ConsumeResult<string, string> result)
    {
        try
        {
            _consumer.Seek(new TopicPartitionOffset(result.TopicPartition, result.Offset));
        }
        catch (KafkaException ex)
        {
            _metrics.RecordConsumeError(CdcMetrics.ConsumeErrorTypeKafka);
            _logger.LogError(ex,
                "Failed to rewind partition to failed message offset: topic={Topic}, partition={Partition}, offset={Offset}; stopping to avoid message loss",
                result.Topic, result.Partition.Value, result.Offset.Value);
            throw;
        }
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
