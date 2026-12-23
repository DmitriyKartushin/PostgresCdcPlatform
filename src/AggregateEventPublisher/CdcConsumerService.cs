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
/// Использует ручной коммит offset и DLQ для проблемных сообщений.
/// Поддерживает опциональную батчевую обработку (BatchSize &gt; 1): чтение батча сообщений,
/// батчевый поиск ID агрегатов одним round-trip к PostgreSQL и коммит offset'ов батча одним вызовом.
/// </summary>
public class CdcConsumerService : BackgroundService
{
    private static readonly JsonSerializerOptions JsonOptions = new()
    {
        PropertyNameCaseInsensitive = true,
        PropertyNamingPolicy = JsonNamingPolicy.CamelCase
    };

    private static readonly TimeSpan BatchFailureBackoff = TimeSpan.FromMilliseconds(500);

    private readonly IConsumer<string, string> _consumer;
    private readonly IRelationsLookup _relationsLookup;
    private readonly IEventPublisher _eventPublisher;
    private readonly IDeadLetterPublisher _deadLetterPublisher;
    private readonly ILogger<CdcConsumerService> _logger;
    private readonly CdcMetrics _metrics;
    private readonly List<string> _topics;
    private readonly string _aggregateType;
    private readonly string _aggregateIdColumn;
    private readonly int _batchSize;
    private readonly int _batchTimeoutMs;
    private readonly bool _batchingEnabled;

    /// <summary>
    /// Создаёт консьюмер CDC-событий.
    /// </summary>
    /// <param name="bootstrapServers">Адреса брокеров Kafka.</param>
    /// <param name="groupId">Consumer group.</param>
    /// <param name="topics">Список входных топиков.</param>
    /// <param name="relationsLookup">Сервис поиска ID агрегата.</param>
    /// <param name="eventPublisher">Публикатор событий агрегатов.</param>
    /// <param name="deadLetterPublisher">Публикатор в DLQ.</param>
    /// <param name="aggregateType">Тип агрегата.</param>
    /// <param name="aggregateIdColumn">Колонка ID агрегата.</param>
    /// <param name="logger">Логгер.</param>
    /// <param name="metrics">Метрики сервиса.</param>
    /// <param name="batchSize">Размер батча; 0 или 1 отключает батчевую обработку.</param>
    /// <param name="batchTimeoutMs">Максимальное время ожидания заполнения батча, миллисекунды.</param>
    public CdcConsumerService(
        string bootstrapServers,
        string groupId,
        List<string> topics,
        IRelationsLookup relationsLookup,
        IEventPublisher eventPublisher,
        IDeadLetterPublisher deadLetterPublisher,
        string aggregateType,
        string aggregateIdColumn,
        ILogger<CdcConsumerService> logger,
        CdcMetrics metrics,
        int batchSize = 1,
        int batchTimeoutMs = 200)
        : this(
            CreateConsumer(bootstrapServers, groupId, logger),
            topics,
            relationsLookup,
            eventPublisher,
            deadLetterPublisher,
            aggregateType,
            aggregateIdColumn,
            logger,
            metrics,
            batchSize,
            batchTimeoutMs)
    {
    }

    internal CdcConsumerService(
        IConsumer<string, string> consumer,
        List<string> topics,
        IRelationsLookup relationsLookup,
        IEventPublisher eventPublisher,
        IDeadLetterPublisher deadLetterPublisher,
        string aggregateType,
        string aggregateIdColumn,
        ILogger<CdcConsumerService> logger,
        CdcMetrics metrics,
        int batchSize = 1,
        int batchTimeoutMs = 200)
    {
        _consumer = consumer ?? throw new ArgumentNullException(nameof(consumer));
        ArgumentNullException.ThrowIfNull(relationsLookup);
        ArgumentNullException.ThrowIfNull(eventPublisher);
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
        if (batchSize < 0)
            throw new ArgumentOutOfRangeException(nameof(batchSize), "Batch size must not be negative");
        if (batchTimeoutMs < 0)
            throw new ArgumentOutOfRangeException(nameof(batchTimeoutMs), "Batch timeout must not be negative");

        _relationsLookup = relationsLookup;
        _eventPublisher = eventPublisher;
        _deadLetterPublisher = deadLetterPublisher;
        _logger = logger;
        _metrics = metrics;
        _topics = topics;
        _aggregateType = aggregateType;
        _aggregateIdColumn = aggregateIdColumn;
        _batchSize = batchSize <= 1 ? 1 : batchSize;
        _batchTimeoutMs = batchTimeoutMs;
        _batchingEnabled = _batchSize > 1;

        _logger.LogInformation(
            "CdcConsumerService initialized. Topics: {Topics}, AggregateType: {AggregateType}, IdColumn: {IdColumn}, BatchSize: {BatchSize}, BatchTimeoutMs: {BatchTimeoutMs}",
            string.Join(", ", topics), _aggregateType, _aggregateIdColumn, _batchSize, _batchTimeoutMs);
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
                if (_batchingEnabled)
                    await ConsumeBatchIterationAsync(stoppingToken);
                else
                    await ConsumeSingleIterationAsync(stoppingToken);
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

    private async Task ConsumeSingleIterationAsync(CancellationToken stoppingToken)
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
            return;
        }
        catch (KafkaException ex)
        {
            _metrics.RecordConsumeError(CdcMetrics.ConsumeErrorTypeKafka);
            _logger.LogError(ex, "Kafka error occurred while consuming");
            return;
        }

        if (result?.Message == null)
            return;

        var startedAt = Stopwatch.GetTimestamp();
        var outcome = CdcMetrics.OutcomeError;
        try
        {
            // Повторная обработка безопасна: событие идемпотентно,
            // источник правды о прогрессе — закоммиченные offset'ы.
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

    private async Task ConsumeBatchIterationAsync(CancellationToken stoppingToken)
    {
        var batch = new List<ConsumeResult<string, string>>(_batchSize);

        ConsumeResult<string, string>? first;
        try
        {
            first = _consumer.Consume(stoppingToken);
        }
        catch (ConsumeException ex)
        {
            _metrics.RecordConsumeError(CdcMetrics.ConsumeErrorTypeConsume);
            _logger.LogError(ex, "Consume error occurred");
            return;
        }
        catch (KafkaException ex)
        {
            _metrics.RecordConsumeError(CdcMetrics.ConsumeErrorTypeKafka);
            _logger.LogError(ex, "Kafka error occurred while consuming");
            return;
        }

        if (first?.Message != null)
            batch.Add(first);

        // Добираем батч до BatchSize, не дольше BatchTimeoutMs после первого сообщения.
        if (batch.Count > 0)
        {
            var deadline = DateTime.UtcNow + TimeSpan.FromMilliseconds(_batchTimeoutMs);
            while (batch.Count < _batchSize && !stoppingToken.IsCancellationRequested)
            {
                var remaining = deadline - DateTime.UtcNow;
                if (remaining <= TimeSpan.Zero)
                    break;

                ConsumeResult<string, string>? next;
                try
                {
                    next = _consumer.Consume(remaining);
                }
                catch (ConsumeException ex)
                {
                    _metrics.RecordConsumeError(CdcMetrics.ConsumeErrorTypeConsume);
                    _logger.LogError(ex, "Consume error occurred");
                    break;
                }
                catch (KafkaException ex)
                {
                    _metrics.RecordConsumeError(CdcMetrics.ConsumeErrorTypeKafka);
                    _logger.LogError(ex, "Kafka error occurred while consuming");
                    break;
                }

                if (next?.Message == null)
                    break;

                batch.Add(next);
            }
        }

        if (batch.Count == 0)
            return;

        await ProcessBatchAsync(batch, stoppingToken);
    }

    private async Task ProcessBatchAsync(List<ConsumeResult<string, string>> batch, CancellationToken cancellationToken)
    {
        var items = new List<BatchItem>(batch.Count);
        foreach (var result in batch)
        {
            var item = new BatchItem(result);
            PrepareBatchItem(item);
            items.Add(item);
        }

        // Батчевый поиск aggregateId: один connection/transaction/NpgsqlBatch на весь батч.
        var lookupItems = new List<BatchItem>();
        var lookupRequests = new List<RelationsLookupRequest>();
        foreach (var item in items)
        {
            if (!item.NeedsLookup)
                continue;

            lookupItems.Add(item);
            lookupRequests.Add(new RelationsLookupRequest(item.Message!.Entity, item.CurrentRow!));
        }

        if (lookupRequests.Count > 0)
        {
            IReadOnlyList<object?> foundIds;
            try
            {
                foundIds = await _relationsLookup.LookupIdsAsync(lookupRequests, _aggregateIdColumn, cancellationToken);
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                throw;
            }
            catch (Exception ex)
            {
                _logger.LogError(ex,
                    "Batch lookup failed for {Count} messages; rewinding batch without commit",
                    lookupRequests.Count);
                RewindUnprocessed(items, 0);
                await DelayAfterBatchFailureAsync(cancellationToken);
                return;
            }

            if (foundIds == null || foundIds.Count != lookupRequests.Count)
            {
                _logger.LogError(
                    "Batch lookup returned {Actual} results for {Expected} requests; rewinding batch without commit",
                    foundIds?.Count ?? 0, lookupRequests.Count);
                RewindUnprocessed(items, 0);
                await DelayAfterBatchFailureAsync(cancellationToken);
                return;
            }

            for (var i = 0; i < lookupItems.Count; i++)
                lookupItems[i].AggregateId = foundIds[i];
        }

        var handledCount = 0;
        for (var i = 0; i < items.Count; i++)
        {
            var item = items[i];
            var itemStartedAt = Stopwatch.GetTimestamp();
            string outcome;
            try
            {
                outcome = await ProcessBatchItemAsync(item, cancellationToken);
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                // При остановке коммитим уже успешно обработанный префикс батча.
                CommitBatchSafely(items, handledCount);
                throw;
            }
            catch (Exception ex)
            {
                _logger.LogError(ex,
                    "Failed to handle message in batch: topic={Topic}, partition={Partition}, offset={Offset}, key={Key}",
                    item.Result.Topic, item.Result.Partition.Value, item.Result.Offset.Value, item.Result.Message.Key);

                _metrics.RecordMessageProcessed(
                    item.Result.Topic,
                    CdcMetrics.OutcomeError,
                    Stopwatch.GetElapsedTime(itemStartedAt).TotalSeconds);

                // Коммитим только успешный префикс; упавшее и последующие сообщения
                // возвращаем consumer'у для повторного чтения.
                CommitBatchSafely(items, handledCount);
                RewindUnprocessed(items, i);
                await DelayAfterBatchFailureAsync(cancellationToken);
                return;
            }

            handledCount = i + 1;
            _metrics.RecordMessageProcessed(
                item.Result.Topic,
                outcome,
                Stopwatch.GetElapsedTime(itemStartedAt).TotalSeconds);
        }

        CommitBatchSafely(items, handledCount);
    }

    /// <summary>
    /// Разбирает сообщение батча до SQL-lookup: десериализация, проверка конфигурации и строки.
    /// Терминальные исходы (DLQ за десериализацию, skipped) сохраняются в <see cref="BatchItem"/>.
    /// </summary>
    private void PrepareBatchItem(BatchItem item)
    {
        var result = item.Result;
        var message = result.Message;

        try
        {
            var parsed = ParsePayload(message.Value);
            if (parsed == null)
            {
                _logger.LogWarning(
                    "Failed to deserialize CDC message: topic={Topic}, partition={Partition}, offset={Offset}",
                    result.Topic, result.Partition.Value, result.Offset.Value);
                item.Outcome = CdcMetrics.OutcomeDlq;
                item.DlqError = "Failed to deserialize CDC message";
                item.DlqReason = CdcMetrics.DlqReasonDeserialization;
                return;
            }

            var cdcMessage = parsed.Value.Message;

            if (!_relationsLookup.IsConfigured(cdcMessage.Entity))
            {
                _logger.LogDebug(
                    "Skipping entity not configured in relations: entity={Entity}, op={Op}",
                    cdcMessage.Entity, cdcMessage.Op);
                item.Outcome = CdcMetrics.OutcomeSkipped;
                return;
            }

            // Находим целевую строку: After для INSERT/UPDATE, Before/Key для DELETE
            var currentRow = cdcMessage.After ?? cdcMessage.Before ?? cdcMessage.Key;
            if (currentRow == null || currentRow.Count == 0)
            {
                _logger.LogWarning("No row data in CDC message for entity={Entity}, op={Op}",
                    cdcMessage.Entity, cdcMessage.Op);
                item.Outcome = CdcMetrics.OutcomeSkipped;
                return;
            }

            item.Message = cdcMessage;
            item.CurrentRow = currentRow;
            item.AggregateId = parsed.Value.AggregateId;
            item.AggregateType = parsed.Value.AggregateType;
            // Если ID агрегата уже пришёл в конверте prime.synced — lookup не нужен.
            item.NeedsLookup = item.AggregateId == null;
        }
        catch (JsonException ex)
        {
            _logger.LogError(ex,
                "Failed to deserialize CDC message: topic={Topic}, partition={Partition}, offset={Offset}",
                result.Topic, result.Partition.Value, result.Offset.Value);
            item.Outcome = CdcMetrics.OutcomeDlq;
            item.DlqError = $"Deserialization failed: {ex.Message}";
            item.DlqReason = CdcMetrics.DlqReasonDeserialization;
        }
        catch (Exception ex)
        {
            _logger.LogError(ex,
                "Failed to process message: topic={Topic}, partition={Partition}, offset={Offset}, key={Key}",
                result.Topic, result.Partition.Value, result.Offset.Value, message.Key);
            item.Outcome = CdcMetrics.OutcomeDlq;
            item.DlqError = ex.Message;
            item.DlqReason = CdcMetrics.DlqReasonProcessing;
        }
    }

    /// <summary>
    /// Обрабатывает один элемент батча: отправляет в DLQ (терминальные исходы / ошибки)
    /// или публикует событие агрегата.
    /// </summary>
    private async Task<string> ProcessBatchItemAsync(BatchItem item, CancellationToken cancellationToken)
    {
        // Outcome задан только для терминальных исходов этапа подготовки (DLQ/skipped).
        // Успешно подготовленный элемент (в т.ч. с готовым aggregateId из конверта,
        // для которого lookup не требовался) имеет Outcome == null и должен быть опубликован.
        if (item.Outcome != null)
        {
            if (item.Outcome == CdcMetrics.OutcomeDlq)
            {
                await PublishToDlqAsync(
                    item.Result,
                    item.DlqError ?? "Failed to process message",
                    item.DlqReason ?? CdcMetrics.DlqReasonProcessing,
                    cancellationToken);
            }

            return item.Outcome;
        }

        var normalizedId = NormalizeAggregateId(item.AggregateId);
        if (normalizedId == null)
        {
            _logger.LogWarning(
                "No {IdColumn} found for entity={Entity}, sending to DLQ",
                _aggregateIdColumn, item.Message!.Entity);
            await PublishToDlqAsync(
                item.Result,
                $"No {_aggregateIdColumn} found for entity={item.Message!.Entity}",
                CdcMetrics.DlqReasonMissingAggregateId,
                cancellationToken);
            return CdcMetrics.OutcomeDlq;
        }

        try
        {
            // Публикуем событие агрегата
            var aggregateEvent = new AggregateEvent
            {
                AggregateType = string.IsNullOrWhiteSpace(item.AggregateType) ? _aggregateType : item.AggregateType!,
                AggregateId = normalizedId,
                EventType = item.Message!.Op,
                SourceEntity = item.Message.Entity,
                SourceOp = item.Message.Op,
                Data = item.CurrentRow!.ToDictionary(kvp => kvp.Key, kvp => kvp.Value?.Value),
                TsMs = item.Message.TsMs
            };

            await _eventPublisher.PublishAsync(aggregateEvent, cancellationToken);
            return CdcMetrics.OutcomeProcessed;
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            _logger.LogError(ex,
                "Failed to process message: topic={Topic}, partition={Partition}, offset={Offset}, key={Key}",
                item.Result.Topic, item.Result.Partition.Value, item.Result.Offset.Value, item.Result.Message.Key);
            await PublishToDlqAsync(item.Result, ex.Message, CdcMetrics.DlqReasonProcessing, cancellationToken);
            return CdcMetrics.OutcomeDlq;
        }
    }

    private async Task<string> ProcessMessageAsync(ConsumeResult<string, string> result, CancellationToken cancellationToken)
    {
        var message = result.Message;

        try
        {
            var parsed = ParsePayload(message.Value);
            if (parsed == null)
            {
                _logger.LogWarning(
                    "Failed to deserialize CDC message: topic={Topic}, partition={Partition}, offset={Offset}",
                    result.Topic, result.Partition.Value, result.Offset.Value);
                await PublishToDlqAsync(result, "Failed to deserialize CDC message", CdcMetrics.DlqReasonDeserialization, cancellationToken);
                return CdcMetrics.OutcomeDlq;
            }

            var cdcMessage = parsed.Value.Message;

            if (!_relationsLookup.IsConfigured(cdcMessage.Entity))
            {
                _logger.LogDebug(
                    "Skipping entity not configured in relations: entity={Entity}, op={Op}",
                    cdcMessage.Entity, cdcMessage.Op);
                return CdcMetrics.OutcomeSkipped;
            }

            // Находим целевую строку: After для INSERT/UPDATE, Before/Key для DELETE
            var currentRow = cdcMessage.After ?? cdcMessage.Before ?? cdcMessage.Key;
            if (currentRow == null || currentRow.Count == 0)
            {
                _logger.LogWarning("No row data in CDC message for entity={Entity}, op={Op}",
                    cdcMessage.Entity, cdcMessage.Op);
                return CdcMetrics.OutcomeSkipped;
            }

            // Для конверта prime.synced ID агрегата уже найден в sink до изменения строки;
            // для сырого CDC-сообщения ищем его через relations lookup.
            var aggregateId = parsed.Value.AggregateId
                              ?? await _relationsLookup.LookupIdAsync(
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
                AggregateType = string.IsNullOrWhiteSpace(parsed.Value.AggregateType)
                    ? _aggregateType
                    : parsed.Value.AggregateType!,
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
    /// Коммитит одним вызовом последние успешно обработанные offset'ы по каждой партиции
    /// (offset + 1 — следующий offset для чтения). Коммитится только префикс батча.
    /// </summary>
    private void CommitBatchSafely(IReadOnlyList<BatchItem> items, int handledCount)
    {
        if (handledCount <= 0)
            return;

        var lastOffsets = new Dictionary<TopicPartition, Offset>();
        for (var i = 0; i < handledCount; i++)
        {
            var result = items[i].Result;
            lastOffsets[result.TopicPartition] = result.Offset;
        }

        var offsetsToCommit = new List<TopicPartitionOffset>(lastOffsets.Count);
        foreach (var (topicPartition, offset) in lastOffsets)
            offsetsToCommit.Add(new TopicPartitionOffset(topicPartition, new Offset(offset.Value + 1)));

        try
        {
            _consumer.Commit(offsetsToCommit);
        }
        catch (KafkaException ex)
        {
            _metrics.RecordConsumeError(CdcMetrics.ConsumeErrorTypeCommit);
            _logger.LogError(ex,
                "Failed to commit batch offsets: count={Count}, partitions={Partitions}",
                offsetsToCommit.Count,
                string.Join(", ", offsetsToCommit.Select(o => $"{o.Topic}[{o.Partition.Value}]@{o.Offset.Value}")));
        }
    }

    /// <summary>
    /// Возвращает позицию consumer'а по каждой партиции к первому необработанному сообщению,
    /// чтобы упавшее и последующие сообщения батча были перечитаны и не потерялись.
    /// </summary>
    private void RewindUnprocessed(IReadOnlyList<BatchItem> items, int startIndex)
    {
        var firstOffsets = new Dictionary<TopicPartition, Offset>();
        for (var i = startIndex; i < items.Count; i++)
        {
            var result = items[i].Result;
            var topicPartition = result.TopicPartition;
            if (!firstOffsets.TryGetValue(topicPartition, out var existing) || result.Offset.Value < existing.Value)
                firstOffsets[topicPartition] = result.Offset;
        }

        foreach (var (topicPartition, offset) in firstOffsets)
        {
            try
            {
                _consumer.Seek(new TopicPartitionOffset(topicPartition, offset));
            }
            catch (KafkaException ex)
            {
                _metrics.RecordConsumeError(CdcMetrics.ConsumeErrorTypeKafka);
                _logger.LogError(ex,
                    "Failed to rewind partition to unprocessed offset: topic={Topic}, partition={Partition}, offset={Offset}; stopping to avoid message loss",
                    topicPartition.Topic, topicPartition.Partition.Value, offset.Value);
                // Не можем гарантировать повторное чтение — останавливаем сервис,
                // при перезапуске сообщения будут прочитаны с закоммиченного offset'а.
                throw;
            }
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

    private static Task DelayAfterBatchFailureAsync(CancellationToken cancellationToken)
        => Task.Delay(BatchFailureBackoff, cancellationToken);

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

    /// <summary>
    /// Элемент батча: результат Kafka и промежуточное состояние обработки.
    /// </summary>
    private sealed class BatchItem
    {
        public BatchItem(ConsumeResult<string, string> result)
        {
            Result = result;
        }

        public ConsumeResult<string, string> Result { get; }

        public CdcMessage? Message { get; set; }

        public Dictionary<string, CdcField>? CurrentRow { get; set; }

        public bool NeedsLookup { get; set; }

        public object? AggregateId { get; set; }

        public string? AggregateType { get; set; }

        public string? Outcome { get; set; }

        public string? DlqError { get; set; }

        public string? DlqReason { get; set; }
    }

    /// <summary>
    /// Разобранное сообщение входа: либо сырое CDC-сообщение из <c>prime.cdc</c>,
    /// либо конверт <see cref="SyncedCdcEnvelope"/> из <c>prime.synced</c>.
    /// </summary>
    private readonly record struct ParsedPayload(CdcMessage Message, object? AggregateId, string? AggregateType);

    /// <summary>
    /// Разбирает входящий JSON: конверт <see cref="SyncedCdcEnvelope"/> (есть свойство <c>cdc</c>)
    /// или сырое <see cref="CdcMessage"/>. Возвращает null, если JSON пуст.
    /// </summary>
    private static ParsedPayload? ParsePayload(string json)
    {
        using var document = JsonDocument.Parse(json);
        var root = document.RootElement;
        if (root.ValueKind == JsonValueKind.Object && root.TryGetProperty("cdc", out _))
        {
            var envelope = JsonSerializer.Deserialize<SyncedCdcEnvelope>(json, JsonOptions);
            if (envelope?.Cdc == null)
                return null;

            return new ParsedPayload(
                envelope.Cdc,
                envelope.AggregateId,
                string.IsNullOrWhiteSpace(envelope.AggregateType) ? null : envelope.AggregateType);
        }

        var cdcMessage = JsonSerializer.Deserialize<CdcMessage>(json, JsonOptions);
        return cdcMessage == null ? null : new ParsedPayload(cdcMessage, null, null);
    }
}
