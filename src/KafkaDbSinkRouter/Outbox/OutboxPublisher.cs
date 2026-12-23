using System.Diagnostics;
using Confluent.Kafka;
using KafkaDbSinkRouter.Config;
using Shared.Observability;

namespace KafkaDbSinkRouter.Outbox;

/// <summary>
/// Фоновый публикатор записей outbox в Kafka (топик <c>prime.synced</c>).
/// Читает неопубликованные записи из Integration DB и публикует их идемпотентным продюсером.
/// Гарантия порядка: запись outbox создаётся в одной транзакции с изменением Integration DB,
/// поэтому событие не может попасть в Kafka раньше, чем изменение применено к Integration DB.
/// </summary>
public sealed class OutboxPublisher : BackgroundService, IDisposable
{
    private readonly IOutboxStore _store;
    private readonly OutboxSettings _settings;
    private readonly IProducer<string, string> _producer;
    private readonly ILogger<OutboxPublisher> _logger;
    private readonly CdcMetrics _metrics;

    /// <summary>
    /// Создаёт публикатор outbox.
    /// </summary>
    /// <param name="store">Хранилище outbox в Integration DB.</param>
    /// <param name="settings">Настройки outbox.</param>
    /// <param name="bootstrapServers">Адреса брокеров Kafka.</param>
    /// <param name="logger">Логгер.</param>
    /// <param name="metrics">Метрики сервиса.</param>
    public OutboxPublisher(
        IOutboxStore store,
        OutboxSettings settings,
        string bootstrapServers,
        ILogger<OutboxPublisher> logger,
        CdcMetrics metrics)
        : this(
            store,
            settings,
            CreateProducer(bootstrapServers, logger),
            logger,
            metrics)
    {
    }

    internal OutboxPublisher(
        IOutboxStore store,
        OutboxSettings settings,
        IProducer<string, string> producer,
        ILogger<OutboxPublisher> logger,
        CdcMetrics metrics)
    {
        _store = store ?? throw new ArgumentNullException(nameof(store));
        _settings = settings ?? throw new ArgumentNullException(nameof(settings));
        _producer = producer ?? throw new ArgumentNullException(nameof(producer));
        _logger = logger ?? throw new ArgumentNullException(nameof(logger));
        _metrics = metrics ?? throw new ArgumentNullException(nameof(metrics));
    }

    private static IProducer<string, string> CreateProducer(
        string bootstrapServers,
        ILogger<OutboxPublisher> logger)
    {
        var config = new ProducerConfig
        {
            BootstrapServers = bootstrapServers,
            EnableIdempotence = true,
            Acks = Acks.All,
            MessageSendMaxRetries = 3,
            LingerMs = 5
        };

        return new ProducerBuilder<string, string>(config)
            .SetErrorHandler((_, e) => logger.LogError("Kafka producer error: {Reason}", e.Reason))
            .Build();
    }

    /// <summary>
    /// Забирает один батч записей outbox и публикует его. Возвращает число забранных записей.
    /// </summary>
    internal async Task<int> ProcessOnceAsync(CancellationToken ct)
    {
        var messages = await _store.ClaimAsync(_settings.BatchSize, _settings.MaxAttempts, ct);
        foreach (var message in messages)
            await PublishOneAsync(message, ct);

        return messages.Count;
    }

    /// <inheritdoc />
    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        _logger.LogInformation(
            "OutboxPublisher starting... Topic={Topic}, BatchSize={BatchSize}, MaxAttempts={MaxAttempts}",
            _settings.Topic, _settings.BatchSize, _settings.MaxAttempts);

        var pollInterval = TimeSpan.FromMilliseconds(Math.Max(50, _settings.PollIntervalMs));
        var countsEvery = 0;

        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                var claimed = await ProcessOnceAsync(stoppingToken);

                if (++countsEvery >= 10)
                {
                    countsEvery = 0;
                    var counts = await _store.GetCountsAsync(stoppingToken);
                    _metrics.SetOutboxCounts(counts.Pending, counts.Dead);
                }

                if (claimed == 0)
                    await Task.Delay(pollInterval, stoppingToken);
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
            {
                break;
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "OutboxPublisher iteration failed");
                try
                {
                    await Task.Delay(pollInterval, stoppingToken);
                }
                catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
                {
                    break;
                }
            }
        }

        _producer.Flush(TimeSpan.FromSeconds(5));
        _logger.LogInformation("OutboxPublisher stopped");
    }

    private async Task PublishOneAsync(OutboxMessage message, CancellationToken ct)
    {
        var startedAt = Stopwatch.GetTimestamp();
        try
        {
            await _producer.ProduceAsync(
                _settings.Topic,
                new Message<string, string>
                {
                    Key = string.IsNullOrEmpty(message.AggregateId) ? message.OutboxId.ToString() : message.AggregateId,
                    Value = message.Payload
                },
                ct);

            await _store.MarkProcessedAsync(message.OutboxId, ct);
            _metrics.RecordOutboxPublished(
                _settings.Topic,
                message.AggregateType,
                message.EventType,
                Stopwatch.GetElapsedTime(startedAt).TotalSeconds);

            _logger.LogDebug(
                "Outbox published: outboxId={OutboxId}, aggregateType={AggregateType}, aggregateId={AggregateId}, eventType={EventType}, attempts={Attempts}",
                message.OutboxId, message.AggregateType, message.AggregateId, message.EventType, message.Attempts);
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            var dead = message.Attempts >= _settings.MaxAttempts;
            _metrics.RecordOutboxFailed(dead);
            _logger.LogError(ex,
                "Failed to publish outbox record: outboxId={OutboxId}, attempts={Attempts}, maxAttempts={MaxAttempts}, dead={Dead}",
                message.OutboxId, message.Attempts, _settings.MaxAttempts, dead);

            try
            {
                await _store.MarkFailedAsync(
                    message.OutboxId, message.Attempts, _settings.MaxAttempts, ex.Message, CancellationToken.None);
            }
            catch (Exception storeEx)
            {
                _logger.LogError(storeEx,
                    "Failed to record outbox failure: outboxId={OutboxId}", message.OutboxId);
            }
        }
    }

    /// <inheritdoc />
    public override void Dispose()
    {
        _producer.Dispose();
        base.Dispose();
    }
}
