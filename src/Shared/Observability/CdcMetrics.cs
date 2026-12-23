using Prometheus;

namespace Shared.Observability;

/// <summary>
/// Набор Prometheus-метрик CDC-пайплайна.
/// Экземпляр создаётся один раз на сервис (DI singleton) с именем сервиса, которое попадает в label <c>service</c>.
/// Определения метрик регистрируются в стандартном реестре prometheus-net один раз на процесс.
/// </summary>
public sealed class CdcMetrics
{
    /// <summary>Итог обработки сообщения: сообщение успешно обработано.</summary>
    public const string OutcomeProcessed = "processed";

    /// <summary>Итог обработки сообщения: сообщение отправлено в DLQ.</summary>
    public const string OutcomeDlq = "dlq";

    /// <summary>Итог обработки сообщения: сообщение намеренно пропущено (например, нет данных строки).</summary>
    public const string OutcomeSkipped = "skipped";

    /// <summary>Итог обработки сообщения: ошибка обработки, offset не закоммичен.</summary>
    public const string OutcomeError = "error";

    /// <summary>Причина DLQ: не удалось десериализовать сообщение.</summary>
    public const string DlqReasonDeserialization = "deserialization";

    /// <summary>Причина DLQ: ошибка записи в целевую БД.</summary>
    public const string DlqReasonDbWrite = "db_write";

    /// <summary>Причина DLQ: ошибка обработки сообщения (общая).</summary>
    public const string DlqReasonProcessing = "processing";

    /// <summary>Причина DLQ: не найден ID агрегата для события.</summary>
    public const string DlqReasonMissingAggregateId = "missing_aggregate_id";

    /// <summary>Тип ошибки consumer'а: <see cref="Confluent.Kafka.ConsumeException"/>.</summary>
    public const string ConsumeErrorTypeConsume = "consume";

    /// <summary>Тип ошибки consumer'а: <see cref="Confluent.Kafka.KafkaException"/>.</summary>
    public const string ConsumeErrorTypeKafka = "kafka";

    /// <summary>Тип ошибки consumer'а: ошибка коммита offset.</summary>
    public const string ConsumeErrorTypeCommit = "commit";

    /// <summary>Причина пропуска WAL-изменения: для таблицы нет маппинга.</summary>
    public const string WalSkipReasonNoMapping = "no_mapping";

    /// <summary>Причина пропуска WAL-изменения: relation ещё неизвестен (не получено RelationMessage).</summary>
    public const string WalSkipReasonUnknownRelation = "unknown_relation";

    /// <summary>Причина пропуска WAL-изменения: DELETE без данных ключа.</summary>
    public const string WalSkipReasonDeleteWithoutKey = "delete_without_key";

    /// <summary>Этап ошибки WAL-ридера: чтение потока репликации.</summary>
    public const string WalErrorStageReader = "reader";

    private const string UnknownLabel = "unknown";

    private static readonly Counter ConsumerMessagesTotal = Metrics.CreateCounter(
        "cdc_consumer_messages_total",
        "Сообщения Kafka, обработанные consumer'ом, по итогу обработки (outcome: processed, dlq, skipped, error).",
        new CounterConfiguration { LabelNames = new[] { "service", "topic", "outcome" } });

    private static readonly Histogram MessageProcessingSeconds = Metrics.CreateHistogram(
        "cdc_message_processing_seconds",
        "Время обработки одного сообщения Kafka (от получения до коммита offset), секунды.",
        new HistogramConfiguration
        {
            LabelNames = new[] { "service", "topic" },
            Buckets = Histogram.ExponentialBuckets(0.001, 2, 14)
        });

    private static readonly Counter DlqPublishedTotal = Metrics.CreateCounter(
        "cdc_dlq_published_total",
        "Сообщения, успешно отправленные в DLQ (с причиной).",
        new CounterConfiguration { LabelNames = new[] { "service", "reason" } });

    private static readonly Counter DlqPublishErrorsTotal = Metrics.CreateCounter(
        "cdc_dlq_publish_errors_total",
        "Ошибки публикации сообщений в DLQ.",
        new CounterConfiguration { LabelNames = new[] { "service", "dlq_topic" } });

    private static readonly Counter KafkaConsumeErrorsTotal = Metrics.CreateCounter(
        "cdc_kafka_consume_errors_total",
        "Ошибки чтения/коммита Kafka у consumer'а (type: consume, kafka, commit).",
        new CounterConfiguration { LabelNames = new[] { "service", "type" } });

    private static readonly Counter KafkaPublishErrorsTotal = Metrics.CreateCounter(
        "cdc_kafka_publish_errors_total",
        "Ошибки публикации сообщений в Kafka.",
        new CounterConfiguration { LabelNames = new[] { "service", "topic" } });

    private static readonly Counter SinkWritesTotal = Metrics.CreateCounter(
        "cdc_sink_writes_total",
        "Записи CDC-событий в Integration DB (result: ok, skipped, error).",
        new CounterConfiguration { LabelNames = new[] { "service", "entity", "op", "result" } });

    private static readonly Histogram SinkWriteSeconds = Metrics.CreateHistogram(
        "cdc_sink_write_seconds",
        "Время записи CDC-события в Integration DB, секунды.",
        new HistogramConfiguration
        {
            LabelNames = new[] { "service", "entity", "op" },
            Buckets = Histogram.ExponentialBuckets(0.001, 2, 14)
        });

    private static readonly Counter EventsPublishedTotal = Metrics.CreateCounter(
        "cdc_events_published_total",
        "Опубликованные события агрегатов.",
        new CounterConfiguration { LabelNames = new[] { "service", "aggregate_type", "event_type" } });

    private static readonly Counter WalEventsTotal = Metrics.CreateCounter(
        "cdc_wal_events_total",
        "CDC-сообщения, опубликованные из WAL в Kafka.",
        new CounterConfiguration { LabelNames = new[] { "service", "op", "topic" } });

    private static readonly Counter WalSkippedTotal = Metrics.CreateCounter(
        "cdc_wal_skipped_total",
        "Изменения WAL, пропущенные без публикации (reason: no_mapping, unknown_relation, delete_without_key).",
        new CounterConfiguration { LabelNames = new[] { "service", "reason", "table" } });

    private static readonly Counter WalErrorsTotal = Metrics.CreateCounter(
        "cdc_wal_errors_total",
        "Ошибки чтения WAL / hosted-сервиса PrimeCdcRouter.",
        new CounterConfiguration { LabelNames = new[] { "service", "stage" } });

    private static readonly Histogram KafkaPublishSeconds = Metrics.CreateHistogram(
        "cdc_kafka_publish_seconds",
        "Время публикации сообщения в Kafka, секунды.",
        new HistogramConfiguration
        {
            LabelNames = new[] { "service", "topic" },
            Buckets = Histogram.ExponentialBuckets(0.001, 2, 14)
        });

    private static readonly Counter OutboxEnqueuedTotal = Metrics.CreateCounter(
        "cdc_outbox_enqueued_total",
        "Записи outbox, созданные в одной транзакции с применением CDC-изменения в Integration DB.",
        new CounterConfiguration { LabelNames = new[] { "service", "entity", "op" } });

    private static readonly Counter OutboxPublishedTotal = Metrics.CreateCounter(
        "cdc_outbox_published_total",
        "Записи outbox, успешно опубликованные в Kafka.",
        new CounterConfiguration { LabelNames = new[] { "service", "aggregate_type", "event_type" } });

    private static readonly Counter OutboxFailedTotal = Metrics.CreateCounter(
        "cdc_outbox_failed_total",
        "Неудачные попытки публикации записи outbox (dead: true — попытки исчерпаны).",
        new CounterConfiguration { LabelNames = new[] { "service", "dead" } });

    private static readonly Gauge OutboxPendingGauge = Metrics.CreateGauge(
        "cdc_outbox_pending",
        "Количество записей outbox, ожидающих публикации (processed_at IS NULL AND dead_at IS NULL).",
        new GaugeConfiguration { LabelNames = new[] { "service" } });

    private static readonly Gauge OutboxDeadGauge = Metrics.CreateGauge(
        "cdc_outbox_dead",
        "Количество записей outbox, исчерпавших попытки публикации (dead_at IS NOT NULL).",
        new GaugeConfiguration { LabelNames = new[] { "service" } });

    /// <summary>
    /// Создаёт набор метрик для сервиса.
    /// </summary>
    /// <param name="serviceName">Имя сервиса для label <c>service</c> (например, <c>kafka-db-sink-router</c>).</param>
    /// <exception cref="ArgumentException">Имя сервиса пустое или состоит из пробелов.</exception>
    public CdcMetrics(string serviceName)
    {
        if (string.IsNullOrWhiteSpace(serviceName))
            throw new ArgumentException("Service name must not be empty", nameof(serviceName));

        ServiceName = serviceName.Trim();
    }

    /// <summary>
    /// Имя сервиса, которое используется в label <c>service</c>.
    /// </summary>
    public string ServiceName { get; }

    /// <summary>
    /// Приводит операцию CDC к ограниченному набору значений label: <c>INSERT</c>, <c>UPDATE</c>, <c>DELETE</c> или <c>UNKNOWN</c>.
    /// </summary>
    /// <param name="op">Операция из CDC-сообщения.</param>
    /// <returns>Нормализованное значение для label <c>op</c>.</returns>
    public static string NormalizeOp(string? op) => op?.Trim().ToUpperInvariant() switch
    {
        "INSERT" => "INSERT",
        "UPDATE" => "UPDATE",
        "DELETE" => "DELETE",
        _ => "UNKNOWN"
    };

    /// <summary>
    /// Учитывает итог обработки одного сообщения Kafka и время обработки.
    /// </summary>
    /// <param name="topic">Входной топик.</param>
    /// <param name="outcome">Итог обработки (одна из констант <c>Outcome*</c>).</param>
    /// <param name="durationSeconds">Время обработки в секундах.</param>
    public void RecordMessageProcessed(string? topic, string? outcome, double durationSeconds)
    {
        var topicLabel = Label(topic);
        ConsumerMessagesTotal.WithLabels(ServiceName, topicLabel, Label(outcome)).Inc();
        MessageProcessingSeconds.WithLabels(ServiceName, topicLabel).Observe(ClampDuration(durationSeconds));
    }

    /// <summary>
    /// Учитывает сообщение, успешно отправленное в DLQ.
    /// </summary>
    /// <param name="reason">Причина отправки в DLQ (одна из констант <c>DlqReason*</c>).</param>
    public void RecordDlqPublished(string? reason)
        => DlqPublishedTotal.WithLabels(ServiceName, Label(reason)).Inc();

    /// <summary>
    /// Учитывает ошибку публикации сообщения в DLQ.
    /// </summary>
    /// <param name="dlqTopic">DLQ-топик.</param>
    public void RecordDlqPublishFailed(string? dlqTopic)
        => DlqPublishErrorsTotal.WithLabels(ServiceName, Label(dlqTopic)).Inc();

    /// <summary>
    /// Учитывает ошибку чтения или коммита Kafka у consumer'а.
    /// </summary>
    /// <param name="type">Тип ошибки (одна из констант <c>ConsumeErrorType*</c>).</param>
    public void RecordConsumeError(string? type)
        => KafkaConsumeErrorsTotal.WithLabels(ServiceName, Label(type)).Inc();

    /// <summary>
    /// Учитывает ошибку публикации сообщения в Kafka.
    /// </summary>
    /// <param name="topic">Топик назначения.</param>
    public void RecordPublishFailed(string? topic)
        => KafkaPublishErrorsTotal.WithLabels(ServiceName, Label(topic)).Inc();

    /// <summary>
    /// Учитывает успешную запись CDC-события в Integration DB и её длительность.
    /// </summary>
    /// <param name="entity">Сущность в формате <c>product.entity</c>.</param>
    /// <param name="op">Операция CDC.</param>
    /// <param name="durationSeconds">Длительность записи в секундах.</param>
    public void RecordSinkWriteSucceeded(string? entity, string? op, double durationSeconds)
    {
        var entityLabel = Label(entity);
        var opLabel = NormalizeOp(op);
        SinkWritesTotal.WithLabels(ServiceName, entityLabel, opLabel, "ok").Inc();
        SinkWriteSeconds.WithLabels(ServiceName, entityLabel, opLabel).Observe(ClampDuration(durationSeconds));
    }

    /// <summary>
    /// Учитывает пропуск записи CDC-события (нет данных строки или неизвестная операция).
    /// </summary>
    /// <param name="entity">Сущность в формате <c>product.entity</c>.</param>
    /// <param name="op">Операция CDC.</param>
    public void RecordSinkWriteSkipped(string? entity, string? op)
        => SinkWritesTotal.WithLabels(ServiceName, Label(entity), NormalizeOp(op), "skipped").Inc();

    /// <summary>
    /// Учитывает ошибку записи CDC-события в Integration DB и её длительность.
    /// </summary>
    /// <param name="entity">Сущность в формате <c>product.entity</c>.</param>
    /// <param name="op">Операция CDC.</param>
    /// <param name="durationSeconds">Длительность попытки записи в секундах.</param>
    public void RecordSinkWriteFailed(string? entity, string? op, double durationSeconds)
    {
        var entityLabel = Label(entity);
        var opLabel = NormalizeOp(op);
        SinkWritesTotal.WithLabels(ServiceName, entityLabel, opLabel, "error").Inc();
        SinkWriteSeconds.WithLabels(ServiceName, entityLabel, opLabel).Observe(ClampDuration(durationSeconds));
    }

    /// <summary>
    /// Учитывает опубликованное событие агрегата и длительность публикации.
    /// </summary>
    /// <param name="topic">Выходной топик.</param>
    /// <param name="aggregateType">Тип агрегата.</param>
    /// <param name="eventType">Тип события.</param>
    /// <param name="durationSeconds">Длительность публикации в секундах.</param>
    public void RecordEventPublished(string? topic, string? aggregateType, string? eventType, double durationSeconds)
    {
        var topicLabel = Label(topic);
        EventsPublishedTotal.WithLabels(ServiceName, Label(aggregateType), NormalizeOp(eventType)).Inc();
        KafkaPublishSeconds.WithLabels(ServiceName, topicLabel).Observe(ClampDuration(durationSeconds));
    }

    /// <summary>
    /// Учитывает CDC-сообщение, опубликованное из WAL в Kafka, и длительность публикации.
    /// </summary>
    /// <param name="op">Операция CDC.</param>
    /// <param name="topic">Топик назначения.</param>
    /// <param name="durationSeconds">Длительность публикации в секундах.</param>
    public void RecordWalEvent(string? op, string? topic, double durationSeconds)
    {
        var topicLabel = Label(topic);
        WalEventsTotal.WithLabels(ServiceName, NormalizeOp(op), topicLabel).Inc();
        KafkaPublishSeconds.WithLabels(ServiceName, topicLabel).Observe(ClampDuration(durationSeconds));
    }

    /// <summary>
    /// Учитывает изменение WAL, пропущенное без публикации в Kafka.
    /// </summary>
    /// <param name="reason">Причина пропуска (одна из констант <c>WalSkipReason*</c>).</param>
    /// <param name="table">Таблица в формате <c>schema.table</c> (если известна).</param>
    public void RecordWalSkipped(string? reason, string? table)
        => WalSkippedTotal.WithLabels(ServiceName, Label(reason), Label(table)).Inc();

    /// <summary>
    /// Учитывает ошибку WAL-ридера.
    /// </summary>
    /// <param name="stage">Этап ошибки (одна из констант <c>WalErrorStage*</c>).</param>
    public void RecordWalError(string? stage)
        => WalErrorsTotal.WithLabels(ServiceName, Label(stage)).Inc();

    /// <summary>
    /// Учитывает запись outbox, созданную вместе с применением CDC-изменения.
    /// </summary>
    /// <param name="entity">Сущность в формате <c>product.entity</c>.</param>
    /// <param name="op">Операция CDC.</param>
    public void RecordOutboxEnqueued(string? entity, string? op)
        => OutboxEnqueuedTotal.WithLabels(ServiceName, Label(entity), NormalizeOp(op)).Inc();

    /// <summary>
    /// Учитывает успешную публикацию записи outbox в Kafka и её длительность.
    /// </summary>
    /// <param name="topic">Топик назначения.</param>
    /// <param name="aggregateType">Тип агрегата.</param>
    /// <param name="eventType">Тип события.</param>
    /// <param name="durationSeconds">Длительность публикации в секундах.</param>
    public void RecordOutboxPublished(string? topic, string? aggregateType, string? eventType, double durationSeconds)
    {
        OutboxPublishedTotal.WithLabels(ServiceName, Label(aggregateType), NormalizeOp(eventType)).Inc();
        KafkaPublishSeconds.WithLabels(ServiceName, Label(topic)).Observe(ClampDuration(durationSeconds));
    }

    /// <summary>
    /// Учитывает неудачную попытку публикации записи outbox.
    /// </summary>
    /// <param name="dead">true — попытки исчерпаны, запись помечена dead.</param>
    public void RecordOutboxFailed(bool dead)
        => OutboxFailedTotal.WithLabels(ServiceName, dead ? "true" : "false").Inc();

    /// <summary>
    /// Обновляет gauge'и состояния outbox.
    /// </summary>
    /// <param name="pending">Записей, ожидающих публикации.</param>
    /// <param name="dead">Записей, исчерпавших попытки.</param>
    public void SetOutboxCounts(long pending, long dead)
    {
        OutboxPendingGauge.WithLabels(ServiceName).Set(Math.Max(0, pending));
        OutboxDeadGauge.WithLabels(ServiceName).Set(Math.Max(0, dead));
    }

    private static string Label(string? value)
        => string.IsNullOrWhiteSpace(value) ? UnknownLabel : value.Trim();

    private static double ClampDuration(double durationSeconds)
        => double.IsFinite(durationSeconds) && durationSeconds > 0 ? durationSeconds : 0;
}
