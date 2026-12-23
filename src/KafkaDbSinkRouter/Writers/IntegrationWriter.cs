using System.Diagnostics;
using System.Text.Encodings.Web;
using System.Text.Json;
using KafkaDbSinkRouter.Outbox;
using KafkaDbSinkRouter.Repositories;
using Shared;
using Shared.Observability;

namespace KafkaDbSinkRouter.Writers;

/// <summary>
/// Пишет CDC-события в Integration Database (MSSQL) с идемпотентностью.
/// </summary>
public class IntegrationWriter
{
    private static readonly JsonSerializerOptions LogJsonOptions = new()
    {
        WriteIndented = false,
        Encoder = JavaScriptEncoder.UnsafeRelaxedJsonEscaping
    };

    private readonly IIntegrationRepository _repository;
    private readonly ILogger<IntegrationWriter> _logger;
    private readonly CdcMetrics _metrics;

    /// <summary>
    /// Создаёт писатель CDC-событий.
    /// </summary>
    /// <param name="repository">Репозиторий IntegrationDB.</param>
    /// <param name="logger">Логгер.</param>
    /// <param name="metrics">Метрики сервиса.</param>
    public IntegrationWriter(
        IIntegrationRepository repository,
        ILogger<IntegrationWriter> logger,
        CdcMetrics metrics)
    {
        _repository = repository;
        _logger = logger;
        _metrics = metrics ?? throw new ArgumentNullException(nameof(metrics));
    }

    /// <summary>
    /// Применяет CDC-событие к IntegrationDB.
    /// Идемпотентность: INSERT через WHERE NOT EXISTS, UPDATE с fallback на INSERT, DELETE идемпотентен.
    /// Сообщения с неизвестной операцией или пустыми данными пропускаются без логирования "synced".
    /// </summary>
    /// <param name="message">CDC-сообщение.</param>
    /// <param name="sourcePosition">Позиция сообщения в Kafka-источнике (для идемпотентности outbox).</param>
    /// <param name="cancellationToken">Токен отмены.</param>
    /// <returns><c>true</c> — событие записано в БД; <c>false</c> — событие пропущено (нет данных строки или неизвестная операция).</returns>
    public async Task<bool> WriteAsync(
        CdcMessage message,
        CdcSourcePosition? sourcePosition = null,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(message);

        var entityLabel = BuildEntityLabel(message);
        var opLabel = CdcMetrics.NormalizeOp(message.Op);
        var startedAt = Stopwatch.GetTimestamp();

        try
        {
            switch (message.Op?.ToUpperInvariant())
            {
                case "INSERT":
                    var insertData = message.After ?? message.Before;
                    if (insertData == null || insertData.Count == 0)
                    {
                        _metrics.RecordSinkWriteSkipped(entityLabel, opLabel);
                        _logger.LogWarning(
                            "Skipping INSERT for {Product}.{Entity}: no row data in CDC message",
                            message.Product, message.Entity);
                        return false;
                    }
                    break;

                case "UPDATE":
                    var updateData = message.After ?? message.Before;
                    if (updateData == null || updateData.Count == 0)
                    {
                        _metrics.RecordSinkWriteSkipped(entityLabel, opLabel);
                        _logger.LogWarning(
                            "Skipping UPDATE for {Product}.{Entity}: no row data in CDC message",
                            message.Product, message.Entity);
                        return false;
                    }
                    break;

                case "DELETE":
                    break;

                default:
                    _metrics.RecordSinkWriteSkipped(entityLabel, opLabel);
                    _logger.LogWarning("Unknown operation: {Op}", message.Op);
                    return false;
            }

            var result = await _repository.ApplyAsync(message, sourcePosition, cancellationToken);
            if (!result.Applied)
            {
                _metrics.RecordSinkWriteSkipped(entityLabel, opLabel);
                return false;
            }

            if (result.OutboxEnqueued)
                _metrics.RecordOutboxEnqueued(entityLabel, opLabel);

            _metrics.RecordSinkWriteSucceeded(entityLabel, opLabel, Stopwatch.GetElapsedTime(startedAt).TotalSeconds);
            LogSync(message);
            return true;
        }
        catch (Exception ex)
        {
            _metrics.RecordSinkWriteFailed(entityLabel, opLabel, Stopwatch.GetElapsedTime(startedAt).TotalSeconds);
            _logger.LogError(ex, "Failed to write CDC message: {Entity}, op={Op}", message.Entity, message.Op);
            throw;
        }
    }

    private static string BuildEntityLabel(CdcMessage message)
        => string.IsNullOrWhiteSpace(message.Product)
            ? message.Entity ?? string.Empty
            : $"{message.Product}.{message.Entity}";

    private void LogSync(CdcMessage message)
    {
        var entityKey = string.Join(",", message.Key.Select(kvp => $"{kvp.Key}={kvp.Value?.Value}"));

        _logger.LogInformation(
            "CDC synced: product={Product} entity={Entity} key={EntityKey} op={Op} before={Before} after={After}",
            message.Product,
            message.Entity,
            entityKey,
            message.Op,
            FormatRowForLog(message.Before),
            FormatRowForLog(message.After));
    }

    /// <summary>
    /// Форматирует строку CDC-полей (before/after) для лога: компактный JSON «колонка → значение».
    /// Отсутствующая строка (<c>null</c>) записывается как <c>null</c>.
    /// </summary>
    internal static string FormatRowForLog(Dictionary<string, CdcField>? row)
    {
        if (row == null)
            return "null";

        var values = new Dictionary<string, object?>(row.Count, StringComparer.Ordinal);
        foreach (var (column, field) in row)
            values[column] = field?.Value;

        return JsonSerializer.Serialize(values, LogJsonOptions);
    }
}
