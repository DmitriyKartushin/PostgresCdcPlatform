using KafkaDbSinkRouter.Outbox;
using Shared;

namespace KafkaDbSinkRouter.Repositories;

/// <summary>
/// Результат транзакционного применения CDC-сообщения к Integration DB.
/// </summary>
public sealed class ApplyResult
{
    /// <summary>
    /// Изменение применено к целевой таблице.
    /// </summary>
    public bool Applied { get; init; }

    /// <summary>
    /// В той же транзакции создана запись outbox.
    /// </summary>
    public bool OutboxEnqueued { get; init; }

    /// <summary>
    /// Найденный ID агрегата (null — не найден или outbox отключён).
    /// </summary>
    public object? AggregateId { get; init; }
}

/// <summary>
/// Репозиторий Integration DB.
/// </summary>
public interface IIntegrationRepository
{
    /// <summary>
    /// Применяет CDC-сообщение к Integration DB и в той же транзакции (если outbox включён)
    /// резолвит ID агрегата до изменения строки и пишет запись outbox.
    /// </summary>
    /// <param name="message">CDC-сообщение.</param>
    /// <param name="sourcePosition">Позиция сообщения в Kafka-источнике (null — outbox не пишется).</param>
    /// <param name="ct">Токен отмены.</param>
    Task<ApplyResult> ApplyAsync(CdcMessage message, CdcSourcePosition? sourcePosition, CancellationToken ct = default);

    Task InsertAsync(string schema, string tableName, Dictionary<string, CdcField> data, Dictionary<string, CdcField> key, CancellationToken ct = default);
    Task UpdateAsync(string schema, string tableName, Dictionary<string, CdcField> data, Dictionary<string, CdcField> key, CancellationToken ct = default);
    Task DeleteAsync(string schema, string tableName, Dictionary<string, CdcField> key, CancellationToken ct = default);
}
