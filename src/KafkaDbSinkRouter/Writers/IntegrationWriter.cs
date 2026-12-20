using KafkaDbSinkRouter.Repositories;
using Shared;

namespace KafkaDbSinkRouter.Writers;

/// <summary>
/// Пишет CDC-события в Integration Database (MSSQL) с идемпотентностью.
/// </summary>
public class IntegrationWriter
{
    private readonly IIntegrationRepository _repository;
    private readonly ILogger<IntegrationWriter> _logger;

    /// <summary>
    /// Создаёт писатель CDC-событий.
    /// </summary>
    /// <param name="repository">Репозиторий IntegrationDB.</param>
    /// <param name="logger">Логгер.</param>
    public IntegrationWriter(IIntegrationRepository repository, ILogger<IntegrationWriter> logger)
    {
        _repository = repository;
        _logger = logger;
    }

    /// <summary>
    /// Применяет CDC-событие к IntegrationDB.
    /// Идемпотентность: INSERT через WHERE NOT EXISTS, UPDATE с fallback на INSERT, DELETE идемпотентен.
    /// Сообщения с неизвестной операцией или пустыми данными пропускаются без логирования "synced".
    /// </summary>
    /// <param name="message">CDC-сообщение.</param>
    /// <param name="cancellationToken">Токен отмены.</param>
    public async Task WriteAsync(CdcMessage message, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(message);

        try
        {
            switch (message.Op?.ToUpperInvariant())
            {
                case "INSERT":
                    var insertData = message.After ?? message.Before;
                    if (insertData == null || insertData.Count == 0)
                    {
                        _logger.LogWarning(
                            "Skipping INSERT for {Product}.{Entity}: no row data in CDC message",
                            message.Product, message.Entity);
                        return;
                    }
                    await _repository.InsertAsync(message.Product, message.Entity, insertData, message.Key, cancellationToken);
                    break;

                case "UPDATE":
                    var updateData = message.After ?? message.Before;
                    if (updateData == null || updateData.Count == 0)
                    {
                        _logger.LogWarning(
                            "Skipping UPDATE for {Product}.{Entity}: no row data in CDC message",
                            message.Product, message.Entity);
                        return;
                    }
                    await _repository.UpdateAsync(message.Product, message.Entity, updateData, message.Key, cancellationToken);
                    break;

                case "DELETE":
                    await _repository.DeleteAsync(message.Product, message.Entity, message.Key, cancellationToken);
                    break;

                default:
                    _logger.LogWarning("Unknown operation: {Op}", message.Op);
                    return;
            }

            LogSync(message);
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "Failed to write CDC message: {Entity}, op={Op}", message.Entity, message.Op);
            throw;
        }
    }

    private void LogSync(CdcMessage message)
    {
        var entityKey = string.Join(",", message.Key.Select(kvp => $"{kvp.Key}={kvp.Value?.Value}"));

        _logger.LogInformation(
            "CDC synced: product={Product} entity={Entity} key={EntityKey} op={Op}",
            message.Product,
            message.Entity,
            entityKey,
            message.Op);
    }
}
