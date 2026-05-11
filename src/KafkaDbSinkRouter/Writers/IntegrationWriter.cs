using KafkaDbSinkRouter.Repositories;
using Serilog;
using Shared;
using ILogger = Serilog.ILogger;

namespace KafkaDbSinkRouter.Writers;

/// <summary>
/// Пишет CDC-события в Integration Database (MSSQL) с идемпотентностью.
/// </summary>
public class IntegrationWriter
{
    private readonly IIntegrationRepository _repository;
    private readonly ILogger<IntegrationWriter> _logger;

    public IntegrationWriter(IIntegrationRepository repository, ILogger<IntegrationWriter> logger)
    {
        _repository = repository;
        _logger = logger;
    }

    /// <summary>
    /// Применяет CDC-событие к IntegrationDB.
    /// Идемпотентность: MERGE для INSERT/UPDATE, DELETE для DELETE.
    /// </summary>
    public async Task WriteAsync(CdcMessage message, CancellationToken cancellationToken = default)
    {
        try
        {
            switch (message.Op.ToUpperInvariant())
            {
                case "INSERT":
                case "UPDATE":
                    await UpsertAsync(message, cancellationToken);
                    break;

                case "DELETE":
                    await DeleteAsync(message, cancellationToken);
                    break;

                default:
                    _logger.LogWarning("Unknown operation: {Op}", message.Op);
                    break;
            }
            
            LogSync(message);
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "Failed to write CDC message: {Entity}, op={Op}", message.Entity, message.Op);
            throw;
        }
    }

    private async Task UpsertAsync(CdcMessage message, CancellationToken ct)
    {
        var data = message.After ?? message.Before;
        if (data == null || data.Count == 0) return;

        await _repository.UpsertAsync(message.Product, message.Entity, data, message.Key, ct);
    }

    private async Task DeleteAsync(CdcMessage message, CancellationToken ct)
    {
        await _repository.DeleteAsync(message.Product, message.Entity, message.Key, ct);
    }

    private void LogSync(CdcMessage message)
    {
        var entityKey = string.Join(",", message.Key.Select(kvp => $"{kvp.Key}={kvp.Value}"));
        
        _logger.LogInformation(
            "CDC synced: product={Product} entity={Entity} key={EntityKey} op={Op}",
            message.Product,
            message.Entity,
            entityKey,
            message.Op);
    }
}
