using PrimeCdcRouter.WAL;
using Shared.Observability;

namespace PrimeCdcRouter;

public class CdcRouterHostedService : BackgroundService
{
    private readonly WalReader _walReader;
    private readonly ILogger<CdcRouterHostedService> _logger;
    private readonly CdcMetrics _metrics;

    /// <summary>
    /// Создаёт hosted-сервис чтения WAL.
    /// </summary>
    /// <param name="walReader">Читатель WAL.</param>
    /// <param name="logger">Логгер.</param>
    /// <param name="metrics">Метрики сервиса.</param>
    public CdcRouterHostedService(WalReader walReader, ILogger<CdcRouterHostedService> logger, CdcMetrics metrics)
    {
        _walReader = walReader;
        _logger = logger;
        _metrics = metrics ?? throw new ArgumentNullException(nameof(metrics));
    }

    /// <inheritdoc />
    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        _logger.LogInformation("PrimeCdcRouter hosted service starting...");

        try
        {
            await _walReader.StartAsync(stoppingToken);
        }
        catch (OperationCanceledException)
        {
            _logger.LogInformation("PrimeCdcRouter hosted service cancelled");
        }
        catch (Exception ex)
        {
            _metrics.RecordWalError(CdcMetrics.WalErrorStageReader);
            _logger.LogError(ex, "PrimeCdcRouter hosted service failed");
            throw;
        }
    }
}
