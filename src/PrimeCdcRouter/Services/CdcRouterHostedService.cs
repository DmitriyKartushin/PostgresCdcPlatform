using PrimeCdcRouter.WAL;

namespace PrimeCdcRouter;

public class CdcRouterHostedService : BackgroundService
{
    private readonly WalReader _walReader;
    private readonly ILogger<CdcRouterHostedService> _logger;

    public CdcRouterHostedService(WalReader walReader, ILogger<CdcRouterHostedService> logger)
    {
        _walReader = walReader;
        _logger = logger;
    }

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
            _logger.LogError(ex, "PrimeCdcRouter hosted service failed");
            throw;
        }
    }
}
