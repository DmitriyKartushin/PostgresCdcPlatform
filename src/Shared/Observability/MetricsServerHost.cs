using Microsoft.Extensions.Logging;
using Prometheus;

namespace Shared.Observability;

/// <summary>
/// Запускает HTTP-эндпоинт <c>/metrics</c> для скрейпа Prometheus.
/// </summary>
public static class MetricsServerHost
{
    /// <summary>Порт эндпоинта метрик по умолчанию.</summary>
    public const int DefaultPort = 9464;

    /// <summary>Ключ конфигурации (и переменной окружения <c>Metrics__Port</c>) с портом эндпоинта метрик.</summary>
    public const string PortConfigurationKey = "Metrics:Port";

    /// <summary>
    /// Разбирает порт метрик из конфигурации; при отсутствии или некорректном значении возвращает порт по умолчанию.
    /// </summary>
    /// <param name="configuredValue">Значение конфигурации (может быть <c>null</c>).</param>
    /// <param name="logger">Логгер для предупреждения о некорректном значении.</param>
    /// <returns>Порт TCP для эндпоинта метрик.</returns>
    public static int ResolvePort(string? configuredValue, ILogger? logger = null)
    {
        if (string.IsNullOrWhiteSpace(configuredValue))
            return DefaultPort;

        if (int.TryParse(configuredValue.Trim(), out var port) && port is > 0 and < 65536)
            return port;

        logger?.LogWarning(
            "Invalid {Key} value '{Value}', using default port {DefaultPort}",
            PortConfigurationKey, configuredValue, DefaultPort);
        return DefaultPort;
    }

    /// <summary>
    /// Запускает сервер метрик на указанном порту. При ошибке запуска логирует её и возвращает <c>null</c>,
    /// не прерывая работу сервиса.
    /// </summary>
    /// <param name="port">TCP-порт эндпоинта <c>/metrics</c>.</param>
    /// <param name="logger">Логгер.</param>
    /// <returns>Запущенный сервер (освободить при остановке) или <c>null</c>, если запуск не удался.</returns>
    public static IDisposable? Start(int port, ILogger logger)
    {
        ArgumentNullException.ThrowIfNull(logger);

        try
        {
            var server = new MetricServer(port);
            server.Start();
            logger.LogInformation("Prometheus metrics endpoint listening on :{Port}/metrics", port);
            return server;
        }
        catch (Exception ex)
        {
            logger.LogError(ex, "Failed to start Prometheus metrics endpoint on port {Port}", port);
            return null;
        }
    }
}
