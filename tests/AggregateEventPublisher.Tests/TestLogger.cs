using Serilog;

namespace AggregateEventPublisher.Tests;

/// <summary>
/// Тестовый логгер на основе Serilog с отключенным выводом.
/// </summary>
public static class TestLogger
{
    public static readonly Serilog.ILogger Instance = new LoggerConfiguration()
        .MinimumLevel.Verbose()
        .WriteTo.Console()
        .CreateLogger();
}
