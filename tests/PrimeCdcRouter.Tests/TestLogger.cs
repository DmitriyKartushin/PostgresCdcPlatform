using Serilog;

namespace PrimeCdcRouter.Tests;

/// <summary>
/// Тестовый логгер на основе Serilog с отключенным выводом.
/// </summary>
public static class TestLogger
{
    public static readonly Serilog.ILogger Instance = new LoggerConfiguration()
        .MinimumLevel.Verbose()
        .WriteTo.Console() // Можно включить для отладки тестов
        .CreateLogger();
}
