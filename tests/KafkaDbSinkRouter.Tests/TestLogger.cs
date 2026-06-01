using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;

namespace KafkaDbSinkRouter.Tests;

/// <summary>
/// Тестовый логгер на основе NullLogger.
/// </summary>
public static class TestLogger
{
    public static ILogger<T> Create<T>() where T : class
        => NullLogger<T>.Instance;
}
