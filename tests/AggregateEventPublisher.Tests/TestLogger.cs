using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;

namespace AggregateEventPublisher.Tests;

/// <summary>
/// Тестовый логгер на основе NullLogger (без вывода).
/// </summary>
public static class TestLogger
{
    public static ILogger<T> Create<T>() where T : class
        => NullLoggerFactory.Instance.CreateLogger<T>();
}
