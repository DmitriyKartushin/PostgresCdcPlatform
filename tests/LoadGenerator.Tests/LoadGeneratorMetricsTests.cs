using System.Text;

namespace LoadGenerator.Tests;

/// <summary>
/// Тесты метрик генератора нагрузки (<see cref="LoadGeneratorMetrics"/>).
/// </summary>
public class LoadGeneratorMetricsTests
{
    [Fact]
    public void Constructor_WithEmptyServiceName_ThrowsArgumentException()
    {
        Assert.Throws<ArgumentException>(() => new LoadGeneratorMetrics("   "));
    }

    [Fact]
    public async Task RecordOperation_WithSuccess_ExportsRowsOperationsAndHistogram()
    {
        // Arrange
        var serviceName = UniqueServiceName();
        var metrics = new LoadGeneratorMetrics(serviceName);

        // Act
        metrics.RecordOperation(LoadGeneratorMetrics.OpInsert, 300, 0.25, success: true);

        // Assert
        var exposition = await CollectMetricsAsync();
        var operationsLine = FindLine(exposition, "load_generator_operations_total", serviceName);
        Assert.Contains("op=\"INSERT\"", operationsLine);
        Assert.Contains("result=\"ok\"", operationsLine);
        Assert.EndsWith(" 1", operationsLine.TrimEnd());

        var rowsLine = FindLine(exposition, "load_generator_rows_total", serviceName);
        Assert.Contains("op=\"INSERT\"", rowsLine);
        Assert.EndsWith(" 300", rowsLine.TrimEnd());

        var histogramCountLine = FindLine(exposition, "load_generator_operation_seconds_count", serviceName);
        Assert.Contains("op=\"INSERT\"", histogramCountLine);
        Assert.EndsWith(" 1", histogramCountLine.TrimEnd());
    }

    [Fact]
    public async Task RecordOperation_WithFailure_ExportsErrorResultWithoutRows()
    {
        // Arrange
        var serviceName = UniqueServiceName();
        var metrics = new LoadGeneratorMetrics(serviceName);

        // Act
        metrics.RecordOperation(LoadGeneratorMetrics.OpUpdate, 0, 0.1, success: false);

        // Assert
        var exposition = await CollectMetricsAsync();
        var operationsLine = FindLine(exposition, "load_generator_operations_total", serviceName);
        Assert.Contains("op=\"UPDATE\"", operationsLine);
        Assert.Contains("result=\"error\"", operationsLine);

        var rowsLines = exposition
            .Split('\n')
            .Select(l => l.TrimEnd('\r'))
            .Where(l => l.StartsWith("load_generator_rows_total{", StringComparison.Ordinal)
                        && l.Contains(serviceName, StringComparison.Ordinal))
            .ToList();
        Assert.DoesNotContain(rowsLines, l => l.Contains("op=\"UPDATE\"", StringComparison.Ordinal));
    }

    [Theory]
    [InlineData(LoadGeneratorMetrics.OpInsert, "INSERT")]
    [InlineData(" delete ", "delete")]
    [InlineData("", "unknown")]
    [InlineData(null, "unknown")]
    public async Task RecordOperation_WithOperation_NormalizesOpLabel(string? op, string expected)
    {
        // Arrange
        var serviceName = UniqueServiceName();
        var metrics = new LoadGeneratorMetrics(serviceName);

        // Act
        metrics.RecordOperation(op, 1, 0.01, success: true);

        // Assert
        var exposition = await CollectMetricsAsync();
        var line = FindLine(exposition, "load_generator_operations_total", serviceName);
        Assert.Contains($"op=\"{expected}\"", line);
    }

    [Theory]
    [InlineData(true, "ok")]
    [InlineData(false, "error")]
    public async Task RecordCycle_ExportsResultCounter(bool success, string expectedResult)
    {
        // Arrange
        var serviceName = UniqueServiceName();
        var metrics = new LoadGeneratorMetrics(serviceName);

        // Act
        metrics.RecordCycle(success);

        // Assert
        var exposition = await CollectMetricsAsync();
        var line = FindLine(exposition, "load_generator_cycles_total", serviceName);
        Assert.Contains($"result=\"{expectedResult}\"", line);
        Assert.EndsWith(" 1", line.TrimEnd());
    }

    private static string UniqueServiceName()
        => $"load-generator-test-{Guid.NewGuid():N}";

    private static async Task<string> CollectMetricsAsync()
    {
        using var stream = new MemoryStream();
        await Prometheus.Metrics.DefaultRegistry.CollectAndExportAsTextAsync(stream);
        return Encoding.UTF8.GetString(stream.ToArray());
    }

    private static string FindLine(string exposition, string metricName, string labelValue)
    {
        var line = exposition
            .Split('\n')
            .Select(l => l.TrimEnd('\r'))
            .FirstOrDefault(l => l.StartsWith(metricName + "{", StringComparison.Ordinal)
                                 && l.Contains(labelValue, StringComparison.Ordinal));

        Assert.NotNull(line);
        return line!;
    }
}
