using System.Text;
using Prometheus;
using Shared.Observability;

namespace PrimeCdcRouter.Tests;

/// <summary>
/// Тесты общих компонентов наблюдаемости: <see cref="CdcMetrics"/> и <see cref="MetricsServerHost"/>.
/// </summary>
public class ObservabilityTests
{
    [Fact]
    public void ResolvePort_WithNullValue_ReturnsDefaultPort()
    {
        // Act
        var port = MetricsServerHost.ResolvePort(null, TestLogger.Create<ObservabilityTests>());

        // Assert
        Assert.Equal(MetricsServerHost.DefaultPort, port);
    }

    [Fact]
    public void ResolvePort_WithValidPort_ReturnsConfiguredPort()
    {
        // Act
        var port = MetricsServerHost.ResolvePort(" 9500 ", TestLogger.Create<ObservabilityTests>());

        // Assert
        Assert.Equal(9500, port);
    }

    [Theory]
    [InlineData("0")]
    [InlineData("70000")]
    [InlineData("not-a-port")]
    public void ResolvePort_WithInvalidValue_ReturnsDefaultPort(string configuredValue)
    {
        // Act
        var port = MetricsServerHost.ResolvePort(configuredValue, TestLogger.Create<ObservabilityTests>());

        // Assert
        Assert.Equal(MetricsServerHost.DefaultPort, port);
    }

    [Theory]
    [InlineData("insert", "INSERT")]
    [InlineData(" Update ", "UPDATE")]
    [InlineData("DELETE", "DELETE")]
    [InlineData("TRUNCATE", "UNKNOWN")]
    [InlineData(null, "UNKNOWN")]
    public void NormalizeOp_WithOperation_ReturnsExpectedLabel(string? op, string expected)
    {
        // Act
        var result = CdcMetrics.NormalizeOp(op);

        // Assert
        Assert.Equal(expected, result);
    }

    [Fact]
    public void Constructor_WithEmptyServiceName_ThrowsArgumentException()
    {
        // Act & Assert
        Assert.Throws<ArgumentException>(() => new CdcMetrics("   "));
    }

    [Fact]
    public async Task RecordMessageProcessed_WithOutcome_ExportsCounterAndHistogram()
    {
        // Arrange
        const string serviceName = "observability-test-service";
        const string topic = "observability.test.topic";
        var metrics = new CdcMetrics(serviceName);

        // Act
        metrics.RecordMessageProcessed(topic, CdcMetrics.OutcomeProcessed, 0.05);

        // Assert
        var exposition = await CollectMetricsAsync();
        var counterLine = FindLine(exposition, "cdc_consumer_messages_total", topic);
        Assert.Contains($"service=\"{serviceName}\"", counterLine);
        Assert.Contains($"outcome=\"{CdcMetrics.OutcomeProcessed}\"", counterLine);
        Assert.EndsWith(" 1", counterLine.TrimEnd());

        var histogramCountLine = FindLine(exposition, "cdc_message_processing_seconds_count", topic);
        Assert.Contains($"service=\"{serviceName}\"", histogramCountLine);
        Assert.EndsWith(" 1", histogramCountLine.TrimEnd());
    }

    [Fact]
    public async Task RecordWalSkipped_WithReason_ExportsLabeledCounter()
    {
        // Arrange
        const string serviceName = "observability-test-service";
        const string table = "prime.observability_test_table";
        var metrics = new CdcMetrics(serviceName);

        // Act
        metrics.RecordWalSkipped(CdcMetrics.WalSkipReasonNoMapping, table);

        // Assert
        var exposition = await CollectMetricsAsync();
        var line = FindLine(exposition, "cdc_wal_skipped_total", table);
        Assert.Contains($"service=\"{serviceName}\"", line);
        Assert.Contains($"reason=\"{CdcMetrics.WalSkipReasonNoMapping}\"", line);
        Assert.EndsWith(" 1", line.TrimEnd());
    }

    private static async Task<string> CollectMetricsAsync()
    {
        using var stream = new MemoryStream();
        await Metrics.DefaultRegistry.CollectAndExportAsTextAsync(stream);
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
