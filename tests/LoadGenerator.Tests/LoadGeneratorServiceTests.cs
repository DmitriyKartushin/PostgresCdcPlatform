using LoadGenerator.Config;
using Microsoft.Extensions.Logging.Abstractions;

namespace LoadGenerator.Tests;

/// <summary>
/// Тесты циклов генератора нагрузки (<see cref="LoadGeneratorService"/>).
/// </summary>
public class LoadGeneratorServiceTests
{
    private static LoadSettings Settings(int cycles = 1, int rows = 5, int pausePhasesMs = 0, int pauseCyclesMs = 0) => new()
    {
        ConnectionString = "Host=prime-db;Port=5432;Database=prime_db;Username=prime_user;Password=prime_pass",
        ProductCode = "LOAD",
        RowsPerPhase = rows,
        Cycles = cycles,
        PauseBetweenPhasesMs = pausePhasesMs,
        PauseBetweenCyclesMs = pauseCyclesMs
    };

    private static LoadGeneratorService CreateService(LoadSettings settings, ILoadDataSource dataSource)
        => new(
            settings,
            dataSource,
            new LoadGeneratorMetrics($"load-generator-test-{Guid.NewGuid():N}"),
            NullLogger<LoadGeneratorService>.Instance);

    [Fact]
    public void BuildMarker_TrimsProductCodeAndIncludesRunIdAndCycle()
    {
        var marker = LoadGeneratorService.BuildMarker("  LOAD  ", "abc12345", 3);

        Assert.Equal("LOAD_abc12345_3", marker);
    }

    [Fact]
    public void Constructor_WithNullArguments_ThrowsArgumentNullException()
    {
        var settings = Settings();
        var dataSource = new FakeLoadDataSource();
        var metrics = new LoadGeneratorMetrics("load-generator-test");
        var logger = NullLogger<LoadGeneratorService>.Instance;

        Assert.Throws<ArgumentNullException>(() => new LoadGeneratorService(null!, dataSource, metrics, logger));
        Assert.Throws<ArgumentNullException>(() => new LoadGeneratorService(settings, null!, metrics, logger));
        Assert.Throws<ArgumentNullException>(() => new LoadGeneratorService(settings, dataSource, null!, logger));
        Assert.Throws<ArgumentNullException>(() => new LoadGeneratorService(settings, dataSource, metrics, null!));
    }

    [Fact]
    public async Task RunAsync_WithOneCycle_ExecutesInsertUpdateDeleteWithSameMarker()
    {
        // Arrange
        var dataSource = new FakeLoadDataSource();
        var service = CreateService(Settings(cycles: 1, rows: 5), dataSource);

        // Act
        await service.RunAsync(CancellationToken.None);

        // Assert
        Assert.Equal(new[] { "INSERT", "UPDATE", "DELETE" }, dataSource.Calls);
        Assert.Single(dataSource.Markers.Distinct());
        Assert.StartsWith("LOAD_", dataSource.Markers[0]);
        Assert.EndsWith("_1", dataSource.Markers[0]);
        Assert.Equal(5, dataSource.InsertRows[0]);
    }

    [Fact]
    public async Task RunAsync_WithMultipleCycles_UsesDistinctMarkersForEveryCycle()
    {
        // Arrange
        var dataSource = new FakeLoadDataSource();
        var service = CreateService(Settings(cycles: 2), dataSource);

        // Act
        await service.RunAsync(CancellationToken.None);

        // Assert
        Assert.Equal(6, dataSource.Calls.Count);
        var distinctMarkers = dataSource.Markers.Distinct().ToList();
        Assert.Equal(2, distinctMarkers.Count);
        Assert.Contains(distinctMarkers, m => m.EndsWith("_1", StringComparison.Ordinal));
        Assert.Contains(distinctMarkers, m => m.EndsWith("_2", StringComparison.Ordinal));
    }

    [Fact]
    public async Task RunAsync_WhenInsertFails_DoesNotRunUpdateOrDeleteAndStopsAfterCycleLimit()
    {
        // Arrange
        var dataSource = new FakeLoadDataSource
        {
            OnInsert = (_, _, _) => throw new InvalidOperationException("insert failed")
        };
        var service = CreateService(Settings(cycles: 1), dataSource);

        // Act
        await service.RunAsync(CancellationToken.None);

        // Assert
        Assert.Equal(new[] { "INSERT" }, dataSource.Calls);
    }

    [Fact]
    public async Task RunAsync_WhenUpdateFails_CleansUpInsertedRowsAndSkipsDeletePhase()
    {
        // Arrange
        var dataSource = new FakeLoadDataSource
        {
            OnUpdate = (_, _) => throw new InvalidOperationException("update failed")
        };
        var service = CreateService(Settings(cycles: 1), dataSource);

        // Act
        await service.RunAsync(CancellationToken.None);

        // Assert: INSERT, failed UPDATE, cleanup DELETE (with CancellationToken.None).
        Assert.Equal(new[] { "INSERT", "UPDATE", "DELETE" }, dataSource.Calls);
        Assert.False(dataSource.DeleteTokens[0].CanBeCanceled);
    }

    [Fact]
    public async Task RunAsync_WhenCancelledAfterInsert_CleansUpInsertedRowsAndSkipsUpdate()
    {
        // Arrange
        using var cts = new CancellationTokenSource();
        var dataSource = new FakeLoadDataSource
        {
            OnInsert = (_, _, _) =>
            {
                cts.Cancel();
                return Task.FromResult(15L);
            }
        };
        var service = CreateService(Settings(cycles: 1, pausePhasesMs: 10_000), dataSource);

        // Act
        await service.RunAsync(cts.Token);

        // Assert
        Assert.Equal(new[] { "INSERT", "DELETE" }, dataSource.Calls);
        Assert.Single(dataSource.Markers.Distinct());
    }

    [Fact]
    public async Task RunAsync_WithInfiniteCycles_RunsUntilCancelled()
    {
        // Arrange
        using var cts = new CancellationTokenSource();
        var dataSource = new FakeLoadDataSource
        {
            OnDelete = (_, _) =>
            {
                cts.Cancel();
                return Task.FromResult(3L);
            }
        };
        var service = CreateService(Settings(cycles: 0), dataSource);

        // Act
        await service.RunAsync(cts.Token);

        // Assert
        Assert.Equal(new[] { "INSERT", "UPDATE", "DELETE" }, dataSource.Calls);
    }

    private sealed class FakeLoadDataSource : ILoadDataSource
    {
        public List<string> Calls { get; } = new();
        public List<string> Markers { get; } = new();
        public List<int> InsertRows { get; } = new();
        public List<CancellationToken> DeleteTokens { get; } = new();

        public Func<string, int, CancellationToken, Task<long>>? OnInsert { get; init; }
        public Func<string, CancellationToken, Task<long>>? OnUpdate { get; init; }
        public Func<string, CancellationToken, Task<long>>? OnDelete { get; init; }

        public Task<long> InsertAsync(string marker, int rows, CancellationToken cancellationToken = default)
        {
            Calls.Add("INSERT");
            Markers.Add(marker);
            InsertRows.Add(rows);
            return OnInsert?.Invoke(marker, rows, cancellationToken)
                   ?? Task.FromResult((long)rows * 3);
        }

        public Task<long> UpdateAsync(string marker, CancellationToken cancellationToken = default)
        {
            Calls.Add("UPDATE");
            Markers.Add(marker);
            return OnUpdate?.Invoke(marker, cancellationToken)
                   ?? Task.FromResult(3L);
        }

        public Task<long> DeleteAsync(string marker, CancellationToken cancellationToken = default)
        {
            Calls.Add("DELETE");
            Markers.Add(marker);
            DeleteTokens.Add(cancellationToken);
            return OnDelete?.Invoke(marker, cancellationToken)
                   ?? Task.FromResult(3L);
        }
    }
}
