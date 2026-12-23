using System.Diagnostics;
using LoadGenerator.Config;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

namespace LoadGenerator;

/// <summary>
/// Циклически генерирует нагрузку на source-базу: серия INSERT → пауза → серия UPDATE →
/// пауза → серия DELETE. Каждый цикл использует уникальный маркер (<c>product_code</c>),
/// поэтому строки одного цикла не пересекаются со строками других циклов.
/// </summary>
public sealed class LoadGeneratorService : BackgroundService
{
    private readonly LoadSettings _settings;
    private readonly ILoadDataSource _dataSource;
    private readonly LoadGeneratorMetrics _metrics;
    private readonly ILogger<LoadGeneratorService> _logger;

    /// <summary>
    /// Создаёт сервис генерации нагрузки.
    /// </summary>
    /// <param name="settings">Настройки генератора.</param>
    /// <param name="dataSource">Источник данных (PostgreSQL).</param>
    /// <param name="metrics">Метрики сервиса.</param>
    /// <param name="logger">Логгер.</param>
    public LoadGeneratorService(
        LoadSettings settings,
        ILoadDataSource dataSource,
        LoadGeneratorMetrics metrics,
        ILogger<LoadGeneratorService> logger)
    {
        _settings = settings ?? throw new ArgumentNullException(nameof(settings));
        _dataSource = dataSource ?? throw new ArgumentNullException(nameof(dataSource));
        _metrics = metrics ?? throw new ArgumentNullException(nameof(metrics));
        _logger = logger ?? throw new ArgumentNullException(nameof(logger));
    }

    /// <summary>
    /// Формирует маркер цикла: <c>{productCode}_{runId}_{cycle}</c>.
    /// </summary>
    /// <param name="productCode">Префикс <c>product_code</c>.</param>
    /// <param name="runId">Идентификатор запуска генератора.</param>
    /// <param name="cycle">Номер цикла (с 1).</param>
    /// <returns>Значение <c>product_code</c> для строк цикла.</returns>
    public static string BuildMarker(string productCode, string runId, int cycle)
        => $"{productCode.Trim()}_{runId}_{cycle}";

    /// <inheritdoc />
    protected override Task ExecuteAsync(CancellationToken stoppingToken)
        => RunAsync(stoppingToken);

    /// <summary>
    /// Выполняет циклы генерации нагрузки до истечения <see cref="LoadSettings.Cycles"/>
    /// (0 — бесконечно) или отмены.
    /// </summary>
    /// <param name="stoppingToken">Токен остановки.</param>
    public async Task RunAsync(CancellationToken stoppingToken)
    {
        var productCode = _settings.ProductCode.Trim();
        var runId = Guid.NewGuid().ToString("N")[..8];

        _logger.LogInformation(
            "LoadGenerator starting: productCode={ProductCode}, rowsPerPhase={RowsPerPhase}, cycles={Cycles}, pauseBetweenPhasesMs={PauseBetweenPhasesMs}, pauseBetweenCyclesMs={PauseBetweenCyclesMs}",
            productCode, _settings.RowsPerPhase, _settings.Cycles, _settings.PauseBetweenPhasesMs, _settings.PauseBetweenCyclesMs);

        var completedCycles = 0;
        var failedCycles = 0;

        while (!stoppingToken.IsCancellationRequested)
        {
            if (_settings.Cycles > 0 && completedCycles + failedCycles >= _settings.Cycles)
                break;

            var cycle = completedCycles + failedCycles + 1;
            var marker = BuildMarker(productCode, runId, cycle);
            var startedAt = Stopwatch.GetTimestamp();

            bool success;
            try
            {
                success = await RunCycleAsync(marker, cycle, stoppingToken);
            }
            catch (OperationCanceledException)
            {
                break;
            }

            var durationSeconds = Stopwatch.GetElapsedTime(startedAt).TotalSeconds;
            _metrics.RecordCycle(success);
            if (success)
                completedCycles++;
            else
                failedCycles++;

            _logger.LogInformation(
                "Load cycle completed: cycle={Cycle}, success={Success}, durationMs={DurationMs}, marker={Marker}",
                cycle, success, FormatMilliseconds(durationSeconds), marker);

            if (stoppingToken.IsCancellationRequested)
                break;

            if (!await DelayAsync(_settings.PauseBetweenCyclesMs, stoppingToken))
                break;
        }

        _logger.LogInformation(
            "LoadGenerator stopped: completedCycles={CompletedCycles}, failedCycles={FailedCycles}",
            completedCycles, failedCycles);
    }

    private async Task<bool> RunCycleAsync(string marker, int cycle, CancellationToken stoppingToken)
    {
        var inserted = await RunPhaseAsync(
            LoadGeneratorMetrics.OpInsert,
            marker,
            cycle,
            token => _dataSource.InsertAsync(marker, _settings.RowsPerPhase, token),
            stoppingToken);

        if (!inserted)
            return false;

        var deleted = false;
        try
        {
            if (!await DelayAsync(_settings.PauseBetweenPhasesMs, stoppingToken))
            {
                stoppingToken.ThrowIfCancellationRequested();
                return false;
            }

            var updated = await RunPhaseAsync(
                LoadGeneratorMetrics.OpUpdate,
                marker,
                cycle,
                token => _dataSource.UpdateAsync(marker, token),
                stoppingToken);

            if (!updated)
                return false;

            if (!await DelayAsync(_settings.PauseBetweenPhasesMs, stoppingToken))
            {
                stoppingToken.ThrowIfCancellationRequested();
                return false;
            }

            deleted = await RunPhaseAsync(
                LoadGeneratorMetrics.OpDelete,
                marker,
                cycle,
                token => _dataSource.DeleteAsync(marker, token),
                stoppingToken);

            return deleted;
        }
        finally
        {
            // Цикл прерван (отмена или ошибка UPDATE/DELETE) — удаляем вставленные строки,
            // чтобы не оставлять «хвосты» и не копить данные в source-базе.
            if (!deleted)
                await CleanupAsync(marker);
        }
    }

    private async Task<bool> RunPhaseAsync(
        string op,
        string marker,
        int cycle,
        Func<CancellationToken, Task<long>> action,
        CancellationToken cancellationToken)
    {
        var startedAt = Stopwatch.GetTimestamp();

        try
        {
            var rows = await action(cancellationToken);
            var durationSeconds = Stopwatch.GetElapsedTime(startedAt).TotalSeconds;
            _metrics.RecordOperation(op, rows, durationSeconds, success: true);
            _logger.LogInformation(
                "Load phase completed: op={Op}, marker={Marker}, cycle={Cycle}, rows={Rows}, durationMs={DurationMs}",
                op, marker, cycle, rows, FormatMilliseconds(durationSeconds));
            return true;
        }
        catch (OperationCanceledException)
        {
            throw;
        }
        catch (Exception ex)
        {
            var durationSeconds = Stopwatch.GetElapsedTime(startedAt).TotalSeconds;
            _metrics.RecordOperation(op, 0, durationSeconds, success: false);
            _logger.LogError(
                ex,
                "Load phase failed: op={Op}, marker={Marker}, cycle={Cycle}, durationMs={DurationMs}",
                op, marker, cycle, FormatMilliseconds(durationSeconds));
            return false;
        }
    }

    private async Task CleanupAsync(string marker)
    {
        try
        {
            var rows = await _dataSource.DeleteAsync(marker, CancellationToken.None);
            _logger.LogInformation(
                "Load cleanup completed: marker={Marker}, rows={Rows}",
                marker, rows);
        }
        catch (Exception ex)
        {
            _logger.LogWarning(ex, "Load cleanup failed: marker={Marker}", marker);
        }
    }

    private static async Task<bool> DelayAsync(int delayMs, CancellationToken cancellationToken)
    {
        if (delayMs <= 0)
            return !cancellationToken.IsCancellationRequested;

        try
        {
            await Task.Delay(delayMs, cancellationToken);
            return true;
        }
        catch (OperationCanceledException)
        {
            return false;
        }
    }

    private static double FormatMilliseconds(double durationSeconds)
        => Math.Round(durationSeconds * 1000, 1);
}
