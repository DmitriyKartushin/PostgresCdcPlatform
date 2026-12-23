using System.Diagnostics;
using Prometheus;

namespace LoadGenerator;

/// <summary>
/// Prometheus-метрики генератора нагрузки. Экземпляр создаётся один раз на процесс
/// с именем сервиса, которое попадает в label <c>service</c>.
/// </summary>
public sealed class LoadGeneratorMetrics
{
    /// <summary>Операция INSERT.</summary>
    public const string OpInsert = "INSERT";

    /// <summary>Операция UPDATE.</summary>
    public const string OpUpdate = "UPDATE";

    /// <summary>Операция DELETE.</summary>
    public const string OpDelete = "DELETE";

    /// <summary>Фаза завершилась успешно.</summary>
    public const string ResultOk = "ok";

    /// <summary>Фаза завершилась ошибкой.</summary>
    public const string ResultError = "error";

    private const string UnknownLabel = "unknown";

    private static readonly Counter RowsTotal = Metrics.CreateCounter(
        "load_generator_rows_total",
        "Количество строк, затронутых сгенерированными запросами, по операции и результату.",
        new CounterConfiguration { LabelNames = new[] { "service", "op", "result" } });

    private static readonly Counter OperationsTotal = Metrics.CreateCounter(
        "load_generator_operations_total",
        "Количество выполненных фаз генератора нагрузки по операции и результату.",
        new CounterConfiguration { LabelNames = new[] { "service", "op", "result" } });

    private static readonly Histogram OperationSeconds = Metrics.CreateHistogram(
        "load_generator_operation_seconds",
        "Длительность фазы генератора нагрузки (INSERT/UPDATE/DELETE), секунды.",
        new HistogramConfiguration
        {
            LabelNames = new[] { "service", "op" },
            Buckets = Histogram.ExponentialBuckets(0.001, 2, 14)
        });

    private static readonly Counter CyclesTotal = Metrics.CreateCounter(
        "load_generator_cycles_total",
        "Количество завершённых циклов генератора нагрузки (INSERT → UPDATE → DELETE).",
        new CounterConfiguration { LabelNames = new[] { "service", "result" } });

    /// <summary>
    /// Создаёт набор метрик генератора нагрузки для сервиса.
    /// </summary>
    /// <param name="serviceName">Имя сервиса для label <c>service</c> (например, <c>load-generator</c>).</param>
    /// <exception cref="ArgumentException">Имя сервиса пустое или состоит из пробелов.</exception>
    public LoadGeneratorMetrics(string serviceName)
    {
        if (string.IsNullOrWhiteSpace(serviceName))
            throw new ArgumentException("Service name must not be empty", nameof(serviceName));

        ServiceName = serviceName.Trim();
    }

    /// <summary>
    /// Имя сервиса, подставляемое в label <c>service</c>.
    /// </summary>
    public string ServiceName { get; }

    /// <summary>
    /// Учитывает результат фазы генерации нагрузки.
    /// </summary>
    /// <param name="op">Операция (<see cref="OpInsert"/>, <see cref="OpUpdate"/>, <see cref="OpDelete"/>).</param>
    /// <param name="rowsAffected">Количество затронутых строк.</param>
    /// <param name="durationSeconds">Длительность фазы, секунды.</param>
    /// <param name="success">Признак успешного завершения фазы.</param>
    public void RecordOperation(string? op, long rowsAffected, double durationSeconds, bool success)
    {
        var opLabel = Label(op);
        var resultLabel = success ? ResultOk : ResultError;
        OperationsTotal.WithLabels(ServiceName, opLabel, resultLabel).Inc();
        if (rowsAffected > 0)
            RowsTotal.WithLabels(ServiceName, opLabel, resultLabel).Inc(rowsAffected);
        OperationSeconds.WithLabels(ServiceName, opLabel).Observe(ClampDuration(durationSeconds));
    }

    /// <summary>
    /// Учитывает завершение цикла.
    /// </summary>
    /// <param name="success">Признак успешного завершения всех фаз цикла.</param>
    public void RecordCycle(bool success)
        => CyclesTotal.WithLabels(ServiceName, success ? ResultOk : ResultError).Inc();

    private static string Label(string? value)
        => string.IsNullOrWhiteSpace(value) ? UnknownLabel : value.Trim();

    private static double ClampDuration(double durationSeconds)
        => double.IsFinite(durationSeconds) && durationSeconds > 0 ? durationSeconds : 0;
}
