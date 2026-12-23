namespace KafkaDbSinkRouter.Outbox;

/// <summary>
/// Расчёт задержки между повторными попытками публикации записи outbox.
/// </summary>
public static class OutboxBackoff
{
    /// <summary>
    /// Базовая задержка первой повторной попытки.
    /// </summary>
    public static readonly TimeSpan BaseDelay = TimeSpan.FromSeconds(1);

    /// <summary>
    /// Максимальная задержка повторной попытки.
    /// </summary>
    public static readonly TimeSpan MaxDelay = TimeSpan.FromMinutes(5);

    /// <summary>
    /// Возвращает задержку для указанного номера попытки: экспоненциальный рост
    /// <c>BaseDelay * 2^(attempts-1)</c>, ограниченный <see cref="MaxDelay"/>.
    /// </summary>
    /// <param name="attempts">Номер выполненной попытки (1 — первая).</param>
    public static TimeSpan ForAttempts(int attempts)
    {
        if (attempts <= 1)
            return BaseDelay;

        var exponent = Math.Min(attempts - 1, 20);
        var delayTicks = BaseDelay.Ticks * Math.Pow(2, exponent);
        if (double.IsInfinity(delayTicks) || delayTicks >= MaxDelay.Ticks)
            return MaxDelay;

        return TimeSpan.FromTicks((long)delayTicks);
    }
}
