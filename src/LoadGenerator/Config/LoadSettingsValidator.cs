namespace LoadGenerator.Config;

/// <summary>
/// Проверка настроек генератора нагрузки.
/// </summary>
public static class LoadSettingsValidator
{
    /// <summary>
    /// Максимальная длина <see cref="LoadSettings.ProductCode"/>: маркер цикла
    /// (<c>{ProductCode}_{runId}_{cycle}</c>) должен помещаться в <c>product_code VARCHAR(50)</c>.
    /// </summary>
    public const int MaxProductCodeLength = 30;

    /// <summary>
    /// Максимальное количество договоров в одной фазе.
    /// </summary>
    public const int MaxRowsPerPhase = 10000;

    /// <summary>
    /// Проверяет настройки и возвращает текст ошибки или <c>null</c>, если настройки корректны.
    /// </summary>
    /// <param name="settings">Настройки генератора.</param>
    /// <returns>Описание ошибки или <c>null</c>.</returns>
    public static string? Validate(LoadSettings? settings)
    {
        if (settings == null)
            return "LoadGenerator settings must not be null";

        if (string.IsNullOrWhiteSpace(settings.ConnectionString))
            return "LoadGenerator:ConnectionString must not be empty";

        if (string.IsNullOrWhiteSpace(settings.ProductCode))
            return "LoadGenerator:ProductCode must not be empty";

        if (settings.ProductCode.Trim().Length > MaxProductCodeLength)
            return $"LoadGenerator:ProductCode must be at most {MaxProductCodeLength} characters";

        if (settings.RowsPerPhase < 1 || settings.RowsPerPhase > MaxRowsPerPhase)
            return $"LoadGenerator:RowsPerPhase must be between 1 and {MaxRowsPerPhase}";

        if (settings.Cycles < 0)
            return "LoadGenerator:Cycles must not be negative (0 means infinite cycles)";

        if (settings.PauseBetweenPhasesMs < 0)
            return "LoadGenerator:PauseBetweenPhasesMs must not be negative";

        if (settings.PauseBetweenCyclesMs < 0)
            return "LoadGenerator:PauseBetweenCyclesMs must not be negative";

        return null;
    }
}
