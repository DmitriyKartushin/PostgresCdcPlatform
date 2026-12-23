namespace LoadGenerator.Config;

/// <summary>
/// Настройки генератора нагрузки на домен Prime (секция <c>LoadGenerator</c>).
/// </summary>
public sealed class LoadSettings
{
    /// <summary>
    /// Строка подключения к source-базе PostgreSQL (<c>prime_db</c>).
    /// </summary>
    public string ConnectionString { get; set; } = string.Empty;

    /// <summary>
    /// Префикс <c>product_code</c> для создаваемых договоров. Вместе с идентификатором
    /// запуска и номером цикла образует маркер цикла, по которому строки обновляются и удаляются.
    /// </summary>
    public string ProductCode { get; set; } = "LOAD";

    /// <summary>
    /// Количество договоров в одной фазе цикла. На каждый договор создаются один счёт и один платёж.
    /// </summary>
    public int RowsPerPhase { get; set; } = 100;

    /// <summary>
    /// Количество циклов (INSERT → UPDATE → DELETE); 0 — бесконечно до остановки.
    /// </summary>
    public int Cycles { get; set; } = 0;

    /// <summary>
    /// Пауза между фазами INSERT, UPDATE и DELETE, миллисекунды.
    /// </summary>
    public int PauseBetweenPhasesMs { get; set; } = 1000;

    /// <summary>
    /// Пауза между циклами, миллисекунды.
    /// </summary>
    public int PauseBetweenCyclesMs { get; set; } = 3000;
}
