namespace LoadGenerator;

/// <summary>
/// Источник данных для генератора нагрузки: последовательные фазы INSERT, UPDATE и DELETE.
/// </summary>
public interface ILoadDataSource
{
    /// <summary>
    /// Создаёт <paramref name="rows"/> договоров с маркером цикла, а также счета и платежи к ним.
    /// </summary>
    /// <param name="marker">Уникальный маркер цикла (значение <c>product_code</c>).</param>
    /// <param name="rows">Количество создаваемых договоров.</param>
    /// <param name="cancellationToken">Токен отмены.</param>
    /// <returns>Количество вставленных строк по всем таблицам.</returns>
    Task<long> InsertAsync(string marker, int rows, CancellationToken cancellationToken = default);

    /// <summary>
    /// Обновляет договоры, счета и платежи, созданные в текущем цикле.
    /// </summary>
    /// <param name="marker">Маркер цикла.</param>
    /// <param name="cancellationToken">Токен отмены.</param>
    /// <returns>Количество обновлённых строк по всем таблицам.</returns>
    Task<long> UpdateAsync(string marker, CancellationToken cancellationToken = default);

    /// <summary>
    /// Удаляет платежи, счета и договоры, созданные в текущем цикле (в порядке FK).
    /// </summary>
    /// <param name="marker">Маркер цикла.</param>
    /// <param name="cancellationToken">Токен отмены.</param>
    /// <returns>Количество удалённых строк по всем таблицам.</returns>
    Task<long> DeleteAsync(string marker, CancellationToken cancellationToken = default);
}
