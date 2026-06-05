using System.Threading;
using System.Threading.Tasks;

namespace AggregateEventPublisher;

/// <summary>
/// Сервис для поиска целевого ID (например, contract_id, policy_id)
/// через SQL-запросы с JOIN'ами.
/// </summary>
public interface IRelationsLookup
{
    /// <summary>
    /// Находит целевой ID для данной записи, выполняя SQL-запрос с JOIN'ами.
    /// Если целевая колонка уже присутствует в currentRow — возвращает без SQL.
    /// </summary>
    /// <param name="entity">Имя таблицы (например, "payments")</param>
    /// <param name="currentRow">Данные записи из CDC-сообщения</param>
    /// <param name="targetColumn">Целевая колонка (например, "contract_id", "policy_id")</param>
    /// <param name="cancellationToken">Токен отмены</param>
    /// <returns>Значение целевого ID или null, если не найден</returns>
    Task<object?> LookupIdAsync(
        string entity,
        Dictionary<string, object?> currentRow,
        string targetColumn,
        CancellationToken cancellationToken = default);
}