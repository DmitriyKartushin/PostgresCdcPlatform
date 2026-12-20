using Shared;

namespace AggregateEventPublisher;

/// <summary>
/// Поиск связанных ID через SQL-запросы с JOIN'ами.
/// </summary>
public interface IRelationsLookup
{
    /// <summary>
    /// Проверяет, настроено ли правило поиска для сущности (таблицы) в relations.
    /// </summary>
    /// <param name="entity">Имя сущности (таблицы).</param>
    /// <returns>true, если сущность присутствует в конфигурации relations.</returns>
    bool IsConfigured(string entity);

    /// <summary>
    /// Ищет aggregateId для указанной сущности.
    /// </summary>
    /// <param name="entity">Имя сущности (таблицы).</param>
    /// <param name="currentRow">Текущая строка данных из CDC-события (поля с типами).</param>
    /// <param name="aggregateIdColumn">Целевая колонка для поиска.</param>
    /// <param name="cancellationToken">Токен отмены.</param>
    Task<object?> LookupIdAsync(
        string entity,
        Dictionary<string, CdcField> currentRow,
        string aggregateIdColumn,
        CancellationToken cancellationToken = default);
}