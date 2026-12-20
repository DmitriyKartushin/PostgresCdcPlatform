using Shared;

namespace AggregateEventPublisher;

/// <summary>
/// Запрос на поиск ID агрегата для одного CDC-сообщения в батче.
/// </summary>
/// <param name="Entity">Имя сущности (таблицы).</param>
/// <param name="CurrentRow">Текущая строка данных из CDC-события (поля с типами).</param>
public sealed record RelationsLookupRequest(string Entity, Dictionary<string, CdcField> CurrentRow);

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

    /// <summary>
    /// Батчевый поиск aggregateId: значения, уже присутствующие в строке, берутся без SQL,
    /// остальные запросы выполняются одним round-trip к PostgreSQL.
    /// </summary>
    /// <param name="requests">Запросы на поиск (в порядке батча).</param>
    /// <param name="aggregateIdColumn">Целевая колонка для поиска.</param>
    /// <param name="cancellationToken">Токен отмены.</param>
    /// <returns>Список ID агрегатов в порядке <paramref name="requests"/>; null — ID не найден.</returns>
    Task<IReadOnlyList<object?>> LookupIdsAsync(
        IReadOnlyList<RelationsLookupRequest> requests,
        string aggregateIdColumn,
        CancellationToken cancellationToken = default);
}
