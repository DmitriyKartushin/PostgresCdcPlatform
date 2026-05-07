namespace AggregateEventPublisher;

/// <summary>
/// Сервис для поиска contract_id через цепочку relations.
/// </summary>
public class RelationsLookup
{
    private readonly Dictionary<string, List<RelationEntry>> _relations;

    public RelationsLookup(Dictionary<string, List<RelationEntry>> relations)
    {
        _relations = relations;
    }

    /// <summary>
    /// Находит contract_id для данной записи, проходя по цепочке relations.
    /// </summary>
    /// <param name="entity">Имя таблицы (например, "payments")</param>
    /// <param name="currentRow">Данные записи из CDC-сообщения</param>
    /// <returns>contract_id или null, если не найден</returns>
    public object? FindContractId(string entity, Dictionary<string, object?> currentRow)
    {
        var visited = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
        var currentEntity = entity;
        var currentRowRef = currentRow;

        while (_relations.TryGetValue(currentEntity, out var entries) && entries.Count > 0)
        {
            if (!visited.Add(currentEntity)) break; // prevent cycles

            foreach (var entry in entries)
            {
                if (!currentRowRef.TryGetValue(entry.From, out var fkValue) || fkValue == null)
                    continue;

                // Если родительская таблица — корневой агрегат (нет дальнейших relations)
                if (!_relations.ContainsKey(entry.Table))
                    return fkValue;

                // Идём глубже
                currentEntity = entry.Table;
                break;
            }

            if (visited.Contains(currentEntity)) break;
        }

        return null;
    }
}
