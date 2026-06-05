using System.Text.RegularExpressions;
using Npgsql;
using YamlDotNet.Serialization;

namespace AggregateEventPublisher;

/// <summary>
/// Описание JOIN для построения SQL-запроса.
/// </summary>
public class RelationJoin
{
    public string Table { get; set; } = string.Empty;
    public string? Alias { get; set; }
    public string On { get; set; } = string.Empty;
    public string? Where { get; set; }
}

/// <summary>
/// Конфигурация relations для конкретной таблицы.
/// </summary>
public class RelationEntry
{
    /// <summary>
    /// Целевая колонка, значение которой нужно найти (например, "contract_id", "policy_id").
    /// Может быть с алиасом таблицы: "contracts.contract_id" или просто "contract_id".
    /// </summary>
    [YamlMember(Alias = "contract_id_column")]
    public string TargetColumn { get; set; } = string.Empty;

    /// <summary>
    /// Колонка первичного ключа в исходной таблице.
    /// </summary>
    public string PkColumn { get; set; } = string.Empty;

    /// <summary>
    /// Список JOIN'ов для построения запроса.
    /// </summary>
    public List<RelationJoin> Joins { get; set; } = new();
}

/// <summary>
/// Сервис для поиска contract_id через SQL-запросы с JOIN'ами.
/// Для каждой таблицы используется один запрос, который возвращает contract_id.
/// </summary>
public class RelationsLookup : IRelationsLookup
{
    private readonly Dictionary<string, RelationEntry> _relations;
    private readonly string _connectionString;
    private readonly string _schema;
    private readonly ILogger<RelationsLookup> _logger;

    public RelationsLookup(
        Dictionary<string, RelationEntry> relations,
        string connectionString,
        string schema,
        ILogger<RelationsLookup> logger)
    {
        _relations = relations;
        _connectionString = connectionString;
        _schema = schema;
        _logger = logger;
    }

    /// <summary>
    /// Находит целевой ID для данной записи, выполняя SQL-запрос с JOIN'ами.
    /// Если целевая колонка уже присутствует в currentRow — возвращает без SQL-запроса.
    /// </summary>
    /// <param name="entity">Имя таблицы (например, "payments")</param>
    /// <param name="currentRow">Данные записи из CDC-сообщения</param>
    /// <param name="targetColumn">Целевая колонка (например, "contract_id", "policy_id")</param>
    /// <param name="cancellationToken">Токен отмены</param>
    /// <returns>Значение целевого ID или null, если не найден</returns>
    public virtual async Task<object?> LookupIdAsync(
        string entity,
        Dictionary<string, object?> currentRow,
        string targetColumn,
        CancellationToken cancellationToken = default)
    {
        if (!_relations.TryGetValue(entity, out var relationConfig))
        {
            _logger.LogWarning("No relations configured for entity: {Entity}", entity);
            return null;
        }

        // Оптимизация: если целевая колонка уже есть в currentRow — возвращаем без SQL
        var columnName = ExtractColumnName(targetColumn);
        if (columnName != null && currentRow.TryGetValue(columnName, out var existingValue) && existingValue != null)
        {
            _logger.LogDebug("{TargetColumn}={Value} already present in row for entity={Entity}, skipping SQL lookup",
                targetColumn, existingValue, entity);
            return existingValue;
        }

        // Извлекаем значение первичного ключа из строки
        var pkValue = currentRow.GetValueOrDefault(relationConfig.PkColumn);
        if (pkValue == null)
        {
            _logger.LogWarning("PK column {PkColumn} not found in entity {Entity}", relationConfig.PkColumn, entity);
            return null;
        }

        // Строим SQL-запрос
        var sql = BuildSql(entity, relationConfig);

        try
        {
            await using var conn = new NpgsqlConnection(_connectionString);
            await conn.OpenAsync(cancellationToken);

            await using var cmd = new NpgsqlCommand(sql, conn);
            cmd.Parameters.AddWithValue("@id", pkValue);
            var result = await cmd.ExecuteScalarAsync(cancellationToken);

            if (result != null)
                _logger.LogDebug("Found {TargetColumn}={Value} for entity={Entity}, pk={PkValue}",
                    targetColumn, result, entity, pkValue);

            return result;
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "Failed to lookup {TargetColumn}: {SQL}", targetColumn, sql);
            return null;
        }
    }

    /// <summary>
    /// Извлекает имя колонки из составного имени.
    /// "contract_id" → "contract_id"
    /// "contracts.contract_id" → "contract_id"
    /// </summary>
    private static string? ExtractColumnName(string columnName)
    {
        if (string.IsNullOrEmpty(columnName))
            return null;

        var dotIndex = columnName.LastIndexOf('.');
        return dotIndex >= 0 ? columnName[(dotIndex + 1)..] : columnName;
    }

    /// <summary>
    /// Строит SQL-запрос из конфигурации relations.
    /// </summary>
    private string BuildSql(string entity, RelationEntry config)
    {
        // Определяем SELECT колонку
        var selectColumn = ResolveColumnName(config.TargetColumn);

        // Если нет JOIN'ов — простой запрос
        if (config.Joins.Count == 0)
        {
            // WHERE условие: используем entity.column без schema,
            // т.к. FROM уже содержит schema.entity
            var whereColumn = $"{entity}.{config.PkColumn}";
            return $"SELECT {selectColumn} FROM {_schema}.{entity} WHERE {whereColumn} = @id";
        }

        // Строим FROM + JOIN'ы
        // Первый JOIN — это FROM-таблица (целевая таблица, где лежит contract_id)
        var firstJoin = config.Joins[0];
        var fromClause = $"{_schema}.{firstJoin.Table}";
        if (!string.IsNullOrEmpty(firstJoin.Alias))
            fromClause += $" AS {firstJoin.Alias}";

        var joinClauses = new List<string>();
        string? whereClause = null;

        // Обрабатываем первый JOIN: если у него есть Where — используем его как WHERE
        if (!string.IsNullOrEmpty(firstJoin.Where))
            whereClause = ResolveCondition(firstJoin.Where);

        // Остальные JOIN'ы (начиная со второго)
        for (int i = 1; i < config.Joins.Count; i++)
        {
            var join = config.Joins[i];
            var joinTable = $"{_schema}.{join.Table}";
            if (!string.IsNullOrEmpty(join.Alias))
                joinTable += $" AS {join.Alias}";

            var onCondition = ResolveCondition(join.On);
            joinClauses.Add($"JOIN {joinTable} ON {onCondition}");

            // Последний JOIN с Where переопределяет WHERE
            if (!string.IsNullOrEmpty(join.Where))
                whereClause = ResolveCondition(join.Where);
        }

        // Если WHERE не задан ни в одном JOIN — используем условие из первого JOIN.On
        // с заменой {id} на @id
        if (whereClause == null)
        {
            whereClause = ResolveCondition(firstJoin.On)
                .Replace("{id}", "@id");
        }
        else
        {
            // Заменяем плейсхолдер {id} на @id в WHERE
            whereClause = whereClause.Replace("{id}", "@id");
        }

        var sql = $"SELECT {selectColumn} FROM {fromClause}";
        if (joinClauses.Count > 0)
            sql += " " + string.Join(" ", joinClauses);
        sql += $" WHERE {whereClause}";

        return sql;
    }

    /// <summary>
    /// Разрешает колонку, подставляя schema если нужно.
    /// </summary>
    private string ResolveColumnName(string columnName)
    {
        if (columnName.Contains('.'))
        {
            var parts = columnName.Split('.');
            // Если это alias (однобуквенный) — не добавляем schema
            if (parts[0].Length <= 2)
                return columnName;
            return $"{_schema}.{parts[0]}.{parts[1]}";
        }
        return $"{_schema}.{columnName}";
    }

    /// <summary>
    /// Разрешает условие (ON/WHERE), подставляя schema.
    /// </summary>
    private string ResolveCondition(string condition)
    {
        // Заменяем table.column на schema.table.column
        return Regex.Replace(
            condition,
            @"\b(\w+)\.(\w+)\b",
            match =>
            {
                var table = match.Groups[1].Value;
                var column = match.Groups[2].Value;
                // Не добавляем schema к alias
                if (table.Length <= 2 || table == "{id}")
                    return match.Value;
                return $"{_schema}.{table}.{column}";
            });
    }
}