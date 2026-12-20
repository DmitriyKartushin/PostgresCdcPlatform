using System.Data;
using System.Globalization;
using System.Text.Json;
using Npgsql;
using NpgsqlTypes;
using Shared;
using YamlDotNet.Serialization;

namespace AggregateEventPublisher;

/// <summary>
/// Описание JOIN'а для поиска целевой колонки в связанной таблице.
/// </summary>
public class RelationJoin
{
    /// <summary>
    /// Имя таблицы, к которой выполняется JOIN.
    /// </summary>
    public string Table { get; set; } = string.Empty;

    /// <summary>
    /// Алиас таблицы в JOIN (опционально).
    /// </summary>
    public string? Alias { get; set; }

    /// <summary>
    /// Условие ON (может содержать плейсхолдер {id}).
    /// </summary>
    public string On { get; set; } = string.Empty;

    /// <summary>
    /// Дополнительное условие WHERE (может содержать плейсхолдер {id}).
    /// </summary>
    public string? Where { get; set; }
}

/// <summary>
/// Правило поиска целевой колонки (например, contract_id) для сущности.
/// </summary>
public class RelationEntry
{
    /// <summary>
    /// Целевая колонка, содержащая ID агрегата.
    /// </summary>
    [YamlMember(Alias = "contract_id_column")]
    public string TargetColumn { get; set; } = string.Empty;

    /// <summary>
    /// Первичный ключ исходной таблицы.
    /// </summary>
    public string PkColumn { get; set; } = string.Empty;

    /// <summary>
    /// Список JOIN'ов для построения SQL-запроса.
    /// </summary>
    public List<RelationJoin> Joins { get; set; } = new();
}

/// <summary>
/// Находит ID агрегата (например, contract_id) для CDC-записи через SQL-запрос с JOIN'ами.
/// </summary>
public class RelationsLookup : IRelationsLookup
{
    private readonly Dictionary<string, RelationEntry> _relations;
    private readonly string _connectionString;
    private readonly string _schema;
    private readonly ILogger<RelationsLookup> _logger;

    /// <summary>
    /// Маппинг имён типов PostgreSQL в NpgsqlDbType для указания точного типа параметра.
    /// </summary>
    private static readonly Dictionary<string, NpgsqlDbType> PgTypeToNpgsqlDbType = new(StringComparer.OrdinalIgnoreCase)
    {
        { "bigint", NpgsqlDbType.Bigint },
        { "integer", NpgsqlDbType.Integer },
        { "smallint", NpgsqlDbType.Smallint },
        { "numeric", NpgsqlDbType.Numeric },
        { "real", NpgsqlDbType.Real },
        { "double precision", NpgsqlDbType.Double },
        { "boolean", NpgsqlDbType.Boolean },
        { "text", NpgsqlDbType.Text },
        { "character varying", NpgsqlDbType.Varchar },
        { "date", NpgsqlDbType.Date },
        { "timestamp without time zone", NpgsqlDbType.Timestamp },
        { "timestamp with time zone", NpgsqlDbType.TimestampTz },
        { "jsonb", NpgsqlDbType.Jsonb },
        { "json", NpgsqlDbType.Json },
        { "bytea", NpgsqlDbType.Bytea },
    };

    /// <summary>
    /// Создаёт сервис поиска ID агрегата.
    /// </summary>
    /// <param name="relations">Правила поиска по сущностям.</param>
    /// <param name="connectionString">Строка подключения к PostgreSQL.</param>
    /// <param name="schema">Схема PostgreSQL, в которой находятся таблицы.</param>
    /// <param name="logger">Логгер.</param>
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
    /// Проверяет, настроено ли правило поиска для сущности (таблицы) в relations.
    /// </summary>
    /// <param name="entity">Имя сущности (таблицы).</param>
    /// <returns>true, если сущность присутствует в конфигурации relations.</returns>
    public virtual bool IsConfigured(string entity)
        => !string.IsNullOrEmpty(entity) && _relations.ContainsKey(entity);

    /// <summary>
    /// Возвращает ID агрегата для записи: берёт его из строки, если колонка уже присутствует,
    /// иначе выполняет SQL-запрос с JOIN'ами по первичному ключу.
    /// </summary>
    /// <param name="entity">Имя сущности (таблицы).</param>
    /// <param name="currentRow">Значения строки CDC-события.</param>
    /// <param name="targetColumn">Имя целевой колонки (допускается префикс таблицы через точку).</param>
    /// <param name="cancellationToken">Токен отмены.</param>
    /// <returns>ID агрегата или null, если найти его не удалось.</returns>
    public virtual async Task<object?> LookupIdAsync(
        string entity,
        Dictionary<string, CdcField> currentRow,
        string targetColumn,
        CancellationToken cancellationToken = default)
    {
        if (!_relations.TryGetValue(entity, out var relationConfig))
        {
            _logger.LogWarning("No relations configured for entity: {Entity}", entity);
            return null;
        }

        var columnName = ExtractColumnName(targetColumn);
        if (columnName != null && currentRow.TryGetValue(columnName, out var existingField) && existingField?.Value != null)
        {
            _logger.LogDebug("{TargetColumn} already present in row for entity={Entity}, skipping SQL lookup",
                targetColumn, entity);
            return ExtractValue(existingField.Value);
        }

        if (!currentRow.TryGetValue(relationConfig.PkColumn, out var pkField) || pkField?.Value == null)
        {
            _logger.LogWarning("PK column {PkColumn} not found in entity {Entity}", relationConfig.PkColumn, entity);
            return null;
        }
        var pkValue = ExtractValue(pkField.Value);

        var sql = BuildSql(entity, relationConfig);

        try
        {
            await using var conn = new NpgsqlConnection(_connectionString);
            await conn.OpenAsync(cancellationToken);

            await using var cmd = new NpgsqlCommand(sql, conn);

            // Определяем NpgsqlDbType по типу колонки из CdcField.Type
            // Это необходимо, т.к. WalReader может возвращать значения как string,
            // и мы должны указать реальный тип PostgreSQL (не bigint = text).
            var dbType = ResolveNpgsqlDbType(pkField.Type);
            var nativeValue = ConvertToNativeType(pkValue, dbType);
            cmd.Parameters.AddWithValue("@id", dbType, nativeValue ?? DBNull.Value);

            var result = await cmd.ExecuteScalarAsync(cancellationToken);

            if (result != null)
                _logger.LogDebug("Found {TargetColumn} for entity={Entity}, pk={PkValue}",
                    targetColumn, entity, pkValue);

            return result;
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "Failed to lookup {TargetColumn}: {SQL}", targetColumn, sql);
            return null;
        }
    }

    /// <summary>
    /// Батчевый поиск aggregateId: значения, уже присутствующие в строке, берутся без SQL,
    /// остальные запросы выполняются одним round-trip к PostgreSQL (NpgsqlBatch в одной транзакции).
    /// При ошибке батчевого выполнения выполняется fallback на построчный поиск, чтобы ошибка одного
    /// запроса не приводила к потере ID остальных сообщений батча.
    /// </summary>
    /// <param name="requests">Запросы на поиск (в порядке батча).</param>
    /// <param name="targetColumn">Имя целевой колонки (допускается префикс таблицы через точку).</param>
    /// <param name="cancellationToken">Токен отмены.</param>
    /// <returns>Список ID агрегатов в порядке <paramref name="requests"/>; null — ID не найден.</returns>
    public virtual async Task<IReadOnlyList<object?>> LookupIdsAsync(
        IReadOnlyList<RelationsLookupRequest> requests,
        string targetColumn,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(requests);
        if (requests.Count == 0)
            return Array.Empty<object?>();

        var columnName = ExtractColumnName(targetColumn);
        var results = new object?[requests.Count];
        var pending = new List<PendingLookup>(requests.Count);

        for (var i = 0; i < requests.Count; i++)
        {
            var request = requests[i];
            if (request?.Entity == null || request.CurrentRow == null)
            {
                results[i] = null;
                continue;
            }

            if (!_relations.TryGetValue(request.Entity, out var relationConfig))
            {
                _logger.LogWarning("No relations configured for entity: {Entity}", request.Entity);
                continue;
            }

            if (columnName != null
                && request.CurrentRow.TryGetValue(columnName, out var existingField)
                && existingField?.Value != null)
            {
                _logger.LogDebug("{TargetColumn} already present in row for entity={Entity}, skipping SQL lookup",
                    targetColumn, request.Entity);
                results[i] = ExtractValue(existingField.Value);
                continue;
            }

            if (!request.CurrentRow.TryGetValue(relationConfig.PkColumn, out var pkField) || pkField?.Value == null)
            {
                _logger.LogWarning("PK column {PkColumn} not found in entity {Entity}",
                    relationConfig.PkColumn, request.Entity);
                continue;
            }

            var pkValue = ExtractValue(pkField.Value);
            var dbType = ResolveNpgsqlDbType(pkField.Type);
            var nativeValue = ConvertToNativeType(pkValue, dbType);
            var sql = BuildSql(request.Entity, relationConfig);
            pending.Add(new PendingLookup(i, request, pkValue, sql, dbType, nativeValue));
        }

        if (pending.Count == 0)
            return results;

        try
        {
            await ExecuteBatchLookupAsync(pending, results, targetColumn, cancellationToken);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            _logger.LogError(ex,
                "Batch lookup of {TargetColumn} failed for {Count} requests, falling back to per-request lookup",
                targetColumn, pending.Count);
            foreach (var item in pending)
            {
                results[item.Index] = await LookupIdAsync(
                    item.Request.Entity,
                    item.Request.CurrentRow,
                    targetColumn,
                    cancellationToken);
            }
        }

        return results;
    }

    private async Task ExecuteBatchLookupAsync(
        List<PendingLookup> pending,
        object?[] results,
        string targetColumn,
        CancellationToken cancellationToken)
    {
        await using var conn = new NpgsqlConnection(_connectionString);
        await conn.OpenAsync(cancellationToken);

        // RepeatableRead даёт согласованный снимок БД для всех запросов батча.
        await using var transaction = await conn.BeginTransactionAsync(IsolationLevel.RepeatableRead, cancellationToken);

        await using var batch = new NpgsqlBatch(conn, transaction);
        foreach (var item in pending)
        {
            var command = new NpgsqlBatchCommand(item.Sql);
            command.Parameters.Add(new NpgsqlParameter("@id", item.DbType)
            {
                Value = item.NativeValue ?? DBNull.Value
            });
            batch.BatchCommands.Add(command);
        }

        await using var reader = await batch.ExecuteReaderAsync(cancellationToken);
        for (var i = 0; i < pending.Count; i++)
        {
            var item = pending[i];
            object? value = null;
            if (await reader.ReadAsync(cancellationToken))
            {
                value = await reader.IsDBNullAsync(0, cancellationToken) ? null : reader.GetValue(0);
            }

            results[item.Index] = value;
            if (value != null)
            {
                _logger.LogDebug("Found {TargetColumn} for entity={Entity}, pk={PkValue}",
                    targetColumn, item.Request.Entity, item.PkValue);
            }

            if (i < pending.Count - 1)
                await reader.NextResultAsync(cancellationToken);
        }

        await transaction.CommitAsync(cancellationToken);
    }

    private sealed record PendingLookup(
        int Index,
        RelationsLookupRequest Request,
        object? PkValue,
        string Sql,
        NpgsqlDbType DbType,
        object? NativeValue);

    private static object? ExtractValue(object? value)
    {
        if (value is JsonElement je)
        {
            return je.ValueKind switch
            {
                JsonValueKind.String => je.GetString(),
                JsonValueKind.Number => je.TryGetInt64(out var l) ? l : (object)je.GetDouble(),
                JsonValueKind.True => true,
                JsonValueKind.False => false,
                JsonValueKind.Null => null,
                _ => je.GetRawText()
            };
        }
        return value;
    }

    /// <summary>
    /// Определяет NpgsqlDbType по имени типа PostgreSQL из CdcField.Type.
    /// Если тип не найден, возвращает NpgsqlDbType.Text (безопасный fallback).
    /// </summary>
    internal static NpgsqlDbType ResolveNpgsqlDbType(string? pgTypeName)
    {
        if (string.IsNullOrEmpty(pgTypeName))
            return NpgsqlDbType.Text;

        return PgTypeToNpgsqlDbType.TryGetValue(pgTypeName, out var dbType)
            ? dbType
            : NpgsqlDbType.Text;
    }

    /// <summary>
    /// Конвертирует значение в нативный .NET тип, соответствующий NpgsqlDbType.
    /// Необходимо, т.к. WalReader сохраняет все значения как string,
    /// а Npgsql не умеет автоматически конвертировать string в числовые типы.
    /// </summary>
    internal static object? ConvertToNativeType(object? value, NpgsqlDbType dbType)
    {
        if (value is not string strValue)
            return value;

        if (string.IsNullOrEmpty(strValue))
            return null;

        try
        {
            return dbType switch
            {
                NpgsqlDbType.Bigint => long.Parse(strValue, CultureInfo.InvariantCulture),
                NpgsqlDbType.Integer => int.Parse(strValue, CultureInfo.InvariantCulture),
                NpgsqlDbType.Smallint => short.Parse(strValue, CultureInfo.InvariantCulture),
                NpgsqlDbType.Numeric => decimal.Parse(strValue, CultureInfo.InvariantCulture),
                NpgsqlDbType.Real => float.Parse(strValue, CultureInfo.InvariantCulture),
                NpgsqlDbType.Double => double.Parse(strValue, CultureInfo.InvariantCulture),
                NpgsqlDbType.Boolean => strValue == "true" || strValue == "1" || strValue == "t",
                NpgsqlDbType.Date or NpgsqlDbType.Timestamp or NpgsqlDbType.TimestampTz
                    => PostgresTimestampParser.TryParse(strValue, out var dt) ? dt : value,
                _ => value
            };
        }
        catch (FormatException)
        {
            // Если не удалось распарсить — возвращаем как есть, Npgsql сам выдаст ошибку
            return value;
        }
    }

    private static string? ExtractColumnName(string columnName)
    {
        if (string.IsNullOrEmpty(columnName))
            return null;

        var dotIndex = columnName.LastIndexOf('.');
        return dotIndex >= 0 ? columnName[(dotIndex + 1)..] : columnName;
    }

    /// <summary>
    /// Строит SQL-запрос для поиска целевой колонки.
    /// Без JOIN'ов: SELECT target FROM schema.entity WHERE entity.pk = @id.
    /// С JOIN'ами: FROM schema.entity + все JOIN'ы; WHERE собирается из всех join.Where через AND,
    /// а если ни один JOIN не задаёт Where — используется entity.pk = @id.
    /// </summary>
    internal string BuildSql(string entity, RelationEntry config)
    {
        var selectColumn = config.TargetColumn;
        var fromClause = $"{_schema}.{entity}";

        if (config.Joins.Count == 0)
        {
            return $"SELECT {selectColumn} FROM {fromClause} WHERE {entity}.{config.PkColumn} = @id";
        }

        var joinClauses = new List<string>(config.Joins.Count);
        var whereConditions = new List<string>();

        foreach (var join in config.Joins)
        {
            var joinTable = $"{_schema}.{join.Table}";
            if (!string.IsNullOrEmpty(join.Alias))
                joinTable += $" AS {join.Alias}";

            var onCondition = ResolveCondition(join.On);
            joinClauses.Add($"JOIN {joinTable} ON {onCondition}");

            if (!string.IsNullOrWhiteSpace(join.Where))
                whereConditions.Add(ResolveCondition(join.Where));
        }

        if (whereConditions.Count == 0)
            whereConditions.Add($"{entity}.{config.PkColumn} = @id");

        return $"SELECT {selectColumn} FROM {fromClause} " +
               $"{string.Join(" ", joinClauses)} " +
               $"WHERE {string.Join(" AND ", whereConditions)}";
    }

    private static string ResolveCondition(string condition)
    {
        return condition.Replace("{id}", "@id", StringComparison.Ordinal);
    }
}
