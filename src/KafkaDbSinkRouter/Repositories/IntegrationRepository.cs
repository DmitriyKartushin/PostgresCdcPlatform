using Dapper;
using Microsoft.Data.SqlClient;
using Shared;

namespace KafkaDbSinkRouter.Repositories;

public class IntegrationRepository : IIntegrationRepository
{
    private readonly string _connectionString;
    private readonly ILogger<IntegrationRepository> _logger;

    public IntegrationRepository(
        string connectionString,
        ILogger<IntegrationRepository> logger)
    {
        _connectionString = connectionString;
        _logger = logger;
    }

    public async Task InsertAsync(string schema, string tableName, Dictionary<string, CdcField> data, Dictionary<string, CdcField> key, CancellationToken ct = default)
    {
        var fullTableName = $"[{schema}].[{tableName}]";
        
        if (data == null || data.Count == 0) return;

        _logger.LogDebug("Inserting into {Schema}.{Table} with columns={Columns}", schema, tableName, string.Join(",", data.Keys));
        
        var convertedData = ConvertValues(schema, tableName, data);
        var convertedKey = ConvertKeyValues(key);

        _logger.LogDebug("Converted data: {ConvertedData}", string.Join(",", convertedData.Select(kvp => $"{kvp.Key}={kvp.Value}")));

        var columns = convertedData.Keys.ToList();
        var columnList = string.Join(", ", columns.Select(c => $"[{c}]"));
        var paramList = string.Join(", ", columns.Select(c => $"@{c}"));

        // Формируем условие WHERE NOT EXISTS по ключевым колонкам
        // Например, для contracts: WHERE [contract_id] = @contract_id
        var keyColumns = convertedKey.Keys.ToList();
        var keyCondition = keyColumns.Select(k => $"[{k}] = @{k}");
        var keyConditionStr = string.Join(" AND ", keyCondition);

        using var conn = new SqlConnection(_connectionString);
        await conn.OpenAsync(ct);

        var parameters = new DynamicParameters();
        foreach (var kvp in convertedData)
        {
            var paramValue = kvp.Value ?? DBNull.Value;
            _logger.LogTrace("Adding parameter {ParamName} with value {ParamValue} (type={ParamType})",
                kvp.Key, paramValue, paramValue?.GetType().Name ?? "DBNull");
            parameters.Add(kvp.Key, paramValue);
        }
        // Добавляем параметры из key для WHERE NOT EXISTS
        foreach (var kvp in convertedKey)
        {
            parameters.Add(kvp.Key, kvp.Value ?? DBNull.Value);
        }

        // INSERT с защитой от дубликатов: если запись с таким ключом уже существует — пропускаем
        var sql = $@"
            INSERT INTO {fullTableName} ({columnList})
            SELECT {paramList}
            WHERE NOT EXISTS (
                SELECT 1 FROM {fullTableName}
                WHERE {keyConditionStr}
            )";
        _logger.LogDebug("Executing SQL: {Sql}", sql);
        await conn.ExecuteAsync(sql, parameters);
        
        _logger.LogDebug("Inserted {Schema}.{Table} with key={Key}", schema, tableName, string.Join(",", convertedKey));
    }

    public async Task UpdateAsync(string schema, string tableName, Dictionary<string, CdcField> data, Dictionary<string, CdcField> key, CancellationToken ct = default)
    {
        var fullTableName = $"[{schema}].[{tableName}]";
        
        if (data == null || data.Count == 0) return;

        var convertedData = ConvertValues(schema, tableName, data);
        var convertedKey = ConvertKeyValues(key);

        var columns = convertedData.Keys.ToList();
        var keyColumns = convertedKey.Keys.ToList();

        var setClauses = columns.Select(c => $"[{c}] = @{c}");
        var setClause = string.Join(", ", setClauses);

        var keyCondition = keyColumns.Select(k => $"[{k}] = @{k}");
        var keyConditionStr = string.Join(" AND ", keyCondition);

        using var conn = new SqlConnection(_connectionString);
        await conn.OpenAsync(ct);

        var parameters = new DynamicParameters();
        foreach (var kvp in convertedData)
        {
            parameters.Add(kvp.Key, kvp.Value ?? DBNull.Value);
        }
        // Добавляем параметры из key для WHERE условия
        // Например, для contracts: WHERE [contract_id]=@contract_id
        foreach (var kvp in convertedKey)
        {
            parameters.Add(kvp.Key, kvp.Value ?? DBNull.Value);
        }

        var sql = $"UPDATE {fullTableName} SET {setClause} WHERE {keyConditionStr}";
        await conn.ExecuteAsync(sql, parameters).WaitAsync(ct);
        
        _logger.LogDebug("Updated {Schema}.{Table} with key={Key}", schema, tableName, string.Join(",", convertedKey));
    }

    /// <summary>
    /// Конвертирует Dictionary<string, CdcField>, извлекая Value из каждого CdcField.
    /// Для datetime-колонок использует CdcField.Type для точного определения типа.
    /// </summary>
    private Dictionary<string, object?> ConvertValues(string schema, string table, Dictionary<string, CdcField> source)
    {
        var result = new Dictionary<string, object?>(source.Count);
        foreach (var kvp in source)
        {
            try
            {
                var field = kvp.Value;
                if (field == null)
                {
                    result[kvp.Key] = null;
                    continue;
                }

                var value = field.Value;
                var pgType = field.Type;

                // Если это datetime-колонка и значение — строка, парсим в DateTime
                if (value is string strValue && pgType != null && PostgresTimestampParser.IsDateTimeType(pgType))
                {
                    if (PostgresTimestampParser.TryParse(strValue, out var parsed))
                    {
                        _logger.LogTrace("Parsed datetime column {Schema}.{Table}.{Column}: '{Value}' → {Parsed} (pg_type={PgType})",
                            schema, table, kvp.Key, strValue, parsed, pgType);
                        result[kvp.Key] = parsed;
                        continue;
                    }

                    _logger.LogWarning(
                        "Column {Schema}.{Table}.{Column} is datetime type (pg_type={PgType}) but value '{Value}' could not be parsed. Passing as string.",
                        schema, table, kvp.Key, pgType, strValue);
                }

                result[kvp.Key] = value;
            }
            catch (Exception ex)
            {
                _logger.LogWarning(ex, "Failed to convert value for key={Key}, setting to null", kvp.Key);
                result[kvp.Key] = null;
            }
        }
        return result;
    }

    /// <summary>
    /// Конвертирует значения ключевых полей, извлекая Value из CdcField.
    /// Ключи не имеют columnTypes — они всегда строки или числа.
    /// </summary>
    private Dictionary<string, object> ConvertKeyValues(Dictionary<string, CdcField> source)
    {
        var result = new Dictionary<string, object>(source.Count);
        foreach (var kvp in source)
        {
            result[kvp.Key] = kvp.Value?.Value ?? throw new InvalidOperationException(
                $"Key value cannot be null for key: {kvp.Key}");
        }
        return result;
    }

    public async Task DeleteAsync(string schema, string tableName, Dictionary<string, CdcField> key, CancellationToken ct = default)
    {
        var fullTableName = $"[{schema}].[{tableName}]";
        
        // Конвертируем ключи, извлекая Value из CdcField
        var convertedKey = ConvertKeyValues(key);

        var keyConditions = convertedKey.Keys.Select(k => $"[{k}] = @{k}");
        var keyCondition = string.Join(" AND ", keyConditions);

        var sql = $"DELETE FROM {fullTableName} WHERE {keyCondition}";

        using var conn = new SqlConnection(_connectionString);
        await conn.OpenAsync(ct);

        var parameters = new DynamicParameters();
        foreach (var kvp in convertedKey)
        {
            parameters.Add(kvp.Key, kvp.Value ?? DBNull.Value);
        }

        await conn.ExecuteAsync(sql, parameters).WaitAsync(ct);
        
        _logger.LogDebug("Deleted {Schema}.{Table} with key={Key}", schema, tableName, string.Join(",", convertedKey));
    }
}
