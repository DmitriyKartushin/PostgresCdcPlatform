using Dapper;
using Microsoft.Data.SqlClient;
using Serilog;

namespace KafkaDbSinkRouter.Repositories;

public class IntegrationRepository : IIntegrationRepository
{
    private readonly string _connectionString;
    private readonly ILogger<IntegrationRepository> _logger;

    public IntegrationRepository(string connectionString, ILogger<IntegrationRepository> logger)
    {
        _connectionString = connectionString;
        _logger = logger;
    }

    public async Task UpsertAsync(string schema, string tableName, Dictionary<string, object?> data, Dictionary<string, object> key, CancellationToken ct = default)
    {
        var fullTableName = $"[{schema}].[{tableName}]";
        
        if (data == null || data.Count == 0) return;

        var columns = data.Keys.ToList();
        var values = data.Values.ToList();

        var setClauses = columns.Select(c => $"[{c}] = @{c}");
        var setClause = string.Join(", ", setClauses);

        var keyColumns = key.Keys.ToList();
        var keyConditions = keyColumns.Select(k => $"t.[{k}] = @{k}");
        var keyCondition = string.Join(" AND ", keyConditions);

        var columnList = string.Join(", ", columns.Select(c => $"[{c}]"));
        var paramList = string.Join(", ", columns.Select(c => $"@{c}"));

        var sql = $@"
            IF EXISTS (SELECT 1 FROM {fullTableName} t WHERE {keyCondition})
            BEGIN
                UPDATE {fullTableName} SET {setClause} WHERE {keyCondition}
            END
            ELSE
            BEGIN
                INSERT INTO {fullTableName} ({columnList}) VALUES ({paramList})
            END
        ";

        using var conn = new SqlConnection(_connectionString);
        await conn.OpenAsync(ct);

        var parameters = new DynamicParameters();
        foreach (var kvp in data)
        {
            parameters.Add(kvp.Key, kvp.Value ?? DBNull.Value);
        }

        await conn.ExecuteAsync(sql, parameters).WaitAsync(ct);
        
        _logger.LogDebug("Upserted {Schema}.{Table} with key={Key}", schema, tableName, string.Join(",", key));
    }

    public async Task DeleteAsync(string schema, string tableName, Dictionary<string, object> key, CancellationToken ct = default)
    {
        var fullTableName = $"[{schema}].[{tableName}]";
        
        var keyConditions = key.Keys.Select(k => $"[{k}] = @{k}");
        var keyCondition = string.Join(" AND ", keyConditions);

        var sql = $"DELETE FROM {fullTableName} WHERE {keyCondition}";

        using var conn = new SqlConnection(_connectionString);
        await conn.OpenAsync(ct);

        var parameters = new DynamicParameters();
        foreach (var kvp in key)
        {
            parameters.Add(kvp.Key, kvp.Value ?? DBNull.Value);
        }

        await conn.ExecuteAsync(sql, parameters).WaitAsync(ct);
        
        _logger.LogDebug("Deleted {Schema}.{Table} with key={Key}", schema, tableName, string.Join(",", key));
    }
}
