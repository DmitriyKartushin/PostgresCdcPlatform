using Microsoft.Data.SqlClient;
using Serilog;

namespace KafkaDbSinkRouter.Writers;

/// <summary>
/// Пишет CDC-события в Integration Database (MSSQL) с идемпотентностью.
/// </summary>
public class IntegrationWriter
{
    private readonly string _connectionString;
    private readonly Serilog.ILogger _logger;

    public IntegrationWriter(string connectionString, Serilog.ILogger logger)
    {
        _connectionString = connectionString;
        _logger = logger;
    }

    /// <summary>
    /// Применяет CDC-событие к IntegrationDB.
    /// Идемпотентность: MERGE для INSERT/UPDATE, DELETE для DELETE.
    /// </summary>
    public async Task WriteAsync(CdcMessage message, CancellationToken cancellationToken = default)
    {
        try
        {
            await using var conn = new SqlConnection(_connectionString);
            await conn.OpenAsync(cancellationToken);

            await using var transaction = conn.BeginTransaction();

            try
            {
                switch (message.Op.ToUpperInvariant())
                {
                    case "INSERT":
                    case "UPDATE":
                        await UpsertAsync(conn, transaction, message, cancellationToken);
                        break;

                    case "DELETE":
                        await DeleteAsync(conn, transaction, message, cancellationToken);
                        break;

                    default:
                        _logger.Warning("Unknown operation: {Op}", message.Op);
                        break;
                }

                await transaction.CommitAsync(cancellationToken);
                
                LogSync(message);
            }
            catch
            {
                await transaction.RollbackAsync(cancellationToken);
                throw;
            }
        }
        catch (Exception ex)
        {
            _logger.Error(ex, "Failed to write CDC message: {Entity}, op={Op}", message.Entity, message.Op);
            throw;
        }
    }

    private async Task UpsertAsync(SqlConnection conn, SqlTransaction transaction, CdcMessage message, CancellationToken ct)
    {
        var data = message.After ?? message.Before;
        if (data == null || data.Count == 0) return;

        var schema = message.Product;
        var tableName = message.Entity;
        var fullTableName = $"[{schema}].[{tableName}]";
        
        var columns = data.Keys.ToList();
        var values = data.Values.ToList();

        // Строим MERGE запрос для идемпотентности
        var setClauses = columns.Select(c => $"[{c}] = @{c}");
        var setClause = string.Join(", ", setClauses);

        var keyColumns = message.Key.Keys.ToList();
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

        await using var cmd = new SqlCommand(sql, conn, transaction);
        for (int i = 0; i < columns.Count; i++)
        {
            cmd.Parameters.AddWithValue($"@{columns[i]}", values[i] ?? DBNull.Value);
        }

        await cmd.ExecuteNonQueryAsync(ct);
        _logger.Debug("Upserted {Entity} with key={Key}", message.Entity, string.Join(",", message.Key));
    }

    private async Task DeleteAsync(SqlConnection conn, SqlTransaction transaction, CdcMessage message, CancellationToken ct)
    {
        var schema = message.Product;
        var tableName = message.Entity;
        var fullTableName = $"[{schema}].[{tableName}]";
        
        var keyConditions = message.Key.Keys.Select(k => $"[{k}] = @{k}");
        var keyCondition = string.Join(" AND ", keyConditions);

        var sql = $"DELETE FROM {fullTableName} WHERE {keyCondition}";

        await using var cmd = new SqlCommand(sql, conn, transaction);
        foreach (var kvp in message.Key)
        {
            cmd.Parameters.AddWithValue($"@{kvp.Key}", kvp.Value ?? DBNull.Value);
        }

        await cmd.ExecuteNonQueryAsync(ct);
        _logger.Debug("Deleted {Entity} with key={Key}", message.Entity, string.Join(",", message.Key));
    }

    private void LogSync(CdcMessage message)
    {
        var entityKey = string.Join(",", message.Key.Select(kvp => $"{kvp.Key}={kvp.Value}"));
        
        _logger.Information(
            "CDC synced: product={Product} entity={Entity} key={EntityKey} op={Op}",
            message.Product,
            message.Entity,
            entityKey,
            message.Op);
    }

}
