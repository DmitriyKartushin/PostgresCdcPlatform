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

                // Записываем в cdc_sync для отслеживания
                await TrackSyncAsync(conn, transaction, message, cancellationToken);

                await transaction.CommitAsync(cancellationToken);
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

        var tableName = GetTableName(message.Entity);
        var columns = data.Keys.ToList();
        var values = data.Values.ToList();

        // Добавляем product колонку
        columns.Insert(0, "product");
        values.Insert(0, message.Product);

        // Строим MERGE запрос для идемпотентности
        var setClauses = columns.Select(c => $"[{c}] = @{c}");
        var setClause = string.Join(", ", setClauses);

        var keyColumns = message.Key.Keys.ToList();
        var keyConditions = keyColumns.Select(k => $"t.[{k}] = @{k}");
        var keyCondition = string.Join(" AND ", keyConditions);

        var columnList = string.Join(", ", columns.Select(c => $"[{c}]"));
        var paramList = string.Join(", ", columns.Select(c => $"@{c}"));

        var sql = $@"
            IF EXISTS (SELECT 1 FROM [{tableName}] t WHERE {keyCondition})
            BEGIN
                UPDATE [{tableName}] SET {setClause} WHERE {keyCondition}
            END
            ELSE
            BEGIN
                INSERT INTO [{tableName}] ({columnList}) VALUES ({paramList})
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
        var tableName = GetTableName(message.Entity);
        var keyConditions = message.Key.Keys.Select(k => $"[{k}] = @{k}");
        var keyCondition = string.Join(" AND ", keyConditions);

        var sql = $"DELETE FROM [{tableName}] WHERE {keyCondition}";

        await using var cmd = new SqlCommand(sql, conn, transaction);
        foreach (var kvp in message.Key)
        {
            cmd.Parameters.AddWithValue($"@{kvp.Key}", kvp.Value ?? DBNull.Value);
        }

        await cmd.ExecuteNonQueryAsync(ct);
        _logger.Debug("Deleted {Entity} with key={Key}", message.Entity, string.Join(",", message.Key));
    }

    private async Task TrackSyncAsync(SqlConnection conn, SqlTransaction transaction, CdcMessage message, CancellationToken ct)
    {
        var entityKey = string.Join(",", message.Key.Select(kvp => $"{kvp.Key}={kvp.Value}"));

        var sql = @"
            INSERT INTO [cdc_sync] (product, entity, entity_key, operation, processed_at)
            VALUES (@product, @entity, @entityKey, @operation, SYSUTCDATETIME())
        ";

        await using var cmd = new SqlCommand(sql, conn, transaction);
        cmd.Parameters.AddWithValue("@product", message.Product);
        cmd.Parameters.AddWithValue("@entity", message.Entity);
        cmd.Parameters.AddWithValue("@entityKey", entityKey);
        cmd.Parameters.AddWithValue("@operation", message.Op);

        await cmd.ExecuteNonQueryAsync(ct);
    }

    private static string GetTableName(string entity)
    {
        // Маппинг entity -> таблица
        return entity switch
        {
            "contracts" => "contracts",
            "contract_statuses" => "contracts", // статусы хранятся в contracts.status
            "participants" => "participants",
            "beneficiaries" => "participants", // бенефициары в participants
            "accounts" => "accounts",
            "account_balances" => "accounts", // балансы в accounts
            "operations" => "operations",
            "operation_items" => "operations", // items в operations
            "payments" => "payments",
            "payment_statuses" => "payments", // статусы в payments
            "requests" => "requests",
            "request_statuses" => "requests", // статусы в requests
            _ => entity
        };
    }
}
