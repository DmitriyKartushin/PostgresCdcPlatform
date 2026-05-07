using Npgsql;
using Npgsql.Replication;
using Npgsql.Replication.TestDecoding;
using PrimeCdcRouter.Config;
using PrimeCdcRouter.Kafka;
using PrimeCdcRouter.Relations;

namespace PrimeCdcRouter.WAL;

public class WalReader : IAsyncDisposable
{
    private readonly string _connectionString;
    private readonly ReplicationSettings _replicationSettings;
    private readonly List<TableMapping> _tableMappings;
    private readonly Dictionary<string, List<RelationEntry>> _relations;
    private readonly KafkaPublisher _kafkaPublisher;
    private readonly Serilog.ILogger _logger;
    private LogicalReplicationConnection? _replicationConnection;

    public WalReader(
        string connectionString,
        ReplicationSettings replicationSettings,
        List<TableMapping> tableMappings,
        Dictionary<string, List<RelationEntry>> relations,
        KafkaPublisher kafkaPublisher,
        Serilog.ILogger logger)
    {
        _connectionString = connectionString;
        _replicationSettings = replicationSettings;
        _tableMappings = tableMappings;
        _relations = relations;
        _kafkaPublisher = kafkaPublisher;
        _logger = logger;
    }

    public async Task StartAsync(CancellationToken cancellationToken)
    {
        _logger.Information("Starting WAL reader for Prime domain...");

        // Build replication connection string
        var csb = new NpgsqlConnectionStringBuilder(_connectionString);
        csb["Replication"] = "database";

        _replicationConnection = new LogicalReplicationConnection(csb.ToString());
        await Task.Run(() => _replicationConnection.Open(cancellationToken), cancellationToken);

        await CreatePublicationIfNotExistsAsync(cancellationToken);
        await CreateReplicationSlotIfNotExistsAsync(cancellationToken);

        var slotName = _replicationSettings.SlotName;
        var slot = new TestDecodingReplicationSlot(slotName);

        _logger.Information("Starting logical replication from slot: {SlotName}", slotName);

        await foreach (var message in _replicationConnection.StartReplication(
                           slot,
                           cancellationToken,
                           new TestDecodingOptions(includeXids: true, includeTimestamp: true)))
        {
            await ProcessMessageAsync(message, cancellationToken);
        }
    }

    private async Task CreatePublicationIfNotExistsAsync(CancellationToken cancellationToken)
    {
        var publicationName = _replicationSettings.PublicationName;
        var tables = string.Join(", ", _tableMappings.Select(m => $"prime.{m.TableName}"));

        await using var conn = new NpgsqlConnection(_connectionString);
        await conn.OpenAsync(cancellationToken);

        var checkSql = "SELECT COUNT(*) FROM pg_publication WHERE pubname = @pubName";
        await using var checkCmd = new NpgsqlCommand(checkSql, conn);
        checkCmd.Parameters.AddWithValue("pubName", publicationName);

        var exists = (long)(await checkCmd.ExecuteScalarAsync(cancellationToken))!;

        if (exists == 0)
        {
            var createSql = $"CREATE PUBLICATION {publicationName} FOR TABLE {tables}";
            await using var createCmd = new NpgsqlCommand(createSql, conn);
            await createCmd.ExecuteNonQueryAsync(cancellationToken);
            _logger.Information("Created publication: {PublicationName}", publicationName);
        }
        else
        {
            _logger.Information("Publication already exists: {PublicationName}", publicationName);
        }
    }

    private async Task CreateReplicationSlotIfNotExistsAsync(CancellationToken cancellationToken)
    {
        var slotName = _replicationSettings.SlotName;

        await using var conn = new NpgsqlConnection(_connectionString);
        await conn.OpenAsync(cancellationToken);

        var checkSql = "SELECT COUNT(*) FROM pg_replication_slots WHERE slot_name = @slotName";
        await using var checkCmd = new NpgsqlCommand(checkSql, conn);
        checkCmd.Parameters.AddWithValue("slotName", slotName);

        var exists = (long)(await checkCmd.ExecuteScalarAsync(cancellationToken))!;

        if (exists == 0)
        {
            // Use wal2json plugin for JSON output
            var createSql = $"SELECT pg_create_logical_replication_slot('{slotName}', 'wal2json')";
            await using var createCmd = new NpgsqlCommand(createSql, conn);
            await createCmd.ExecuteNonQueryAsync(cancellationToken);
            _logger.Information("Created replication slot with wal2json: {SlotName}", slotName);
        }
        else
        {
            _logger.Information("Replication slot already exists: {SlotName}", slotName);
        }
    }

    private async Task ProcessMessageAsync(TestDecodingData message, CancellationToken cancellationToken)
    {
        var data = message.Data;

        // Skip BEGIN/COMMIT transaction markers
        if (data.StartsWith("BEGIN") || data.StartsWith("COMMIT"))
        {
            _logger.Debug("Transaction marker: {Data}", data);
            return;
        }

        try
        {
            var cdcMessage = ParseTestDecodingData(data);
            if (cdcMessage != null)
            {
                await _kafkaPublisher.PublishAsync(cdcMessage, cancellationToken);
            }
        }
        catch (Exception ex)
        {
            _logger.Warning(ex, "Failed to parse test_decoding data: {Data}", data);
        }
    }

    private CdcMessage? ParseTestDecodingData(string data)
    {
        // Format: "table <schema>.<table>: <OP>: col1[type]:value1 col2[type]:value2 ..."
        // Example: "table prime.contracts: INSERT: contract_id[bigint]:1 product_code[character varying]:'Prime.Family'"

        if (!data.StartsWith("table "))
            return null;

        var colonIdx1 = data.IndexOf(':', 6);
        if (colonIdx1 < 0) return null;

        var schemaTable = data.Substring(6, colonIdx1 - 6).Trim();
        var dotIdx = schemaTable.IndexOf('.');
        if (dotIdx < 0) return null;

        var schema = schemaTable.Substring(0, dotIdx);
        var table = schemaTable.Substring(dotIdx + 1);

        if (schema != "prime")
            return null;

        var mapping = _tableMappings.FirstOrDefault(m => m.TableName == table);
        if (mapping == null)
            return null;

        var colonIdx2 = data.IndexOf(':', colonIdx1 + 1);
        if (colonIdx2 < 0) return null;

        var opText = data.Substring(colonIdx1 + 1, colonIdx2 - colonIdx1 - 1).Trim();
        var op = opText.ToUpperInvariant() switch
        {
            "INSERT" => "INSERT",
            "UPDATE" => "UPDATE",
            "DELETE" => "DELETE",
            _ => opText.ToUpperInvariant()
        };

        var columnsText = data.Substring(colonIdx2 + 1).Trim();
        var columns = ParseColumns(columnsText);

        // UPDATE: "old-key: ... new-tuple: ..."
        Dictionary<string, object?>? before = null;
        Dictionary<string, object?>? after = null;

        if (op == "UPDATE" && columnsText.Contains("new-tuple:"))
        {
            var newIdx = columnsText.IndexOf("new-tuple:");
            var oldPart = columnsText.Substring("old-key:".Length, newIdx - "old-key:".Length).Trim();
            var newPart = columnsText.Substring(newIdx + "new-tuple:".Length).Trim();
            before = ParseColumns(oldPart);
            after = ParseColumns(newPart);
        }
        else if (op == "DELETE")
        {
            before = columns;
        }
        else
        {
            after = columns;
        }

        var currentRow = after ?? before ?? new Dictionary<string, object?>();
        var key = new Dictionary<string, object>();
        foreach (var keyCol in mapping.Key)
        {
            if (currentRow.TryGetValue(keyCol, out var val) && val != null)
                key[keyCol] = val;
        }

        var aggregate = mapping.AggregateType != null && mapping.AggregateIdColumn != null
            ? new AggregateInfo
            {
                Type = mapping.AggregateType,
                Id = currentRow.TryGetValue(mapping.AggregateIdColumn, out var aggId) && aggId != null ? aggId : "unknown"
            }
            : null;

        return new CdcMessage
        {
            Product = "prime",
            Entity = mapping.Entity,
            Op = op,
            Key = key,
            Aggregate = aggregate,
            Before = before,
            After = after,
            TsMs = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds()
        };
    }

    private static Dictionary<string, object?> ParseColumns(string text)
    {
        // Parse "col1[type]:value1 col2[type]:'string value' col3[type]:null"
        var result = new Dictionary<string, object?>();
        var i = 0;

        while (i < text.Length)
        {
            // skip whitespace
            while (i < text.Length && char.IsWhiteSpace(text[i])) i++;
            if (i >= text.Length) break;

            // read column name up to '['
            var nameStart = i;
            while (i < text.Length && text[i] != '[') i++;
            if (i >= text.Length) break;
            var colName = text.Substring(nameStart, i - nameStart);

            // skip [type]
            while (i < text.Length && text[i] != ']') i++;
            if (i >= text.Length) break;
            i++; // skip ']'

            if (i >= text.Length || text[i] != ':') break;
            i++; // skip ':'

            // read value
            string? value;
            if (i < text.Length && text[i] == '\'')
            {
                // quoted string
                i++;
                var valStart = i;
                while (i < text.Length && text[i] != '\'') i++;
                value = text.Substring(valStart, i - valStart);
                if (i < text.Length) i++; // skip closing '
            }
            else
            {
                // unquoted value
                var valStart = i;
                while (i < text.Length && !char.IsWhiteSpace(text[i])) i++;
                var rawVal = text.Substring(valStart, i - valStart);
                value = rawVal == "null" ? null : rawVal;
            }

            result[colName] = value;
        }

        return result;
    }

    public async ValueTask DisposeAsync()
    {
        if (_replicationConnection is not null)
        {
            await _replicationConnection.DisposeAsync();
        }
    }
}
