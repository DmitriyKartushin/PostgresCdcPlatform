using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using Npgsql.Replication;
using Npgsql.Replication.PgOutput;
using Npgsql.Replication.PgOutput.Messages;
using PrimeCdcRouter.Config;
using PrimeCdcRouter.Kafka;

namespace PrimeCdcRouter.WAL;

public sealed class WalReader : IAsyncDisposable
{
    private readonly string _connectionString;
    private readonly ReplicationSettings _replicationSettings;
    private readonly List<TableMapping> _tableMappings;
    private readonly KafkaPublisher _kafkaPublisher;
    private readonly Serilog.ILogger _logger;

    private LogicalReplicationConnection? _conn;
    private readonly Dictionary<uint, RelationMessage> _relationCache = new();

    public WalReader(
        string connectionString,
        ReplicationSettings replicationSettings,
        List<TableMapping> tableMappings,
        KafkaPublisher kafkaPublisher,
        Serilog.ILogger logger)
    {
        _connectionString = connectionString;
        _replicationSettings = replicationSettings;
        _tableMappings = tableMappings;
        _kafkaPublisher = kafkaPublisher;
        _logger = logger;
    }

    public async Task StartAsync(CancellationToken cancellationToken)
    {
        _logger.Information("Starting WAL reader (pgoutput, Npgsql 10.0.2)...");

        _conn = new LogicalReplicationConnection(_connectionString);
        await _conn.Open(cancellationToken);

        var slot = new PgOutputReplicationSlot(_replicationSettings.SlotName);
        var options = new PgOutputReplicationOptions(
            publicationName: _replicationSettings.PublicationName,
            protocolVersion: 1);

        await foreach (var msg in _conn.StartReplication(slot, options, cancellationToken))
        {
            await ProcessMessageAsync(msg, cancellationToken);
            _conn.SetReplicationStatus(msg.WalEnd);
        }
    }

    private async Task ProcessMessageAsync(PgOutputReplicationMessage msg, CancellationToken ct)
    {
        switch (msg)
        {
            case RelationMessage rel:
                _relationCache[rel.RelationId] = rel;
                break;

            case InsertMessage ins:
                await HandleInsert(ins, ct);
                break;

            case UpdateMessage upd:
                await HandleUpdate(upd, ct);
                break;

            case DeleteMessage del:
                await HandleDelete(del, ct);
                break;
        }
    }

    private async Task HandleInsert(InsertMessage msg, CancellationToken ct)
    {
        if (!_relationCache.TryGetValue(msg.Relation.RelationId, out var rel))
            return;

        var mapping = _tableMappings.FirstOrDefault(m => m.TableName == rel.RelationName);
        if (mapping == null)
            return;

        var after = await ExtractRowAsync(rel, msg.NewRow, ct);

        var cdc = new CdcMessage
        {
            Product = "prime",
            Entity = mapping.Entity,
            Op = "INSERT",
            Key = ExtractKey(mapping, after),
            Aggregate = ExtractAggregate(mapping, after),
            Before = null,
            After = after,
            TsMs = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds()
        };

        await _kafkaPublisher.PublishAsync(cdc, ct);
    }

    private async Task HandleUpdate(UpdateMessage msg, CancellationToken ct)
    {
        if (!_relationCache.TryGetValue(msg.Relation.RelationId, out var rel))
            return;

        var mapping = _tableMappings.FirstOrDefault(m => m.TableName == rel.RelationName);
        if (mapping == null)
            return;

        var after = await ExtractRowAsync(rel, msg.NewRow, ct);

        var cdc = new CdcMessage
        {
            Product = "prime",
            Entity = mapping.Entity,
            Op = "UPDATE",
            Key = ExtractKey(mapping, after),
            Aggregate = ExtractAggregate(mapping, after),
            Before = null,
            After = after,
            TsMs = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds()
        };

        await _kafkaPublisher.PublishAsync(cdc, ct);
    }

    private Task HandleDelete(DeleteMessage msg, CancellationToken ct)
    {
        // В Npgsql 10.0.2 DeleteMessage не содержит ни Key, ни OldRow.
        // Здесь просто фиксируем факт удаления; ключ восстанавливается на стороне потребителя,
        // если он хранит агрегат и знает lastKnownKey.
        _logger.Warning("DELETE received for relation {RelationId}, but no key/row is available in Npgsql 10.0.2 API.",
            msg.Relation.RelationId);

        var rel = _relationCache.TryGetValue(msg.Relation.RelationId, out var r) ? r : null;
        var entity = rel != null
            ? _tableMappings.FirstOrDefault(m => m.TableName == rel.RelationName)?.Entity
            : null;

        var cdc = new CdcMessage
        {
            Product = "prime",
            Entity = entity,
            Op = "DELETE",
            Key = null,
            Aggregate = null,
            Before = null,
            After = null,
            TsMs = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds()
        };

        return _kafkaPublisher.PublishAsync(cdc, ct);
    }

    private static async Task<Dictionary<string, object?>> ExtractRowAsync(
        RelationMessage rel,
        ReplicationTuple tuple,
        CancellationToken ct)
    {
        var dict = new Dictionary<string, object?>();
        var index = 0;

        await foreach (var value in tuple.WithCancellation(ct))
        {
            var col = rel.Columns[index];
            dict[col.ColumnName] = value.Get<string?>();
            index++;
        }

        return dict;
    }

    private static Dictionary<string, object?> ExtractKey(
        TableMapping mapping,
        Dictionary<string, object?> row)
    {
        var key = new Dictionary<string, object?>();

        foreach (var k in mapping.Key)
        {
            if (row.TryGetValue(k, out var v))
                key[k] = v;
        }

        return key;
    }

    private static AggregateInfo? ExtractAggregate(
        TableMapping mapping,
        Dictionary<string, object?> row)
    {
        if (mapping.AggregateType == null || mapping.AggregateIdColumn == null)
            return null;

        return new AggregateInfo
        {
            Type = mapping.AggregateType,
            Id = row.TryGetValue(mapping.AggregateIdColumn, out var id) ? id : null
        };
    }

    public async ValueTask DisposeAsync()
    {
        if (_conn != null)
            await _conn.DisposeAsync();
    }
}
