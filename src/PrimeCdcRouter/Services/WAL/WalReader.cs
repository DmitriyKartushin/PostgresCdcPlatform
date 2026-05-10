using Npgsql.Replication;
using Npgsql.Replication.PgOutput;
using Npgsql.Replication.PgOutput.Messages;
using PrimeCdcRouter.Config;
using PrimeCdcRouter.Kafka;
using PrimeCdcRouter.Mapping;

namespace PrimeCdcRouter.WAL;

public sealed class WalReader : IAsyncDisposable
{
    private readonly string _connectionString;
    private readonly ReplicationSettings _replicationSettings;
    private readonly KafkaPublisher _kafkaPublisher;
    private readonly Serilog.ILogger _logger;
    private readonly MappingResolver _resolver;

    private LogicalReplicationConnection? _conn;
    private readonly Dictionary<uint, RelationMessage> _relationCache = new();

    public WalReader(
        string connectionString,
        ReplicationSettings replicationSettings,
        KafkaPublisher kafkaPublisher,
        Serilog.ILogger logger,
        MappingResolver resolver)
    {
        _connectionString = connectionString;
        _replicationSettings = replicationSettings;
        _kafkaPublisher = kafkaPublisher;
        _logger = logger;
        _resolver = resolver;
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

    // -------------------------
    // INSERT
    // -------------------------
    private async Task HandleInsert(InsertMessage msg, CancellationToken ct)
    {
        if (!_relationCache.TryGetValue(msg.Relation.RelationId, out var rel))
            return;

        var schema = rel.Namespace;
        var table = rel.RelationName;

        var mapping = _resolver.Resolve(schema, table);
        if (mapping == null)
            return;

        var after = await ExtractRowAsync(rel, msg.NewRow, ct);

        var cdc = new CdcMessage
        {
            Product = schema,
            Table = table,
            Op = "INSERT",
            Key = ExtractKey(mapping, after),
            Before = null,
            After = after,
            TsMs = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds()
        };

        await _kafkaPublisher.PublishAsync(cdc, mapping.Topic, ct);
    }

    // -------------------------
    // UPDATE
    // -------------------------
    private async Task HandleUpdate(UpdateMessage msg, CancellationToken ct)
    {
        if (!_relationCache.TryGetValue(msg.Relation.RelationId, out var rel))
            return;

        var schema = rel.Namespace;
        var table = rel.RelationName;

        var mapping = _resolver.Resolve(schema, table);
        if (mapping == null)
            return;

        var after = await ExtractRowAsync(rel, msg.NewRow, ct);

        var cdc = new CdcMessage
        {
            Product = schema,
            Table = table,
            Op = "UPDATE",
            Key = ExtractKey(mapping, after),
            Before = null,
            After = after,
            TsMs = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds()
        };

        await _kafkaPublisher.PublishAsync(cdc, mapping.Topic, ct);
    }

    // -------------------------
    // DELETE
    // -------------------------
    private Task HandleDelete(DeleteMessage msg, CancellationToken ct)
    {
        if (!_relationCache.TryGetValue(msg.Relation.RelationId, out var rel))
        {
            _logger.Warning("DELETE received for unknown relation {RelationId}", msg.Relation.RelationId);
            return Task.CompletedTask;
        }

        var schema = rel.Namespace;
        var table = rel.RelationName;

        var mapping = _resolver.Resolve(schema, table);
        if (mapping == null)
        {
            _logger.Warning("No mapping found for {Schema}.{Table}", schema, table);
            return Task.CompletedTask;
        }

        var cdc = new CdcMessage
        {
            Product = schema,
            Table = table,
            Op = "DELETE",
            Key = null,
            Before = null,
            After = null,
            TsMs = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds()
        };

        return _kafkaPublisher.PublishAsync(cdc, mapping.Topic, ct);
    }

    // -------------------------
    // Helpers
    // -------------------------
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

    public async ValueTask DisposeAsync()
    {
        if (_conn != null)
            await _conn.DisposeAsync();
    }
}
