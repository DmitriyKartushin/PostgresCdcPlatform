using Shared;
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
    private readonly KafkaPublisher _kafkaPublisher;
    private readonly ILogger<WalReader> _logger;
    private readonly MappingResolver _resolver;

    private LogicalReplicationConnection? _conn;
    private readonly Dictionary<uint, RelationMessage> _relationCache = new();

    public WalReader(
        string connectionString,
        ReplicationSettings replicationSettings,
        KafkaPublisher kafkaPublisher,
        ILogger<WalReader> logger,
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
        _logger.LogInformation("Starting WAL reader (pgoutput, Npgsql 10.0.2)...");

        _conn = new LogicalReplicationConnection(_connectionString);
        await _conn.Open(cancellationToken);

        var slot = new PgOutputReplicationSlot(_replicationSettings.SlotName);
        var options = new PgOutputReplicationOptions(
            publicationName: _replicationSettings.PublicationName,
            protocolVersion: 1);

        await foreach (var msg in _conn.StartReplication(slot, options, cancellationToken))
        {
            _logger.LogDebug("WAL MSG: {Type}", msg.GetType().Name);

            await ProcessMessageAsync(msg, cancellationToken);
            _conn.SetReplicationStatus(msg.WalEnd);
        }
    }

    private async Task ProcessMessageAsync(PgOutputReplicationMessage msg, CancellationToken ct)
    {
        switch (msg)
        {
            case RelationMessage rel:
                _logger.LogDebug("Relation: {Schema}.{Table} (RelId={Id})",
                    rel.Namespace, rel.RelationName, rel.RelationId);

                _relationCache[rel.RelationId] = rel;
                break;

            case InsertMessage ins:
                _logger.LogDebug("InsertMessage for RelId={Id}", ins.Relation.RelationId);
                await HandleInsert(ins, ct);
                break;

            case UpdateMessage upd:
                _logger.LogDebug("UpdateMessage for RelId={Id}", upd.Relation.RelationId);
                await HandleUpdate(upd, ct);
                break;

            case DeleteMessage del:
                _logger.LogDebug("DeleteMessage for RelId={Id}", del.Relation.RelationId);
                await HandleDelete(del, ct);
                break;
        }
    }

    private async Task HandleInsert(InsertMessage msg, CancellationToken ct)
    {
        if (!_relationCache.TryGetValue(msg.Relation.RelationId, out var rel))
            return;

        var mapping = _resolver.Resolve(rel.Namespace, rel.RelationName);
        if (mapping == null)
            return;

        var after = await ExtractRowAsync(rel, msg.NewRow, ct, mapping.Exclude);

        var cdc = new CdcMessage
        {
            Product = rel.Namespace,
            Table = rel.RelationName,
            Op = "INSERT",
            Key = ExtractKey(mapping, after),
            Before = null,
            After = after,
            TsMs = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds()
        };

        _logger.LogInformation("CDC INSERT {Schema}.{Table} → {Topics}",
            rel.Namespace, rel.RelationName, string.Join(",", mapping.Topic));

        await _kafkaPublisher.PublishAsync(cdc, mapping.Topic, ct);
    }

    private async Task HandleUpdate(UpdateMessage msg, CancellationToken ct)
    {
        if (!_relationCache.TryGetValue(msg.Relation.RelationId, out var rel))
            return;

        var mapping = _resolver.Resolve(rel.Namespace, rel.RelationName);
        if (mapping == null)
            return;

        var after = await ExtractRowAsync(rel, msg.NewRow, ct, mapping.Exclude);

        // Извлекаем старые значения (Before) из OldRow, если они доступны.
        // pgoutput предоставляет OldRow только в FullUpdateMessage (REPLICA IDENTITY = FULL).
        // В DefaultUpdateMessage и IndexUpdateMessage старые данные недоступны.
        Dictionary<string, CdcField>? before = null;
        if (msg is FullUpdateMessage fullMsg)
        {
            before = await ExtractRowAsync(rel, fullMsg.OldRow, ct, mapping.Exclude);
        }

        var cdc = new CdcMessage
        {
            Product = rel.Namespace,
            Table = rel.RelationName,
            Op = "UPDATE",
            Key = ExtractKey(mapping, after),
            Before = before,
            After = after,
            TsMs = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds()
        };

        _logger.LogInformation("CDC UPDATE {Schema}.{Table} → {Topics}",
            rel.Namespace, rel.RelationName, string.Join(",", mapping.Topic));

        await _kafkaPublisher.PublishAsync(cdc, mapping.Topic, ct);
    }

    private async Task HandleDelete(DeleteMessage msg, CancellationToken ct)
    {
        if (!_relationCache.TryGetValue(msg.Relation.RelationId, out var rel))
        {
            _logger.LogWarning("DELETE received for unknown relation {RelationId}", msg.Relation.RelationId);
            return;
        }

        var mapping = _resolver.Resolve(rel.Namespace, rel.RelationName);
        if (mapping == null)
            return;

        // Извлекаем ключ из сообщения об удалении.
        // pgoutput может прислать:
        //   - FullDeleteMessage — содержит OldRow (полная строка до удаления)
        //   - KeyDeleteMessage  — содержит Key (только значения ключевых колонок)
        //   - DeleteMessage     — базовый класс, без данных (если REPLICA IDENTITY = NOTHING)
        Dictionary<string, CdcField> key;
        Dictionary<string, CdcField>? before;

        switch (msg)
        {
            case FullDeleteMessage full:
                before = await ExtractRowAsync(rel, full.OldRow, ct, mapping.Exclude);
                key = ExtractKey(mapping, before);
                break;

            case KeyDeleteMessage keyMsg:
                // KeyDeleteMessage.Key — это ReplicationTuple, из которого нужно извлечь значения
                before = null;
                key = new Dictionary<string, CdcField>();
                var keyIndex = 0;
                await foreach (var value in keyMsg.Key.WithCancellation(ct))
                {
                    var col = rel.Columns[keyIndex];
                    if (mapping.Key.Contains(col.ColumnName))
                    {
                        var typeName = PgTypeNames.TryGetValue(col.DataTypeId, out var name)
                            ? name
                            : $"unknown-oid-{col.DataTypeId}";
                        key[col.ColumnName] = new CdcField
                        {
                            Value = await value.Get<string?>(),
                            Type = typeName
                        };
                    }
                    keyIndex++;
                }
                break;

            default:
                _logger.LogWarning("DELETE received without key data for {Schema}.{Table} (msg type: {MsgType})",
                    rel.Namespace, rel.RelationName, msg.GetType().Name);
                return;
        }

        var cdc = new CdcMessage
        {
            Product = rel.Namespace,
            Table = rel.RelationName,
            Op = "DELETE",
            Key = key,
            Before = before,
            After = null,
            TsMs = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds()
        };

        _logger.LogInformation("CDC DELETE {Schema}.{Table} → {Topics}",
            rel.Namespace, rel.RelationName, string.Join(",", mapping.Topic));

        await _kafkaPublisher.PublishAsync(cdc, mapping.Topic, ct);
    }

    public async ValueTask DisposeAsync()
    {
        if (_conn != null)
            await _conn.DisposeAsync();
    }


    // -------------------------
    // Helpers
    // -------------------------
    /// <summary>
    /// Маппинг OID типов PostgreSQL в человекочитаемые имена.
    /// Используется для передачи типов колонок в CdcMessage.ColumnTypes.
    /// </summary>
    private static readonly Dictionary<uint, string> PgTypeNames = new()
    {
        { 16, "boolean" },
        { 17, "bytea" },
        { 20, "bigint" },
        { 21, "smallint" },
        { 23, "integer" },
        { 25, "text" },
        { 700, "real" },
        { 701, "double precision" },
        { 1043, "character varying" },
        { 1082, "date" },
        { 1114, "timestamp without time zone" },
        { 1184, "timestamp with time zone" },
        { 1700, "numeric" },
        { 3802, "jsonb" },
        { 114, "json" },
    };

    private static async Task<Dictionary<string, CdcField>> ExtractRowAsync(
        RelationMessage rel,
        ReplicationTuple tuple,
        CancellationToken ct,
        List<string> excludeColumns)
    {
        var result = new Dictionary<string, CdcField>();
        var index = 0;

        await foreach (var value in tuple.WithCancellation(ct))
        {
            var col = rel.Columns[index];
            
            // Пропускаем колонки, указанные в Exclude
            if (excludeColumns.Contains(col.ColumnName))
            {
                index++;
                continue;
            }
            
            // ВАЖНО: value.Get<string?>() возвращает ValueTask<string?>, который нужно await'ить
            // Без await ValueTask сериализуется как объект с свойствами IsCanceled, IsCompleted и т.д.
            var typeName = PgTypeNames.TryGetValue(col.DataTypeId, out var name)
                ? name
                : $"unknown-oid-{col.DataTypeId}";

            result[col.ColumnName] = new CdcField
            {
                Value = await value.Get<string?>(),
                Type = typeName
            };
            
            index++;
        }

        return result;
    }

    private static Dictionary<string, CdcField> ExtractKey(
        TableMapping mapping,
        Dictionary<string, CdcField> row)
    {
        var key = new Dictionary<string, CdcField>();

        foreach (var k in mapping.Key)
        {
            if (row.TryGetValue(k, out var v))
                key[k] = v;
        }

        return key;
    }
}