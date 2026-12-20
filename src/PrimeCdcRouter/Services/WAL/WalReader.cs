using Shared;
using Npgsql.Replication;
using Npgsql.Replication.PgOutput;
using Npgsql.Replication.PgOutput.Messages;
using PrimeCdcRouter.Config;
using PrimeCdcRouter.Kafka;
using PrimeCdcRouter.Mapping;
using Shared.Observability;

namespace PrimeCdcRouter.WAL;

/// <summary>
/// Читает поток изменений из PostgreSQL через logical replication (pgoutput)
/// и публикует CDC-сообщения в Kafka.
/// </summary>
public sealed class WalReader : IAsyncDisposable
{
    private readonly string _connectionString;
    private readonly ReplicationSettings _replicationSettings;
    private readonly KafkaPublisher _kafkaPublisher;
    private readonly ILogger<WalReader> _logger;
    private readonly MappingResolver _resolver;
    private readonly CdcMetrics _metrics;

    private LogicalReplicationConnection? _conn;
    private readonly Dictionary<uint, RelationMessage> _relationCache = new();

    /// <summary>
    /// Создаёт читатель WAL.
    /// </summary>
    /// <param name="connectionString">Строка подключения к PostgreSQL.</param>
    /// <param name="replicationSettings">Настройки слота и публикации.</param>
    /// <param name="kafkaPublisher">Публикатор CDC-сообщений в Kafka.</param>
    /// <param name="logger">Логгер.</param>
    /// <param name="resolver">Резолвер маппинга таблиц.</param>
    /// <param name="metrics">Метрики сервиса.</param>
    public WalReader(
        string connectionString,
        ReplicationSettings replicationSettings,
        KafkaPublisher kafkaPublisher,
        ILogger<WalReader> logger,
        MappingResolver resolver,
        CdcMetrics metrics)
    {
        _connectionString = connectionString;
        _replicationSettings = replicationSettings;
        _kafkaPublisher = kafkaPublisher;
        _logger = logger;
        _resolver = resolver;
        _metrics = metrics ?? throw new ArgumentNullException(nameof(metrics));
    }

    /// <summary>
    /// Запускает бесконечный цикл чтения WAL до отмены <paramref name="cancellationToken"/>.
    /// </summary>
    /// <param name="cancellationToken">Токен отмены.</param>
    public async Task StartAsync(CancellationToken cancellationToken)
    {
        _logger.LogInformation("Starting WAL reader (pgoutput)...");

        _conn = new LogicalReplicationConnection(_connectionString);
        await _conn.Open(cancellationToken);

        var slot = new PgOutputReplicationSlot(_replicationSettings.SlotName);
        var options = new PgOutputReplicationOptions(
            publicationName: _replicationSettings.PublicationName,
            protocolVersion: PgOutputProtocolVersion.V1);

        await foreach (var msg in _conn.StartReplication(slot, options, cancellationToken))
        {
            _logger.LogDebug("WAL MSG: {Type}", msg.GetType().Name);

            await ProcessMessageAsync(msg, cancellationToken);

            // Подтверждаем только начало обработанного сообщения:
            // так гарантируется at-least-once и не теряются ещё не обработанные сообщения.
            _conn.SetReplicationStatus(msg.WalStart);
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
                await HandleInsertAsync(ins, ct);
                break;

            case UpdateMessage upd:
                _logger.LogDebug("UpdateMessage for RelId={Id}", upd.Relation.RelationId);
                await HandleUpdateAsync(upd, ct);
                break;

            case DeleteMessage del:
                _logger.LogDebug("DeleteMessage for RelId={Id}", del.Relation.RelationId);
                await HandleDeleteAsync(del, ct);
                break;
        }
    }

    private async Task HandleInsertAsync(InsertMessage msg, CancellationToken ct)
    {
        if (!_relationCache.TryGetValue(msg.Relation.RelationId, out var rel))
        {
            _metrics.RecordWalSkipped(CdcMetrics.WalSkipReasonUnknownRelation, null);
            _logger.LogWarning("INSERT received for unknown relation {RelationId}", msg.Relation.RelationId);
            return;
        }

        var mapping = _resolver.Resolve(rel.Namespace, rel.RelationName);
        if (mapping == null)
        {
            _metrics.RecordWalSkipped(CdcMetrics.WalSkipReasonNoMapping, $"{rel.Namespace}.{rel.RelationName}");
            return;
        }

        var after = await ExtractRowAsync(rel, msg.NewRow, mapping.Exclude, ct);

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

        _logger.LogDebug("CDC INSERT {Schema}.{Table} → {Topics}",
            rel.Namespace, rel.RelationName, string.Join(",", mapping.Topic));

        await _kafkaPublisher.PublishAsync(cdc, mapping.Topic, ct);
    }

    private async Task HandleUpdateAsync(UpdateMessage msg, CancellationToken ct)
    {
        if (!_relationCache.TryGetValue(msg.Relation.RelationId, out var rel))
        {
            _metrics.RecordWalSkipped(CdcMetrics.WalSkipReasonUnknownRelation, null);
            _logger.LogWarning("UPDATE received for unknown relation {RelationId}", msg.Relation.RelationId);
            return;
        }

        var mapping = _resolver.Resolve(rel.Namespace, rel.RelationName);
        if (mapping == null)
        {
            _metrics.RecordWalSkipped(CdcMetrics.WalSkipReasonNoMapping, $"{rel.Namespace}.{rel.RelationName}");
            return;
        }

        var after = await ExtractRowAsync(rel, msg.NewRow, mapping.Exclude, ct);

        // Извлекаем старые значения (Before) из OldRow, если они доступны.
        // pgoutput предоставляет OldRow только в FullUpdateMessage (REPLICA IDENTITY = FULL).
        // В DefaultUpdateMessage и IndexUpdateMessage старые данные недоступны.
        Dictionary<string, CdcField>? before = null;
        if (msg is FullUpdateMessage fullMsg)
        {
            before = await ExtractRowAsync(rel, fullMsg.OldRow, mapping.Exclude, ct);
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

        _logger.LogDebug("CDC UPDATE {Schema}.{Table} → {Topics}",
            rel.Namespace, rel.RelationName, string.Join(",", mapping.Topic));

        await _kafkaPublisher.PublishAsync(cdc, mapping.Topic, ct);
    }

    private async Task HandleDeleteAsync(DeleteMessage msg, CancellationToken ct)
    {
        if (!_relationCache.TryGetValue(msg.Relation.RelationId, out var rel))
        {
            _metrics.RecordWalSkipped(CdcMetrics.WalSkipReasonUnknownRelation, null);
            _logger.LogWarning("DELETE received for unknown relation {RelationId}", msg.Relation.RelationId);
            return;
        }

        var mapping = _resolver.Resolve(rel.Namespace, rel.RelationName);
        if (mapping == null)
        {
            _metrics.RecordWalSkipped(CdcMetrics.WalSkipReasonNoMapping, $"{rel.Namespace}.{rel.RelationName}");
            return;
        }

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
                before = await ExtractRowAsync(rel, full.OldRow, mapping.Exclude, ct);
                key = ExtractKey(mapping, before);
                break;

            case KeyDeleteMessage keyMsg:
                before = null;
                var columns = BuildRelationColumns(rel);
                var values = new List<WalColumnValue>(columns.Count);
                await foreach (var value in keyMsg.Key.WithCancellation(ct))
                {
                    values.Add(await ReadValueAsync(value, ct));
                }
                key = WalRowMapper.BuildKey(columns, values, mapping.Key);
                break;

            default:
                _metrics.RecordWalSkipped(
                    CdcMetrics.WalSkipReasonDeleteWithoutKey,
                    $"{rel.Namespace}.{rel.RelationName}");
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

        _logger.LogDebug("CDC DELETE {Schema}.{Table} → {Topics}",
            rel.Namespace, rel.RelationName, string.Join(",", mapping.Topic));

        await _kafkaPublisher.PublishAsync(cdc, mapping.Topic, ct);
    }

    /// <summary>
    /// Освобождает соединение логической репликации.
    /// </summary>
    public async ValueTask DisposeAsync()
    {
        if (_conn != null)
            await _conn.DisposeAsync();
    }

    private static List<RelationColumn> BuildRelationColumns(RelationMessage rel)
    {
        var columns = new List<RelationColumn>(rel.Columns.Count);
        foreach (var column in rel.Columns)
        {
            columns.Add(new RelationColumn(column.ColumnName, column.DataTypeId));
        }
        return columns;
    }

    private static async Task<WalColumnValue> ReadValueAsync(ReplicationValue value, CancellationToken ct)
    {
        if (value.IsUnchangedToastedValue)
            return new WalColumnValue(WalValueKind.UnchangedToast, null);

        if (value.IsDBNull)
            return new WalColumnValue(WalValueKind.Null, null);

        var text = await value.Get<string?>(ct);
        return new WalColumnValue(WalValueKind.Value, text);
    }

    private static async Task<Dictionary<string, CdcField>> ExtractRowAsync(
        RelationMessage rel,
        ReplicationTuple tuple,
        IReadOnlyCollection<string> excludeColumns,
        CancellationToken ct)
    {
        var columns = BuildRelationColumns(rel);
        var values = new List<WalColumnValue>(columns.Count);

        await foreach (var value in tuple.WithCancellation(ct))
        {
            values.Add(await ReadValueAsync(value, ct));
        }

        return WalRowMapper.BuildRow(columns, values, excludeColumns);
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
