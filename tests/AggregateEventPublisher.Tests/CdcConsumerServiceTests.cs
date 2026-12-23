using System.Globalization;
using System.Text.Json;
using Confluent.Kafka;
using Microsoft.Extensions.Logging;
using Moq;
using Shared;
using Shared.Observability;

namespace AggregateEventPublisher.Tests;

public class CdcConsumerServiceTests
{
    private readonly Mock<IRelationsLookup> _relationsLookupMock = new();
    private readonly Mock<IEventPublisher> _eventPublisherMock = new();
    private readonly Mock<IDeadLetterPublisher> _deadLetterPublisherMock = new();
    private readonly Mock<ILogger<CdcConsumerService>> _loggerMock = new();
    private const string DefaultAggregateType = "contract";
    private const string DefaultAggregateIdColumn = "contract_id";

    public CdcConsumerServiceTests()
    {
        _relationsLookupMock
            .Setup(x => x.IsConfigured(It.IsAny<string>()))
            .Returns(true);
    }

    [Fact]
    public async Task ExecuteAsync_WithSyncedEnvelope_ShouldPublishUsingEnvelopeAggregateIdWithoutLookup()
    {
        // Arrange
        var cdcMessage = new CdcMessage
        {
            Table = "payments",
            Op = "DELETE",
            Key = new Dictionary<string, CdcField>
            {
                { "payment_id", new CdcField { Value = 10, Type = "bigint" } }
            },
            TsMs = 5000
        };
        var envelope = new SyncedCdcEnvelope
        {
            AggregateType = "contract",
            AggregateId = 777L,
            Cdc = cdcMessage,
            SourceTopic = "prime.cdc",
            SourcePartition = 0,
            SourceOffset = 42
        };
        var json = JsonSerializer.Serialize(envelope);
        var consumerMock = CreateConsumerMock(json);
        var service = CreateService(consumerMock.Object);
        AggregateEvent? published = null;
        _eventPublisherMock
            .Setup(x => x.PublishAsync(It.IsAny<AggregateEvent>(), It.IsAny<CancellationToken>()))
            .Callback<AggregateEvent, CancellationToken>((e, _) => published = e)
            .Returns(Task.CompletedTask);

        // Act
        await RunServiceAsync(service);

        // Assert
        _relationsLookupMock.Verify(
            x => x.LookupIdAsync(It.IsAny<string>(), It.IsAny<Dictionary<string, CdcField>>(), It.IsAny<string>(), It.IsAny<CancellationToken>()),
            Times.Never);
        Assert.NotNull(published);
        Assert.Equal(777L, published!.AggregateId);
        Assert.Equal("contract", published.AggregateType);
        Assert.Equal("payments", published.SourceEntity);
        Assert.Equal("DELETE", published.SourceOp);
        consumerMock.Verify(x => x.Commit(It.IsAny<ConsumeResult<string, string>>()), Times.Once);
    }

    [Fact]
    public async Task ExecuteAsync_BatchMode_WithSyncedEnvelope_ShouldPublishWithoutLookup()
    {
        // Arrange: первое сообщение — конверт с готовым aggregateId, второе — сырое CDC.
        var envelope = new SyncedCdcEnvelope
        {
            AggregateType = "contract",
            AggregateId = 777L,
            Cdc = new CdcMessage
            {
                Product = "prime",
                Table = "payments",
                Op = "DELETE",
                Key = new Dictionary<string, CdcField>
                {
                    { "payment_id", new CdcField { Value = 10, Type = "bigint" } }
                },
                TsMs = 5000
            },
            SourceTopic = "prime.cdc",
            SourcePartition = 0,
            SourceOffset = 42
        };
        var first = CreateConsumeResult(JsonSerializer.Serialize(envelope), offset: 1, topic: "prime.synced");
        var second = CreateConsumeResult(CreateCdcJson("contracts", "contract_id", 456L, 2000), offset: 2, topic: "prime.synced");
        var consumerMock = CreateBatchConsumerMock(first, second);
        var service = CreateService(consumerMock.Object, batchSize: 2);
        var publishedIds = new List<object>();

        consumerMock
            .Setup(x => x.Commit(It.IsAny<IEnumerable<TopicPartitionOffset>>()));

        _relationsLookupMock
            .Setup(x => x.LookupIdsAsync(
                It.IsAny<IReadOnlyList<RelationsLookupRequest>>(),
                DefaultAggregateIdColumn,
                It.IsAny<CancellationToken>()))
            .ReturnsAsync((IReadOnlyList<object?>)new object?[] { 456L });
        _eventPublisherMock
            .Setup(x => x.PublishAsync(It.IsAny<AggregateEvent>(), It.IsAny<CancellationToken>()))
            .Callback<AggregateEvent, CancellationToken>((e, _) => publishedIds.Add(e.AggregateId))
            .Returns(Task.CompletedTask);

        // Act
        await RunServiceAsync(service);

        // Assert
        _relationsLookupMock.Verify(
            x => x.LookupIdsAsync(
                It.Is<IReadOnlyList<RelationsLookupRequest>>(r => r.Count == 1 && r[0].Entity == "contracts"),
                DefaultAggregateIdColumn,
                It.IsAny<CancellationToken>()),
            Times.Once);
        Assert.Equal(new object[] { 777L, 456L }, publishedIds);
    }

    [Fact]
    public async Task ExecuteAsync_WithInvalidJson_ShouldSendToDlqAndCommit()
    {
        // Arrange
        var consumerMock = CreateConsumerMock("invalid json");
        var service = CreateService(consumerMock.Object);

        // Act
        await RunServiceAsync(service);

        // Assert
        _relationsLookupMock.Verify(
            x => x.LookupIdAsync(It.IsAny<string>(), It.IsAny<Dictionary<string, CdcField>>(), It.IsAny<string>(), It.IsAny<CancellationToken>()),
            Times.Never);
        _eventPublisherMock.Verify(
            x => x.PublishAsync(It.IsAny<AggregateEvent>(), It.IsAny<CancellationToken>()),
            Times.Never);
        _deadLetterPublisherMock.Verify(
            x => x.PublishAsync("prime.cdc", "test-key", "invalid json", It.Is<string>(s => s.Contains("Deserialization", StringComparison.OrdinalIgnoreCase)), It.IsAny<CancellationToken>()),
            Times.Once);
        consumerMock.Verify(x => x.Commit(It.IsAny<ConsumeResult<string, string>>()), Times.Once);
    }

    [Fact]
    public async Task ExecuteAsync_WithNullRowData_ShouldSkipPublishing()
    {
        // Arrange
        var cdcMessage = new CdcMessage
        {
            Table = "payments",
            Op = "DELETE",
            After = null,
            Before = null,
            Key = new Dictionary<string, CdcField>(),
            TsMs = 1000
        };
        var consumerMock = CreateConsumerMock(JsonSerializer.Serialize(cdcMessage));
        var service = CreateService(consumerMock.Object);

        // Act
        await RunServiceAsync(service);

        // Assert
        _relationsLookupMock.Verify(
            x => x.LookupIdAsync(It.IsAny<string>(), It.IsAny<Dictionary<string, CdcField>>(), It.IsAny<string>(), It.IsAny<CancellationToken>()),
            Times.Never);
        _eventPublisherMock.Verify(
            x => x.PublishAsync(It.IsAny<AggregateEvent>(), It.IsAny<CancellationToken>()),
            Times.Never);
        _deadLetterPublisherMock.Verify(
            x => x.PublishAsync(It.IsAny<string>(), It.IsAny<string>(), It.IsAny<string>(), It.IsAny<string>(), It.IsAny<CancellationToken>()),
            Times.Never);
        consumerMock.Verify(x => x.Commit(It.IsAny<ConsumeResult<string, string>>()), Times.Once);
    }

    [Fact]
    public async Task ExecuteAsync_WithUnknownEntity_ShouldSkipAndNotPublishOrSendToDlq()
    {
        // Arrange
        var cdcMessage = new CdcMessage
        {
            Table = "unknown_table",
            Op = "INSERT",
            After = new Dictionary<string, CdcField>
            {
                { "id", new CdcField { Value = 1, Type = "integer" } }
            },
            TsMs = 3000
        };
        var consumerMock = CreateConsumerMock(JsonSerializer.Serialize(cdcMessage));
        var service = CreateService(consumerMock.Object);

        _relationsLookupMock
            .Setup(x => x.IsConfigured("unknown_table"))
            .Returns(false);

        // Act
        await RunServiceAsync(service);

        // Assert
        _relationsLookupMock.Verify(x => x.IsConfigured("unknown_table"), Times.Once);
        _relationsLookupMock.Verify(
            x => x.LookupIdAsync(It.IsAny<string>(), It.IsAny<Dictionary<string, CdcField>>(), It.IsAny<string>(), It.IsAny<CancellationToken>()),
            Times.Never);
        _eventPublisherMock.Verify(
            x => x.PublishAsync(It.IsAny<AggregateEvent>(), It.IsAny<CancellationToken>()),
            Times.Never);
        _deadLetterPublisherMock.Verify(
            x => x.PublishAsync(It.IsAny<string>(), It.IsAny<string>(), It.IsAny<string>(), It.IsAny<string>(), It.IsAny<CancellationToken>()),
            Times.Never);
        consumerMock.Verify(x => x.Commit(It.IsAny<ConsumeResult<string, string>>()), Times.Once);
    }

    [Fact]
    public async Task ExecuteAsync_WithConfiguredEntityAndMissingAggregateId_ShouldSendToDlqAndNotPublish()
    {
        // Arrange
        var cdcMessage = new CdcMessage
        {
            Table = "payments",
            Op = "INSERT",
            After = new Dictionary<string, CdcField>
            {
                { "payment_id", new CdcField { Value = 1, Type = "bigint" } }
            },
            TsMs = 3100
        };
        var consumerMock = CreateConsumerMock(JsonSerializer.Serialize(cdcMessage));
        var service = CreateService(consumerMock.Object);

        _relationsLookupMock
            .Setup(x => x.LookupIdAsync("payments", It.IsAny<Dictionary<string, CdcField>>(), DefaultAggregateIdColumn, It.IsAny<CancellationToken>()))
            .ReturnsAsync((object?)null);

        // Act
        await RunServiceAsync(service);

        // Assert
        _relationsLookupMock.Verify(
            x => x.LookupIdAsync("payments", It.IsAny<Dictionary<string, CdcField>>(), DefaultAggregateIdColumn, It.IsAny<CancellationToken>()),
            Times.Once);
        _eventPublisherMock.Verify(
            x => x.PublishAsync(It.IsAny<AggregateEvent>(), It.IsAny<CancellationToken>()),
            Times.Never);
        _deadLetterPublisherMock.Verify(
            x => x.PublishAsync("prime.cdc", It.IsAny<string>(), It.IsAny<string>(), It.Is<string>(s => s.Contains("No contract_id")), It.IsAny<CancellationToken>()),
            Times.Once);
        consumerMock.Verify(x => x.Commit(It.IsAny<ConsumeResult<string, string>>()), Times.Once);
    }

    [Fact]
    public async Task ExecuteAsync_WithValidData_ShouldPublishAggregateEventAndCommit()
    {
        // Arrange
        var cdcMessage = new CdcMessage
        {
            Table = "contracts",
            Op = "UPDATE",
            After = new Dictionary<string, CdcField>
            {
                { "contract_id", new CdcField { Value = 456, Type = "integer" } },
                { "status", new CdcField { Value = "active", Type = "text" } }
            },
            TsMs = 2000
        };
        var consumerMock = CreateConsumerMock(JsonSerializer.Serialize(cdcMessage));
        var service = CreateService(consumerMock.Object);

        _relationsLookupMock
            .Setup(x => x.LookupIdAsync("contracts", It.IsAny<Dictionary<string, CdcField>>(), DefaultAggregateIdColumn, It.IsAny<CancellationToken>()))
            .ReturnsAsync(456L);

        // Act
        await RunServiceAsync(service);

        // Assert
        _relationsLookupMock.Verify(
            x => x.LookupIdAsync("contracts", It.Is<Dictionary<string, CdcField>>(d => d.ContainsKey("contract_id")), DefaultAggregateIdColumn, It.IsAny<CancellationToken>()),
            Times.Once);

        _eventPublisherMock.Verify(
            x => x.PublishAsync(
                It.Is<AggregateEvent>(e =>
                    e.AggregateType == DefaultAggregateType &&
                    e.AggregateId is long &&
                    (long)e.AggregateId == 456L &&
                    e.EventType == "UPDATE" &&
                    e.SourceOp == "UPDATE" &&
                    e.SourceEntity == "contracts" &&
                    e.TsMs == 2000),
                It.IsAny<CancellationToken>()),
            Times.Once);

        _deadLetterPublisherMock.Verify(
            x => x.PublishAsync(It.IsAny<string>(), It.IsAny<string>(), It.IsAny<string>(), It.IsAny<string>(), It.IsAny<CancellationToken>()),
            Times.Never);
        consumerMock.Verify(x => x.Commit(It.IsAny<ConsumeResult<string, string>>()), Times.Once);
    }

    [Fact]
    public async Task ExecuteAsync_WithStringAggregateId_ShouldNormalizeToLong()
    {
        // Arrange
        var cdcMessage = new CdcMessage
        {
            Table = "payments",
            Op = "INSERT",
            After = new Dictionary<string, CdcField>
            {
                { "payment_id", new CdcField { Value = "10", Type = "bigint" } }
            },
            TsMs = 2500
        };
        var consumerMock = CreateConsumerMock(JsonSerializer.Serialize(cdcMessage));
        var service = CreateService(consumerMock.Object);

        _relationsLookupMock
            .Setup(x => x.LookupIdAsync("payments", It.IsAny<Dictionary<string, CdcField>>(), DefaultAggregateIdColumn, It.IsAny<CancellationToken>()))
            .ReturnsAsync("789");

        // Act
        await RunServiceAsync(service);

        // Assert
        _eventPublisherMock.Verify(
            x => x.PublishAsync(
                It.Is<AggregateEvent>(e => e.AggregateId is long && (long)e.AggregateId == 789L),
                It.IsAny<CancellationToken>()),
            Times.Once);
    }

    [Fact]
    public async Task ExecuteAsync_WithDeleteMessage_ShouldUseKeyAsCurrentRow()
    {
        // Arrange
        var cdcMessage = new CdcMessage
        {
            Table = "payments",
            Op = "DELETE",
            Key = new Dictionary<string, CdcField>
            {
                { "payment_id", new CdcField { Value = "55", Type = "bigint" } }
            },
            TsMs = 2600
        };
        var consumerMock = CreateConsumerMock(JsonSerializer.Serialize(cdcMessage));
        var service = CreateService(consumerMock.Object);

        _relationsLookupMock
            .Setup(x => x.LookupIdAsync(
                "payments",
                It.Is<Dictionary<string, CdcField>>(d => d.ContainsKey("payment_id")),
                DefaultAggregateIdColumn,
                It.IsAny<CancellationToken>()))
            .ReturnsAsync(321L);

        // Act
        await RunServiceAsync(service);

        // Assert
        _eventPublisherMock.Verify(
            x => x.PublishAsync(
                It.Is<AggregateEvent>(e =>
                    e.SourceOp == "DELETE" &&
                    e.AggregateId is long &&
                    (long)e.AggregateId == 321L),
                It.IsAny<CancellationToken>()),
            Times.Once);
    }

    [Fact]
    public async Task ExecuteAsync_WhenProcessingAndDlqFail_ShouldNotCommit()
    {
        // Arrange
        var cdcMessage = new CdcMessage
        {
            Table = "contracts",
            Op = "UPDATE",
            After = new Dictionary<string, CdcField>
            {
                { "contract_id", new CdcField { Value = 456, Type = "integer" } }
            }
        };
        var consumerMock = CreateConsumerMock(JsonSerializer.Serialize(cdcMessage));
        var service = CreateService(consumerMock.Object);

        _relationsLookupMock
            .Setup(x => x.LookupIdAsync("contracts", It.IsAny<Dictionary<string, CdcField>>(), DefaultAggregateIdColumn, It.IsAny<CancellationToken>()))
            .ReturnsAsync(456L);
        _eventPublisherMock
            .Setup(x => x.PublishAsync(It.IsAny<AggregateEvent>(), It.IsAny<CancellationToken>()))
            .ThrowsAsync(new InvalidOperationException("publish failed"));
        _deadLetterPublisherMock
            .Setup(x => x.PublishAsync(It.IsAny<string>(), It.IsAny<string>(), It.IsAny<string>(), It.IsAny<string>(), It.IsAny<CancellationToken>()))
            .ThrowsAsync(new InvalidOperationException("dlq failed"));

        // Act
        await RunServiceAsync(service);

        // Assert
        consumerMock.Verify(x => x.Commit(It.IsAny<ConsumeResult<string, string>>()), Times.Never);
    }

    // ===== Batch processing =====

    [Fact]
    public async Task ExecuteAsync_BatchMode_WithValidMessages_ShouldLookupBatchPublishAllAndCommitOnce()
    {
        // Arrange
        var first = CreateConsumeResult(CreateCdcJson("contracts", "contract_id", 456L, 2000), offset: 7);
        var second = CreateConsumeResult(CreateCdcJson("contracts", "contract_id", 457L, 2001), offset: 8);
        var consumerMock = CreateBatchConsumerMock(first, second);
        var service = CreateService(consumerMock.Object, batchSize: 2);
        List<TopicPartitionOffset>? committed = null;

        consumerMock
            .Setup(x => x.Commit(It.IsAny<IEnumerable<TopicPartitionOffset>>()))
            .Callback<IEnumerable<TopicPartitionOffset>>(offsets => committed = offsets.ToList());

        _relationsLookupMock
            .Setup(x => x.LookupIdsAsync(
                It.IsAny<IReadOnlyList<RelationsLookupRequest>>(),
                DefaultAggregateIdColumn,
                It.IsAny<CancellationToken>()))
            .ReturnsAsync((IReadOnlyList<object?>)new object?[] { 456L, 457L });

        // Act
        await RunServiceAsync(service);

        // Assert
        _relationsLookupMock.Verify(
            x => x.LookupIdsAsync(
                It.Is<IReadOnlyList<RelationsLookupRequest>>(r => r.Count == 2 && r[0].Entity == "contracts"),
                DefaultAggregateIdColumn,
                It.IsAny<CancellationToken>()),
            Times.Once);
        _relationsLookupMock.Verify(
            x => x.LookupIdAsync(It.IsAny<string>(), It.IsAny<Dictionary<string, CdcField>>(), It.IsAny<string>(), It.IsAny<CancellationToken>()),
            Times.Never);
        _eventPublisherMock.Verify(
            x => x.PublishAsync(It.IsAny<AggregateEvent>(), It.IsAny<CancellationToken>()),
            Times.Exactly(2));
        _eventPublisherMock.Verify(
            x => x.PublishAsync(It.Is<AggregateEvent>(e => e.AggregateId is long && (long)e.AggregateId == 456L), It.IsAny<CancellationToken>()),
            Times.Once);
        _eventPublisherMock.Verify(
            x => x.PublishAsync(It.Is<AggregateEvent>(e => e.AggregateId is long && (long)e.AggregateId == 457L), It.IsAny<CancellationToken>()),
            Times.Once);
        consumerMock.Verify(x => x.Commit(It.IsAny<ConsumeResult<string, string>>()), Times.Never);

        Assert.NotNull(committed);
        var tpo = Assert.Single(committed!);
        Assert.Equal("prime.cdc", tpo.Topic);
        Assert.Equal(0, tpo.Partition.Value);
        Assert.Equal(9, tpo.Offset.Value);
    }

    [Fact]
    public async Task ExecuteAsync_BatchMode_WithMixedOutcomes_ShouldSkipDlqPublishAndCommitAll()
    {
        // Arrange
        var unknown = new CdcMessage
        {
            Table = "unknown_table",
            Op = "INSERT",
            After = new Dictionary<string, CdcField> { { "id", new CdcField { Value = 1, Type = "integer" } } },
            TsMs = 1000
        };
        var valid = new CdcMessage
        {
            Table = "payments",
            Op = "INSERT",
            After = new Dictionary<string, CdcField> { { "payment_id", new CdcField { Value = "10", Type = "bigint" } } },
            TsMs = 1002
        };

        var first = CreateConsumeResult(JsonSerializer.Serialize(unknown), offset: 10);
        var second = CreateConsumeResult("invalid json", offset: 11);
        var third = CreateConsumeResult(JsonSerializer.Serialize(valid), offset: 12);
        var consumerMock = CreateBatchConsumerMock(first, second, third);
        var service = CreateService(consumerMock.Object, batchSize: 3);
        List<TopicPartitionOffset>? committed = null;

        consumerMock
            .Setup(x => x.Commit(It.IsAny<IEnumerable<TopicPartitionOffset>>()))
            .Callback<IEnumerable<TopicPartitionOffset>>(offsets => committed = offsets.ToList());

        _relationsLookupMock
            .Setup(x => x.IsConfigured("unknown_table"))
            .Returns(false);
        _relationsLookupMock
            .Setup(x => x.LookupIdsAsync(
                It.IsAny<IReadOnlyList<RelationsLookupRequest>>(),
                DefaultAggregateIdColumn,
                It.IsAny<CancellationToken>()))
            .ReturnsAsync((IReadOnlyList<object?>)new object?[] { 789L });

        // Act
        await RunServiceAsync(service);

        // Assert
        _relationsLookupMock.Verify(
            x => x.LookupIdsAsync(
                It.Is<IReadOnlyList<RelationsLookupRequest>>(r => r.Count == 1 && r[0].Entity == "payments"),
                DefaultAggregateIdColumn,
                It.IsAny<CancellationToken>()),
            Times.Once);
        _deadLetterPublisherMock.Verify(
            x => x.PublishAsync(
                "prime.cdc",
                It.IsAny<string>(),
                "invalid json",
                It.Is<string>(s => s.Contains("Deserialization", StringComparison.OrdinalIgnoreCase)),
                It.IsAny<CancellationToken>()),
            Times.Once);
        _eventPublisherMock.Verify(
            x => x.PublishAsync(It.Is<AggregateEvent>(e => e.AggregateId is long && (long)e.AggregateId == 789L), It.IsAny<CancellationToken>()),
            Times.Once);

        Assert.NotNull(committed);
        var tpo = Assert.Single(committed!);
        Assert.Equal(13, tpo.Offset.Value);
    }

    [Fact]
    public async Task ExecuteAsync_BatchMode_WithFewerMessagesThanBatchSize_ShouldProcessOnTimeout()
    {
        // Arrange
        var first = CreateConsumeResult(CreateCdcJson("contracts", "contract_id", 456L, 2000), offset: 1);
        var consumerMock = CreateBatchConsumerMock(first);
        var service = CreateService(consumerMock.Object, batchSize: 10, batchTimeoutMs: 10);

        consumerMock
            .Setup(x => x.Commit(It.IsAny<IEnumerable<TopicPartitionOffset>>()));

        _relationsLookupMock
            .Setup(x => x.LookupIdsAsync(
                It.IsAny<IReadOnlyList<RelationsLookupRequest>>(),
                DefaultAggregateIdColumn,
                It.IsAny<CancellationToken>()))
            .ReturnsAsync((IReadOnlyList<object?>)new object?[] { 456L });

        // Act
        await RunServiceAsync(service);

        // Assert
        _eventPublisherMock.Verify(
            x => x.PublishAsync(It.IsAny<AggregateEvent>(), It.IsAny<CancellationToken>()),
            Times.Once);
        consumerMock.Verify(
            x => x.Commit(It.Is<IEnumerable<TopicPartitionOffset>>(o => o.Count() == 1 && o.Single().Offset.Value == 2)),
            Times.Once);
    }

    [Fact]
    public async Task ExecuteAsync_BatchMode_WhenItemFails_ShouldCommitPrefixAndRewindFailedAndRemaining()
    {
        // Arrange
        var first = CreateConsumeResult(CreateCdcJson("contracts", "contract_id", 100L, 1000), offset: 1);
        var second = CreateConsumeResult(CreateCdcJson("contracts", "contract_id", 101L, 1001), offset: 2);
        var third = CreateConsumeResult(CreateCdcJson("contracts", "contract_id", 102L, 1002), offset: 3);
        var consumerMock = CreateBatchConsumerMock(first, second, third);
        var service = CreateService(consumerMock.Object, batchSize: 3);
        List<TopicPartitionOffset>? committed = null;
        var publishedIds = new List<object>();
        List<TopicPartitionOffset>? rewinded = null;

        consumerMock
            .Setup(x => x.Commit(It.IsAny<IEnumerable<TopicPartitionOffset>>()))
            .Callback<IEnumerable<TopicPartitionOffset>>(offsets => committed = offsets.ToList());
        consumerMock
            .Setup(x => x.Seek(It.IsAny<TopicPartitionOffset>()))
            .Callback<TopicPartitionOffset>(tpo => rewinded = new List<TopicPartitionOffset> { tpo });

        _relationsLookupMock
            .Setup(x => x.LookupIdsAsync(
                It.IsAny<IReadOnlyList<RelationsLookupRequest>>(),
                DefaultAggregateIdColumn,
                It.IsAny<CancellationToken>()))
            .ReturnsAsync((IReadOnlyList<object?>)new object?[] { 100L, 101L, 102L });

        _eventPublisherMock
            .Setup(x => x.PublishAsync(It.IsAny<AggregateEvent>(), It.IsAny<CancellationToken>()))
            .Returns<AggregateEvent, CancellationToken>((e, _) =>
            {
                if (e.AggregateId is long id && id == 101L)
                    return Task.FromException(new InvalidOperationException("publish failed"));
                publishedIds.Add(e.AggregateId);
                return Task.CompletedTask;
            });
        _deadLetterPublisherMock
            .Setup(x => x.PublishAsync(It.IsAny<string>(), It.IsAny<string>(), It.IsAny<string>(), It.IsAny<string>(), It.IsAny<CancellationToken>()))
            .ThrowsAsync(new InvalidOperationException("dlq failed"));

        // Act
        await RunServiceAsync(service);

        // Assert
        Assert.Equal(new object[] { 100L }, publishedIds);
        _eventPublisherMock.Verify(
            x => x.PublishAsync(It.Is<AggregateEvent>(e => e.AggregateId is long && (long)e.AggregateId == 102L), It.IsAny<CancellationToken>()),
            Times.Never);

        Assert.NotNull(committed);
        var committedOffset = Assert.Single(committed!);
        Assert.Equal(2, committedOffset.Offset.Value);

        Assert.NotNull(rewinded);
        var rewindOffset = Assert.Single(rewinded!);
        Assert.Equal(0, rewindOffset.Partition.Value);
        Assert.Equal(2, rewindOffset.Offset.Value);
    }

    [Fact]
    public async Task ExecuteAsync_BatchMode_WhenBatchLookupThrows_ShouldNotCommitPublishOrLoseMessages()
    {
        // Arrange
        var first = CreateConsumeResult(CreateCdcJson("payments", "payment_id", 1L, 1000), offset: 1);
        var second = CreateConsumeResult(CreateCdcJson("payments", "payment_id", 2L, 1001), offset: 2);
        var consumerMock = CreateBatchConsumerMock(first, second);
        var service = CreateService(consumerMock.Object, batchSize: 2);
        List<TopicPartitionOffset>? rewinded = null;

        consumerMock
            .Setup(x => x.Seek(It.IsAny<TopicPartitionOffset>()))
            .Callback<TopicPartitionOffset>(tpo => rewinded = new List<TopicPartitionOffset> { tpo });

        _relationsLookupMock
            .Setup(x => x.LookupIdsAsync(
                It.IsAny<IReadOnlyList<RelationsLookupRequest>>(),
                DefaultAggregateIdColumn,
                It.IsAny<CancellationToken>()))
            .ThrowsAsync(new InvalidOperationException("db down"));

        // Act
        await RunServiceAsync(service);

        // Assert
        consumerMock.Verify(x => x.Commit(It.IsAny<ConsumeResult<string, string>>()), Times.Never);
        consumerMock.Verify(x => x.Commit(It.IsAny<IEnumerable<TopicPartitionOffset>>()), Times.Never);
        _eventPublisherMock.Verify(
            x => x.PublishAsync(It.IsAny<AggregateEvent>(), It.IsAny<CancellationToken>()),
            Times.Never);
        _deadLetterPublisherMock.Verify(
            x => x.PublishAsync(It.IsAny<string>(), It.IsAny<string>(), It.IsAny<string>(), It.IsAny<string>(), It.IsAny<CancellationToken>()),
            Times.Never);

        Assert.NotNull(rewinded);
        var rewindOffset = Assert.Single(rewinded!);
        Assert.Equal(1, rewindOffset.Offset.Value);
    }

    [Fact]
    public async Task ExecuteAsync_BatchMode_AcrossPartitions_ShouldCommitHandledPrefixPerPartitionAndRewindUnprocessed()
    {
        // Arrange
        var p0First = CreateConsumeResult(CreateCdcJson("contracts", "contract_id", 100L, 1000), offset: 1, partition: 0);
        var p1First = CreateConsumeResult(CreateCdcJson("contracts", "contract_id", 101L, 1001), offset: 5, partition: 1);
        var p0Second = CreateConsumeResult(CreateCdcJson("contracts", "contract_id", 102L, 1002), offset: 2, partition: 0);
        var p1Second = CreateConsumeResult(CreateCdcJson("contracts", "contract_id", 103L, 1003), offset: 6, partition: 1);
        var consumerMock = CreateBatchConsumerMock(p0First, p1First, p0Second, p1Second);
        var service = CreateService(consumerMock.Object, batchSize: 4);
        List<TopicPartitionOffset>? committed = null;
        var rewinded = new List<TopicPartitionOffset>();

        consumerMock
            .Setup(x => x.Commit(It.IsAny<IEnumerable<TopicPartitionOffset>>()))
            .Callback<IEnumerable<TopicPartitionOffset>>(offsets => committed = offsets.ToList());
        consumerMock
            .Setup(x => x.Seek(It.IsAny<TopicPartitionOffset>()))
            .Callback<TopicPartitionOffset>(tpo => rewinded.Add(tpo));

        _relationsLookupMock
            .Setup(x => x.LookupIdsAsync(
                It.IsAny<IReadOnlyList<RelationsLookupRequest>>(),
                DefaultAggregateIdColumn,
                It.IsAny<CancellationToken>()))
            .ReturnsAsync((IReadOnlyList<object?>)new object?[] { 100L, 101L, 102L, 103L });

        _eventPublisherMock
            .Setup(x => x.PublishAsync(It.IsAny<AggregateEvent>(), It.IsAny<CancellationToken>()))
            .Returns<AggregateEvent, CancellationToken>((e, _) =>
            {
                if (e.AggregateId is long id && id == 102L)
                    return Task.FromException(new InvalidOperationException("publish failed"));
                return Task.CompletedTask;
            });
        _deadLetterPublisherMock
            .Setup(x => x.PublishAsync(It.IsAny<string>(), It.IsAny<string>(), It.IsAny<string>(), It.IsAny<string>(), It.IsAny<CancellationToken>()))
            .ThrowsAsync(new InvalidOperationException("dlq failed"));

        // Act
        await RunServiceAsync(service);

        // Assert
        Assert.NotNull(committed);
        Assert.Equal(2, committed!.Count);
        Assert.Contains(committed, o => o.Partition.Value == 0 && o.Offset.Value == 2);
        Assert.Contains(committed, o => o.Partition.Value == 1 && o.Offset.Value == 6);

        Assert.Equal(2, rewinded.Count);
        Assert.Contains(rewinded, o => o.Partition.Value == 0 && o.Offset.Value == 2);
        Assert.Contains(rewinded, o => o.Partition.Value == 1 && o.Offset.Value == 6);
    }

    [Fact]
    public async Task ExecuteAsync_WithBatchSizeDisabled_ShouldUseSingleMessageLookupAndCommit()
    {
        // Arrange
        var cdcMessage = new CdcMessage
        {
            Table = "contracts",
            Op = "UPDATE",
            After = new Dictionary<string, CdcField>
            {
                { "contract_id", new CdcField { Value = 456, Type = "integer" } }
            },
            TsMs = 2000
        };
        var consumerMock = CreateConsumerMock(JsonSerializer.Serialize(cdcMessage));
        var service = CreateService(consumerMock.Object, batchSize: 0);

        _relationsLookupMock
            .Setup(x => x.LookupIdAsync("contracts", It.IsAny<Dictionary<string, CdcField>>(), DefaultAggregateIdColumn, It.IsAny<CancellationToken>()))
            .ReturnsAsync(456L);

        // Act
        await RunServiceAsync(service);

        // Assert
        _relationsLookupMock.Verify(
            x => x.LookupIdAsync("contracts", It.IsAny<Dictionary<string, CdcField>>(), DefaultAggregateIdColumn, It.IsAny<CancellationToken>()),
            Times.Once);
        _relationsLookupMock.Verify(
            x => x.LookupIdsAsync(It.IsAny<IReadOnlyList<RelationsLookupRequest>>(), It.IsAny<string>(), It.IsAny<CancellationToken>()),
            Times.Never);
        consumerMock.Verify(x => x.Commit(It.IsAny<ConsumeResult<string, string>>()), Times.Once);
        consumerMock.Verify(x => x.Commit(It.IsAny<IEnumerable<TopicPartitionOffset>>()), Times.Never);
    }

    [Fact]
    public async Task ExecuteAsync_WithConsumeException_ShouldLogErrorAndContinue()
    {
        // Arrange
        var consumerMock = new Mock<IConsumer<string, string>>();
        var consumeException = new ConsumeException(
            new ConsumeResult<byte[], byte[]>
            {
                Topic = "prime.cdc",
                Partition = new Partition(0),
                Offset = new Offset(1)
            },
            new Error(ErrorCode.Local_KeyDeserialization, "Test error"));

        consumerMock
            .SetupSequence(x => x.Consume(It.IsAny<CancellationToken>()))
            .Throws(consumeException)
            .Throws(new OperationCanceledException());

        var service = CreateService(consumerMock.Object);

        // Act
        await RunServiceAsync(service);

        // Assert
        _loggerMock.Verify(
            x => x.Log(
                LogLevel.Error,
                It.IsAny<EventId>(),
                It.IsAny<It.IsAnyType>(),
                It.IsAny<ConsumeException>(),
                It.IsAny<Func<It.IsAnyType, Exception?, string>>()),
            Times.AtLeastOnce);

        _eventPublisherMock.Verify(
            x => x.PublishAsync(It.IsAny<AggregateEvent>(), It.IsAny<CancellationToken>()),
            Times.Never);
    }

    [Fact]
    public void Constructor_WithEmptyTopics_ShouldThrow()
    {
        // Arrange
        var ex = Assert.Throws<ArgumentException>(() =>
            new CdcConsumerService(
                new Mock<IConsumer<string, string>>().Object, new List<string>(),
                _relationsLookupMock.Object, _eventPublisherMock.Object,
                _deadLetterPublisherMock.Object,
                DefaultAggregateType, DefaultAggregateIdColumn, _loggerMock.Object, CreateMetrics()));

        // Assert
        Assert.Contains("Topics", ex.Message);
    }

    [Fact]
    public void Constructor_WithNullTopics_ShouldThrow()
    {
        // Arrange & Act & Assert
        Assert.Throws<ArgumentNullException>(() =>
            new CdcConsumerService(
                new Mock<IConsumer<string, string>>().Object, null!,
                _relationsLookupMock.Object, _eventPublisherMock.Object,
                _deadLetterPublisherMock.Object,
                DefaultAggregateType, DefaultAggregateIdColumn, _loggerMock.Object, CreateMetrics()));
    }

    [Fact]
    public void Constructor_WithEmptyAggregateType_ShouldThrow()
    {
        // Arrange
        var ex = Assert.Throws<ArgumentException>(() =>
            new CdcConsumerService(
                new Mock<IConsumer<string, string>>().Object, new List<string> { "prime.cdc" },
                _relationsLookupMock.Object, _eventPublisherMock.Object,
                _deadLetterPublisherMock.Object,
                "", DefaultAggregateIdColumn, _loggerMock.Object, CreateMetrics()));

        // Assert
        Assert.Contains("Aggregate type", ex.Message);
    }

    [Fact]
    public void Constructor_WithEmptyAggregateIdColumn_ShouldThrow()
    {
        // Arrange
        var ex = Assert.Throws<ArgumentException>(() =>
            new CdcConsumerService(
                new Mock<IConsumer<string, string>>().Object, new List<string> { "prime.cdc" },
                _relationsLookupMock.Object, _eventPublisherMock.Object,
                _deadLetterPublisherMock.Object,
                DefaultAggregateType, "", _loggerMock.Object, CreateMetrics()));

        // Assert
        Assert.Contains("Aggregate ID column", ex.Message);
    }

    [Fact]
    public void Constructor_WithNegativeBatchSize_ShouldThrow()
    {
        // Arrange & Act & Assert
        Assert.Throws<ArgumentOutOfRangeException>(() =>
            new CdcConsumerService(
                new Mock<IConsumer<string, string>>().Object, new List<string> { "prime.cdc" },
                _relationsLookupMock.Object, _eventPublisherMock.Object,
                _deadLetterPublisherMock.Object,
                DefaultAggregateType, DefaultAggregateIdColumn, _loggerMock.Object, CreateMetrics(),
                batchSize: -1));
    }

    [Fact]
    public void Constructor_WithNegativeBatchTimeout_ShouldThrow()
    {
        // Arrange & Act & Assert
        Assert.Throws<ArgumentOutOfRangeException>(() =>
            new CdcConsumerService(
                new Mock<IConsumer<string, string>>().Object, new List<string> { "prime.cdc" },
                _relationsLookupMock.Object, _eventPublisherMock.Object,
                _deadLetterPublisherMock.Object,
                DefaultAggregateType, DefaultAggregateIdColumn, _loggerMock.Object, CreateMetrics(),
                batchTimeoutMs: -1));
    }

    [Theory]
    [InlineData("123", 123L)]
    [InlineData("0", 0L)]
    [InlineData("-42", -42L)]
    [InlineData("not-a-number", "not-a-number")]
    [InlineData(" 123 ", 123L)]
    public void NormalizeAggregateId_WithString_ReturnsExpected(string input, object expected)
    {
        // Act
        var result = CdcConsumerService.NormalizeAggregateId(input);

        // Assert
        Assert.Equal(expected, result);
    }

    [Fact]
    public void NormalizeAggregateId_WithNumericTypes_ReturnsLong()
    {
        // Act & Assert
        Assert.Equal(123L, CdcConsumerService.NormalizeAggregateId(123));
        Assert.Equal(123L, CdcConsumerService.NormalizeAggregateId((short)123));
        Assert.Equal(123L, CdcConsumerService.NormalizeAggregateId((byte)123));
        Assert.Equal(123L, CdcConsumerService.NormalizeAggregateId(123L));
        Assert.Equal(123L, CdcConsumerService.NormalizeAggregateId(123m));
    }

    [Fact]
    public void NormalizeAggregateId_WithFractionalDecimal_ReturnsDecimal()
    {
        // Act
        var result = CdcConsumerService.NormalizeAggregateId(12.5m);

        // Assert
        Assert.Equal(12.5m, result);
    }

    [Fact]
    public void NormalizeAggregateId_WithNull_ReturnsNull()
    {
        // Act & Assert
        Assert.Null(CdcConsumerService.NormalizeAggregateId(null));
        Assert.Null(CdcConsumerService.NormalizeAggregateId(DBNull.Value));
    }

    [Fact]
    public void NormalizeAggregateId_WithJsonElementNumber_ReturnsLong()
    {
        // Arrange
        using var doc = JsonDocument.Parse("456");
        var element = doc.RootElement.Clone();

        // Act
        var result = CdcConsumerService.NormalizeAggregateId(element);

        // Assert
        Assert.Equal(456L, result);
    }

    // ===== Helpers =====

    private static CdcMetrics CreateMetrics() => new("aggregate-event-publisher");

    private CdcConsumerService CreateService(
        IConsumer<string, string> consumer,
        int batchSize = 1,
        int batchTimeoutMs = 200)
    {
        return new CdcConsumerService(
            consumer,
            new List<string> { "prime.cdc" },
            _relationsLookupMock.Object,
            _eventPublisherMock.Object,
            _deadLetterPublisherMock.Object,
            DefaultAggregateType,
            DefaultAggregateIdColumn,
            _loggerMock.Object,
            CreateMetrics(),
            batchSize,
            batchTimeoutMs);
    }

    private static string CreateCdcJson(string entity, string pkColumn, object pkValue, long tsMs)
    {
        var cdcMessage = new CdcMessage
        {
            Table = entity,
            Op = "INSERT",
            After = new Dictionary<string, CdcField>
            {
                { pkColumn, new CdcField { Value = pkValue, Type = "bigint" } }
            },
            TsMs = tsMs
        };
        return JsonSerializer.Serialize(cdcMessage);
    }

    private static ConsumeResult<string, string> CreateConsumeResult(
        string messageValue,
        long offset,
        string key = "test-key",
        int partition = 0,
        string topic = "prime.cdc")
    {
        return new ConsumeResult<string, string>
        {
            Message = new Message<string, string>
            {
                Key = key,
                Value = messageValue
            },
            Topic = topic,
            Partition = new Partition(partition),
            Offset = new Offset(offset)
        };
    }

    /// <summary>
    /// Создаёт mock consumer'а для батчевого режима: первое сообщение читается через
    /// Consume(CancellationToken), остальные — через Consume(TimeSpan); после этого цикл
    /// останавливается OperationCanceledException на следующем блокирующем чтении.
    /// </summary>
    private static Mock<IConsumer<string, string>> CreateBatchConsumerMock(
        ConsumeResult<string, string> first,
        params ConsumeResult<string, string>[] rest)
    {
        var consumerMock = new Mock<IConsumer<string, string>>();

        consumerMock
            .SetupSequence(x => x.Consume(It.IsAny<CancellationToken>()))
            .Returns(first)
            .Throws(new OperationCanceledException());

        var timeoutSequence = consumerMock.SetupSequence(x => x.Consume(It.IsAny<TimeSpan>()));
        foreach (var result in rest)
            timeoutSequence = timeoutSequence.Returns(result);
        timeoutSequence.Returns((ConsumeResult<string, string>)null!);

        consumerMock
            .Setup(x => x.Commit(It.IsAny<IEnumerable<TopicPartitionOffset>>()));

        return consumerMock;
    }

    private static async Task RunServiceAsync(CdcConsumerService service)
    {
        await service.StartAsync(CancellationToken.None);
        Assert.NotNull(service.ExecuteTask);
        await service.ExecuteTask!;
    }

    private static Mock<IConsumer<string, string>> CreateConsumerMock(string messageValue)
    {
        var consumerMock = new Mock<IConsumer<string, string>>();
        var consumeResult = new ConsumeResult<string, string>
        {
            Message = new Message<string, string>
            {
                Key = "test-key",
                Value = messageValue
            },
            Topic = "prime.cdc",
            Partition = new Partition(0),
            Offset = new Offset(1)
        };

        consumerMock
            .SetupSequence(x => x.Consume(It.IsAny<CancellationToken>()))
            .Returns(consumeResult)
            .Throws(new OperationCanceledException());

        return consumerMock;
    }
}
