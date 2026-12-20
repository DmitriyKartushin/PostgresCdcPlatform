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
    private readonly Mock<IDeduplicationStore> _deduplicationStoreMock = new();
    private readonly Mock<IDeadLetterPublisher> _deadLetterPublisherMock = new();
    private readonly Mock<ILogger<CdcConsumerService>> _loggerMock = new();
    private const string DefaultAggregateType = "contract";
    private const string DefaultAggregateIdColumn = "contract_id";

    public CdcConsumerServiceTests()
    {
        _deduplicationStoreMock
            .Setup(x => x.IsProcessedAsync(
                It.IsAny<string>(), It.IsAny<int>(), It.IsAny<long>(), It.IsAny<CancellationToken>()))
            .ReturnsAsync(false);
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
        _deduplicationStoreMock.Verify(
            x => x.MarkProcessedAsync("prime.cdc", 0, 1, It.IsAny<CancellationToken>()),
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
    public async Task ExecuteAsync_WithUnknownEntity_ShouldSendToDlqAndNotPublish()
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
            .Setup(x => x.LookupIdAsync("unknown_table", It.IsAny<Dictionary<string, CdcField>>(), DefaultAggregateIdColumn, It.IsAny<CancellationToken>()))
            .ReturnsAsync((object?)null);

        // Act
        await RunServiceAsync(service);

        // Assert
        _relationsLookupMock.Verify(
            x => x.LookupIdAsync("unknown_table", It.IsAny<Dictionary<string, CdcField>>(), DefaultAggregateIdColumn, It.IsAny<CancellationToken>()),
            Times.Once);
        _eventPublisherMock.Verify(
            x => x.PublishAsync(It.IsAny<AggregateEvent>(), It.IsAny<CancellationToken>()),
            Times.Never);
        _deadLetterPublisherMock.Verify(
            x => x.PublishAsync("prime.cdc", It.IsAny<string>(), It.IsAny<string>(), It.Is<string>(s => s.Contains("unknown_table")), It.IsAny<CancellationToken>()),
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
        _deduplicationStoreMock.Verify(
            x => x.MarkProcessedAsync("prime.cdc", 0, 1, It.IsAny<CancellationToken>()),
            Times.Once);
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
    public async Task ExecuteAsync_WithAlreadyProcessedMessage_ShouldSkipAndCommit()
    {
        // Arrange
        _deduplicationStoreMock
            .Setup(x => x.IsProcessedAsync("prime.cdc", 0, 1, It.IsAny<CancellationToken>()))
            .ReturnsAsync(true);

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

        // Act
        await RunServiceAsync(service);

        // Assert
        _relationsLookupMock.Verify(
            x => x.LookupIdAsync(It.IsAny<string>(), It.IsAny<Dictionary<string, CdcField>>(), It.IsAny<string>(), It.IsAny<CancellationToken>()),
            Times.Never);
        _eventPublisherMock.Verify(
            x => x.PublishAsync(It.IsAny<AggregateEvent>(), It.IsAny<CancellationToken>()),
            Times.Never);
        _deduplicationStoreMock.Verify(
            x => x.MarkProcessedAsync(It.IsAny<string>(), It.IsAny<int>(), It.IsAny<long>(), It.IsAny<CancellationToken>()),
            Times.Never);
        consumerMock.Verify(x => x.Commit(It.IsAny<ConsumeResult<string, string>>()), Times.Once);
    }

    [Fact]
    public async Task ExecuteAsync_WhenProcessingAndDlqFail_ShouldNotMarkProcessedAndNotCommit()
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
        _deduplicationStoreMock.Verify(
            x => x.MarkProcessedAsync(It.IsAny<string>(), It.IsAny<int>(), It.IsAny<long>(), It.IsAny<CancellationToken>()),
            Times.Never);
        consumerMock.Verify(x => x.Commit(It.IsAny<ConsumeResult<string, string>>()), Times.Never);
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
                _deduplicationStoreMock.Object, _deadLetterPublisherMock.Object,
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
                _deduplicationStoreMock.Object, _deadLetterPublisherMock.Object,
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
                _deduplicationStoreMock.Object, _deadLetterPublisherMock.Object,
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
                _deduplicationStoreMock.Object, _deadLetterPublisherMock.Object,
                DefaultAggregateType, "", _loggerMock.Object, CreateMetrics()));

        // Assert
        Assert.Contains("Aggregate ID column", ex.Message);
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

    private CdcConsumerService CreateService(IConsumer<string, string> consumer)
    {
        return new CdcConsumerService(
            consumer,
            new List<string> { "prime.cdc" },
            _relationsLookupMock.Object,
            _eventPublisherMock.Object,
            _deduplicationStoreMock.Object,
            _deadLetterPublisherMock.Object,
            DefaultAggregateType,
            DefaultAggregateIdColumn,
            _loggerMock.Object,
            CreateMetrics());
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
