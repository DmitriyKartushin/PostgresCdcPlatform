using System.Text.Json;
using Confluent.Kafka;
using Microsoft.Extensions.Logging;
using Moq;
using Shared;

namespace AggregateEventPublisher.Tests;

public class CdcConsumerServiceTests
{
    private readonly Mock<IRelationsLookup> _relationsLookupMock;
    private readonly Mock<IEventPublisher> _eventPublisherMock;
    private readonly Mock<ILogger<CdcConsumerService>> _loggerMock;
    private const string DefaultAggregateType = "contract";
    private const string DefaultAggregateIdColumn = "contract_id";

    public CdcConsumerServiceTests()
    {
        _relationsLookupMock = new Mock<IRelationsLookup>();
        _eventPublisherMock = new Mock<IEventPublisher>();
        _loggerMock = new Mock<ILogger<CdcConsumerService>>();
    }

    [Fact]
    public async Task ExecuteAsync_WithNullCdcMessage_ShouldNotPublish()
    {
        // Arrange
        var consumerMock = CreateConsumerMock("invalid json");
        var service = CreateService(consumerMock.Object);

        using var cts = new CancellationTokenSource();
        cts.CancelAfter(100);

        // Act
        await service.StartAsync(cts.Token);
        await Task.Delay(200); // Даём время на обработку

        // Assert
        _relationsLookupMock.Verify(
            x => x.LookupIdAsync(It.IsAny<string>(), It.IsAny<Dictionary<string, CdcField>>(), It.IsAny<string>(), It.IsAny<CancellationToken>()),
            Times.Never);
        _eventPublisherMock.Verify(
            x => x.PublishAsync(It.IsAny<AggregateEvent>(), It.IsAny<CancellationToken>()),
            Times.Never);
    }

    [Fact]
    public async Task ExecuteAsync_WithNullRowData_ShouldSkipPublishing()
    {
        // Arrange
        var cdcMessage = new CdcMessage
        {
            Table = "payments",
            Op = "d",
            After = null,
            Before = null,
            TsMs = 1000
        };
        var consumerMock = CreateConsumerMock(JsonSerializer.Serialize(cdcMessage));
        var service = CreateService(consumerMock.Object);

        using var cts = new CancellationTokenSource();
        cts.CancelAfter(100);

        // Act
        await service.StartAsync(cts.Token);
        await Task.Delay(200);

        // Assert
        _relationsLookupMock.Verify(
            x => x.LookupIdAsync(It.IsAny<string>(), It.IsAny<Dictionary<string, CdcField>>(), It.IsAny<string>(), It.IsAny<CancellationToken>()),
            Times.Never);
        _eventPublisherMock.Verify(
            x => x.PublishAsync(It.IsAny<AggregateEvent>(), It.IsAny<CancellationToken>()),
            Times.Never);
    }

    [Fact]
    public async Task ExecuteAsync_WithUnknownEntity_ShouldSkipPublishing()
    {
        // Arrange
        var cdcMessage = new CdcMessage
        {
            Table = "unknown_table",
            Op = "c",
            After = new Dictionary<string, CdcField>
            {
                { "id", new CdcField { Value = 1, Type = "integer" } }
            },
            TsMs = 3000
        };
        var consumerMock = CreateConsumerMock(JsonSerializer.Serialize(cdcMessage));
        var service = CreateService(consumerMock.Object);

        // RelationsLookup возвращает null для неизвестной entity
        _relationsLookupMock
            .Setup(x => x.LookupIdAsync("unknown_table", It.IsAny<Dictionary<string, CdcField>>(), DefaultAggregateIdColumn, It.IsAny<CancellationToken>()))
            .ReturnsAsync((object?)null);

        using var cts = new CancellationTokenSource();
        cts.CancelAfter(100);

        // Act
        await service.StartAsync(cts.Token);
        await Task.Delay(200);

        // Assert
        _relationsLookupMock.Verify(
            x => x.LookupIdAsync("unknown_table", It.IsAny<Dictionary<string, CdcField>>(), DefaultAggregateIdColumn, It.IsAny<CancellationToken>()),
            Times.Once);
        _eventPublisherMock.Verify(
            x => x.PublishAsync(It.IsAny<AggregateEvent>(), It.IsAny<CancellationToken>()),
            Times.Never);
    }

    [Fact]
    public async Task ExecuteAsync_WithValidData_ShouldPublishAggregateEvent()
    {
        // Arrange
        var cdcMessage = new CdcMessage
        {
            Table = "contracts",
            Op = "u",
            After = new Dictionary<string, CdcField>
            {
                { "contract_id", new CdcField { Value = 456, Type = "integer" } },
                { "status", new CdcField { Value = "active", Type = "text" } }
            },
            TsMs = 2000
        };
        var consumerMock = CreateConsumerMock(JsonSerializer.Serialize(cdcMessage));
        var service = CreateService(consumerMock.Object);

        // RelationsLookup возвращает contract_id
        _relationsLookupMock
            .Setup(x => x.LookupIdAsync("contracts", It.IsAny<Dictionary<string, CdcField>>(), DefaultAggregateIdColumn, It.IsAny<CancellationToken>()))
            .ReturnsAsync(456L);

        using var cts = new CancellationTokenSource();
        cts.CancelAfter(100);

        // Act
        await service.StartAsync(cts.Token);
        await Task.Delay(200);

        // Assert
        _relationsLookupMock.Verify(
            x => x.LookupIdAsync("contracts", It.Is<Dictionary<string, CdcField>>(d => d.ContainsKey("contract_id")), DefaultAggregateIdColumn, It.IsAny<CancellationToken>()),
            Times.Once);

        _eventPublisherMock.Verify(
            x => x.PublishAsync(
                It.Is<AggregateEvent>(e =>
                    e.AggregateType == DefaultAggregateType &&
                    e.AggregateId != null &&
                    (long)e.AggregateId == 456L &&
                    e.EventType == "u" &&
                    e.SourceEntity == "contracts" &&
                    e.TsMs == 2000),
                It.IsAny<CancellationToken>()),
            Times.Once);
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

        using var cts = new CancellationTokenSource();
        cts.CancelAfter(500);

        // Act
        await service.StartAsync(cts.Token);
        await Task.Delay(200);

        // Assert
        _loggerMock.Verify(
            x => x.Log(
                LogLevel.Error,
                It.IsAny<EventId>(),
                It.Is<It.IsAnyType>((v, t) => true),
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
                "localhost:9092", "test-group", new List<string>(),
                _relationsLookupMock.Object, _eventPublisherMock.Object,
                DefaultAggregateType, DefaultAggregateIdColumn, _loggerMock.Object));

        // Assert
        Assert.Contains("Topics", ex.Message);
    }

    [Fact]
    public void Constructor_WithNullTopics_ShouldThrow()
    {
        // Arrange
        Assert.Throws<ArgumentNullException>(() =>
            new CdcConsumerService(
                "localhost:9092", "test-group", null!,
                _relationsLookupMock.Object, _eventPublisherMock.Object,
                DefaultAggregateType, DefaultAggregateIdColumn, _loggerMock.Object));
    }

    [Fact]
    public void Constructor_WithEmptyAggregateType_ShouldThrow()
    {
        // Arrange
        var ex = Assert.Throws<ArgumentException>(() =>
            new CdcConsumerService(
                "localhost:9092", "test-group", new List<string> { "prime.cdc" },
                _relationsLookupMock.Object, _eventPublisherMock.Object,
                "", DefaultAggregateIdColumn, _loggerMock.Object));

        // Assert
        Assert.Contains("Aggregate type", ex.Message);
    }

    [Fact]
    public void Constructor_WithEmptyAggregateIdColumn_ShouldThrow()
    {
        // Arrange
        var ex = Assert.Throws<ArgumentException>(() =>
            new CdcConsumerService(
                "localhost:9092", "test-group", new List<string> { "prime.cdc" },
                _relationsLookupMock.Object, _eventPublisherMock.Object,
                DefaultAggregateType, "", _loggerMock.Object));

        // Assert
        Assert.Contains("Aggregate ID column", ex.Message);
    }

    #region Helpers

    private CdcConsumerService CreateService(IConsumer<string, string> consumer)
    {
        var service = new CdcConsumerService(
            "localhost:9092", "test-group", new List<string> { "prime.cdc" },
            _relationsLookupMock.Object, _eventPublisherMock.Object,
            DefaultAggregateType, DefaultAggregateIdColumn, _loggerMock.Object);

        SetConsumer(service, consumer);
        return service;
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

    /// <summary>
    /// Устанавливает consumer через reflection для тестирования.
    /// </summary>
    private static void SetConsumer(CdcConsumerService service, IConsumer<string, string> consumer)
    {
        var field = typeof(CdcConsumerService).GetField("_consumer",
            System.Reflection.BindingFlags.NonPublic | System.Reflection.BindingFlags.Instance);
        field!.SetValue(service, consumer);
    }

    #endregion
}