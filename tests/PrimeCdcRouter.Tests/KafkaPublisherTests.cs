using Confluent.Kafka;
using Moq;
using PrimeCdcRouter.Kafka;
using Shared;
using Shared.Observability;

namespace PrimeCdcRouter.Tests;

/// <summary>
/// Тесты для <see cref="KafkaPublisher"/> с использованием мока продюсера.
/// </summary>
public class KafkaPublisherTests
{
    private static CdcMetrics CreateMetrics() => new("prime-cdc-router");

    private static CdcMessage CreateMessage()
    {
        return new CdcMessage
        {
            Product = "prime",
            Table = "contracts",
            Op = "INSERT",
            Key = new Dictionary<string, CdcField>
            {
                { "contract_id", new CdcField { Value = "123", Type = "bigint" } }
            },
            After = new Dictionary<string, CdcField>
            {
                { "contract_id", new CdcField { Value = "123", Type = "bigint" } },
                { "status", new CdcField { Value = "active", Type = "text" } }
            },
            TsMs = 1715012345678
        };
    }

    private static DeliveryResult<string, string> CreateDeliveryResult(string topic, Message<string, string> message)
    {
        return new DeliveryResult<string, string>
        {
            Topic = topic,
            Partition = new Partition(0),
            Offset = new Offset(7),
            Message = message,
            Status = PersistenceStatus.Persisted
        };
    }

    [Fact]
    public void Constructor_ShouldNotThrow()
    {
        // Arrange & Act
        var publisher = new KafkaPublisher("localhost:9092", TestLogger.Create<KafkaPublisher>(), CreateMetrics());

        // Assert
        Assert.NotNull(publisher);
        publisher.Dispose();
    }

    [Fact]
    public async Task PublishAsync_WithKey_ShouldBuildKeyAndSerializeMessage()
    {
        // Arrange
        var producerMock = new Mock<IProducer<string, string>>();
        Message<string, string>? captured = null;
        producerMock
            .Setup(p => p.ProduceAsync(It.IsAny<string>(), It.IsAny<Message<string, string>>(), It.IsAny<CancellationToken>()))
            .Callback<string, Message<string, string>, CancellationToken>((_, message, _) => captured = message)
            .ReturnsAsync((string topic, Message<string, string> message, CancellationToken _) =>
                CreateDeliveryResult(topic, message));

        using var publisher = new KafkaPublisher(producerMock.Object, TestLogger.Create<KafkaPublisher>(), CreateMetrics());

        // Act
        await publisher.PublishAsync(CreateMessage(), new List<string> { "prime.cdc" });

        // Assert
        Assert.NotNull(captured);
        Assert.Equal("contract_id=123", captured!.Key);
        Assert.Contains("\"product\":\"prime\"", captured.Value);
        Assert.Contains("\"entity\":\"contracts\"", captured.Value);
        Assert.Contains("\"op\":\"INSERT\"", captured.Value);
        Assert.DoesNotContain("\"table\":", captured.Value);
        producerMock.Verify(
            p => p.ProduceAsync("prime.cdc", It.IsAny<Message<string, string>>(), It.IsAny<CancellationToken>()),
            Times.Once);
    }

    [Fact]
    public async Task PublishAsync_WithMultipleTopics_ShouldPublishToAllTopics()
    {
        // Arrange
        var producerMock = new Mock<IProducer<string, string>>();
        var publishedTopics = new List<string>();
        producerMock
            .Setup(p => p.ProduceAsync(It.IsAny<string>(), It.IsAny<Message<string, string>>(), It.IsAny<CancellationToken>()))
            .Callback<string, Message<string, string>, CancellationToken>((topic, _, _) => publishedTopics.Add(topic))
            .ReturnsAsync((string topic, Message<string, string> message, CancellationToken _) =>
                CreateDeliveryResult(topic, message));

        using var publisher = new KafkaPublisher(producerMock.Object, TestLogger.Create<KafkaPublisher>(), CreateMetrics());

        // Act
        await publisher.PublishAsync(CreateMessage(), new List<string> { "prime.cdc", "contract.events" });

        // Assert
        Assert.Equal(new[] { "prime.cdc", "contract.events" }, publishedTopics);
    }

    [Fact]
    public async Task PublishAsync_WithEmptyKey_ShouldProduceEmptyKey()
    {
        // Arrange
        var producerMock = new Mock<IProducer<string, string>>();
        Message<string, string>? captured = null;
        producerMock
            .Setup(p => p.ProduceAsync(It.IsAny<string>(), It.IsAny<Message<string, string>>(), It.IsAny<CancellationToken>()))
            .Callback<string, Message<string, string>, CancellationToken>((_, message, _) => captured = message)
            .ReturnsAsync((string topic, Message<string, string> message, CancellationToken _) =>
                CreateDeliveryResult(topic, message));

        using var publisher = new KafkaPublisher(producerMock.Object, TestLogger.Create<KafkaPublisher>(), CreateMetrics());
        var message = CreateMessage();
        message.Key = new Dictionary<string, CdcField>();

        // Act
        await publisher.PublishAsync(message, new List<string> { "prime.cdc" });

        // Assert
        Assert.NotNull(captured);
        Assert.Equal(string.Empty, captured!.Key);
    }

    [Fact]
    public async Task PublishAsync_WhenProducerThrowsProduceException_ShouldRethrow()
    {
        // Arrange
        var producerMock = new Mock<IProducer<string, string>>();
        var exception = new ProduceException<string, string>(
            new Error(ErrorCode.Local_MsgTimedOut, "timeout"),
            new DeliveryResult<string, string>());
        producerMock
            .Setup(p => p.ProduceAsync(It.IsAny<string>(), It.IsAny<Message<string, string>>(), It.IsAny<CancellationToken>()))
            .ThrowsAsync(exception);

        using var publisher = new KafkaPublisher(producerMock.Object, TestLogger.Create<KafkaPublisher>(), CreateMetrics());

        // Act & Assert
        await Assert.ThrowsAsync<ProduceException<string, string>>(() =>
            publisher.PublishAsync(CreateMessage(), new List<string> { "prime.cdc" }));
    }
}
