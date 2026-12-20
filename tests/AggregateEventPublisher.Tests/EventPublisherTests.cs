using Shared.Observability;

namespace AggregateEventPublisher.Tests;

public class EventPublisherTests
{
    private static CdcMetrics CreateMetrics() => new("aggregate-event-publisher");

    [Fact]
    public void Dispose_ShouldNotThrow()
    {
        // Arrange
        var publisher = new EventPublisher("localhost:9092", "contract.events",
            TestLogger.Create<EventPublisher>(), CreateMetrics());

        // Act & Assert
        var exception = Record.Exception(() => publisher.Dispose());
        Assert.Null(exception);
    }

    [Fact]
    public void Serialize_ShouldWriteCamelCaseJson()
    {
        // Arrange
        var @event = new AggregateEvent
        {
            AggregateType = "contract",
            AggregateId = 456L,
            EventType = "contract_updated",
            SourceEntity = "contracts",
            SourceOp = "UPDATE",
            Data = new Dictionary<string, object?>
            {
                { "contract_id", 456L },
                { "status", "active" },
                { "notes", null }
            },
            TsMs = 1715098765432
        };

        // Act
        var json = EventPublisher.Serialize(@event);

        // Assert
        Assert.Contains("\"aggregateType\":\"contract\"", json);
        Assert.Contains("\"aggregateId\":456", json);
        Assert.Contains("\"eventType\":\"contract_updated\"", json);
        Assert.Contains("\"sourceEntity\":\"contracts\"", json);
        Assert.Contains("\"sourceOp\":\"UPDATE\"", json);
        Assert.Contains("\"tsMs\":1715098765432", json);
        Assert.Contains("\"data\":", json);
        Assert.Contains("\"notes\":null", json);
        Assert.DoesNotContain("\"AggregateType\"", json);
    }

    [Fact]
    public void Serialize_WithComplexData_ShouldSerializeCorrectly()
    {
        // Arrange
        var @event = new AggregateEvent
        {
            AggregateType = "payment",
            AggregateId = 789L,
            EventType = "payment_completed",
            SourceEntity = "payments",
            SourceOp = "INSERT",
            Data = new Dictionary<string, object?>
            {
                { "payment_id", 789L },
                { "amount", 1234.56m },
                { "contract_id", 100L },
                { "metadata", new { key = "value" } }
            },
            TsMs = 1715098765000
        };

        // Act
        var json = EventPublisher.Serialize(@event);

        // Assert
        Assert.Contains("\"aggregateType\":\"payment\"", json);
        Assert.Contains("\"eventType\":\"payment_completed\"", json);
        Assert.Contains("\"sourceEntity\":\"payments\"", json);
        Assert.Contains("\"sourceOp\":\"INSERT\"", json);
        Assert.Contains("\"amount\":1234.56", json);
    }

    [Fact]
    public void Serialize_WithNullData_ShouldProduceValidJson()
    {
        // Arrange
        var @event = new AggregateEvent
        {
            AggregateType = "contract",
            AggregateId = 1L,
            EventType = "contract_created",
            SourceEntity = "contracts",
            SourceOp = "INSERT",
            Data = null,
            TsMs = 1000
        };

        // Act
        var json = EventPublisher.Serialize(@event);

        // Assert
        Assert.NotNull(json);
        Assert.Contains("\"aggregateType\":\"contract\"", json);
        Assert.Contains("\"data\":null", json);
    }
}
