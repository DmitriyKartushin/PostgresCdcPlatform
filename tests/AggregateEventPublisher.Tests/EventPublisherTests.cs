using Microsoft.Extensions.Logging;

namespace AggregateEventPublisher.Tests;

public class EventPublisherTests
{
    [Fact]
    public void Dispose_ShouldNotThrow()
    {
        // Arrange
        var publisher = new EventPublisher("localhost:9092", "contract.events",
            TestLogger.Create<EventPublisher>());

        // Act & Assert
        var exception = Record.Exception(() => publisher.Dispose());
        Assert.Null(exception);
    }

    [Fact]
    public void AggregateEvent_ShouldSerializeToJson()
    {
        // Arrange
        var @event = new AggregateEvent
        {
            AggregateType = "contract",
            AggregateId = 456,
            EventType = "contract_updated",
            SourceEntity = "contracts",
            SourceOp = "UPDATE",
            Data = new Dictionary<string, object?> 
            { 
                { "contract_id", 456 }, 
                { "status", "active" },
                { "notes", null }
            },
            TsMs = 1715098765432
        };

        // Act
        var json = System.Text.Json.JsonSerializer.Serialize(@event);

        // Assert
        Assert.Contains("\"AggregateType\":\"contract\"", json);
        Assert.Contains("\"AggregateId\":456", json);
        Assert.Contains("\"EventType\":\"contract_updated\"", json);
        Assert.Contains("\"TsMs\":1715098765432", json);
    }

    [Fact]
    public void AggregateEvent_WithComplexData_ShouldSerializeCorrectly()
    {
        // Arrange
        var @event = new AggregateEvent
        {
            AggregateType = "payment",
            AggregateId = 789,
            EventType = "payment_completed",
            SourceEntity = "payments",
            SourceOp = "INSERT",
            Data = new Dictionary<string, object?> 
            { 
                { "payment_id", 789 },
                { "amount", 1234.56m },
                { "contract_id", 100 },
                { "metadata", new { key = "value" } }
            },
            TsMs = 1715098765000
        };

        // Act
        var json = System.Text.Json.JsonSerializer.Serialize(@event);

        // Assert
        Assert.Contains("\"AggregateType\":\"payment\"", json);
        Assert.Contains("\"EventType\":\"payment_completed\"", json);
        Assert.Contains("\"SourceEntity\":\"payments\"", json);
        Assert.Contains("\"SourceOp\":\"INSERT\"", json);
    }

    [Fact]
    public void AggregateEvent_EmptyData_ShouldSerialize()
    {
        // Arrange
        var @event = new AggregateEvent
        {
            AggregateType = "contract",
            AggregateId = 1,
            EventType = "contract_created",
            SourceEntity = "contracts",
            SourceOp = "INSERT",
            Data = null,
            TsMs = 1000
        };

        // Act
        var json = System.Text.Json.JsonSerializer.Serialize(@event);

        // Assert
        Assert.NotNull(json);
        Assert.Contains("\"AggregateType\":\"contract\"", json);
    }
}
