using PrimeCdcRouter.Kafka;
using PrimeCdcRouter.Serialization;

namespace PrimeCdcRouter.Tests;

public class KafkaPublisherTests
{
    [Fact]
    public void Dispose_ShouldNotThrow()
    {
        // Arrange
        var publisher = new KafkaPublisher("localhost:9092", "prime.cdc", TestLogger.Instance);

        // Act & Assert
        var exception = Record.Exception(() => publisher.Dispose());
        Assert.Null(exception);
    }

    [Fact]
    public void Serialize_Deserialize_RoundTrip_ShouldPreserveAllFields()
    {
        // Arrange
        var original = new CdcMessage
        {
            Product = "prime",
            Entity = "accounts",
            Op = "UPDATE",
            Key = new Dictionary<string, object> { { "account_id", 999 } },
            Before = new Dictionary<string, object?> { { "account_id", 999 }, { "status", "inactive" } },
            After = new Dictionary<string, object?> { { "account_id", 999 }, { "status", "active" } },
            Aggregate = new AggregateInfo { Type = "contract", Id = 123 },
            TsMs = 1715012345678
        };

        // Act
        var json = CdcSerializer.Serialize(original);
        var deserialized = CdcSerializer.Deserialize(json);

        // Assert
        Assert.Equal(original.Product, deserialized.Product);
        Assert.Equal(original.Entity, deserialized.Entity);
        Assert.Equal(original.Op, deserialized.Op);
        Assert.Equal(original.TsMs, deserialized.TsMs);
        Assert.Equal(original.Key.Count, deserialized.Key.Count);
        Assert.Equal(original.Before!.Count, deserialized.Before!.Count);
        Assert.Equal(original.After!.Count, deserialized.After!.Count);
        Assert.Equal("inactive", deserialized.Before!["status"]?.ToString());
        Assert.Equal("active", deserialized.After!["status"]?.ToString());
        Assert.Equal("contract", deserialized.Aggregate?.Type);
        Assert.Equal("123", deserialized.Aggregate?.Id.ToString());
    }

    [Fact]
    public void Serialize_Deserialize_ShouldPreserveKeyValues()
    {
        // Arrange
        var original = new CdcMessage
        {
            Product = "prime",
            Entity = "contracts",
            Op = "INSERT",
            Key = new Dictionary<string, object> 
            { 
                { "contract_id", 123 },
                { "operation_id", 456 }
            },
            After = new Dictionary<string, object?> 
            { 
                { "contract_id", 123 }, 
                { "product_code", "Prime.Family" },
                { "status", "active" }
            },
            TsMs = 1715012345678
        };

        // Act
        var json = CdcSerializer.Serialize(original);
        var deserialized = CdcSerializer.Deserialize(json);

        // Assert
        Assert.Equal(2, deserialized.Key.Count);
        Assert.Equal("123", deserialized.Key["contract_id"]?.ToString());
        Assert.Equal("456", deserialized.Key["operation_id"]?.ToString());
        Assert.Equal("Prime.Family", deserialized.After!["product_code"]?.ToString());
        Assert.Equal("active", deserialized.After!["status"]?.ToString());
    }

    [Fact]
    public void Serialize_MessageWithOnlyRequiredFields_ShouldWork()
    {
        // Arrange
        var message = new CdcMessage
        {
            Product = "prime",
            Entity = "contracts",
            Op = "INSERT"
        };

        // Act
        var json = CdcSerializer.Serialize(message);
        var deserialized = CdcSerializer.Deserialize(json);

        // Assert
        Assert.Equal("prime", deserialized.Product);
        Assert.Equal("contracts", deserialized.Entity);
        Assert.Equal("INSERT", deserialized.Op);
        Assert.Empty(deserialized.Key);
        Assert.Null(deserialized.Before);
        Assert.Null(deserialized.After);
    }
}
