using PrimeCdcRouter.Serialization;

namespace PrimeCdcRouter.Tests;

public class CdcSerializerTests
{
    [Fact]
    public void Serialize_ShouldReturnValidJson()
    {
        // Arrange
        var message = new CdcMessage
        {
            Product = "prime",
            Entity = "contracts",
            Op = "INSERT",
            Key = new Dictionary<string, object> { { "contract_id", 123 } },
            Aggregate = new AggregateInfo { Type = "contract", Id = 123 },
            After = new Dictionary<string, object?>
            {
                { "contract_id", 123 },
                { "product_code", "Prime.Family" },
                { "status", "active" }
            },
            TsMs = 1715012345678
        };

        // Act
        var json = CdcSerializer.Serialize(message);

        // Assert
        Assert.NotNull(json);
        Assert.Contains("\"product\":\"prime\"", json);
        Assert.Contains("\"entity\":\"contracts\"", json);
        Assert.Contains("\"op\":\"INSERT\"", json);
        Assert.Contains("\"contract_id\"", json);
    }

    [Fact]
    public void Deserialize_ShouldReturnCorrectMessage()
    {
        // Arrange
        var json = @"{
            ""product"": ""prime"",
            ""entity"": ""contracts"",
            ""op"": ""INSERT"",
            ""key"": {""contract_id"": 123},
            ""aggregate"": {""type"": ""contract"", ""id"": 123},
            ""after"": {""contract_id"": 123, ""product_code"": ""Prime.Family""},
            ""ts_ms"": 1715012345678
        }";

        // Act
        var message = CdcSerializer.Deserialize(json);

        // Assert
        Assert.Equal("prime", message.Product);
        Assert.Equal("contracts", message.Entity);
        Assert.Equal("INSERT", message.Op);
        Assert.Equal("123", message.Key["contract_id"].ToString());
        Assert.Equal("contract", message.Aggregate?.Type);
        Assert.True(message.Aggregate?.Id.ToString() == "123");
        Assert.Equal(1715012345678, message.TsMs);
    }

    [Fact]
    public void Deserialize_WithNullValues_ShouldWork()
    {
        // Arrange
        var json = @"{
            ""product"": ""prime"",
            ""entity"": ""payments"",
            ""op"": ""UPDATE"",
            ""key"": {""payment_id"": 456},
            ""before"": {""payment_id"": 456, ""amount"": 100.0},
            ""after"": {""payment_id"": 456, ""amount"": 200.0, ""notes"": null},
            ""ts_ms"": 1715012345678
        }";

        // Act
        var message = CdcSerializer.Deserialize(json);

        // Assert
        Assert.NotNull(message.Before);
        Assert.NotNull(message.After);
        Assert.Equal("200.0", message.After!["amount"]?.ToString());
        Assert.Null(message.After!["notes"]);
    }

    [Fact]
    public void Deserialize_WithEmptyKey_ShouldWork()
    {
        // Arrange
        var json = @"{
            ""product"": ""prime"",
            ""entity"": ""contracts"",
            ""op"": ""DELETE"",
            ""key"": {},
            ""before"": {""contract_id"": 789},
            ""ts_ms"": 1715012345678
        }";

        // Act
        var message = CdcSerializer.Deserialize(json);

        // Assert
        Assert.Empty(message.Key);
        Assert.NotNull(message.Before);
        Assert.Null(message.After);
    }

    [Fact]
    public void Serialize_Deserialize_RoundTrip()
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
    }

    [Fact]
    public void Deserialize_InvalidJson_ShouldThrow()
    {
        // Arrange
        var invalidJson = "not valid json";

        // Act & Assert
        Assert.Throws<System.Text.Json.JsonException>(() => CdcSerializer.Deserialize(invalidJson));
    }

    [Fact]
    public void Serialize_EmptyMessage_ShouldReturnValidJson()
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

        // Assert
        Assert.NotNull(json);
        Assert.Contains("\"product\":\"prime\"", json);
        Assert.Contains("\"entity\":\"contracts\"", json);
    }

    [Fact]
    public void Deserialize_WithComplexKey_ShouldWork()
    {
        // Arrange
        var json = @"{
            ""product"": ""prime"",
            ""entity"": ""payments"",
            ""op"": ""INSERT"",
            ""key"": {""payment_id"": 123, ""operation_id"": 456},
            ""after"": {""payment_id"": 123, ""operation_id"": 456, ""amount"": 500.75},
            ""ts_ms"": 1715012345678
        }";

        // Act
        var message = CdcSerializer.Deserialize(json);

        // Assert
        Assert.Equal(2, message.Key.Count);
        Assert.Equal("123", message.Key["payment_id"].ToString());
        Assert.Equal("456", message.Key["operation_id"].ToString());
    }
}
