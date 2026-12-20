using PrimeCdcRouter.Serialization;
using Shared;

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
            Table = "contracts",
            Op = "INSERT",
            Key = new Dictionary<string, CdcField> { { "contract_id", new CdcField { Value = 123 } } },
            After = new Dictionary<string, CdcField>
            {
                { "contract_id", new CdcField { Value = 123 } },
                { "product_code", new CdcField { Value = "Prime.Family" } },
                { "status", new CdcField { Value = "active" } }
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
            ""key"": {""contract_id"": {""value"": 123}},
            ""after"": {""contract_id"": {""value"": 123}, ""product_code"": {""value"": ""Prime.Family""}},
            ""ts_ms"": 1715012345678
        }";

        // Act
        var message = CdcSerializer.Deserialize(json);

        // Assert
        Assert.Equal("prime", message.Product);
        Assert.Equal("contracts", message.Table);
        Assert.Equal("INSERT", message.Op);
        Assert.Equal("123", message.Key["contract_id"]?.Value?.ToString());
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
            ""key"": {""payment_id"": {""value"": 456}},
            ""before"": {""payment_id"": {""value"": 456}, ""amount"": {""value"": 100.0}},
            ""after"": {""payment_id"": {""value"": 456}, ""amount"": {""value"": 200.0}, ""notes"": {""value"": null}},
            ""ts_ms"": 1715012345678
        }";

        // Act
        var message = CdcSerializer.Deserialize(json);

        // Assert
        Assert.NotNull(message.Before);
        Assert.NotNull(message.After);
        Assert.Equal("200", message.After!["amount"]?.Value?.ToString());
        Assert.Null(message.After!["notes"]?.Value);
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
            ""before"": {""contract_id"": {""value"": 789}},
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
            Table = "accounts",
            Op = "UPDATE",
            Key = new Dictionary<string, CdcField> { { "account_id", new CdcField { Value = 999 } } },
            Before = new Dictionary<string, CdcField>
            {
                { "account_id", new CdcField { Value = 999 } },
                { "status", new CdcField { Value = "inactive" } }
            },
            After = new Dictionary<string, CdcField>
            {
                { "account_id", new CdcField { Value = 999 } },
                { "status", new CdcField { Value = "active" } }
            },
            TsMs = 1715012345678
        };

        // Act
        var json = CdcSerializer.Serialize(original);
        var deserialized = CdcSerializer.Deserialize(json);

        // Assert
        Assert.Equal(original.Product, deserialized.Product);
        Assert.Equal(original.Table, deserialized.Table);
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
            Table = "contracts",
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
    public void Serialize_ShouldNotWriteTableAlias()
    {
        // Arrange
        var message = new CdcMessage
        {
            Product = "prime",
            Table = "contracts",
            Op = "INSERT"
        };

        // Act
        var json = CdcSerializer.Serialize(message);

        // Assert
        Assert.Contains("\"entity\":\"contracts\"", json);
        Assert.DoesNotContain("\"table\"", json);
    }

    [Fact]
    public void Deserialize_WithComplexKey_ShouldWork()
    {
        // Arrange
        var json = @"{
            ""product"": ""prime"",
            ""entity"": ""payments"",
            ""op"": ""INSERT"",
            ""key"": {""payment_id"": {""value"": 123}, ""account_id"": {""value"": 456}},
            ""after"": {""payment_id"": {""value"": 123}, ""account_id"": {""value"": 456}, ""amount"": {""value"": 500.75}},
            ""ts_ms"": 1715012345678
        }";

        // Act
        var message = CdcSerializer.Deserialize(json);

        // Assert
        Assert.Equal(2, message.Key.Count);
        Assert.Equal("123", message.Key["payment_id"]?.Value?.ToString());
        Assert.Equal("456", message.Key["account_id"]?.Value?.ToString());
    }
}
