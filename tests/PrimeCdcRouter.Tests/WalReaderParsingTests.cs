using PrimeCdcRouter.Config;
using PrimeCdcRouter.Kafka;
using PrimeCdcRouter.Serialization;
using Shared;

namespace PrimeCdcRouter.Tests;

/// <summary>
/// Тесты для парсинга CDC-данных и разрешения маппингов.
/// </summary>
public class WalReaderParsingTests
{
    private Dictionary<string, SchemaMapping> CreateDefaultSchemaMappings()
    {
        return new Dictionary<string, SchemaMapping>
        {
            {
                "prime",
                new SchemaMapping
                {
                    DefaultTopic = new List<string> { "prime.cdc" },
                    Tables = new Dictionary<string, TableMapping>
                    {
                        {
                            "contracts",
                            new TableMapping
                            {
                                Key = new List<string> { "contract_id" }
                            }
                        },
                        {
                            "payments",
                            new TableMapping
                            {
                                Key = new List<string> { "payment_id" }
                            }
                        },
                        {
                            "accounts",
                            new TableMapping
                            {
                                Key = new List<string> { "account_id" }
                            }
                        }
                    }
                }
            }
        };
    }

    private MappingResolver CreateResolver(Dictionary<string, SchemaMapping>? schemas = null)
    {
        return new MappingResolver(
            schemas ?? CreateDefaultSchemaMappings(),
            TestLogger.Create<MappingResolver>());
    }

    [Fact]
    public void Resolve_ExistingTable_ShouldReturnMapping()
    {
        // Arrange
        var resolver = CreateResolver();

        // Act
        var mapping = resolver.Resolve("prime", "contracts");

        // Assert
        Assert.NotNull(mapping);
        Assert.Contains("contract_id", mapping!.Key);
    }

    [Fact]
    public void Resolve_UnknownSchema_ShouldReturnNull()
    {
        // Arrange
        var resolver = CreateResolver();

        // Act
        var mapping = resolver.Resolve("flex", "contracts");

        // Assert
        Assert.Null(mapping);
    }

    [Fact]
    public void Resolve_UnknownTable_ShouldReturnNull()
    {
        // Arrange
        var resolver = CreateResolver();

        // Act
        var mapping = resolver.Resolve("prime", "unknown_table");

        // Assert
        Assert.Null(mapping);
    }

    [Fact]
    public void Resolve_TableWithoutTopic_ShouldUseDefaultTopic()
    {
        // Arrange
        var resolver = CreateResolver();

        // Act
        var mapping = resolver.Resolve("prime", "contracts");

        // Assert
        Assert.NotNull(mapping);
        Assert.NotEmpty(mapping!.Topic);
        Assert.Contains("prime.cdc", mapping.Topic);
    }

    [Fact]
    public void Resolve_TableWithCustomTopic_ShouldUseCustomTopic()
    {
        // Arrange
        var schemas = new Dictionary<string, SchemaMapping>
        {
            {
                "prime",
                new SchemaMapping
                {
                    DefaultTopic = new List<string> { "prime.cdc" },
                    Tables = new Dictionary<string, TableMapping>
                    {
                        {
                            "special_table",
                            new TableMapping
                            {
                                Key = new List<string> { "id" },
                                Topic = new List<string> { "custom.topic" }
                            }
                        }
                    }
                }
            }
        };
        var resolver = CreateResolver(schemas);

        // Act
        var mapping = resolver.Resolve("prime", "special_table");

        // Assert
        Assert.NotNull(mapping);
        Assert.Equal("custom.topic", mapping!.Topic[0]);
    }

    [Fact]
    public void Resolve_TableWithExcludeColumns_ShouldReturnExcludeList()
    {
        // Arrange
        var schemas = new Dictionary<string, SchemaMapping>
        {
            {
                "prime",
                new SchemaMapping
                {
                    DefaultTopic = new List<string> { "prime.cdc" },
                    Tables = new Dictionary<string, TableMapping>
                    {
                        {
                            "payments",
                            new TableMapping
                            {
                                Key = new List<string> { "payment_id" },
                                Exclude = new List<string> { "internal_note", "audit_data" }
                            }
                        }
                    }
                }
            }
        };
        var resolver = CreateResolver(schemas);

        // Act
        var mapping = resolver.Resolve("prime", "payments");

        // Assert
        Assert.NotNull(mapping);
        Assert.Contains("internal_note", mapping!.Exclude);
        Assert.Contains("audit_data", mapping.Exclude);
    }

    [Fact]
    public void CdcSerializer_Serialize_ShouldReturnValidJson()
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
    }

    [Fact]
    public void CdcSerializer_Deserialize_ShouldReturnCorrectMessage()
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
    public void CdcSerializer_Deserialize_WithNullValues_ShouldWork()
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
    public void CdcSerializer_Serialize_Deserialize_RoundTrip()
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
    public void CdcSerializer_Deserialize_InvalidJson_ShouldThrow()
    {
        // Arrange
        var invalidJson = "not valid json";

        // Act & Assert
        Assert.Throws<System.Text.Json.JsonException>(() => CdcSerializer.Deserialize(invalidJson));
    }

    [Fact]
    public void CdcSerializer_Serialize_EmptyMessage_ShouldReturnValidJson()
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
    public void CdcSerializer_Deserialize_WithComplexKey_ShouldWork()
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

    [Fact]
    public void KafkaPublisher_Constructor_ShouldNotThrow()
    {
        // Arrange & Act
        var publisher = new KafkaPublisher("localhost:9092", TestLogger.Create<KafkaPublisher>());

        // Assert
        Assert.NotNull(publisher);
        publisher.Dispose();
    }

    [Fact]
    public void MappingResolver_Constructor_ShouldNotThrow()
    {
        // Arrange & Act
        var resolver = CreateResolver();

        // Assert
        Assert.NotNull(resolver);
    }
}
