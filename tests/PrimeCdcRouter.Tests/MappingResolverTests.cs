using PrimeCdcRouter.Mapping;

namespace PrimeCdcRouter.Tests;

/// <summary>
/// Тесты для резолвера маппинга таблиц <see cref="MappingResolver"/>.
/// </summary>
public class MappingResolverTests
{
    private static Dictionary<string, SchemaMapping> CreateDefaultSchemaMappings()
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

    private static MappingResolver CreateResolver(Dictionary<string, SchemaMapping>? schemas = null)
    {
        return new MappingResolver(
            schemas ?? CreateDefaultSchemaMappings(),
            TestLogger.Create<MappingResolver>());
    }

    [Fact]
    public void Constructor_ShouldNotThrow()
    {
        // Arrange & Act
        var resolver = CreateResolver();

        // Assert
        Assert.NotNull(resolver);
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
        Assert.Single(mapping!.Topic);
        Assert.Equal("prime.cdc", mapping.Topic[0]);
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
        Assert.Equal("custom.topic", Assert.Single(mapping!.Topic));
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
    public void Resolve_WithoutAnyTopic_ShouldFallbackToSchemaDotTable()
    {
        // Arrange
        var schemas = new Dictionary<string, SchemaMapping>
        {
            {
                "prime",
                new SchemaMapping
                {
                    Tables = new Dictionary<string, TableMapping>
                    {
                        {
                            "events",
                            new TableMapping { Key = new List<string> { "event_id" } }
                        }
                    }
                }
            }
        };
        var resolver = CreateResolver(schemas);

        // Act
        var mapping = resolver.Resolve("prime", "events");

        // Assert
        Assert.NotNull(mapping);
        Assert.Equal("prime.events", Assert.Single(mapping!.Topic));
    }

    [Fact]
    public void Resolve_ShouldNotMutateSourceConfiguration()
    {
        // Arrange
        var schemas = CreateDefaultSchemaMappings();
        var resolver = CreateResolver(schemas);

        // Act
        var first = resolver.Resolve("prime", "contracts");
        var second = resolver.Resolve("prime", "contracts");

        // Assert — исходная конфигурация не изменилась, повторный вызов стабилен
        Assert.Empty(schemas["prime"].Tables["contracts"].Topic);
        Assert.NotNull(first);
        Assert.NotNull(second);
        Assert.Equal(first!.Topic, second!.Topic);
        Assert.NotSame(schemas["prime"].Tables["contracts"], first);
    }
}
