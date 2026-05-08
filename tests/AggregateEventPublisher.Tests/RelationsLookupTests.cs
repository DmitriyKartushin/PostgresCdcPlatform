using AggregateEventPublisher;

namespace AggregateEventPublisher.Tests;

public class RelationsLookupTests
{
    [Fact]
    public async Task FindContractIdAsync_WithNoRelations_ShouldReturnNull()
    {
        // Arrange
        var relations = new Dictionary<string, RelationEntry>();
        var connectionString = "Host=localhost;Database=test;Username=postgres;Password=test";
        var logger = TestLogger.Instance;
        
        var lookup = new RelationsLookup(relations, connectionString, "prime", logger);
        var currentRow = new Dictionary<string, object?> { { "payment_id", 123 } };

        // Act
        var result = await lookup.FindContractIdAsync("unknown_table", currentRow);

        // Assert
        Assert.Null(result);
    }

    [Fact]
    public async Task FindContractIdAsync_WithMissingPkColumn_ShouldReturnNull()
    {
        // Arrange
        var relations = new Dictionary<string, RelationEntry>
        {
            {
                "payments",
                new RelationEntry
                {
                    PkColumn = "payment_id",
                    ContractIdColumn = "contract_id",
                    Joins = new List<RelationJoin>()
                }
            }
        };
        var connectionString = "Host=localhost;Database=test;Username=postgres;Password=test";
        var logger = TestLogger.Instance;
        
        var lookup = new RelationsLookup(relations, connectionString, "prime", logger);
        var currentRow = new Dictionary<string, object?> { { "other_column", 123 } }; // payment_id отсутствует

        // Act
        var result = await lookup.FindContractIdAsync("payments", currentRow);

        // Assert
        Assert.Null(result);
    }

    [Fact]
    public void BuildSql_SimpleQuery_NoJoins()
    {
        // Arrange
        var relations = new Dictionary<string, RelationEntry>
        {
            {
                "contracts",
                new RelationEntry
                {
                    PkColumn = "contract_id",
                    ContractIdColumn = "contract_id",
                    Joins = new List<RelationJoin>()
                }
            }
        };
        var connectionString = "Host=localhost;Database=test;Username=postgres;Password=test";
        var logger = TestLogger.Instance;
        
        var lookup = new RelationsLookup(relations, connectionString, "prime", logger);
        var method = typeof(RelationsLookup).GetMethod("BuildSql", System.Reflection.BindingFlags.NonPublic | System.Reflection.BindingFlags.Instance);

        // Act
        var sql = (string)method!.Invoke(lookup, new object[] { "contracts", relations["contracts"], 456 })!;

        // Assert
        Assert.Contains("SELECT", sql.ToUpperInvariant());
        Assert.Contains("prime.contracts", sql);
        Assert.Contains("@id", sql);
        // Проверяем что WHERE использует правильный параметр
        Assert.Contains("contract_id = @id", sql.ToLowerInvariant());
    }

    [Fact]
    public void BuildSql_WithSingleJoin_ShouldUseFirstJoinAsFrom()
    {
        // Arrange
        var relations = new Dictionary<string, RelationEntry>
        {
            {
                "payments",
                new RelationEntry
                {
                    PkColumn = "payment_id",
                    ContractIdColumn = "contract_id",
                    Joins = new List<RelationJoin>
                    {
                        new RelationJoin
                        {
                            Table = "operations",
                            On = "payments.operation_id = operations.operation_id"
                        }
                    }
                }
            }
        };
        var connectionString = "Host=localhost;Database=test;Username=postgres;Password=test";
        var logger = TestLogger.Instance;
        
        var lookup = new RelationsLookup(relations, connectionString, "prime", logger);
        var method = typeof(RelationsLookup).GetMethod("BuildSql", System.Reflection.BindingFlags.NonPublic | System.Reflection.BindingFlags.Instance);

        // Act
        var sql = (string)method!.Invoke(lookup, new object[] { "payments", relations["payments"], 789 })!;

        // Assert
        Assert.Contains("SELECT", sql.ToUpperInvariant());
        Assert.Contains("WHERE", sql.ToUpperInvariant());
        // При одном JOIN он используется как FROM таблица
        Assert.Contains("operations", sql.ToLowerInvariant());
    }

    [Fact]
    public void BuildSql_WithMultipleJoins_ShouldIncludeAllTables()
    {
        // Arrange
        var relations = new Dictionary<string, RelationEntry>
        {
            {
                "payments",
                new RelationEntry
                {
                    PkColumn = "payment_id",
                    ContractIdColumn = "contracts.contract_id",
                    Joins = new List<RelationJoin>
                    {
                        new RelationJoin
                        {
                            Table = "operations",
                            On = "payments.operation_id = operations.operation_id"
                        },
                        new RelationJoin
                        {
                            Table = "contracts",
                            On = "operations.contract_id = contracts.contract_id"
                        }
                    }
                }
            }
        };
        var connectionString = "Host=localhost;Database=test;Username=postgres;Password=test";
        var logger = TestLogger.Instance;
        
        var lookup = new RelationsLookup(relations, connectionString, "prime", logger);
        var method = typeof(RelationsLookup).GetMethod("BuildSql", System.Reflection.BindingFlags.NonPublic | System.Reflection.BindingFlags.Instance);

        // Act
        var sql = (string)method!.Invoke(lookup, new object[] { "payments", relations["payments"], 789 })!;

        // Assert
        Assert.Contains("SELECT", sql.ToUpperInvariant());
        Assert.Contains("FROM", sql.ToUpperInvariant());
        Assert.Contains("WHERE", sql.ToUpperInvariant());
        // Проверяем что все таблицы включены
        Assert.Contains("payments", sql.ToLowerInvariant());
        Assert.Contains("operations", sql.ToLowerInvariant());
        Assert.Contains("contracts", sql.ToLowerInvariant());
    }

    [Fact]
    public void ResolveColumnName_WithSchema_ShouldReturnQualified()
    {
        // Arrange
        var relations = new Dictionary<string, RelationEntry>();
        var connectionString = "Host=localhost;Database=test;Username=postgres;Password=test";
        var logger = TestLogger.Instance;
        
        var lookup = new RelationsLookup(relations, connectionString, "prime", logger);
        var method = typeof(RelationsLookup).GetMethod("ResolveColumnName", System.Reflection.BindingFlags.NonPublic | System.Reflection.BindingFlags.Instance);

        // Act & Assert
        // С колонкой без schema
        var result1 = (string)method!.Invoke(lookup, new object[] { "contract_id" })!;
        Assert.Equal("prime.contract_id", result1);

        // С alias (однобуквенный)
        var result2 = (string)method.Invoke(lookup, new object[] { "c.contract_id" })!;
        Assert.Equal("c.contract_id", result2);
    }

    [Fact]
    public void ResolveColumnName_WithMultiCharAlias_ShouldAddSchema()
    {
        // Arrange
        var relations = new Dictionary<string, RelationEntry>();
        var connectionString = "Host=localhost;Database=test;Username=postgres;Password=test";
        var logger = TestLogger.Instance;
        
        var lookup = new RelationsLookup(relations, connectionString, "prime", logger);
        var method = typeof(RelationsLookup).GetMethod("ResolveColumnName", System.Reflection.BindingFlags.NonPublic | System.Reflection.BindingFlags.Instance);

        // Act
        var result = (string)method!.Invoke(lookup, new object[] { "cogs.contract_id" })!;

        // Assert - multi-char alias должен получить schema
        Assert.Equal("prime.cogs.contract_id", result);
    }
}
