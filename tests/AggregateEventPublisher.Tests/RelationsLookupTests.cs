
using Shared;

namespace AggregateEventPublisher.Tests;

public class RelationsLookupTests
{
    [Fact]
    public async Task LookupIdAsync_WithNoRelations_ShouldReturnNull()
    {
        // Arrange
        var relations = new Dictionary<string, RelationEntry>();
        var connectionString = "Host=localhost;Database=test;Username=postgres;Password=test";
        var logger = TestLogger.Create<RelationsLookup>();

        var lookup = new RelationsLookup(relations, connectionString, "prime", logger);
        var currentRow = new Dictionary<string, CdcField> { { "payment_id", new CdcField { Value = 123 } } };

        // Act
        var result = await lookup.LookupIdAsync("unknown_table", currentRow, "contract_id");

        // Assert
        Assert.Null(result);
    }

    [Fact]
    public async Task LookupIdAsync_WithMissingPkColumn_ShouldReturnNull()
    {
        // Arrange
        var relations = new Dictionary<string, RelationEntry>
        {
            {
                "payments",
                new RelationEntry
                {
                    PkColumn = "payment_id",
                    TargetColumn = "contract_id",
                    Joins = new List<RelationJoin>()
                }
            }
        };
        var connectionString = "Host=localhost;Database=test;Username=postgres;Password=test";
        var logger = TestLogger.Create<RelationsLookup>();

        var lookup = new RelationsLookup(relations, connectionString, "prime", logger);
        var currentRow = new Dictionary<string, CdcField> { { "other_column", new CdcField { Value = 123 } } }; // payment_id отсутствует

        // Act
        var result = await lookup.LookupIdAsync("payments", currentRow, "contract_id");

        // Assert
        Assert.Null(result);
    }

    [Fact]
    public void BuildSql_SimpleQuery_NoJoins()
    {
        // Arrange — contracts: contract_id есть напрямую, без JOIN'ов
        var relations = new Dictionary<string, RelationEntry>
        {
            {
                "contracts",
                new RelationEntry
                {
                    PkColumn = "contract_id",
                    TargetColumn = "contract_id",
                    Joins = new List<RelationJoin>()
                }
            }
        };
        var connectionString = "Host=localhost;Database=test;Username=postgres;Password=test";
        var logger = TestLogger.Create<RelationsLookup>();

        var lookup = new RelationsLookup(relations, connectionString, "prime", logger);
        var method = typeof(RelationsLookup).GetMethod("BuildSql", System.Reflection.BindingFlags.NonPublic | System.Reflection.BindingFlags.Instance);

        // Act
        var sql = (string)method!.Invoke(lookup, new object[] { "contracts", relations["contracts"] })!;

        // Assert
        Assert.Contains("SELECT", sql.ToUpperInvariant());
        Assert.Contains("prime.contracts", sql);
        Assert.Contains("@id", sql);
        // Без JOIN'ов — entity.column без schema (FROM уже содержит schema)
        Assert.Contains("contracts.contract_id = @id", sql.ToLowerInvariant());
    }

    [Fact]
    public void BuildSql_WithSingleJoin_ShouldUseEntityAsFrom()
    {
        // Arrange — payments: один JOIN для поиска contract_id через accounts
        var relations = new Dictionary<string, RelationEntry>
        {
            {
                "payments",
                new RelationEntry
                {
                    PkColumn = "payment_id",
                    TargetColumn = "contract_id",
                    Joins = new List<RelationJoin>
                    {
                        new RelationJoin
                        {
                            Table = "accounts",
                            Alias = "a",
                            On = "a.account_id = payments.account_id",
                            Where = "payments.payment_id = {id}"
                        }
                    }
                }
            }
        };
        var connectionString = "Host=localhost;Database=test;Username=postgres;Password=test";
        var logger = TestLogger.Create<RelationsLookup>();

        var lookup = new RelationsLookup(relations, connectionString, "prime", logger);
        var method = typeof(RelationsLookup).GetMethod("BuildSql", System.Reflection.BindingFlags.NonPublic | System.Reflection.BindingFlags.Instance);

        // Act
        var sql = (string)method!.Invoke(lookup, new object[] { "payments", relations["payments"] })!;

        // Assert
        // FROM всегда = schema.entity (payments)
        Assert.Contains("FROM prime.payments", sql);
        // JOIN добавляется отдельно
        Assert.Contains("JOIN prime.accounts AS a ON a.account_id = payments.account_id", sql);
        // WHERE из Where-условия
        Assert.Contains("payments.payment_id = @id", sql);
    }

    [Fact]
    public void BuildSql_WithWhereClause_ShouldReplaceIdPlaceholder()
    {
        // Arrange — payments: поиск contract_id через accounts
        var relations = new Dictionary<string, RelationEntry>
        {
            {
                "payments",
                new RelationEntry
                {
                    PkColumn = "payment_id",
                    TargetColumn = "contract_id",
                    Joins = new List<RelationJoin>
                    {
                        new RelationJoin
                        {
                            Table = "accounts",
                            Alias = "a",
                            On = "a.account_id = payments.account_id",
                            Where = "payments.payment_id = {id}"
                        }
                    }
                }
            }
        };
        var connectionString = "Host=localhost;Database=test;Username=postgres;Password=test";
        var logger = TestLogger.Create<RelationsLookup>();

        var lookup = new RelationsLookup(relations, connectionString, "prime", logger);
        var method = typeof(RelationsLookup).GetMethod("BuildSql", System.Reflection.BindingFlags.NonPublic | System.Reflection.BindingFlags.Instance);

        // Act
        var sql = (string)method!.Invoke(lookup, new object[] { "payments", relations["payments"] })!;

        // Assert
        Assert.Contains("@id", sql);
        Assert.DoesNotContain("{id}", sql);
        // FROM = schema.entity (payments)
        Assert.Contains("FROM prime.payments", sql);
        // JOIN = accounts с алиасом
        Assert.Contains("JOIN prime.accounts AS a ON a.account_id = payments.account_id", sql);
        // WHERE из Where-условия
        Assert.Contains("payments.payment_id = @id", sql.ToLowerInvariant());
    }

    [Fact]
    public void BuildSql_WithoutWhereClause_ShouldUseOnConditionAsWhere()
    {
        // Arrange — accounts: On содержит {id}, заменяется на @id
        var relations = new Dictionary<string, RelationEntry>
        {
            {
                "accounts",
                new RelationEntry
                {
                    PkColumn = "account_id",
                    TargetColumn = "contract_id",
                    Joins = new List<RelationJoin>
                    {
                        new RelationJoin
                        {
                            Table = "accounts",
                            On = "accounts.account_id = {id}"
                        }
                    }
                }
            }
        };
        var connectionString = "Host=localhost;Database=test;Username=postgres;Password=test";
        var logger = TestLogger.Create<RelationsLookup>();

        var lookup = new RelationsLookup(relations, connectionString, "prime", logger);
        var method = typeof(RelationsLookup).GetMethod("BuildSql", System.Reflection.BindingFlags.NonPublic | System.Reflection.BindingFlags.Instance);

        // Act
        var sql = (string)method!.Invoke(lookup, new object[] { "accounts", relations["accounts"] })!;

        // Assert
        Assert.Contains("@id", sql);
        Assert.DoesNotContain("{id}", sql);
        Assert.Contains("accounts.account_id = @id", sql.ToLowerInvariant());
    }

    [Fact]
    public void ResolveColumnName_WithSchema_ShouldReturnQualified()
    {
        // Arrange
        var relations = new Dictionary<string, RelationEntry>();
        var connectionString = "Host=localhost;Database=test;Username=postgres;Password=test";
        var logger = TestLogger.Create<RelationsLookup>();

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
        var logger = TestLogger.Create<RelationsLookup>();

        var lookup = new RelationsLookup(relations, connectionString, "prime", logger);
        var method = typeof(RelationsLookup).GetMethod("ResolveColumnName", System.Reflection.BindingFlags.NonPublic | System.Reflection.BindingFlags.Instance);

        // Act
        var result = (string)method!.Invoke(lookup, new object[] { "cogs.contract_id" })!;

        // Assert - multi-char alias должен получить schema
        Assert.Equal("prime.cogs.contract_id", result);
    }

    [Fact]
    public void BuildSql_GeneratedSql_ShouldBeValidSyntax()
    {
        // Arrange — payments: поиск contract_id через accounts
        var relations = new Dictionary<string, RelationEntry>
        {
            {
                "payments",
                new RelationEntry
                {
                    PkColumn = "payment_id",
                    TargetColumn = "contract_id",
                    Joins = new List<RelationJoin>
                    {
                        new RelationJoin
                        {
                            Table = "accounts",
                            Alias = "a",
                            On = "a.account_id = payments.account_id",
                            Where = "payments.payment_id = {id}"
                        }
                    }
                }
            }
        };
        var connectionString = "Host=localhost;Database=test;Username=postgres;Password=test";
        var logger = TestLogger.Create<RelationsLookup>();

        var lookup = new RelationsLookup(relations, connectionString, "prime", logger);
        var method = typeof(RelationsLookup).GetMethod("BuildSql", System.Reflection.BindingFlags.NonPublic | System.Reflection.BindingFlags.Instance);

        // Act
        var sql = (string)method!.Invoke(lookup, new object[] { "payments", relations["payments"] })!;

        // Assert
        // Ожидаемый SQL:
        // SELECT prime.contract_id FROM prime.payments
        // JOIN prime.accounts AS a ON a.account_id = payments.account_id
        // WHERE payments.payment_id = @id
        Assert.StartsWith("SELECT", sql);
        Assert.Contains("FROM prime.payments", sql);
        Assert.Contains("JOIN prime.accounts AS a ON a.account_id = payments.account_id", sql);
        Assert.Contains("WHERE payments.payment_id = @id", sql);
    }

    [Fact]
    public async Task LookupIdAsync_WithTargetColumnInRow_ShouldReturnWithoutSql()
    {
        // Arrange — contract_id уже есть в currentRow
        var relations = new Dictionary<string, RelationEntry>
        {
            {
                "contracts",
                new RelationEntry
                {
                    PkColumn = "contract_id",
                    TargetColumn = "contract_id",
                    Joins = new List<RelationJoin>()
                }
            }
        };
        var connectionString = "Host=localhost;Database=test;Username=postgres;Password=test";
        var logger = TestLogger.Create<RelationsLookup>();

        var lookup = new RelationsLookup(relations, connectionString, "prime", logger);
        var currentRow = new Dictionary<string, CdcField>
        {
            { "contract_id", new CdcField { Value = 456L } },
            { "status", new CdcField { Value = "active" } }
        };

        // Act
        var result = await lookup.LookupIdAsync("contracts", currentRow, "contract_id");

        // Assert — должен вернуть 456 без SQL-запроса
        Assert.Equal(456L, result);
    }

    [Fact]
    public async Task LookupIdAsync_WithTargetColumnInRowViaAlias_ShouldReturnWithoutSql()
    {
        // Arrange — TargetColumn = "contracts.contract_id", но в currentRow есть "contract_id"
        var relations = new Dictionary<string, RelationEntry>
        {
            {
                "accounts",
                new RelationEntry
                {
                    PkColumn = "account_id",
                    TargetColumn = "contracts.contract_id",
                    Joins = new List<RelationJoin>
                    {
                        new RelationJoin
                        {
                            Table = "accounts",
                            On = "accounts.account_id = {id}"
                        }
                    }
                }
            }
        };
        var connectionString = "Host=localhost;Database=test;Username=postgres;Password=test";
        var logger = TestLogger.Create<RelationsLookup>();

        var lookup = new RelationsLookup(relations, connectionString, "prime", logger);
        var currentRow = new Dictionary<string, CdcField>
        {
            { "contract_id", new CdcField { Value = 789L } },
            { "account_id", new CdcField { Value = 123 } },
            { "account_type", new CdcField { Value = "current" } }
        };

        // Act
        var result = await lookup.LookupIdAsync("accounts", currentRow, "contracts.contract_id");

        // Assert — должен вернуть 789 без SQL-запроса
        Assert.Equal(789L, result);
    }
}
