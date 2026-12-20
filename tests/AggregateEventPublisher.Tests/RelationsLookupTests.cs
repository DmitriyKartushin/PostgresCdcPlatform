using System.Text.Json;
using NpgsqlTypes;
using Shared;

namespace AggregateEventPublisher.Tests;

public class RelationsLookupTests
{
    private const string ConnectionString = "Host=localhost;Database=test;Username=postgres;Password=test";

    private static RelationsLookup CreateLookup(Dictionary<string, RelationEntry> relations)
    {
        return new RelationsLookup(relations, ConnectionString, "prime", TestLogger.Create<RelationsLookup>());
    }

    [Fact]
    public void IsConfigured_WithConfiguredEntity_ReturnsTrue()
    {
        // Arrange
        var lookup = CreateLookup(new Dictionary<string, RelationEntry>
        {
            { "contracts", new RelationEntry { PkColumn = "contract_id", TargetColumn = "contract_id" } }
        });

        // Act & Assert
        Assert.True(lookup.IsConfigured("contracts"));
    }

    [Fact]
    public void IsConfigured_WithUnknownEntity_ReturnsFalse()
    {
        // Arrange
        var lookup = CreateLookup(new Dictionary<string, RelationEntry>
        {
            { "contracts", new RelationEntry { PkColumn = "contract_id", TargetColumn = "contract_id" } }
        });

        // Act & Assert
        Assert.False(lookup.IsConfigured("payments"));
    }

    [Theory]
    [InlineData("")]
    [InlineData(null)]
    public void IsConfigured_WithNullOrEmptyEntity_ReturnsFalse(string? entity)
    {
        // Arrange
        var lookup = CreateLookup(new Dictionary<string, RelationEntry>
        {
            { "contracts", new RelationEntry { PkColumn = "contract_id", TargetColumn = "contract_id" } }
        });

        // Act & Assert
        Assert.False(lookup.IsConfigured(entity!));
    }

    [Fact]
    public async Task LookupIdAsync_WithNoRelations_ShouldReturnNull()
    {
        // Arrange
        var lookup = CreateLookup(new Dictionary<string, RelationEntry>());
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
                    TargetColumn = "contract_id"
                }
            }
        };
        var lookup = CreateLookup(relations);
        var currentRow = new Dictionary<string, CdcField> { { "other_column", new CdcField { Value = 123 } } };

        // Act
        var result = await lookup.LookupIdAsync("payments", currentRow, "contract_id");

        // Assert
        Assert.Null(result);
    }

    [Fact]
    public void BuildSql_SimpleQuery_NoJoins()
    {
        // Arrange
        var relation = new RelationEntry
        {
            PkColumn = "contract_id",
            TargetColumn = "contract_id"
        };
        var lookup = CreateLookup(new Dictionary<string, RelationEntry> { { "contracts", relation } });

        // Act
        var sql = lookup.BuildSql("contracts", relation);

        // Assert
        Assert.StartsWith("SELECT contract_id", sql);
        Assert.Contains("FROM prime.contracts", sql);
        Assert.Contains("WHERE contracts.contract_id = @id", sql);
        Assert.DoesNotContain("JOIN", sql);
    }

    [Fact]
    public void BuildSql_WithSingleJoin_ShouldUseEntityAsFrom()
    {
        // Arrange
        var relation = new RelationEntry
        {
            PkColumn = "payment_id",
            TargetColumn = "contract_id",
            Joins = new List<RelationJoin>
            {
                new()
                {
                    Table = "accounts",
                    Alias = "a",
                    On = "a.account_id = payments.account_id",
                    Where = "payments.payment_id = {id}"
                }
            }
        };
        var lookup = CreateLookup(new Dictionary<string, RelationEntry> { { "payments", relation } });

        // Act
        var sql = lookup.BuildSql("payments", relation);

        // Assert
        Assert.Contains("FROM prime.payments", sql);
        Assert.Contains("JOIN prime.accounts AS a ON a.account_id = payments.account_id", sql);
        Assert.Contains("WHERE payments.payment_id = @id", sql);
        Assert.Equal(1, CountOccurrences(sql, "JOIN"));
    }

    [Fact]
    public void BuildSql_WithWherePlaceholder_ShouldReplaceIdPlaceholder()
    {
        // Arrange
        var relation = new RelationEntry
        {
            PkColumn = "payment_id",
            TargetColumn = "contract_id",
            Joins = new List<RelationJoin>
            {
                new()
                {
                    Table = "accounts",
                    Alias = "a",
                    On = "a.account_id = payments.account_id",
                    Where = "payments.payment_id = {id}"
                }
            }
        };
        var lookup = CreateLookup(new Dictionary<string, RelationEntry> { { "payments", relation } });

        // Act
        var sql = lookup.BuildSql("payments", relation);

        // Assert
        Assert.Contains("@id", sql);
        Assert.DoesNotContain("{id}", sql);
        Assert.Contains("payments.payment_id = @id", sql);
    }

    [Fact]
    public void BuildSql_WithoutWhereClause_ShouldFallbackToEntityPk()
    {
        // Arrange
        var relation = new RelationEntry
        {
            PkColumn = "payment_id",
            TargetColumn = "contract_id",
            Joins = new List<RelationJoin>
            {
                new()
                {
                    Table = "accounts",
                    Alias = "a",
                    On = "a.account_id = payments.account_id"
                }
            }
        };
        var lookup = CreateLookup(new Dictionary<string, RelationEntry> { { "payments", relation } });

        // Act
        var sql = lookup.BuildSql("payments", relation);

        // Assert
        Assert.Contains("FROM prime.payments", sql);
        Assert.Contains("JOIN prime.accounts AS a ON a.account_id = payments.account_id", sql);
        Assert.Contains("WHERE payments.payment_id = @id", sql);
        // JOIN не дублирует исходную таблицу
        Assert.DoesNotContain("FROM prime.payments JOIN prime.payments", sql);
        Assert.Equal(1, CountOccurrences(sql, "JOIN"));
    }

    [Fact]
    public void BuildSql_WithMultipleWhereClauses_ShouldJoinConditionsWithAnd()
    {
        // Arrange
        var relation = new RelationEntry
        {
            PkColumn = "payment_id",
            TargetColumn = "contract_id",
            Joins = new List<RelationJoin>
            {
                new()
                {
                    Table = "accounts",
                    Alias = "a",
                    On = "a.account_id = payments.account_id",
                    Where = "payments.payment_id = {id}"
                },
                new()
                {
                    Table = "contracts",
                    Alias = "c",
                    On = "c.contract_id = a.contract_id",
                    Where = "c.status = 'active' AND a.contract_id = {id}"
                }
            }
        };
        var lookup = CreateLookup(new Dictionary<string, RelationEntry> { { "payments", relation } });

        // Act
        var sql = lookup.BuildSql("payments", relation);

        // Assert
        Assert.Contains("JOIN prime.accounts AS a ON a.account_id = payments.account_id", sql);
        Assert.Contains("JOIN prime.contracts AS c ON c.contract_id = a.contract_id", sql);
        Assert.Contains("WHERE payments.payment_id = @id AND c.status = 'active' AND a.contract_id = @id", sql);
        Assert.DoesNotContain("{id}", sql);
        Assert.Equal(2, CountOccurrences(sql, "JOIN"));
    }

    [Fact]
    public void BuildSql_WithMultipleJoinsAndNoWhere_ShouldFallbackToEntityPk()
    {
        // Arrange
        var relation = new RelationEntry
        {
            PkColumn = "payment_id",
            TargetColumn = "contract_id",
            Joins = new List<RelationJoin>
            {
                new()
                {
                    Table = "accounts",
                    Alias = "a",
                    On = "a.account_id = payments.account_id"
                },
                new()
                {
                    Table = "contracts",
                    Alias = "c",
                    On = "c.contract_id = a.contract_id"
                }
            }
        };
        var lookup = CreateLookup(new Dictionary<string, RelationEntry> { { "payments", relation } });

        // Act
        var sql = lookup.BuildSql("payments", relation);

        // Assert
        Assert.Contains("WHERE payments.payment_id = @id", sql);
        Assert.Equal(2, CountOccurrences(sql, "JOIN"));
    }

    [Fact]
    public void BuildSql_WithJoinWithoutAlias_ShouldNotAddAlias()
    {
        // Arrange
        var relation = new RelationEntry
        {
            PkColumn = "payment_id",
            TargetColumn = "contract_id",
            Joins = new List<RelationJoin>
            {
                new()
                {
                    Table = "accounts",
                    On = "accounts.account_id = payments.account_id",
                    Where = "payments.payment_id = {id}"
                }
            }
        };
        var lookup = CreateLookup(new Dictionary<string, RelationEntry> { { "payments", relation } });

        // Act
        var sql = lookup.BuildSql("payments", relation);

        // Assert
        Assert.Contains("JOIN prime.accounts ON accounts.account_id = payments.account_id", sql);
        Assert.DoesNotContain(" AS ", sql);
    }

    [Fact]
    public void BuildSql_GeneratedSql_ShouldBeValidSyntax()
    {
        // Arrange
        var relation = new RelationEntry
        {
            PkColumn = "payment_id",
            TargetColumn = "contract_id",
            Joins = new List<RelationJoin>
            {
                new()
                {
                    Table = "accounts",
                    Alias = "a",
                    On = "a.account_id = payments.account_id",
                    Where = "payments.payment_id = {id}"
                }
            }
        };
        var lookup = CreateLookup(new Dictionary<string, RelationEntry> { { "payments", relation } });

        // Act
        var sql = lookup.BuildSql("payments", relation);

        // Assert
        Assert.StartsWith("SELECT", sql);
        Assert.Contains("SELECT contract_id", sql);
        Assert.Contains("FROM prime.payments", sql);
        Assert.Contains("JOIN prime.accounts AS a ON a.account_id = payments.account_id", sql);
        Assert.Contains("WHERE payments.payment_id = @id", sql);
    }

    [Fact]
    public async Task LookupIdAsync_WithTargetColumnInRow_ShouldReturnWithoutSql()
    {
        // Arrange
        var relations = new Dictionary<string, RelationEntry>
        {
            {
                "contracts",
                new RelationEntry
                {
                    PkColumn = "contract_id",
                    TargetColumn = "contract_id"
                }
            }
        };
        var lookup = CreateLookup(relations);
        var currentRow = new Dictionary<string, CdcField>
        {
            { "contract_id", new CdcField { Value = 456L } },
            { "status", new CdcField { Value = "active" } }
        };

        // Act
        var result = await lookup.LookupIdAsync("contracts", currentRow, "contract_id");

        // Assert
        Assert.Equal(456L, result);
    }

    [Fact]
    public async Task LookupIdAsync_WithTargetColumnInRowViaAlias_ShouldReturnWithoutSql()
    {
        // Arrange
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
                        new()
                        {
                            Table = "accounts",
                            On = "accounts.account_id = {id}"
                        }
                    }
                }
            }
        };
        var lookup = CreateLookup(relations);
        var currentRow = new Dictionary<string, CdcField>
        {
            { "contract_id", new CdcField { Value = 789L } },
            { "account_id", new CdcField { Value = 123 } },
            { "account_type", new CdcField { Value = "current" } }
        };

        // Act
        var result = await lookup.LookupIdAsync("accounts", currentRow, "contracts.contract_id");

        // Assert
        Assert.Equal(789L, result);
    }

    [Fact]
    public async Task LookupIdAsync_WithJsonElementTargetColumn_ShouldReturnStringValue()
    {
        // Arrange
        var relations = new Dictionary<string, RelationEntry>
        {
            {
                "contracts",
                new RelationEntry
                {
                    PkColumn = "contract_id",
                    TargetColumn = "contract_id"
                }
            }
        };
        var lookup = CreateLookup(relations);
        using var doc = JsonDocument.Parse("\"123\"");
        var currentRow = new Dictionary<string, CdcField>
        {
            { "contract_id", new CdcField { Value = doc.RootElement.Clone() } }
        };

        // Act
        var result = await lookup.LookupIdAsync("contracts", currentRow, "contract_id");

        // Assert
        Assert.Equal("123", result);
    }

    // ===== LookupIdsAsync (batch) =====

    [Fact]
    public async Task LookupIdsAsync_WithEmptyRequests_ShouldReturnEmpty()
    {
        // Arrange
        var lookup = CreateLookup(new Dictionary<string, RelationEntry>());

        // Act
        var result = await lookup.LookupIdsAsync(Array.Empty<RelationsLookupRequest>(), "contract_id");

        // Assert
        Assert.Empty(result);
    }

    [Fact]
    public async Task LookupIdsAsync_WithTargetColumnInRow_ShouldResolveLocallyWithoutSql()
    {
        // Arrange
        var lookup = CreateLookup(new Dictionary<string, RelationEntry>
        {
            { "contracts", new RelationEntry { PkColumn = "contract_id", TargetColumn = "contract_id" } }
        });
        var requests = new List<RelationsLookupRequest>
        {
            new("contracts", new Dictionary<string, CdcField>
            {
                { "contract_id", new CdcField { Value = 11L, Type = "bigint" } }
            }),
            new("contracts", new Dictionary<string, CdcField>
            {
                { "contract_id", new CdcField { Value = 22L, Type = "bigint" } }
            })
        };

        // Act
        var result = await lookup.LookupIdsAsync(requests, "contract_id");

        // Assert
        Assert.Equal(2, result.Count);
        Assert.Equal(11L, result[0]);
        Assert.Equal(22L, result[1]);
    }

    [Fact]
    public async Task LookupIdsAsync_WithUnknownEntity_ShouldReturnNullWithoutSql()
    {
        // Arrange
        var lookup = CreateLookup(new Dictionary<string, RelationEntry>
        {
            { "contracts", new RelationEntry { PkColumn = "contract_id", TargetColumn = "contract_id" } }
        });
        var requests = new List<RelationsLookupRequest>
        {
            new("unknown_table", new Dictionary<string, CdcField>
            {
                { "id", new CdcField { Value = 1, Type = "integer" } }
            })
        };

        // Act
        var result = await lookup.LookupIdsAsync(requests, "contract_id");

        // Assert
        Assert.Single(result);
        Assert.Null(result[0]);
    }

    [Fact]
    public async Task LookupIdsAsync_WithMissingPkColumn_ShouldReturnNullWithoutSql()
    {
        // Arrange
        var lookup = CreateLookup(new Dictionary<string, RelationEntry>
        {
            { "payments", new RelationEntry { PkColumn = "payment_id", TargetColumn = "contract_id" } }
        });
        var requests = new List<RelationsLookupRequest>
        {
            new("payments", new Dictionary<string, CdcField>
            {
                { "account_id", new CdcField { Value = 1, Type = "bigint" } }
            })
        };

        // Act
        var result = await lookup.LookupIdsAsync(requests, "contract_id");

        // Assert
        Assert.Single(result);
        Assert.Null(result[0]);
    }

    [Fact]
    public async Task LookupIdsAsync_WhenBatchSqlFails_ShouldFallbackToPerRequestLookup()
    {
        // Arrange: закрытый порт, чтобы SQL-ветка гарантированно упала и сработал fallback.
        var relations = new Dictionary<string, RelationEntry>
        {
            { "payments", new RelationEntry { PkColumn = "payment_id", TargetColumn = "contract_id" } }
        };
        var lookup = new RelationsLookup(
            relations,
            "Host=127.0.0.1;Port=1;Database=test;Username=postgres;Password=test;Timeout=1;Pooling=false",
            "prime",
            TestLogger.Create<RelationsLookup>());
        var requests = new List<RelationsLookupRequest>
        {
            new("payments", new Dictionary<string, CdcField>
            {
                { "payment_id", new CdcField { Value = "123", Type = "bigint" } }
            })
        };

        // Act
        var result = await lookup.LookupIdsAsync(requests, "contract_id");

        // Assert
        Assert.Single(result);
        Assert.Null(result[0]);
    }

    // ===== ConvertToNativeType =====

    [Theory]
    [InlineData("123", "bigint", 123L)]
    [InlineData("0", "bigint", 0L)]
    [InlineData("-1", "bigint", -1L)]
    [InlineData("42", "integer", 42)]
    [InlineData("32767", "smallint", (short)32767)]
    [InlineData("1.5", "real", 1.5f)]
    [InlineData("2.71", "double precision", 2.71)]
    [InlineData("true", "boolean", true)]
    [InlineData("false", "boolean", false)]
    [InlineData("1", "boolean", true)]
    [InlineData("t", "boolean", true)]
    [InlineData("hello", "text", "hello")]
    [InlineData("world", "character varying", "world")]
    public void ConvertToNativeType_StringValue_ReturnsExpected(string input, string pgType, object expected)
    {
        // Arrange
        var dbType = RelationsLookup.ResolveNpgsqlDbType(pgType);

        // Act
        var result = RelationsLookup.ConvertToNativeType(input, dbType);

        // Assert
        Assert.Equal(expected, result);
    }

    [Fact]
    public void ConvertToNativeType_NonStringValue_ReturnsAsIs()
    {
        // Act
        var result = RelationsLookup.ConvertToNativeType(42L, NpgsqlDbType.Bigint);

        // Assert
        Assert.Equal(42L, result);
    }

    [Fact]
    public void ConvertToNativeType_NullValue_ReturnsNull()
    {
        // Act
        var result = RelationsLookup.ConvertToNativeType(null, NpgsqlDbType.Bigint);

        // Assert
        Assert.Null(result);
    }

    [Fact]
    public void ConvertToNativeType_EmptyString_ReturnsNull()
    {
        // Act
        var result = RelationsLookup.ConvertToNativeType("", NpgsqlDbType.Bigint);

        // Assert
        Assert.Null(result);
    }

    [Fact]
    public void ConvertToNativeType_InvalidFormat_ReturnsOriginalString()
    {
        // Act
        var result = RelationsLookup.ConvertToNativeType("not-a-number", NpgsqlDbType.Bigint);

        // Assert
        Assert.Equal("not-a-number", result);
    }

    [Fact]
    public void ConvertToNativeType_NumericString_ReturnsDecimal()
    {
        // Act
        var result = RelationsLookup.ConvertToNativeType("3.14", NpgsqlDbType.Numeric);

        // Assert
        Assert.Equal(3.14m, result);
    }

    [Theory]
    [InlineData("bigint", NpgsqlDbType.Bigint)]
    [InlineData("INTEGER", NpgsqlDbType.Integer)]
    [InlineData("timestamp with time zone", NpgsqlDbType.TimestampTz)]
    [InlineData("jsonb", NpgsqlDbType.Jsonb)]
    public void ResolveNpgsqlDbType_KnownType_ReturnsExpected(string pgType, NpgsqlDbType expected)
    {
        // Act
        var result = RelationsLookup.ResolveNpgsqlDbType(pgType);

        // Assert
        Assert.Equal(expected, result);
    }

    [Fact]
    public void ResolveNpgsqlDbType_UnknownOrEmptyType_ReturnsText()
    {
        // Act & Assert
        Assert.Equal(NpgsqlDbType.Text, RelationsLookup.ResolveNpgsqlDbType(null));
        Assert.Equal(NpgsqlDbType.Text, RelationsLookup.ResolveNpgsqlDbType("unknown_type"));
    }

    private static int CountOccurrences(string text, string value)
    {
        var count = 0;
        var index = 0;
        while ((index = text.IndexOf(value, index, StringComparison.Ordinal)) >= 0)
        {
            count++;
            index += value.Length;
        }

        return count;
    }
}
