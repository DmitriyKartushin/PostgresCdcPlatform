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
    public void ResolveColumnName_WithoutDot_ShouldReturnPlainColumn()
    {
        // Arrange
        var relations = new Dictionary<string, RelationEntry>();
        var connectionString = "Host=localhost;Database=test;Username=postgres;Password=test";
        var logger = TestLogger.Create<RelationsLookup>();

        var lookup = new RelationsLookup(relations, connectionString, "prime", logger);
        var method = typeof(RelationsLookup).GetMethod("ResolveColumnName", System.Reflection.BindingFlags.NonPublic | System.Reflection.BindingFlags.Instance);

        // Act & Assert
        // С колонкой без схемы — возвращаем как есть (схема не нужна в SELECT)
        var result1 = (string)method!.Invoke(lookup, new object[] { "contract_id" })!;
        Assert.Equal("contract_id", result1);

        // С alias (однобуквенный) — возвращаем как есть
        var result2 = (string)method.Invoke(lookup, new object[] { "c.contract_id" })!;
        Assert.Equal("c.contract_id", result2);
    }

    [Fact]
    public void ResolveColumnName_WithMultiCharPrefix_ShouldReturnAsIs()
    {
        // Arrange
        var relations = new Dictionary<string, RelationEntry>();
        var connectionString = "Host=localhost;Database=test;Username=postgres;Password=test";
        var logger = TestLogger.Create<RelationsLookup>();

        var lookup = new RelationsLookup(relations, connectionString, "prime", logger);
        var method = typeof(RelationsLookup).GetMethod("ResolveColumnName", System.Reflection.BindingFlags.NonPublic | System.Reflection.BindingFlags.Instance);

        // Act
        var result = (string)method!.Invoke(lookup, new object[] { "cogs.contract_id" })!;

        // Assert — multi-char prefix возвращаем как есть (это алиас или таблица.колонка)
        Assert.Equal("cogs.contract_id", result);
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
        // SELECT contract_id FROM prime.payments
        // JOIN prime.accounts AS a ON a.account_id = payments.account_id
        // WHERE payments.payment_id = @id
        Assert.StartsWith("SELECT", sql);
        Assert.Contains("SELECT contract_id", sql);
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
        var relations = new Dictionary<string, RelationEntry>();
        var lookup = new RelationsLookup(relations, "", "prime", TestLogger.Create<RelationsLookup>());
        var method = typeof(RelationsLookup).GetMethod("ConvertToNativeType", System.Reflection.BindingFlags.NonPublic | System.Reflection.BindingFlags.Static);
        var resolveMethod = typeof(RelationsLookup).GetMethod("ResolveNpgsqlDbType", System.Reflection.BindingFlags.NonPublic | System.Reflection.BindingFlags.Static);
        var dbType = resolveMethod!.Invoke(null, new object?[] { pgType })!;

        // Act
        var result = method!.Invoke(null, new object?[] { input, dbType });

        // Assert
        Assert.Equal(expected, result);
    }

    [Fact]
    public void ConvertToNativeType_NonStringValue_ReturnsAsIs()
    {
        // Arrange
        var method = typeof(RelationsLookup).GetMethod("ConvertToNativeType", System.Reflection.BindingFlags.NonPublic | System.Reflection.BindingFlags.Static);

        // Act
        var result = method!.Invoke(null, new object?[] { 42L, NpgsqlTypes.NpgsqlDbType.Bigint });

        // Assert — long должен вернуться как есть
        Assert.Equal(42L, result);
    }

    [Fact]
    public void ConvertToNativeType_NullValue_ReturnsNull()
    {
        // Arrange
        var method = typeof(RelationsLookup).GetMethod("ConvertToNativeType", System.Reflection.BindingFlags.NonPublic | System.Reflection.BindingFlags.Static);

        // Act
        var result = method!.Invoke(null, new object?[] { null, NpgsqlTypes.NpgsqlDbType.Bigint });

        // Assert
        Assert.Null(result);
    }

    [Fact]
    public void ConvertToNativeType_EmptyString_ReturnsNull()
    {
        // Arrange
        var method = typeof(RelationsLookup).GetMethod("ConvertToNativeType", System.Reflection.BindingFlags.NonPublic | System.Reflection.BindingFlags.Static);

        // Act
        var result = method!.Invoke(null, new object?[] { "", NpgsqlTypes.NpgsqlDbType.Bigint });

        // Assert
        Assert.Null(result);
    }

    [Fact]
    public void ConvertToNativeType_InvalidFormat_ReturnsOriginalString()
    {
        // Arrange
        var method = typeof(RelationsLookup).GetMethod("ConvertToNativeType", System.Reflection.BindingFlags.NonPublic | System.Reflection.BindingFlags.Static);

        // Act
        var result = method!.Invoke(null, new object?[] { "not-a-number", NpgsqlTypes.NpgsqlDbType.Bigint });

        // Assert — при ошибке парсинга возвращаем исходную строку
        Assert.Equal("not-a-number", result);
    }
    [Fact]
    public void ConvertToNativeType_NumericString_ReturnsDecimal()
    {
        var method = typeof(RelationsLookup).GetMethod("ConvertToNativeType", System.Reflection.BindingFlags.NonPublic | System.Reflection.BindingFlags.Static);
        var result = method!.Invoke(null, new object?[] { "3.14", NpgsqlTypes.NpgsqlDbType.Numeric });
        Assert.Equal(3.14m, result);
    }
}
