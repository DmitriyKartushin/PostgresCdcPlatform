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
        var currentRow = new Dictionary<string, object?> { { "payment_id", 123 } };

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
        var currentRow = new Dictionary<string, object?> { { "other_column", 123 } }; // payment_id отсутствует

        // Act
        var result = await lookup.LookupIdAsync("payments", currentRow, "contract_id");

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
        // Проверяем что WHERE использует правильный параметр
        // Без JOIN'ов — entity.column без schema (FROM уже содержит schema)
        Assert.Contains("contracts.contract_id = @id", sql.ToLowerInvariant());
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
                    TargetColumn = "contract_id",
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
        var logger = TestLogger.Create<RelationsLookup>();

        var lookup = new RelationsLookup(relations, connectionString, "prime", logger);
        var method = typeof(RelationsLookup).GetMethod("BuildSql", System.Reflection.BindingFlags.NonPublic | System.Reflection.BindingFlags.Instance);

        // Act
        var sql = (string)method!.Invoke(lookup, new object[] { "payments", relations["payments"] })!;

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
                    TargetColumn = "contracts.contract_id",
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
        var logger = TestLogger.Create<RelationsLookup>();

        var lookup = new RelationsLookup(relations, connectionString, "prime", logger);
        var method = typeof(RelationsLookup).GetMethod("BuildSql", System.Reflection.BindingFlags.NonPublic | System.Reflection.BindingFlags.Instance);

        // Act
        var sql = (string)method!.Invoke(lookup, new object[] { "payments", relations["payments"] })!;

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
    public void BuildSql_WithWhereClause_ShouldReplaceIdPlaceholder()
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
                    Joins = new List<RelationJoin>
                    {
                        new RelationJoin
                        {
                            Table = "operations",
                            Alias = "o",
                            On = "o.operation_id = payments.operation_id",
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
        Assert.Contains("payments.payment_id = @id", sql.ToLowerInvariant());
    }

    [Fact]
    public void BuildSql_WithWhereClauseInLastJoin_ShouldUseIt()
    {
        // Arrange — конфигурация как для payment_statuses
        var relations = new Dictionary<string, RelationEntry>
        {
            {
                "payment_statuses",
                new RelationEntry
                {
                    PkColumn = "status_id",
                    TargetColumn = "contract_id",
                    Joins = new List<RelationJoin>
                    {
                        new RelationJoin
                        {
                            Table = "payments",
                            Alias = "p",
                            On = "p.payment_id = payment_statuses.payment_id"
                        },
                        new RelationJoin
                        {
                            Table = "operations",
                            Alias = "o",
                            On = "o.operation_id = p.operation_id",
                            Where = "payment_statuses.status_id = {id}"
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
        var sql = (string)method!.Invoke(lookup, new object[] { "payment_statuses", relations["payment_statuses"] })!;

        // Assert
        Assert.Contains("@id", sql);
        Assert.DoesNotContain("{id}", sql);
        Assert.Contains("payment_statuses.status_id = @id", sql.ToLowerInvariant());
        Assert.Contains("JOIN", sql.ToUpperInvariant());
    }

    [Fact]
    public void BuildSql_WithoutWhereClause_ShouldUseOnConditionAsWhere()
    {
        // Arrange — конфигурация как для contract_statuses
        var relations = new Dictionary<string, RelationEntry>
        {
            {
                "contract_statuses",
                new RelationEntry
                {
                    PkColumn = "status_id",
                    TargetColumn = "contract_id",
                    Joins = new List<RelationJoin>
                    {
                        new RelationJoin
                        {
                            Table = "contract_statuses",
                            On = "contract_statuses.status_id = {id}"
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
        var sql = (string)method!.Invoke(lookup, new object[] { "contract_statuses", relations["contract_statuses"] })!;

        // Assert
        Assert.Contains("@id", sql);
        Assert.DoesNotContain("{id}", sql);
        Assert.Contains("contract_statuses.status_id = @id", sql.ToLowerInvariant());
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
        // Arrange — полная конфигурация как в appsettings.yaml для beneficiaries
        var relations = new Dictionary<string, RelationEntry>
        {
            {
                "beneficiaries",
                new RelationEntry
                {
                    PkColumn = "beneficiary_id",
                    TargetColumn = "contract_id",
                    Joins = new List<RelationJoin>
                    {
                        new RelationJoin
                        {
                            Table = "participants",
                            Alias = "p",
                            On = "p.participant_id = beneficiaries.participant_id"
                        },
                        new RelationJoin
                        {
                            Table = "contracts",
                            Alias = "c",
                            On = "c.participant_id = p.participant_id",
                            Where = "beneficiaries.beneficiary_id = {id}"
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
        var sql = (string)method!.Invoke(lookup, new object[] { "beneficiaries", relations["beneficiaries"] })!;

        // Assert
        // Ожидаемый SQL:
        // SELECT prime.contract_id FROM prime.participants AS p
        // JOIN prime.contracts AS c ON c.participant_id = p.participant_id
        // WHERE prime.beneficiaries.beneficiary_id = @id
        // (beneficiaries > 2 символов, поэтому ResolveCondition добавляет schema)
        Assert.StartsWith("SELECT", sql);
        Assert.Contains("FROM prime.participants AS p", sql);
        Assert.Contains("JOIN prime.contracts AS c ON c.participant_id = p.participant_id", sql);
        Assert.Contains("WHERE prime.beneficiaries.beneficiary_id = @id", sql);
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
        var currentRow = new Dictionary<string, object?>
        {
            { "contract_id", 456L },
            { "status", "active" }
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
                "payments",
                new RelationEntry
                {
                    PkColumn = "payment_id",
                    TargetColumn = "contracts.contract_id",
                    Joins = new List<RelationJoin>
                    {
                        new RelationJoin
                        {
                            Table = "contracts",
                            On = "payments.contract_id = contracts.contract_id"
                        }
                    }
                }
            }
        };
        var connectionString = "Host=localhost;Database=test;Username=postgres;Password=test";
        var logger = TestLogger.Create<RelationsLookup>();

        var lookup = new RelationsLookup(relations, connectionString, "prime", logger);
        var currentRow = new Dictionary<string, object?>
        {
            { "contract_id", 789L },
            { "payment_id", 123 },
            { "amount", 100.50m }
        };

        // Act
        var result = await lookup.LookupIdAsync("payments", currentRow, "contracts.contract_id");

        // Assert — должен вернуть 789 без SQL-запроса
        Assert.Equal(789L, result);
    }
}
