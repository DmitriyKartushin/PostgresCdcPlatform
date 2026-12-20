using System.Text.Json;
using KafkaDbSinkRouter.Repositories;
using Shared;

namespace KafkaDbSinkRouter.Tests;

/// <summary>
/// Тесты для построения SQL и конвертации значений в <see cref="PostgresIntegrationRepository"/>
/// (диалект PostgreSQL: кавычки-идентификаторы, ON CONFLICT DO NOTHING).
/// </summary>
public class PostgresIntegrationRepositoryTests
{
    // ===== BuildInsertSql =====

    [Fact]
    public void BuildInsertSql_WithColumnsAndKey_UsesOnConflictDoNothing()
    {
        // Act
        var sql = PostgresIntegrationRepository.BuildInsertSql(
            "prime",
            "contracts",
            new[] { "contract_id", "product_code", "status" },
            new[] { "contract_id" });

        // Assert
        Assert.Contains("INSERT INTO \"prime\".\"contracts\" (\"contract_id\", \"product_code\", \"status\")", sql);
        Assert.Contains("VALUES (@contract_id, @product_code, @status)", sql);
        Assert.Contains("ON CONFLICT (\"contract_id\") DO NOTHING", sql);
        Assert.DoesNotContain("WHERE NOT EXISTS", sql);
        Assert.DoesNotContain("[", sql);
    }

    [Fact]
    public void BuildInsertSql_WithCompositeKey_ListsAllKeyColumnsInConflictTarget()
    {
        // Act
        var sql = PostgresIntegrationRepository.BuildInsertSql(
            "prime",
            "payments",
            new[] { "payment_id", "account_id", "amount" },
            new[] { "payment_id", "account_id" });

        // Assert
        Assert.Contains("ON CONFLICT (\"payment_id\", \"account_id\") DO NOTHING", sql);
    }

    [Fact]
    public void BuildInsertSql_WithInvalidSchema_ThrowsArgumentException()
    {
        // Act & Assert
        Assert.Throws<ArgumentException>(() => PostgresIntegrationRepository.BuildInsertSql(
            "prime\"; DROP TABLE x --",
            "contracts",
            new[] { "contract_id" },
            new[] { "contract_id" }));
    }

    [Fact]
    public void BuildInsertSql_WithInvalidColumn_ThrowsArgumentException()
    {
        // Act & Assert
        Assert.Throws<ArgumentException>(() => PostgresIntegrationRepository.BuildInsertSql(
            "prime",
            "contracts",
            new[] { "contract_id" },
            new[] { "contract_id\"; DROP TABLE x --" }));
    }

    [Fact]
    public void BuildInsertSql_WithEmptyKey_ThrowsArgumentException()
    {
        // Act & Assert
        Assert.Throws<ArgumentException>(() => PostgresIntegrationRepository.BuildInsertSql(
            "prime",
            "contracts",
            new[] { "contract_id" },
            Array.Empty<string>()));
    }

    // ===== BuildUpdateSql =====

    [Fact]
    public void BuildUpdateSql_WithColumnsAndKey_QuotesIdentifiers()
    {
        // Act
        var sql = PostgresIntegrationRepository.BuildUpdateSql(
            "prime",
            "contracts",
            new[] { "product_code", "status" },
            new[] { "contract_id" });

        // Assert
        Assert.Equal(
            "UPDATE \"prime\".\"contracts\" SET \"product_code\" = @product_code, \"status\" = @status WHERE \"contract_id\" = @contract_id",
            sql);
    }

    [Fact]
    public void BuildUpdateSql_WithCompositeKey_UsesAndBetweenKeyColumns()
    {
        // Act
        var sql = PostgresIntegrationRepository.BuildUpdateSql(
            "prime",
            "payments",
            new[] { "amount" },
            new[] { "payment_id", "account_id" });

        // Assert
        Assert.Contains("WHERE \"payment_id\" = @payment_id AND \"account_id\" = @account_id", sql);
    }

    [Fact]
    public void BuildUpdateSql_WithEmptyColumns_ThrowsArgumentException()
    {
        // Act & Assert
        Assert.Throws<ArgumentException>(() => PostgresIntegrationRepository.BuildUpdateSql(
            "prime",
            "contracts",
            Array.Empty<string>(),
            new[] { "contract_id" }));
    }

    // ===== BuildDeleteSql =====

    [Fact]
    public void BuildDeleteSql_WithKey_BuildsDelete()
    {
        // Act
        var sql = PostgresIntegrationRepository.BuildDeleteSql("prime", "accounts", new[] { "account_id" });

        // Assert
        Assert.Equal("DELETE FROM \"prime\".\"accounts\" WHERE \"account_id\" = @account_id", sql);
    }

    [Fact]
    public void BuildDeleteSql_WithCompositeKey_UsesAndBetweenKeyColumns()
    {
        // Act
        var sql = PostgresIntegrationRepository.BuildDeleteSql("prime", "payments", new[] { "payment_id", "account_id" });

        // Assert
        Assert.Equal(
            "DELETE FROM \"prime\".\"payments\" WHERE \"payment_id\" = @payment_id AND \"account_id\" = @account_id",
            sql);
    }

    [Fact]
    public void BuildDeleteSql_WithEmptyKey_ThrowsArgumentException()
    {
        // Act & Assert
        Assert.Throws<ArgumentException>(() => PostgresIntegrationRepository.BuildDeleteSql(
            "prime",
            "accounts",
            Array.Empty<string>()));
    }

    // ===== ConvertFieldValue (общая конвертация для обоих провайдеров) =====

    [Theory]
    [InlineData("t", true)]
    [InlineData("false", false)]
    public void ConvertFieldValue_Boolean_ConvertsPgRepresentation(string input, bool expected)
    {
        // Act
        var result = CdcFieldConverter.ConvertFieldValue(input, "boolean");

        // Assert
        Assert.Equal(expected, result);
    }

    [Fact]
    public void ConvertFieldValue_Bigint_ConvertsToInt64()
    {
        // Act
        var result = CdcFieldConverter.ConvertFieldValue("1234567890123", "bigint");

        // Assert
        Assert.Equal(1234567890123L, result);
    }

    [Fact]
    public void ConvertFieldValue_Numeric_ReturnsDecimal()
    {
        // Act
        var result = CdcFieldConverter.ConvertFieldValue("100.50", "numeric");

        // Assert
        Assert.Equal(100.50m, Assert.IsType<decimal>(result));
    }

    [Fact]
    public void ConvertFieldValue_TimestampWithTimeZone_ConvertsToUtcDateTime()
    {
        // Act
        var result = CdcFieldConverter.ConvertFieldValue("2026-06-01 16:05:00.123456+03", "timestamp with time zone");

        // Assert
        var parsed = Assert.IsType<DateTime>(result);
        Assert.Equal(DateTimeKind.Utc, parsed.Kind);
    }

    [Fact]
    public void ConvertFieldValue_Bytea_ConvertsHex()
    {
        // Act
        var result = CdcFieldConverter.ConvertFieldValue("\\xDEADBEEF", "bytea");

        // Assert
        Assert.Equal(new byte[] { 0xDE, 0xAD, 0xBE, 0xEF }, Assert.IsType<byte[]>(result));
    }

    [Fact]
    public void ConvertFieldValue_Null_ReturnsNull()
    {
        // Act & Assert
        Assert.Null(CdcFieldConverter.ConvertFieldValue(null, "text"));
        Assert.Null(CdcFieldConverter.ConvertFieldValue(DBNull.Value, "text"));
    }

    [Fact]
    public void ConvertFieldValue_JsonElementString_ReturnsString()
    {
        // Arrange
        using var doc = JsonDocument.Parse("\"value\"");
        var element = doc.RootElement.Clone();

        // Act
        var result = CdcFieldConverter.ConvertFieldValue(element, "jsonb");

        // Assert
        Assert.Equal("value", result);
    }

    // ===== Ранняя валидация без подключения к БД =====

    [Fact]
    public async Task InsertAsync_WithInvalidSchema_ThrowsArgumentException()
    {
        // Arrange
        var repository = new PostgresIntegrationRepository(
            "Host=localhost;Database=test;Username=test;Password=test", TestLogger.Create<PostgresIntegrationRepository>());
        var data = new Dictionary<string, CdcField> { { "contract_id", new CdcField { Value = 1, Type = "bigint" } } };

        // Act & Assert
        await Assert.ThrowsAsync<ArgumentException>(() =>
            repository.InsertAsync("prime\"; DROP TABLE contracts --", "contracts", data, data));
    }

    [Fact]
    public async Task InsertAsync_WithEmptyKey_ThrowsArgumentException()
    {
        // Arrange
        var repository = new PostgresIntegrationRepository(
            "Host=localhost;Database=test;Username=test;Password=test", TestLogger.Create<PostgresIntegrationRepository>());
        var data = new Dictionary<string, CdcField> { { "contract_id", new CdcField { Value = 1, Type = "bigint" } } };

        // Act & Assert
        await Assert.ThrowsAsync<ArgumentException>(() =>
            repository.InsertAsync("prime", "contracts", data, new Dictionary<string, CdcField>()));
    }

    [Fact]
    public async Task UpdateAsync_WithInvalidTable_ThrowsArgumentException()
    {
        // Arrange
        var repository = new PostgresIntegrationRepository(
            "Host=localhost;Database=test;Username=test;Password=test", TestLogger.Create<PostgresIntegrationRepository>());
        var key = new Dictionary<string, CdcField> { { "contract_id", new CdcField { Value = 1, Type = "bigint" } } };

        // Act & Assert
        await Assert.ThrowsAsync<ArgumentException>(() =>
            repository.UpdateAsync("prime", "contracts\" --", key, key));
    }

    [Fact]
    public async Task DeleteAsync_WithEmptyKey_ThrowsArgumentException()
    {
        // Arrange
        var repository = new PostgresIntegrationRepository(
            "Host=localhost;Database=test;Username=test;Password=test", TestLogger.Create<PostgresIntegrationRepository>());

        // Act & Assert
        await Assert.ThrowsAsync<ArgumentException>(() =>
            repository.DeleteAsync("prime", "contracts", new Dictionary<string, CdcField>()));
    }
}
