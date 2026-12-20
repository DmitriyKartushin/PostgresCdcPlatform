using System.Text.Json;
using KafkaDbSinkRouter.Repositories;
using Shared;

namespace KafkaDbSinkRouter.Tests;

/// <summary>
/// Тесты для валидации идентификаторов, построения SQL и конвертации значений
/// в <see cref="IntegrationRepository"/>.
/// </summary>
public class IntegrationRepositoryTests
{
    // ===== ValidateIdentifier =====

    [Theory]
    [InlineData("prime")]
    [InlineData("contracts")]
    [InlineData("contract_id")]
    [InlineData("_private")]
    [InlineData("Table123")]
    public void ValidateIdentifier_ValidIdentifier_DoesNotThrow(string identifier)
    {
        // Act & Assert
        var exception = Record.Exception(() => IntegrationRepository.ValidateIdentifier(identifier, "name"));
        Assert.Null(exception);
    }

    [Theory]
    [InlineData("")]
    [InlineData("   ")]
    [InlineData("1column")]
    [InlineData("accounts; DROP TABLE contracts")]
    [InlineData("accounts]")]
    [InlineData("[accounts]")]
    [InlineData("schema.table")]
    [InlineData("column name")]
    public void ValidateIdentifier_InvalidIdentifier_ThrowsArgumentException(string identifier)
    {
        // Act & Assert
        Assert.Throws<ArgumentException>(() => IntegrationRepository.ValidateIdentifier(identifier, "name"));
    }

    [Fact]
    public void ValidateIdentifier_TooLong_ThrowsArgumentException()
    {
        // Arrange
        var identifier = new string('a', 129);

        // Act & Assert
        Assert.Throws<ArgumentException>(() => IntegrationRepository.ValidateIdentifier(identifier, "name"));
    }

    // ===== BuildInsertSql =====

    [Fact]
    public void BuildInsertSql_WithColumnsAndKey_UsesWhereNotExists()
    {
        // Act
        var sql = IntegrationRepository.BuildInsertSql(
            "prime",
            "contracts",
            new[] { "contract_id", "product_code", "status" },
            new[] { "contract_id" });

        // Assert
        Assert.Contains("INSERT INTO [prime].[contracts] ([contract_id], [product_code], [status])", sql);
        Assert.Contains("SELECT @contract_id, @product_code, @status", sql);
        Assert.Contains("WHERE NOT EXISTS", sql);
        Assert.Contains("SELECT 1 FROM [prime].[contracts]", sql);
        Assert.Contains("WHERE [contract_id] = @contract_id", sql);
    }

    [Fact]
    public void BuildInsertSql_WithCompositeKey_UsesAndBetweenKeyColumns()
    {
        // Act
        var sql = IntegrationRepository.BuildInsertSql(
            "prime",
            "payments",
            new[] { "payment_id", "account_id", "amount" },
            new[] { "payment_id", "account_id" });

        // Assert
        Assert.Contains("WHERE [payment_id] = @payment_id AND [account_id] = @account_id", sql);
    }

    [Fact]
    public void BuildInsertSql_WithInvalidSchema_ThrowsArgumentException()
    {
        // Act & Assert
        Assert.Throws<ArgumentException>(() => IntegrationRepository.BuildInsertSql(
            "prime; DROP TABLE x",
            "contracts",
            new[] { "contract_id" },
            new[] { "contract_id" }));
    }

    [Fact]
    public void BuildInsertSql_WithInvalidColumn_ThrowsArgumentException()
    {
        // Act & Assert
        Assert.Throws<ArgumentException>(() => IntegrationRepository.BuildInsertSql(
            "prime",
            "contracts",
            new[] { "contract_id" },
            new[] { "contract_id]; DROP TABLE x --" }));
    }

    [Fact]
    public void BuildInsertSql_WithEmptyKey_ThrowsArgumentException()
    {
        // Act & Assert
        Assert.Throws<ArgumentException>(() => IntegrationRepository.BuildInsertSql(
            "prime",
            "contracts",
            new[] { "contract_id" },
            Array.Empty<string>()));
    }

    // ===== BuildUpdateSql =====

    [Fact]
    public void BuildUpdateSql_WithColumnsAndKey_BuildsUpdate()
    {
        // Act
        var sql = IntegrationRepository.BuildUpdateSql(
            "prime",
            "contracts",
            new[] { "product_code", "status" },
            new[] { "contract_id" });

        // Assert
        Assert.Equal(
            "UPDATE [prime].[contracts] SET [product_code] = @product_code, [status] = @status WHERE [contract_id] = @contract_id",
            sql);
    }

    [Fact]
    public void BuildUpdateSql_WithCompositeKey_UsesAndBetweenKeyColumns()
    {
        // Act
        var sql = IntegrationRepository.BuildUpdateSql(
            "prime",
            "payments",
            new[] { "amount" },
            new[] { "payment_id", "account_id" });

        // Assert
        Assert.Contains("WHERE [payment_id] = @payment_id AND [account_id] = @account_id", sql);
    }

    [Fact]
    public void BuildUpdateSql_WithEmptyColumns_ThrowsArgumentException()
    {
        // Act & Assert
        Assert.Throws<ArgumentException>(() => IntegrationRepository.BuildUpdateSql(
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
        var sql = IntegrationRepository.BuildDeleteSql("prime", "accounts", new[] { "account_id" });

        // Assert
        Assert.Equal("DELETE FROM [prime].[accounts] WHERE [account_id] = @account_id", sql);
    }

    [Fact]
    public void BuildDeleteSql_WithCompositeKey_UsesAndBetweenKeyColumns()
    {
        // Act
        var sql = IntegrationRepository.BuildDeleteSql("prime", "payments", new[] { "payment_id", "account_id" });

        // Assert
        Assert.Equal(
            "DELETE FROM [prime].[payments] WHERE [payment_id] = @payment_id AND [account_id] = @account_id",
            sql);
    }

    // ===== ConvertFieldValue =====

    [Theory]
    [InlineData("t", true)]
    [InlineData("true", true)]
    [InlineData("1", true)]
    [InlineData("f", false)]
    [InlineData("false", false)]
    [InlineData("0", false)]
    public void ConvertFieldValue_Boolean_ConvertsPgRepresentation(string input, bool expected)
    {
        // Act
        var result = IntegrationRepository.ConvertFieldValue(input, "boolean");

        // Assert
        Assert.Equal(expected, result);
    }

    [Fact]
    public void ConvertFieldValue_InvalidBoolean_ReturnsOriginalString()
    {
        // Act
        var result = IntegrationRepository.ConvertFieldValue("maybe", "boolean");

        // Assert
        Assert.Equal("maybe", result);
    }

    [Fact]
    public void ConvertFieldValue_Bytea_ConvertsHex()
    {
        // Act
        var result = IntegrationRepository.ConvertFieldValue("\\xDEADBEEF", "bytea");

        // Assert
        Assert.Equal(new byte[] { 0xDE, 0xAD, 0xBE, 0xEF }, Assert.IsType<byte[]>(result));
    }

    [Fact]
    public void ConvertFieldValue_InvalidBytea_ReturnsOriginalString()
    {
        // Act
        var result = IntegrationRepository.ConvertFieldValue("not-hex", "bytea");

        // Assert
        Assert.Equal("not-hex", result);
    }

    [Theory]
    [InlineData("bigint", "1234567890123", 1234567890123L)]
    [InlineData("integer", "42", 42)]
    [InlineData("smallint", "32767", (short)32767)]
    [InlineData("real", "1.5", 1.5f)]
    [InlineData("double precision", "2.71", 2.71)]
    public void ConvertFieldValue_NumericTypes_ConvertsToNativeType(string pgType, string input, object expected)
    {
        // Act
        var result = IntegrationRepository.ConvertFieldValue(input, pgType);

        // Assert
        Assert.Equal(expected, result);
    }

    [Fact]
    public void ConvertFieldValue_Numeric_ReturnsDecimal()
    {
        // Act
        var result = IntegrationRepository.ConvertFieldValue("100.50", "numeric");

        // Assert
        Assert.Equal(100.50m, Assert.IsType<decimal>(result));
    }

    [Fact]
    public void ConvertFieldValue_TimestampWithTimeZone_ConvertsToUtcDateTime()
    {
        // Act
        var result = IntegrationRepository.ConvertFieldValue("2026-06-01 16:05:00.123456+03", "timestamp with time zone");

        // Assert
        var parsed = Assert.IsType<DateTime>(result);
        Assert.Equal(DateTimeKind.Utc, parsed.Kind);
        Assert.Equal(new DateTime(2026, 6, 1, 13, 5, 0, DateTimeKind.Utc).AddTicks(1234560), parsed);
    }

    [Fact]
    public void ConvertFieldValue_InvalidTimestamp_ReturnsOriginalString()
    {
        // Act
        var result = IntegrationRepository.ConvertFieldValue("not-a-date", "timestamp with time zone");

        // Assert
        Assert.Equal("not-a-date", result);
    }

    [Fact]
    public void ConvertFieldValue_Text_ReturnsOriginalString()
    {
        // Act
        var result = IntegrationRepository.ConvertFieldValue("Prime.Family", "text");

        // Assert
        Assert.Equal("Prime.Family", result);
    }

    [Fact]
    public void ConvertFieldValue_Null_ReturnsNull()
    {
        // Act & Assert
        Assert.Null(IntegrationRepository.ConvertFieldValue(null, "text"));
        Assert.Null(IntegrationRepository.ConvertFieldValue(DBNull.Value, "text"));
    }

    [Fact]
    public void ConvertFieldValue_JsonElementString_ReturnsString()
    {
        // Arrange
        using var doc = JsonDocument.Parse("\"value\"");
        var element = doc.RootElement.Clone();

        // Act
        var result = IntegrationRepository.ConvertFieldValue(element, "jsonb");

        // Assert
        Assert.Equal("value", result);
    }

    [Fact]
    public void ConvertFieldValue_NonStringValue_ReturnsAsIs()
    {
        // Act
        var result = IntegrationRepository.ConvertFieldValue(42L, "bigint");

        // Assert
        Assert.Equal(42L, result);
    }

    // ===== Ранняя валидация без подключения к БД =====

    [Fact]
    public async Task InsertAsync_WithInvalidSchema_ThrowsArgumentException()
    {
        // Arrange
        var repository = new IntegrationRepository("Server=localhost;Database=test;", TestLogger.Create<IntegrationRepository>());
        var key = new Dictionary<string, CdcField> { { "contract_id", new CdcField { Value = 1, Type = "bigint" } } };

        // Act & Assert
        await Assert.ThrowsAsync<ArgumentException>(() =>
            repository.InsertAsync("prime; DROP TABLE contracts", "contracts", key, key));
    }

    [Fact]
    public async Task InsertAsync_WithEmptyKey_ThrowsArgumentException()
    {
        // Arrange
        var repository = new IntegrationRepository("Server=localhost;Database=test;", TestLogger.Create<IntegrationRepository>());
        var data = new Dictionary<string, CdcField> { { "contract_id", new CdcField { Value = 1, Type = "bigint" } } };

        // Act & Assert
        await Assert.ThrowsAsync<ArgumentException>(() =>
            repository.InsertAsync("prime", "contracts", data, new Dictionary<string, CdcField>()));
    }

    [Fact]
    public async Task UpdateAsync_WithInvalidTable_ThrowsArgumentException()
    {
        // Arrange
        var repository = new IntegrationRepository("Server=localhost;Database=test;", TestLogger.Create<IntegrationRepository>());
        var key = new Dictionary<string, CdcField> { { "contract_id", new CdcField { Value = 1, Type = "bigint" } } };

        // Act & Assert
        await Assert.ThrowsAsync<ArgumentException>(() =>
            repository.UpdateAsync("prime", "contracts] --", key, key));
    }

    [Fact]
    public async Task DeleteAsync_WithEmptyKey_ThrowsArgumentException()
    {
        // Arrange
        var repository = new IntegrationRepository("Server=localhost;Database=test;", TestLogger.Create<IntegrationRepository>());

        // Act & Assert
        await Assert.ThrowsAsync<ArgumentException>(() =>
            repository.DeleteAsync("prime", "contracts", new Dictionary<string, CdcField>()));
    }
}
