using System.Reflection;
using KafkaDbSinkRouter.Repositories;

namespace KafkaDbSinkRouter.Tests;

/// <summary>
/// Тесты для маппинга типов PostgreSQL → MSSQL.
/// Тестирует статические методы IntegrationRepository:
///   - IsDateTimeType()
///   - TryParsePostgresTimestamp()
///   - NormalizeTimestamp()
///   - ConvertJsonString() (через reflection, т.к. private)
/// </summary>
public class PgTypeMappingTests
{
    // ===== IsDateTimeType =====

    [Theory]
    [InlineData("timestamp with time zone", true)]
    [InlineData("timestamp without time zone", true)]
    [InlineData("date", true)]
    [InlineData("integer", false)]
    [InlineData("bigint", false)]
    [InlineData("text", false)]
    [InlineData("character varying", false)]
    [InlineData("boolean", false)]
    [InlineData("numeric", false)]
    [InlineData("jsonb", false)]
    [InlineData("TIMESTAMP WITH TIME ZONE", true)]  // case-insensitive
    [InlineData("DATE", true)]
    [InlineData("", false)]
    [InlineData("unknown_type", false)]
    public void IsDateTimeType_VariousInputs_ReturnsExpected(string pgType, bool expected)
    {
        // Act
        var result = IntegrationRepository.IsDateTimeType(pgType);

        // Assert
        Assert.Equal(expected, result);
    }

    // ===== TryParsePostgresTimestamp =====

    [Theory]
    [InlineData("2026-06-01 16:05:00.123456+03", true)]   // pgoutput формат с offset
    [InlineData("2026-06-01 16:05:00+03", true)]           // pgoutput без миллисекунд
    [InlineData("2026-06-01 16:05:00.123456+0300", true)]  // offset без :
    [InlineData("2026-06-01 16:05:00", true)]              // без offset
    [InlineData("2026-06-01", true)]                       // чистая дата
    [InlineData("2026-06-01T16:05:00.123456+03:00", true)] // ISO 8601
    [InlineData("not-a-date", false)]                      // не дата
    [InlineData("", false)]                                // пустая строка
    [InlineData("2026-06-01-AB", false)]                   // артикул, похожий на дату
    [InlineData("2026-13-01", false)]                      // невалидный месяц
    public void TryParsePostgresTimestamp_VariousInputs_ReturnsExpected(string input, bool expected)
    {
        // Act
        var result = IntegrationRepository.TryParsePostgresTimestamp(input, out var parsed);

        // Assert
        Assert.Equal(expected, result);
        if (expected)
        {
            Assert.NotEqual(default, parsed);
        }
    }

    [Fact]
    public void TryParsePostgresTimestamp_WithOffset_ReturnsCorrectUtc()
    {
        // Arrange: московское время +03, 16:05 → UTC 13:05
        const string input = "2026-06-01 16:05:00.123456+03";

        // Act
        var result = IntegrationRepository.TryParsePostgresTimestamp(input, out var parsed);

        // Assert
        Assert.True(result);
        Assert.Equal(13, parsed.Hour);  // 16:05 MSK = 13:05 UTC
        Assert.Equal(5, parsed.Minute);
        Assert.Equal(2026, parsed.Year);
        Assert.Equal(6, parsed.Month);
        Assert.Equal(1, parsed.Day);
    }

    [Fact]
    public void TryParsePostgresTimestamp_DateOnly_ParsesCorrectly()
    {
        // Arrange
        const string input = "1990-05-15";

        // Act
        var result = IntegrationRepository.TryParsePostgresTimestamp(input, out var parsed);

        // Assert
        Assert.True(result);
        Assert.Equal(1990, parsed.Year);
        Assert.Equal(5, parsed.Month);
        Assert.Equal(15, parsed.Day);
        Assert.Equal(0, parsed.Hour);
        Assert.Equal(0, parsed.Minute);
        Assert.Equal(0, parsed.Second);
    }

    [Fact]
    public void TryParsePostgresTimestamp_WithNegativeOffset_ReturnsCorrectUtc()
    {
        // Arrange: -05:00, 14:30 → UTC 19:30
        const string input = "2026-06-01 14:30:00.000000-05";

        // Act
        var result = IntegrationRepository.TryParsePostgresTimestamp(input, out var parsed);

        // Assert
        Assert.True(result);
        Assert.Equal(19, parsed.Hour);  // 14:30 -05 = 19:30 UTC
        Assert.Equal(30, parsed.Minute);
    }

    // ===== NormalizeTimestamp =====

    [Theory]
    [InlineData("2026-06-01 16:05:00.123456+03", "2026-06-01T16:05:00.123456+03:00")]
    [InlineData("2026-06-01 16:05:00.123456+0300", "2026-06-01T16:05:00.123456+03:00")]
    [InlineData("2026-06-01 16:05:00", "2026-06-01T16:05:00")]
    [InlineData("2026-06-01", "2026-06-01")]
    [InlineData("2026-06-01T16:05:00.123456+03:00", "2026-06-01T16:05:00.123456+03:00")]  // уже ISO
    [InlineData("2026-06-01 16:05:00.123456-05", "2026-06-01T16:05:00.123456-05:00")]
    [InlineData("2026-06-01 16:05:00.123456-0500", "2026-06-01T16:05:00.123456-05:00")]
    [InlineData("2026-06-01 16:05:00.123456+05:30", "2026-06-01T16:05:00.123456+05:30")]  // уже с :
    public void NormalizeTimestamp_VariousInputs_ReturnsExpected(string input, string expected)
    {
        // Act
        var result = IntegrationRepository.NormalizeTimestamp(input);

        // Assert
        Assert.Equal(expected, result);
    }

    // ===== ConvertJsonString (через reflection) =====

    [Fact]
    public void ConvertJsonString_WhenColumnIsDateTime_ParsesTimestamp()
    {
        // Arrange
        var columnTypes = new Dictionary<string, string>
        {
            { "created_at", "timestamp with time zone" }
        };

        var method = GetConvertJsonStringMethod();
        var repo = CreateRepository();

        // Act
        var result = method.Invoke(repo,
            ["2026-06-01 16:05:00.123456+03", "prime", "contracts", "created_at", columnTypes])!;

        // Assert
        // Метод возвращает object, внутри которого DateTime (UTC, т.к. AdjustToUniversal)
        Assert.IsType<DateTime>(result);
        var dt = (DateTime)result;
        Assert.Equal(2026, dt.Year);
        Assert.Equal(6, dt.Month);
        Assert.Equal(1, dt.Day);
        Assert.Equal(13, dt.Hour);  // 16:05 MSK = 13:05 UTC
        Assert.Equal(5, dt.Minute);
        Assert.Equal(DateTimeKind.Utc, dt.Kind);
    }

    [Fact]
    public void ConvertJsonString_WhenColumnIsNotDateTime_ReturnsString()
    {
        // Arrange
        var columnTypes = new Dictionary<string, string>
        {
            { "product_code", "text" }
        };

        var method = GetConvertJsonStringMethod();
        var repo = CreateRepository();

        // Act
        var result = (string)method.Invoke(repo,
            ["ART-123", "prime", "contracts", "product_code", columnTypes])!;

        // Assert
        Assert.Equal("ART-123", result);
    }

    [Fact]
    public void ConvertJsonString_WhenColumnTypesIsNull_ReturnsString()
    {
        // Arrange
        var method = GetConvertJsonStringMethod();
        var repo = CreateRepository();

        // Act
        var result = (string)method.Invoke(repo,
            ["2026-06-01 16:05:00", "prime", "contracts", "created_at", null])!;

        // Assert
        Assert.Equal("2026-06-01 16:05:00", result);
    }

    [Fact]
    public void ConvertJsonString_WhenColumnNotFoundInTypes_ReturnsString()
    {
        // Arrange
        var columnTypes = new Dictionary<string, string>
        {
            { "updated_at", "timestamp with time zone" }
        };

        var method = GetConvertJsonStringMethod();
        var repo = CreateRepository();

        // Act
        var result = (string)method.Invoke(repo,
            ["2026-06-01 16:05:00", "prime", "contracts", "created_at", columnTypes])!;

        // Assert
        Assert.Equal("2026-06-01 16:05:00", result);
    }

    [Fact]
    public void ConvertJsonString_WhenColumnIsNull_ReturnsString()
    {
        // Arrange
        var columnTypes = new Dictionary<string, string>
        {
            { "created_at", "timestamp with time zone" }
        };

        var method = GetConvertJsonStringMethod();
        var repo = CreateRepository();

        // Act
        var result = (string)method.Invoke(repo,
            ["2026-06-01 16:05:00", "prime", "contracts", null, columnTypes])!;

        // Assert
        Assert.Equal("2026-06-01 16:05:00", result);
    }

    [Fact]
    public void ConvertJsonString_WhenParsingFails_ReturnsOriginalString()
    {
        // Arrange
        var columnTypes = new Dictionary<string, string>
        {
            { "created_at", "timestamp with time zone" }
        };

        var method = GetConvertJsonStringMethod();
        var repo = CreateRepository();

        // Act: невалидная дата для datetime колонки
        var result = (string)method.Invoke(repo,
            ["not-a-date", "prime", "contracts", "created_at", columnTypes])!;

        // Assert: возвращает исходную строку (с warning-логированием)
        Assert.Equal("not-a-date", result);
    }

    // ===== Private helpers =====

    private static MethodInfo GetConvertJsonStringMethod()
    {
        var method = typeof(IntegrationRepository)
            .GetMethod("ConvertJsonString",
                BindingFlags.NonPublic | BindingFlags.Instance);

        Assert.NotNull(method);
        return method;
    }

    private static IntegrationRepository CreateRepository()
    {
        // Создаём репозиторий с тестовым connection string (не будет использован)
        return new IntegrationRepository(
            "Server=localhost;Database=test;Trusted_Connection=True;",
            TestLogger.Create<IntegrationRepository>());
    }
}