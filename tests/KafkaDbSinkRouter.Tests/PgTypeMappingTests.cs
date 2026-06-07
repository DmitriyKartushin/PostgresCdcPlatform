
using Shared;

namespace KafkaDbSinkRouter.Tests;

/// <summary>
/// Тесты для маппинга типов PostgreSQL → MSSQL.
/// Тестирует статические методы PostgresTimestampParser:
///   - IsDateTimeType()
///   - TryParse()
///   - Normalize()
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
        var result = PostgresTimestampParser.IsDateTimeType(pgType);

        // Assert
        Assert.Equal(expected, result);
    }

    // ===== TryParse =====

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
    public void TryParse_VariousInputs_ReturnsExpected(string input, bool expected)
    {
        // Act
        var result = PostgresTimestampParser.TryParse(input, out var parsed);

        // Assert
        Assert.Equal(expected, result);
        if (expected)
        {
            Assert.NotEqual(default, parsed);
        }
    }

    [Fact]
    public void TryParse_WithOffset_ReturnsCorrectUtc()
    {
        // Arrange: московское время +03, 16:05 → UTC 13:05
        const string input = "2026-06-01 16:05:00.123456+03";

        // Act
        var result = PostgresTimestampParser.TryParse(input, out var parsed);

        // Assert
        Assert.True(result);
        Assert.Equal(13, parsed.Hour);  // 16:05 MSK = 13:05 UTC
        Assert.Equal(5, parsed.Minute);
        Assert.Equal(2026, parsed.Year);
        Assert.Equal(6, parsed.Month);
        Assert.Equal(1, parsed.Day);
    }

    [Fact]
    public void TryParse_DateOnly_ParsesCorrectly()
    {
        // Arrange
        const string input = "1990-05-15";

        // Act
        var result = PostgresTimestampParser.TryParse(input, out var parsed);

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
    public void TryParse_WithNegativeOffset_ReturnsCorrectUtc()
    {
        // Arrange: -05:00, 14:30 → UTC 19:30
        const string input = "2026-06-01 14:30:00.000000-05";

        // Act
        var result = PostgresTimestampParser.TryParse(input, out var parsed);

        // Assert
        Assert.True(result);
        Assert.Equal(19, parsed.Hour);  // 14:30 -05 = 19:30 UTC
        Assert.Equal(30, parsed.Minute);
    }

    // ===== Normalize =====

    [Theory]
    [InlineData("2026-06-01 16:05:00.123456+03", "2026-06-01T16:05:00.123456+03:00")]
    [InlineData("2026-06-01 16:05:00.123456+0300", "2026-06-01T16:05:00.123456+03:00")]
    [InlineData("2026-06-01 16:05:00", "2026-06-01T16:05:00")]
    [InlineData("2026-06-01", "2026-06-01")]
    [InlineData("2026-06-01T16:05:00.123456+03:00", "2026-06-01T16:05:00.123456+03:00")]  // уже ISO
    [InlineData("2026-06-01 16:05:00.123456-05", "2026-06-01T16:05:00.123456-05:00")]
    [InlineData("2026-06-01 16:05:00.123456-0500", "2026-06-01T16:05:00.123456-05:00")]
    [InlineData("2026-06-01 16:05:00.123456+05:30", "2026-06-01T16:05:00.123456+05:30")]  // уже с :
    public void Normalize_VariousInputs_ReturnsExpected(string input, string expected)
    {
        // Act
        var result = PostgresTimestampParser.Normalize(input);

        // Assert
        Assert.Equal(expected, result);
    }
}