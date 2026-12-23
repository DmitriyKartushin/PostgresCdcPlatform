namespace LoadGenerator.Tests;

/// <summary>
/// Тесты конструктора <see cref="PostgresLoadDataSource"/> без подключения к базе.
/// </summary>
public class PostgresLoadDataSourceTests
{
    [Theory]
    [InlineData("")]
    [InlineData("   ")]
    public void Constructor_WithEmptyConnectionString_ThrowsArgumentException(string connectionString)
    {
        Assert.Throws<ArgumentException>(() => new PostgresLoadDataSource(connectionString));
    }
}
